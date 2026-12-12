package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.packet.MUCUser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of how FMUC (XEP-0289, federated MUC) recovers when something interrupts it while both servers keep
 * running: the link between the servers goes down and comes back (closed connections that both servers see, or a
 * silent failure in which connections stay open and nothing gets through), federation is switched off and on again (on
 * the room, or for the whole server), and a client drops its connection without leaving the room. A server that stops,
 * crashes or loses its host is tested in classes of their own (BaseFmucRestartIT).
 *
 * Each test first puts one user in each federated room and waits until messages cross in both directions
 * ({@link #federate()}). What a test changes is undone after it, whether it passed or not ({@link #restore()}): the
 * link is brought back up, the system properties are set back, and federation of both rooms is switched off and on
 * again in the admin console once their users have left, which clears what each server remembers of the federation,
 * so that a test that leaves the federation broken does not break the tests that follow.
 *
 * Several of these tests fail on Openfire 5.2.0 and earlier, as FMUC is an experimental feature with known defects
 * (OF-2947, OF-2909). Each failure message says what a user expected and what they saw. The tests also log what the
 * users saw while the federation was interrupted, in lines that start with "Observed:", for the record.
 *
 * XEP-0289 defines no way for nodes to catch up on what they missed (its open issues list resynchronisation as to be
 * defined). That messages sent while the servers cannot reach each other arrive once they can is the behaviour that
 * this project has decided to build, and the tests of it say so.
 */
@Tag("fmuc")
public class FmucResilienceIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucResilienceIT.class);

    // Time for messages to cross again after the link is restored, or federation is switched on again. Openfire opens a
    // new server-to-server connection when it next has a stanza for the other server, which takes a second or two in
    // this environment, and nothing in FMUC waits for a timer, so a minute allows for several attempts. Probes are sent
    // in both directions throughout, as a busy room would.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(60);

    // Time between cutting the link and sending during the break, for both servers to see their connections close.
    private static final Duration BREAK_SETTLE = Duration.ofSeconds(3);

    // How long the link stays down after the messages are sent during the break. Each server is refused at once when it
    // tries to connect to the other, so this is ample time for each to try, and fail, to deliver what was sent. The break
    // is longer than the link timeout, so the users of each room may be shown the other side leaving and returning.
    private static final Duration BREAK_DURATION = Duration.ofSeconds(15);

    // The timings of FMUC in this environment (fmuc.sql): the probe timeout, and the link timeout, which keeps its
    // default.
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration LINK_TIMEOUT = Duration.ofSeconds(10);

    // A break short enough to go unseen: the link is cut, a message is sent on each side a second later, and the link is
    // restored a second after that. Each room finds out at once (its connections close, and a stanza for the other
    // server is refused), and the joining room joins again after the retry interval of 2 seconds or, if the link was
    // not yet back, after 4 more: within the link timeout.
    private static final Duration SHORT_BREAK_SETTLE = Duration.ofSeconds(1);
    private static final Duration SHORT_BREAK = Duration.ofSeconds(2);

    // How soon after the link is cut each user must be shown the other side leaving: each room finds out at once, or
    // within the probe timeout if its probe goes unanswered rather than refused, and the leave follows the link timeout
    // later. The margin covers the second at which deadlines are acted on and the delivery to the client. Without the
    // probe that a closed connection prompts (R58), a quiet room would find out only after the probe interval of 20
    // seconds.
    private static final Duration LEAVE_AFTER_CUT = PROBE_TIMEOUT.plus(LINK_TIMEOUT).plusSeconds(5);

    // How long the users are watched while federation is switched off.
    private static final Duration SWITCHED_OFF_OBSERVATION = Duration.ofSeconds(10);

    /**
     * One side of the federation: a server, its federated room and the room that it joins (if any), the user who joins
     * it, a second user of the same server, and the server's admin console.
     */
    private record Side(String description, int port, String domain, String room, String outboundPeer,
                        String user, String otherUser, AdminConsole console) {
        String where() {
            return room.substring(0, room.indexOf('@')) + " on " + description;
        }
    }

    private static final Side FIRST = new Side("the first server", XMPP1_PORT, XMPP1_DOMAIN, FEDERATED_ROOM_1, FEDERATED_ROOM_2, USER_1, USER_2, CONSOLE_1);
    private static final Side SECOND = new Side("the second server", XMPP2_PORT, XMPP2_DOMAIN, FEDERATED_ROOM_2, null, USER_4, USER_3, CONSOLE_2);

    private static Occupant on(Federated federated, Side side) {
        return side == FIRST ? federated.first() : federated.second();
    }

    /**
     * A silent network failure between the servers: how long it lasts, and the setting of the server-to-server idle
     * timeout ({@value #SERVER_IDLE_PROPERTY}) during the test, or null to leave Openfire's default (30 minutes).
     *
     * Openfire sends no keep-alive of its own on a server-to-server connection without Stream Management, so nothing
     * notices a silent connection before that idle timeout closes it, except FMUC's own probe. SHORT is shorter than the
     * probe timeout of 10 seconds in this environment, so that a probe sent during it is answered once it ends: the
     * failure goes unnoticed, the first row of the profile's table "What is and is not recovered". LONG is longer than an
     * idle timeout lowered to one minute for the test, as a failure longer than 30 minutes cannot be part of the test
     * run: with it, Openfire closes the silent connections during the failure, as it would after 30 minutes with its
     * default setting.
     */
    private enum SilentOutage {
        SHORT(Duration.ofSeconds(7), null),
        LONG(Duration.ofSeconds(120), Duration.ofSeconds(60));

        private final Duration length;
        private final Duration idleTimeout;

        SilentOutage(Duration length, Duration idleTimeout) {
            this.length = length;
            this.idleTimeout = idleTimeout;
        }

        String describe() {
            return "a silent network failure of " + length.toSeconds() + " seconds between the servers (connections left open, nothing "
                    + "getting through)" + (idleTimeout == null ? "" : ", with the server-to-server idle timeout lowered to "
                    + idleTimeout.toSeconds() + " seconds");
        }
    }

    /**
     * What happened during a silent network failure: the message sent on each side during it, and what each user saw
     * at its end, just before it ended.
     */
    private record SilentFailure(String fromFirst, String fromSecond, boolean firstSeesSecond, boolean secondSeesFirst,
                                 int firstErrors, int secondErrors, boolean fromFirstArrivedDuring, boolean fromSecondArrivedDuring) {
    }

    // The system property that sets how long a server-to-server connection may stay silent before Openfire closes it.
    private static final String SERVER_IDLE_PROPERTY = "xmpp.server.session.idle";

    // A stalled connection (R91): the messages said on each side while the link is silent, one every interval, and
    // how long the joining server may take to close its stalled session after the link goes silent (a probe a second
    // after sending, the probe timeout, and a margin for the second at which deadlines are acted on).
    private static final int STALL_MESSAGES = 3;
    private static final Duration STALL_MESSAGE_INTERVAL = Duration.ofSeconds(1);
    private static final Duration STALLED_CLOSE_TIMEOUT = PROBE_TIMEOUT.plusSeconds(20);

    // What a server logs when it closes an outgoing session over which a probe went unanswered (R91,
    // FederationServerSessionListener).
    private static final String STALLED_SESSION_CLOSED = "Closing the outgoing server-to-server session from '";
    private static final String PROBE_WENT_UNANSWERED = "went unanswered for the probe timeout";

    // Openfire's default for SERVER_IDLE_PROPERTY, in milliseconds, which a test that lowers it sets back.
    private static final long DEFAULT_SERVER_IDLE_MILLIS = Duration.ofMinutes(30).toMillis();

    // What a test changed, for restore() to undo. Each flag is set before the change is made, so that a change that
    // fails halfway is undone too.
    private boolean relayCut;
    private boolean relayHeld;
    private boolean serverIdleTimeoutLowered;
    private final Set<Side> propertySwitchedOff = new HashSet<>();

    // --- The link between the servers goes down and comes back (OF-2947) -----------------------------------------

    /**
     * After the link between the servers has been down, with a message sent on each side during the break, and is
     * restored, a new message sent in either room is seen in the other.
     */
    @Test
    @Tag("fmuc-baseline-R56")
    void newMessagesCrossAfterLinkBetweenServersIsRestored() throws Exception {
        // Arrange
        final Federated federated = federate();

        // Act
        breakLinkAndSendOnEachSide(federated);
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(crossing.firstToSecond(), "After the link between the servers was down for "
                        + (BREAK_SETTLE.plus(BREAK_DURATION)).toSeconds() + " seconds and was restored, a user in "
                        + SECOND.where() + " expected to see new messages that " + federated.first().nickname + " sent in "
                        + FIRST.where() + ", but saw none of those sent over " + crossing.waited().toSeconds() + " seconds."),
                () -> Assertions.assertTrue(crossing.secondToFirst(), "After the link between the servers was down for "
                        + (BREAK_SETTLE.plus(BREAK_DURATION)).toSeconds() + " seconds and was restored, a user in "
                        + FIRST.where() + " expected to see new messages that " + federated.second().nickname + " sent in "
                        + SECOND.where() + ", but saw none of those sent over " + crossing.waited().toSeconds() + " seconds."));
    }

    /**
     * A message sent in either room while the link between the servers is down is seen in the other room once the
     * link is restored.
     *
     * XEP-0289 leaves undefined whether nodes catch up on what they missed; that they do is a decision of this project;
     * the XEP does not require it.
     */
    @Test
    @Tag("fmuc-R63")
    @Tag("fmuc-R62")
    @Tag("fmuc-R65")
    void messagesSentWhileLinkWasDownArriveOnceItIsRestored() throws Exception {
        // Arrange
        final Federated federated = federate();

        // Act
        final List<String> sentDuringBreak = breakLinkAndSendOnEachSide(federated);
        final Instant restored = Instant.now();
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);
        final boolean firstMessageArrived = federated.second().awaitBody(sentDuringBreak.get(0), ABSENCE_WINDOW).isPresent();
        final boolean secondMessageArrived = federated.first().awaitBody(sentDuringBreak.get(1), ABSENCE_WINDOW).isPresent();
        final long waited = Duration.between(restored, Instant.now()).toSeconds();

        // Assert
        final String newMessages = crossing.both() ? "New messages crossed in both directions after the link was restored."
                : "New messages did not cross in both directions either after the link was restored (" + crossing.describe() + ").";
        Assertions.assertAll(
                () -> Assertions.assertTrue(firstMessageArrived, "A user in " + SECOND.where() + " expected to see the message that "
                        + federated.first().nickname + " sent in " + FIRST.where() + " while the link between the servers was down, "
                        + "once the link was restored, but had not seen it " + waited + " seconds after the link was restored. " + newMessages),
                () -> Assertions.assertTrue(secondMessageArrived, "A user in " + FIRST.where() + " expected to see the message that "
                        + federated.second().nickname + " sent in " + SECOND.where() + " while the link between the servers was down, "
                        + "once the link was restored, but had not seen it " + waited + " seconds after the link was restored. " + newMessages));
    }

    /**
     * Takes the link between the servers down, sends a message in each room during the break, and brings the link
     * back up.
     *
     * @return the body of the message sent in the first server's room, then that of the message sent in the second's
     */
    private List<String> breakLinkAndSendOnEachSide(Federated federated) throws Exception {
        logger.info("Taking the link between the servers down.");
        relayCut = true;
        cutRelay();
        Thread.sleep(BREAK_SETTLE.toMillis());

        final String fromFirst = prefix + "sent-during-break-on-" + FIRST.domain();
        final String fromSecond = prefix + "sent-during-break-on-" + SECOND.domain();
        federated.first().room.sendMessage(fromFirst);
        federated.second().room.sendMessage(fromSecond);
        Assertions.assertTrue(federated.first().awaitBody(fromFirst, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in " + FIRST.where() + " during the break, so the test could not show anything.");
        Assertions.assertTrue(federated.second().awaitBody(fromSecond, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in " + SECOND.where() + " during the break, so the test could not show anything.");
        Thread.sleep(BREAK_DURATION.toMillis());

        logger.info("Observed: during the break, {} saw the occupants {} and {} saw {}; error stanzas received (from any address): {} and {}.",
                federated.first().nickname, federated.first().describeOccupants(),
                federated.second().nickname, federated.second().describeOccupants(),
                federated.first().describeErrors(), federated.second().describeErrors());
        logger.info("Restoring the link between the servers.");
        restoreRelay();
        relayCut = false;
        return List.of(fromFirst, fromSecond);
    }

    // --- A silent network failure: connections stay open, nothing gets through (OF-2947) ---------------------------

    /**
     * After a silent network failure of 7 seconds between the servers, with a message sent on each side during it, a
     * new message sent in either room is seen in the other. The failure is the relay holding back everything it
     * relays, without closing any connection (FederatedTestEnvironment.holdRelayed), as during a network outage that TCP
     * rides out. The time it took is logged ("Observed: after ... probe round(s)").
     */
    @Test
    @Tag("fmuc-baseline-R56")
    void newMessagesCrossAfterShortSilentNetworkFailure() throws Exception {
        assertNewMessagesCrossAfterSilentFailure(SilentOutage.SHORT);
    }

    /**
     * As {@link #newMessagesCrossAfterShortSilentNetworkFailure()}, with a failure of 120 seconds and the
     * server-to-server idle timeout lowered to 60 seconds, so that Openfire closes the silent connections during the
     * failure.
     */
    @Test
    @Tag("fmuc-baseline-R67")
    void newMessagesCrossAfterLongSilentNetworkFailure() throws Exception {
        assertNewMessagesCrossAfterSilentFailure(SilentOutage.LONG);
    }

    /**
     * A message sent in either room during a silent network failure of 7 seconds is seen in the other room once the
     * failure ends. The relay passes on what it held when the failure ends, over the connections on which it was sent,
     * which are still open: what TCP does after an outage that it rides out.
     *
     * XEP-0289 leaves undefined whether nodes catch up on what they missed; that messages sent during a break arrive
     * afterwards is a decision of this project; the XEP does not require it.
     */
    @Test
    @Tag("fmuc-baseline-R65")
    void messagesSentDuringShortSilentNetworkFailureArrive() throws Exception {
        assertMessagesSentDuringSilentFailureArrive(SilentOutage.SHORT);
    }

    /**
     * As {@link #messagesSentDuringShortSilentNetworkFailureArrive()}, with a failure of 120 seconds and the
     * server-to-server idle timeout lowered to 60 seconds, so that Openfire closes the silent connections during the
     * failure.
     *
     * XEP-0289 leaves undefined whether nodes catch up on what they missed; that messages sent during a break arrive
     * afterwards is a decision of this project; the XEP does not require it.
     */
    @Test
    @Tag("fmuc-R63")
    @Tag("fmuc-R62")
    @Tag("fmuc-R55")
    void messagesSentDuringLongSilentNetworkFailureArrive() throws Exception {
        assertMessagesSentDuringSilentFailureArrive(SilentOutage.LONG);
    }

    /**
     * During a silent network failure of 7 seconds, shorter than the probe timeout (10 seconds in this environment) and
     * than any timeout that Openfire applies to a silent server-to-server connection, each user still sees the other in
     * the room and receives no error stanza from any address. Nothing has been refused or lost at that point: a probe
     * sent during it is answered once it ends, so neither room sees a failure, and the messages sent during it are
     * delivered when it ends ({@link #messagesSentDuringShortSilentNetworkFailureArrive()}). This is the first row of
     * the profile's table "What is and is not recovered". What each user saw is observed at the end of the failure, just
     * before it ends.
     */
    @Test
    @Tag("fmuc-baseline-R61")
    @Tag("fmuc-baseline-R57")
    void usersSeeNoChangeDuringShortSilentNetworkFailure() throws Exception {
        // Arrange
        final SilentOutage outage = SilentOutage.SHORT;
        final Federated federated = federate(outage);

        // Act
        final SilentFailure failure = silentNetworkFailure(federated, outage);

        // Assert
        final String context = "At the end of " + outage.describe() + ", ";
        Assertions.assertAll(
                () -> Assertions.assertTrue(failure.firstSeesSecond(), context + federated.first().nickname + " in " + FIRST.where()
                        + " expected still to see " + federated.second().nickname + " in the room, but no longer did."),
                () -> Assertions.assertTrue(failure.secondSeesFirst(), context + federated.second().nickname + " in " + SECOND.where()
                        + " expected still to see " + federated.first().nickname + " in the room, but no longer did."),
                () -> Assertions.assertEquals(0, failure.firstErrors(), context + federated.first().nickname + " in " + FIRST.where()
                        + " expected no error stanza, as nothing was refused, but received " + failure.firstErrors() + ": "
                        + federated.first().describeErrors() + "."),
                () -> Assertions.assertEquals(0, failure.secondErrors(), context + federated.second().nickname + " in " + SECOND.where()
                        + " expected no error stanza, as nothing was refused, but received " + failure.secondErrors() + ": "
                        + federated.second().describeErrors() + "."));
    }

    private void assertNewMessagesCrossAfterSilentFailure(SilentOutage outage) throws Exception {
        // Arrange
        final Federated federated = federate(outage);

        // Act
        silentNetworkFailure(federated, outage);
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);

        // Assert
        final String context = "After " + outage.describe() + " ended, ";
        Assertions.assertAll(
                () -> Assertions.assertTrue(crossing.firstToSecond(), context + "a user in " + SECOND.where() + " expected to see new "
                        + "messages that " + federated.first().nickname + " sent in " + FIRST.where() + ", but saw none of those sent over "
                        + crossing.waited().toSeconds() + " seconds."),
                () -> Assertions.assertTrue(crossing.secondToFirst(), context + "a user in " + FIRST.where() + " expected to see new "
                        + "messages that " + federated.second().nickname + " sent in " + SECOND.where() + ", but saw none of those sent over "
                        + crossing.waited().toSeconds() + " seconds."));
    }

    private void assertMessagesSentDuringSilentFailureArrive(SilentOutage outage) throws Exception {
        // Arrange
        final Federated federated = federate(outage);

        // Act
        final SilentFailure failure = silentNetworkFailure(federated, outage);
        final Instant ended = Instant.now();
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);
        final boolean firstMessageArrived = federated.second().awaitBody(failure.fromFirst(), ABSENCE_WINDOW).isPresent();
        final boolean secondMessageArrived = federated.first().awaitBody(failure.fromSecond(), ABSENCE_WINDOW).isPresent();
        final long waited = Duration.between(ended, Instant.now()).toSeconds();

        // Assert
        final String newMessages = crossing.both() ? "New messages crossed in both directions after the failure ended."
                : "New messages did not cross in both directions either after the failure ended (" + crossing.describe() + ").";
        Assertions.assertAll(
                () -> Assertions.assertTrue(firstMessageArrived, "A user in " + SECOND.where() + " expected to see the message that "
                        + federated.first().nickname + " sent in " + FIRST.where() + " during " + outage.describe()
                        + ", once it ended, but had not seen it " + waited + " seconds after it ended. " + newMessages),
                () -> Assertions.assertTrue(secondMessageArrived, "A user in " + FIRST.where() + " expected to see the message that "
                        + federated.second().nickname + " sent in " + SECOND.where() + " during " + outage.describe()
                        + ", once it ended, but had not seen it " + waited + " seconds after it ended. " + newMessages));
    }

    /**
     * As {@link #federate()}, with the server-to-server idle timeout first set as the outage asks. A lowered idle
     * timeout applies only to connections opened after it is set, so the connections between the servers are closed
     * first, and federation then opens new ones.
     */
    private Federated federate(SilentOutage outage) throws Exception {
        if (outage.idleTimeout != null) {
            serverIdleTimeoutLowered = true;
            for (final Side side : List.of(FIRST, SECOND)) {
                side.console().setSystemProperty(SERVER_IDLE_PROPERTY, Long.toString(outage.idleTimeout.toMillis()));
            }
            breakRelayedConnections();
        }
        return federate();
    }

    /**
     * Starts a silent network failure between the servers, sends a message in each room straight away, waits until the
     * failure has lasted as long as the outage says, records what each user sees, and ends the failure.
     */
    private SilentFailure silentNetworkFailure(Federated federated, SilentOutage outage) throws Exception {
        final int firstErrorsBefore = federated.first().errors.size();
        final int secondErrorsBefore = federated.second().errors.size();
        logger.info("Starting {}.", outage.describe());
        relayHeld = true;
        holdRelayed();
        final Instant start = Instant.now();

        final String fromFirst = prefix + "sent-during-silent-failure-on-" + FIRST.domain();
        final String fromSecond = prefix + "sent-during-silent-failure-on-" + SECOND.domain();
        federated.first().room.sendMessage(fromFirst);
        federated.second().room.sendMessage(fromSecond);
        Assertions.assertTrue(federated.first().awaitBody(fromFirst, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in " + FIRST.where() + " during the failure, so the test could not show anything.");
        Assertions.assertTrue(federated.second().awaitBody(fromSecond, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in " + SECOND.where() + " during the failure, so the test could not show anything.");
        final Duration remaining = Duration.between(Instant.now(), start.plus(outage.length));
        if (!remaining.isNegative()) {
            Thread.sleep(remaining.toMillis());
        }

        final SilentFailure failure = new SilentFailure(fromFirst, fromSecond,
                federated.first().seesOccupant(federated.second().nickname),
                federated.second().seesOccupant(federated.first().nickname),
                federated.first().errors.size() - firstErrorsBefore,
                federated.second().errors.size() - secondErrorsBefore,
                federated.second().hasBody(fromFirst), federated.first().hasBody(fromSecond));
        logger.info("Observed: at the end of {}: {} saw the occupants {} and {} saw {}; error stanzas received (from any address) during it: "
                        + "{} and {}; messages sent during it already seen on the other side: {} and {}.",
                outage.describe(), federated.first().nickname, federated.first().describeOccupants(),
                federated.second().nickname, federated.second().describeOccupants(), failure.firstErrors(), failure.secondErrors(),
                failure.fromFirstArrivedDuring(), failure.fromSecondArrivedDuring());
        logger.info("Ending the silent network failure.");
        releaseRelayed();
        relayHeld = false;
        return failure;
    }

    // --- A connection that stalls, with Stream Management (R91) ----------------------------------------------------

    /**
     * With Stream Management on the server-to-server sessions and no resumption hold (the default), a silent network
     * failure outlasts the probe timeout while both sides speak. The joining server's probe goes unanswered, so it
     * abandons the stream of its stalled outgoing session and closes it (R91): what the peer did not acknowledge is not
     * sent again over a new connection. Once the failure ends, every message said during it is shown once on the other
     * side: none is lost (the join that follows brings across what the rooms' histories hold, R63) and none is shown
     * twice (what the stalled connection still delivers, once the relay passes on what it held, is recognised as known).
     */
    @Test
    @Tag("fmuc-R91")
    @Tag("fmuc-R63")
    @Tag("fmuc-R28")
    void stalledSessionClosedOnAProbeTimeoutLosesNothingAndShowsNothingTwice() throws Exception {
        Assumptions.assumeTrue(isStreamManagement(), "Stream Management on server-to-server connections is not enabled for this run");
        // Arrange
        final Federated federated = federate();
        final List<String> closesBefore = serverLogLinesContaining(XMPP1_DOMAIN, STALLED_SESSION_CLOSED);

        // Act: the link goes silent while both sides speak, until the joining server closes its stalled session.
        relayHeld = true;
        holdRelayed();
        final List<String> fromFirst = new ArrayList<>();
        final List<String> fromSecond = new ArrayList<>();
        for (int i = 1; i <= STALL_MESSAGES; i++) {
            fromFirst.add(prefix + "said-during-the-stall-" + i + "-on-" + FIRST.domain());
            fromSecond.add(prefix + "said-during-the-stall-" + i + "-on-" + SECOND.domain());
            federated.first().room.sendMessage(fromFirst.get(fromFirst.size() - 1));
            federated.second().room.sendMessage(fromSecond.get(fromSecond.size() - 1));
            Thread.sleep(STALL_MESSAGE_INTERVAL.toMillis());
        }
        final Optional<String> closed = awaitNewServerLogStatement(XMPP1_DOMAIN, closesBefore, STALLED_CLOSE_TIMEOUT, STALLED_SESSION_CLOSED,
                PROBE_WENT_UNANSWERED);
        logger.info("Ending the silent network failure; {} {}.", XMPP1_DOMAIN, closed.map(line -> "closed its stalled session: " + line)
                .orElse("did not close a stalled session"));
        releaseRelayed();
        relayHeld = false;
        final boolean allArrived = await(() -> fromFirst.stream().allMatch(federated.second()::hasBody)
                && fromSecond.stream().allMatch(federated.first()::hasBody), RECOVERY_TIMEOUT);
        // Long enough for a message shown twice to be seen a second time.
        Thread.sleep(ABSENCE_WINDOW.toMillis());

        // Assert
        Assertions.assertTrue(closed.isPresent(), "The joining server did not close its stalled outgoing session within "
                + STALLED_CLOSE_TIMEOUT.toSeconds() + " s of the link going silent, so the test could not show what follows the close.");
        Assertions.assertAll(
                () -> Assertions.assertTrue(allArrived, "Every message said during the stall must reach the other side after the link returns; "
                        + "shown in " + SECOND.where() + ": " + timesShown(federated.second(), fromFirst) + ", in " + FIRST.where() + ": "
                        + timesShown(federated.first(), fromSecond) + "."),
                () -> Assertions.assertTrue(timesShown(federated.second(), fromFirst).values().stream().allMatch(count -> count <= 1),
                        "No message may be shown twice after the stalled session was closed; shown in " + SECOND.where() + ": "
                                + timesShown(federated.second(), fromFirst) + "."),
                () -> Assertions.assertTrue(timesShown(federated.first(), fromSecond).values().stream().allMatch(count -> count <= 1),
                        "No message may be shown twice after the stalled session was closed; shown in " + FIRST.where() + ": "
                                + timesShown(federated.first(), fromSecond) + "."));
    }

    /**
     * How often a user was shown each of the given messages, by body, in the order given.
     */
    private static Map<String, Long> timesShown(Occupant viewer, List<String> bodies) {
        final Map<String, Long> shown = new LinkedHashMap<>();
        synchronized (viewer.received) {
            for (final String body : bodies) {
                shown.put(body, viewer.received.stream().filter(message -> body.equals(message.getBody())).count());
            }
        }
        return shown;
    }

    // --- Federation is switched off and on again (OF-2909) -------------------------------------------------------

    /**
     * Federation of muc2 on the first server is switched off and on again on the room's Federation page in the admin
     * console, while a user is in each room. The users stay in their rooms, and messages cross again.
     */
    @Test
    @Tag("fmuc-baseline-R51")
    void roomsReconnectAfterRoomFederationIsSwitchedOffAndOnOnFirstServer() throws Exception {
        assertReconnectAfterSwitchingOffAndOn(FIRST, false);
    }

    /**
     * As {@link #roomsReconnectAfterRoomFederationIsSwitchedOffAndOnOnFirstServer()}, for muc4 on the second server.
     */
    @Test
    @Tag("fmuc-R51")
    @Tag("fmuc-R52")
    @Tag("fmuc-R14")
    void roomsReconnectAfterRoomFederationIsSwitchedOffAndOnOnSecondServer() throws Exception {
        assertReconnectAfterSwitchingOffAndOn(SECOND, false);
    }

    /**
     * FMUC is switched off and on again for the whole of the first server, with the system property
     * {@value #FMUC_ENABLED_PROPERTY}, while a user is in each room. The users stay in their rooms, and messages cross
     * again.
     */
    @Test
    @Tag("fmuc-baseline-R51")
    void roomsReconnectAfterFmucIsSwitchedOffAndOnOnFirstServer() throws Exception {
        assertReconnectAfterSwitchingOffAndOn(FIRST, true);
    }

    /**
     * As {@link #roomsReconnectAfterFmucIsSwitchedOffAndOnOnFirstServer()}, on the second server.
     */
    @Test
    @Tag("fmuc-R51")
    @Tag("fmuc-R52")
    @Tag("fmuc-R14")
    void roomsReconnectAfterFmucIsSwitchedOffAndOnOnSecondServer() throws Exception {
        assertReconnectAfterSwitchingOffAndOn(SECOND, true);
    }

    private void assertReconnectAfterSwitchingOffAndOn(Side switchedSide, boolean wholeServer) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Side otherSide = switchedSide == FIRST ? SECOND : FIRST;
        final Occupant local = on(federated, switchedSide);
        final Occupant remote = on(federated, otherSide);
        final String what = wholeServer
                ? "FMUC was switched off and on again for " + switchedSide.description() + " (system property " + FMUC_ENABLED_PROPERTY + ")"
                : "federation of " + switchedSide.where() + " was switched off and on again on the room's Federation page";

        // Act: switch off, and watch what the users see, each for the whole observation from the switch.
        if (wholeServer) {
            propertySwitchedOff.add(switchedSide);
            switchedSide.console().setSystemProperty(FMUC_ENABLED_PROPERTY, "false");
        } else {
            switchedSide.console().setRoomFederation(switchedSide.room(), false, switchedSide.outboundPeer());
        }
        final Instant observationEnds = Instant.now().plus(SWITCHED_OFF_OBSERVATION);
        final boolean localSawRemoteLeave = local.awaitOccupant(remote.nickname, false, untilNonNegative(observationEnds));
        final boolean remoteSawLocalLeave = remote.awaitOccupant(local.nickname, false, untilNonNegative(observationEnds));
        logger.info("Observed: while switched off ({}): {} in {} {} still joined, {} {} leave, occupants {}; {} in {} {} still joined, {} {} leave, occupants {}.",
                what, local.nickname, switchedSide.where(), local.room.isJoined() ? "was" : "was not",
                localSawRemoteLeave ? "saw" : "did not see", remote.nickname, local.describeOccupants(),
                remote.nickname, otherSide.where(), remote.room.isJoined() ? "was" : "was not",
                remoteSawLocalLeave ? "saw" : "did not see", local.nickname, remote.describeOccupants());

        // Act: switch on again.
        if (wholeServer) {
            switchedSide.console().setSystemProperty(FMUC_ENABLED_PROPERTY, "true");
            propertySwitchedOff.remove(switchedSide);
        } else {
            switchedSide.console().setRoomFederation(switchedSide.room(), true, switchedSide.outboundPeer());
        }
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);
        final boolean localSeesRemote = local.awaitOccupant(remote.nickname, true, DELIVERY_TIMEOUT);
        final boolean remoteSeesLocal = remote.awaitOccupant(local.nickname, true, DELIVERY_TIMEOUT);
        logger.info("Observed: after switching on again ({}): {} saw the occupants {} and {} saw {}.", what,
                local.nickname, local.describeOccupants(), remote.nickname, remote.describeOccupants());

        // Assert
        final String context = "After " + what + ", with " + federated.first().nickname + " in " + FIRST.where()
                + " and " + federated.second().nickname + " in " + SECOND.where() + " throughout, ";
        Assertions.assertAll(
                () -> Assertions.assertTrue(crossing.firstToSecond(), context + federated.second().nickname
                        + " expected to see new messages that " + federated.first().nickname + " sent, but saw none of those sent over "
                        + crossing.waited().toSeconds() + " seconds."),
                () -> Assertions.assertTrue(crossing.secondToFirst(), context + federated.first().nickname
                        + " expected to see new messages that " + federated.second().nickname + " sent, but saw none of those sent over "
                        + crossing.waited().toSeconds() + " seconds."),
                () -> Assertions.assertTrue(localSeesRemote, context + local.nickname + " expected to see " + remote.nickname
                        + " among the occupants again, but did not within " + DELIVERY_TIMEOUT.toSeconds() + " seconds after the probes. "
                        + "The occupants they saw: " + local.describeOccupants() + "."),
                () -> Assertions.assertTrue(remoteSeesLocal, context + remote.nickname + " expected to see " + local.nickname
                        + " among the occupants again, but did not within " + DELIVERY_TIMEOUT.toSeconds() + " seconds after the probes. "
                        + "The occupants they saw: " + remote.describeOccupants() + "."));
    }

    private static Duration untilNonNegative(Instant end) {
        final Duration remaining = Duration.between(Instant.now(), end);
        return remaining.isNegative() ? Duration.ZERO : remaining;
    }

    // --- A client drops its connection without leaving ------------------------------------------------------------

    /**
     * A user of the first server whose client drops its connection without leaving muc2 (no unavailable presence) is
     * seen leaving by a user in muc4 on the second server.
     */
    @Test
    @Tag("fmuc-baseline-R21")
    void droppedClientOnFirstServerIsSeenLeavingOnSecondServer() throws Exception {
        assertDroppedClientSeenLeaving(FIRST, SECOND);
    }

    /**
     * As {@link #droppedClientOnFirstServerIsSeenLeavingOnSecondServer()}, from the second server to the first.
     */
    @Test
    @Tag("fmuc-baseline-R21")
    void droppedClientOnSecondServerIsSeenLeavingOnFirstServer() throws Exception {
        assertDroppedClientSeenLeaving(SECOND, FIRST);
    }

    private void assertDroppedClientSeenLeaving(Side dropSide, Side observerSide) throws Exception {
        // Arrange: the user who drops joins without Stream Management, so that the server ends their session when the
        // connection closes, rather than keeping it for the client to resume. A second user in the same room, on the
        // same server, shows that the server noticed.
        final Federated federated = federate();
        final Occupant remoteObserver = on(federated, observerSide);
        final Occupant dropper = join(dropSide.port(), dropSide.domain(), dropSide.otherUser(), PASSWORD, dropSide.room(),
                dropSide.otherUser() + "-dropping-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory, false);
        final Occupant localObserver = on(federated, dropSide);
        Assertions.assertTrue(remoteObserver.awaitOccupant(dropper.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " did not see " + dropper.nickname + " join " + dropSide.where()
                + ", so the test could not show whether they see them leave.");
        Assertions.assertTrue(localObserver.awaitOccupant(dropper.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + dropSide.where() + " did not see " + dropper.nickname + " in the room, so the test could not show anything.");

        // Act: the socket is closed without a presence of type unavailable or the closing of the stream.
        ((XMPPTCPConnection) dropper.connection).instantShutdown();

        // Assert
        Assertions.assertTrue(localObserver.awaitOccupant(dropper.nickname, false, DELIVERY_TIMEOUT),
                "A user in " + dropSide.where() + " did not see " + dropper.nickname + " leave within " + DELIVERY_TIMEOUT.toSeconds()
                + " seconds of their client dropping its connection, so the test could not show what the other server sees.");
        Assertions.assertTrue(remoteObserver.awaitOccupant(dropper.nickname, false, DELIVERY_TIMEOUT),
                "The client of " + dropper.nickname + " in " + dropSide.where() + " dropped its connection without leaving the room, "
                + "and users on " + dropSide.description() + " saw them leave; a user in " + observerSide.where()
                + " expected to see them leave too, but still saw them in the room " + DELIVERY_TIMEOUT.toSeconds()
                + " seconds later. The occupants they saw: " + remoteObserver.describeOccupants() + ".");
    }

    // --- Restoring ------------------------------------------------------------------------------------------------

    /**
     * Undoes what the test changed, whether it passed or not, so that the tests that follow find the environment as
     * this test found it. The users leave first. Federation of both rooms is then switched off and on again, which
     * clears what each server remembers of it (such as occupants that never left). Last, the server-to-server
     * sessions start again over a clean link, and both servers reach each other ({@link #restoreServerToServer}).
     */
    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, () -> {
            if (relayCut) {
                restoreRelay();
                relayCut = false;
            }
        });
        attempt(problems, () -> {
            if (relayHeld) {
                releaseRelayed();
                relayHeld = false;
            }
        });
        attempt(problems, this::leaveAll);
        if (serverIdleTimeoutLowered) {
            // The connections opened while the idle timeout was lowered keep it, so they are closed too.
            for (final Side side : List.of(FIRST, SECOND)) {
                attempt(problems, () -> side.console().setSystemProperty(SERVER_IDLE_PROPERTY, Long.toString(DEFAULT_SERVER_IDLE_MILLIS)));
            }
            attempt(problems, FederatedTestEnvironment::breakRelayedConnections);
            serverIdleTimeoutLowered = false;
        }
        for (final Side side : List.copyOf(propertySwitchedOff)) {
            attempt(problems, () -> {
                side.console().setSystemProperty(FMUC_ENABLED_PROPERTY, "true");
                propertySwitchedOff.remove(side);
            });
        }
        attempt(problems, BaseFmucIT::resetFederation);
        restoreServerToServer(problems);
        throwIfAny(problems);
    }


    // --- The link is down for less, and for more, than the link timeout ----------------------------------------------

    /**
     * While the link between the servers is down for a moment ({@code SHORT_BREAK}, 2 seconds, so that the federation
     * is repaired within the link timeout of 10 seconds), and once it is back, each user sees the other in the room
     * throughout and receives no error: the federation is repaired by a join that occupants do not see, and the
     * messages sent during the break arrive.
     */
    @Test
    @Tag("fmuc-R57")
    @Tag("fmuc-R61")
    void usersSeeNoChangeWhenTheLinkIsDownForLessThanTheLinkTimeout() throws Exception {
        // Arrange
        final Federated federated = federate();
        final int firstPresencesBefore = federated.first().presences.size();
        final int secondPresencesBefore = federated.second().presences.size();

        // Act
        logger.info("Taking the link between the servers down for {} seconds.", SHORT_BREAK.toSeconds());
        relayCut = true;
        cutRelay();
        final Instant cut = Instant.now();
        Thread.sleep(SHORT_BREAK_SETTLE.toMillis());
        final String fromFirst = prefix + "sent-during-short-break-on-" + FIRST.domain();
        final String fromSecond = prefix + "sent-during-short-break-on-" + SECOND.domain();
        federated.first().room.sendMessage(fromFirst);
        federated.second().room.sendMessage(fromSecond);
        final Duration remaining = Duration.between(Instant.now(), cut.plus(SHORT_BREAK));
        if (!remaining.isNegative()) {
            Thread.sleep(remaining.toMillis());
        }
        restoreRelay();
        relayCut = false;
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);
        final boolean firstMessageArrived = federated.second().awaitBody(fromFirst, ABSENCE_WINDOW).isPresent();
        final boolean secondMessageArrived = federated.first().awaitBody(fromSecond, ABSENCE_WINDOW).isPresent();

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(crossing.both(), "Messages did not cross again after the link was restored (" + crossing.describe() + "), so the test could not show that the federation was repaired."),
                () -> Assertions.assertFalse(sawLeave(federated.first(), federated.second().nickname, firstPresencesBefore), "A user in " + FIRST.where() + " was shown "
                        + federated.second().nickname + " leaving, although the link was down for " + SHORT_BREAK.toSeconds() + " seconds, less than the link timeout of "
                        + LINK_TIMEOUT.toSeconds() + ". Presences received: " + federated.first().describePresencesOf(federated.second().nickname) + "."),
                () -> Assertions.assertFalse(sawLeave(federated.second(), federated.first().nickname, secondPresencesBefore), "A user in " + SECOND.where() + " was shown "
                        + federated.first().nickname + " leaving, although the link was down for " + SHORT_BREAK.toSeconds() + " seconds, less than the link timeout of "
                        + LINK_TIMEOUT.toSeconds() + ". Presences received: " + federated.second().describePresencesOf(federated.first().nickname) + "."),
                () -> Assertions.assertTrue(federated.first().errors.isEmpty() && federated.second().errors.isEmpty(), "Users received error stanzas while the federation was interrupted: "
                        + federated.first().describeErrors() + " and " + federated.second().describeErrors() + "."),
                () -> Assertions.assertTrue(firstMessageArrived && secondMessageArrived, "The messages sent during the break arrive once the federation is repaired (in "
                        + SECOND.where() + ": " + firstMessageArrived + ", in " + FIRST.where() + ": " + secondMessageArrived + ")."));
    }

    /**
     * When the link between the servers is cut and stays down, in rooms where nobody speaks, each user is shown the
     * users of the other room leaving, with status code 333, once the link timeout (10 seconds, its default) has passed,
     * and no sooner; each stays in their own room; and once the link is back, each is shown the others again. The
     * connections between the servers close as the link is cut, which makes each room probe the other at once (R58), so
     * the leave is shown within {@code LEAVE_AFTER_CUT} of the cut.
     */
    @Test
    @Tag("fmuc-R58")
    @Tag("fmuc-R59")
    @Tag("fmuc-R61")
    void usersSeeTheOtherSideLeaveWhenTheLinkStaysDownForLongerThanTheLinkTimeout() throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant first = federated.first();
        final Occupant second = federated.second();

        // Act: nobody speaks while the link is down.
        relayCut = true;
        cutRelay();
        final Instant cut = Instant.now();
        Instant firstSawLeaveAt = null;
        Instant secondSawLeaveAt = null;
        while ((firstSawLeaveAt == null || secondSawLeaveAt == null) && Instant.now().isBefore(cut.plus(LEAVE_AFTER_CUT))) {
            if (firstSawLeaveAt == null && !first.seesOccupant(second.nickname)) {
                firstSawLeaveAt = Instant.now();
            }
            if (secondSawLeaveAt == null && !second.seesOccupant(first.nickname)) {
                secondSawLeaveAt = Instant.now();
            }
            Thread.sleep(100);
        }
        final Duration firstLeaveAfter = firstSawLeaveAt == null ? null : Duration.between(cut, firstSawLeaveAt);
        final Duration secondLeaveAfter = secondSawLeaveAt == null ? null : Duration.between(cut, secondSawLeaveAt);
        logger.info("Observed: after the link was cut, {} saw {} leave after {} and {} saw {} leave after {}.", first.nickname, second.nickname,
                firstLeaveAfter, second.nickname, first.nickname, secondLeaveAfter);
        restoreRelay();
        relayCut = false;
        final boolean firstSeesSecondAgain = first.awaitOccupant(second.nickname, true, RECOVERY_TIMEOUT);
        final boolean secondSeesFirstAgain = second.awaitOccupant(first.nickname, true, RECOVERY_TIMEOUT);

        // Assert
        final Duration grace = LINK_TIMEOUT.minusSeconds(1);
        Assertions.assertAll(
                () -> Assertions.assertNotNull(firstLeaveAfter, "A user in " + FIRST.where() + " still saw " + second.nickname + " " + LEAVE_AFTER_CUT.toSeconds()
                        + " seconds after the link was cut, with the link timeout at " + LINK_TIMEOUT.toSeconds() + " seconds."),
                () -> Assertions.assertNotNull(secondLeaveAfter, "A user in " + SECOND.where() + " still saw " + first.nickname + " " + LEAVE_AFTER_CUT.toSeconds()
                        + " seconds after the link was cut, with the link timeout at " + LINK_TIMEOUT.toSeconds() + " seconds."),
                () -> Assertions.assertTrue(firstLeaveAfter == null || firstLeaveAfter.compareTo(grace) >= 0, "A user in " + FIRST.where() + " was shown "
                        + second.nickname + " leaving " + firstLeaveAfter + " after the link was cut, before the link timeout of " + LINK_TIMEOUT.toSeconds() + " seconds had passed."),
                () -> Assertions.assertTrue(secondLeaveAfter == null || secondLeaveAfter.compareTo(grace) >= 0, "A user in " + SECOND.where() + " was shown "
                        + first.nickname + " leaving " + secondLeaveAfter + " after the link was cut, before the link timeout of " + LINK_TIMEOUT.toSeconds() + " seconds had passed."),
                () -> Assertions.assertTrue(leftWithStatus333(first, second.nickname), "The users of the other room are shown as leaving with status code 333. Presences received in "
                        + FIRST.where() + ": " + first.describePresencesOf(second.nickname) + "."),
                () -> Assertions.assertTrue(leftWithStatus333(second, first.nickname), "The users of the other room are shown as leaving with status code 333. Presences received in "
                        + SECOND.where() + ": " + second.describePresencesOf(first.nickname) + "."),
                () -> Assertions.assertTrue(first.room.isJoined() && second.room.isJoined(), "Each user stays in their own room."),
                () -> Assertions.assertTrue(firstSeesSecondAgain && secondSeesFirstAgain, "Once the link was back, each user expected to be shown the other again when the "
                        + "federation was re-established, within " + RECOVERY_TIMEOUT.toSeconds() + " seconds. Occupants seen: " + first.describeOccupants() + " and "
                        + second.describeOccupants() + "."));
    }

    private static boolean sawLeave(Occupant viewer, String nickname, int presencesBefore) {
        synchronized (viewer.presences) {
            return viewer.presences.subList(presencesBefore, viewer.presences.size()).stream()
                    .anyMatch(presence -> presence.getType() == Presence.Type.unavailable && nickname.equals(presence.getFrom().getResourceOrEmpty().toString()));
        }
    }

    private static boolean leftWithStatus333(Occupant viewer, String nickname) {
        synchronized (viewer.presences) {
            return viewer.presences.stream()
                    .filter(presence -> presence.getType() == Presence.Type.unavailable && nickname.equals(presence.getFrom().getResourceOrEmpty().toString()))
                    .map(MUCUser::from)
                    .anyMatch(user -> user != null && user.getStatus().contains(MUCUser.Status.create(333)));
        }
    }
}

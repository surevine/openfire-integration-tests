package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class for integration tests of how FMUC (XEP-0289, federated MUC) recovers when one of the two servers goes down
 * and comes back: a user is in each federated room, with messages crossing in both directions; one server goes down
 * (as each subclass says: stopped, its process crashed, or its whole host failed); nobody speaks until the user on the
 * other server (the survivor) has been shown the users of the server that went down leaving; the survivor then sends a
 * message; the server is started again, and its user reconnects and rejoins with the same nickname, asking for history.
 *
 * The scenario is performed once, before the tests of the class ({@link #performScenario()}), and each test reports
 * one outcome of it, so that each outcome passes or fails on its own and the server is restarted only once per class.
 * The users stay joined from one test of the class to the next, and everything is restored after the last.
 *
 * The first server's room, muc2, joins the second server's room, muc4. A subclass restarts the joining server (the
 * first) or the joined server (the second); the defects differ (OF-2908).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class BaseFmucRestartIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(BaseFmucRestartIT.class);

    // Time for messages to cross again after the server is back. Openfire opens a new server-to-server connection when
    // it next has a stanza for the other server, which takes a second or two in this environment, so a minute allows for
    // several attempts.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(60);

    // The timings of FMUC in this environment (fmuc.sql): an idle link is probed every 20 seconds, a probe that is not
    // answered within 10 is a failure, and the link timeout keeps its default of 10, after which the occupants of a room
    // that cannot be reached are shown as leaving.
    private static final Duration PROBE_INTERVAL = Duration.ofSeconds(20);
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration LINK_TIMEOUT = Duration.ofSeconds(10);

    // Allowance for the second at which deadlines are acted on, for the leave to reach the survivor's client, and for
    // the server going down not to be instantaneous.
    private static final Duration MARGIN = Duration.ofSeconds(5);

    // How long the page of the survivor's room is given, once the leave was seen, to show the federation's new state.
    private static final Duration PAGE_SETTLE = Duration.ofSeconds(10);

    // How many messages of history the user who rejoins asks for: enough for every message of the scenario.
    private static final int REJOIN_HISTORY_STANZAS = 50;

    /**
     * How the server goes down before it is started again.
     */
    protected enum Failure {
        /** Stopped (docker stop): Openfire shuts down as on a host shutdown. */
        STOP("was stopped and started again", "stopped"),
        /** Its process killed (docker kill): Openfire does not shut down, but the operating system still closes its connections. */
        PROCESS_CRASH("had its process crash and was started again", "crashed"),
        /**
         * Its host failed: the link between the servers goes silent first (the relay holds everything back, nothing is
         * closed), then the process is killed and started again, and only then does the link come back. Nothing that
         * the server does as it goes down reaches the other server while it is down.
         */
        HOST_FAILURE("had its host fail and was started again", "failed with its host");

        private final String restarted;
        private final String down;

        Failure(String restarted, String down) {
            this.restarted = restarted;
            this.down = down;
        }
    }

    /**
     * How soon after the server goes down the survivor must be shown its users leaving, in a room where nobody speaks.
     *
     * When the server is stopped or its process crashes, its connections close, so the survivor's room probes at once
     * (R58): the probe is refused, or goes unanswered for the probe timeout, and the leave follows the link timeout
     * later (R59). Without that probe a quiet room would find out only after the probe interval. When the host fails,
     * nothing closes, so the survivor's room finds out from the probe it sends once nothing has been received for the
     * probe interval, which then goes unanswered for the probe timeout.
     */
    private Duration leaveWithin() {
        final Duration detection = failure() == Failure.HOST_FAILURE ? PROBE_INTERVAL.plus(PROBE_TIMEOUT) : PROBE_TIMEOUT;
        return detection.plus(LINK_TIMEOUT).plus(MARGIN);
    }

    /**
     * Whether the server that goes down is the first (whose room, muc2, joins muc4), rather than the second.
     */
    protected abstract boolean restartsJoiningServer();

    /**
     * How the server goes down.
     */
    protected abstract Failure failure();

    // What the scenario showed, for the tests to report.
    private Occupant survivor;
    private String returningNickname;
    private String sentWhileDown;
    private Duration leaveSeenAfter;
    private String survivorFederationPageAfterLeave;
    private String survivorFederationStateAfterLeave;
    private boolean sawLeaveThenReturn;
    private Crossing crossing;
    private boolean missedMessageArrived;
    private long missedMessageWaitedSeconds;
    private boolean survivorSeesReturningUser;
    private int survivorServerEntries;

    // The administrator of the survivor's server, in the survivor's room from just after the federation is established
    // until the end of the class, who asks for the room's lists of occupants at the end of the scenario.
    private Occupant moderator;
    private String survivorOccupantsAfterReturn;
    private boolean relayHeld;

    @Override
    protected boolean keepUsersBetweenTests() {
        return true;
    }

    private String restartedDescription() {
        return restartsJoiningServer() ? "the first server" : "the second server";
    }

    private String restartedRoom() {
        return restartsJoiningServer() ? "muc2 on the first server" : "muc4 on the second server";
    }

    private String survivorRoom() {
        return restartsJoiningServer() ? "muc4 on the second server" : "muc2 on the first server";
    }

    private String context() {
        return "After " + restartedDescription() + " " + failure().restarted + " and " + returningNickname + " reconnected and rejoined "
                + restartedRoom() + ", ";
    }

    /**
     * Performs the scenario, recording what it shows. Only what a scenario needs in order to show anything is asserted
     * here (each sender sees their own message, the server comes back), so that every outcome is reported by its own test.
     */
    @BeforeAll
    void performScenario() throws Exception {
        Assumptions.assumeTrue(isFmuc(), "FMUC is not enabled for this run");
        prefix = newPrefix();
        final String restartedDomain = restartsJoiningServer() ? XMPP1_DOMAIN : XMPP2_DOMAIN;
        final String survivorDomain = restartsJoiningServer() ? XMPP2_DOMAIN : XMPP1_DOMAIN;
        final String survivorRoomAddress = restartsJoiningServer() ? FEDERATED_ROOM_2 : FEDERATED_ROOM_1;
        final AdminConsole survivorConsole = restartsJoiningServer() ? CONSOLE_2 : CONSOLE_1;

        final Federated federated = federate();
        survivor = restartsJoiningServer() ? federated.second() : federated.first();
        final Occupant leaving = restartsJoiningServer() ? federated.first() : federated.second();
        returningNickname = leaving.nickname;

        // The moderator who counts the survivor's occupants at the end joins now, once the test users' joins have
        // started the federation, and stays, silent, until the end of the class: a join later on would be a new local
        // join of the survivor's room, which on the joining side makes the room try to join the other again, and so
        // would change what the scenario measures.
        moderator = join(restartsJoiningServer() ? XMPP2_PORT : XMPP1_PORT, survivorDomain, ADMIN, ADMIN_PASSWORD, survivorRoomAddress,
                "fmuc-counting-moderator-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        survivor.awaitOccupant(moderator.nickname, true, DELIVERY_TIMEOUT);
        final int presencesBeforeDown = survivor.presences.size();
        beforeServerGoesDown();

        // The server goes down. Nobody speaks in the survivor's room: it must find out by itself.
        if (failure() == Failure.HOST_FAILURE) {
            relayHeld = true;
            holdRelayed();
        }
        final Instant down = Instant.now();
        if (failure() == Failure.STOP) {
            stopServer(restartedDomain);
        } else {
            killServer(restartedDomain);
        }
        // An orderly stop takes a few seconds, at the end of which its connections close; the time allowed counts from
        // then. The time of the leave counts from before the server was told to go down.
        final Instant gone = Instant.now();
        final boolean sawLeave = survivor.awaitOccupant(returningNickname, false, untilNonNegative(gone.plus(leaveWithin())));
        leaveSeenAfter = sawLeave ? Duration.between(down, Instant.now()) : null;
        logger.info("Observed: after {} {}, {} in {} {} {} leave{} (allowed {} seconds); occupants seen: {}.", restartedDescription(), failure().down,
                survivor.nickname, survivorRoom(), sawLeave ? "saw" : "did not see", returningNickname,
                sawLeave ? " after " + leaveSeenAfter.toMillis() + " ms" : "", leaveWithin().toSeconds(), survivor.describeOccupants());

        // What the Federation page of the survivor's room shows once its users saw the other side leave. A stopped server
        // may have announced the leave itself before the link timeout passed, so the page is given until the time that
        // the leave was allowed, and a little longer.
        final String peerAddress = restartsJoiningServer() ? FEDERATED_ROOM_1 : FEDERATED_ROOM_2;
        final Instant settled = Instant.now().plus(PAGE_SETTLE);
        final Instant allowed = gone.plus(leaveWithin()).plus(PAGE_SETTLE);
        final Instant pageDeadline = settled.isAfter(allowed) ? settled : allowed;
        do {
            survivorFederationPageAfterLeave = survivorConsole.roomFederationText(survivorRoomAddress);
            survivorFederationStateAfterLeave = federationState(survivorFederationPageAfterLeave, peerAddress);
            if (federationEndedAsExpected()) {
                break;
            }
            Thread.sleep(1_000);
        } while (Instant.now().isBefore(pageDeadline));
        sentWhileDown = prefix + "sent-while-" + restartedDomain + "-was-down";
        survivor.room.sendMessage(sentWhileDown);
        Assertions.assertTrue(survivor.awaitBody(sentWhileDown, DELIVERY_TIMEOUT).isPresent(), survivor.nickname + " sent a message in "
                + survivorRoom() + " while " + restartedDescription() + " was down, and did not see it, so the scenario could not show anything.");

        // The server comes back, and its user reconnects and rejoins, asking for history.
        startServer(restartedDomain);
        if (relayHeld) {
            releaseRelayed();
            relayHeld = false;
        }
        final Instant back = Instant.now();
        final Occupant rejoined = join(restartsJoiningServer() ? XMPP1_PORT : XMPP2_PORT, restartedDomain,
                restartsJoiningServer() ? USER_1 : USER_4, PASSWORD, restartsJoiningServer() ? FEDERATED_ROOM_1 : FEDERATED_ROOM_2,
                returningNickname, enter -> enter.requestMaxStanzasHistory(REJOIN_HISTORY_STANZAS));
        crossing = restartsJoiningServer() ? awaitCrossing(rejoined, survivor, RECOVERY_TIMEOUT) : awaitCrossing(survivor, rejoined, RECOVERY_TIMEOUT);
        missedMessageArrived = rejoined.awaitBody(sentWhileDown, ABSENCE_WINDOW).isPresent();
        missedMessageWaitedSeconds = Duration.between(back, Instant.now()).toSeconds();

        // Whether the survivor saw the user leave and then come back, and how many occupants with that nickname the
        // survivor's server holds.
        survivorSeesReturningUser = survivor.awaitOccupant(returningNickname, true, DELIVERY_TIMEOUT);
        // The survivor's server may hold the user's old session beside the new one until the restarted room's first
        // message or probe arrives, which the probing above provided; a moment is allowed for it to act on that.
        final Instant entriesDeadline = Instant.now().plus(DELIVERY_TIMEOUT);
        survivorServerEntries = occupantsWithNicknameAsAModeratorIsTold(returningNickname);
        while (survivorServerEntries != 1 && Instant.now().isBefore(entriesDeadline)) {
            Thread.sleep(1_000);
            survivorServerEntries = occupantsWithNicknameAsAModeratorIsTold(returningNickname);
        }
        sawLeaveThenReturn = leaveThenReturnSeen(presencesBeforeDown);
        logger.info("Observed: since the server went down, {} received from {} the presences {} ({}).", survivor.nickname, returningNickname,
                survivor.describePresencesOf(returningNickname), sawLeaveThenReturn ? "a leave, then a return" : "no leave followed by a return");
        survivorOccupantsAfterReturn = survivor.describeOccupants();
        logger.info("Observed: after {} {}, {} saw the occupants {}; {} saw {} and the presences of {}: {}; a moderator of {} on {} is told of {} occupant(s) named {}.",
                restartedDescription(), failure().restarted, rejoined.nickname, rejoined.describeOccupants(), survivor.nickname,
                survivorOccupantsAfterReturn, returningNickname, survivor.describePresencesOf(returningNickname), survivorRoomAddress,
                survivorDomain, survivorServerEntries, returningNickname);
        afterServerIsBack();
    }

    /**
     * Called once the federation of the scenario is established, just before the server goes down, so that a subclass
     * can prepare an observation of its own that needs the same restart. Does nothing by default. A subclass records
     * what goes wrong rather than throwing, so that the scenario's own outcomes are still reported.
     */
    protected void beforeServerGoesDown() {
    }

    /**
     * Called at the end of the scenario, once the server is back and its user rejoined, so that a subclass can complete
     * the observation it prepared in {@link #beforeServerGoesDown()}. Does nothing by default; a subclass records what
     * goes wrong rather than throwing.
     */
    protected void afterServerIsBack() {
    }

    private static Duration untilNonNegative(Instant end) {
        final Duration remaining = Duration.between(Instant.now(), end);
        return remaining.isNegative() ? Duration.ZERO : remaining;
    }

    /**
     * The state that a room's Federation page shows for its federation with a peer (each row of its table of
     * federations gives the peer's address, the direction, then the state), or null when the page lists no federation
     * with it.
     */
    private static String federationState(String pageText, String peer) {
        final Matcher row = Pattern.compile(Pattern.quote(peer) + " (?:This room joins it|It joins this room) (\\S+)").matcher(pageText);
        return row.find() ? row.group(1) : null;
    }

    /**
     * Whether the survivor's Federation page shows what the profile expects once the link timeout has passed: the
     * federation is no longer standing. A joining room goes on retrying (R14, R59), so it shows Waiting or Joining. A
     * joined room forgets the federation (R59), so it no longer lists it.
     */
    private boolean federationEndedAsExpected() {
        final String state = survivorFederationStateAfterLeave;
        if (!restartsJoiningServer()) {
            return "Waiting".equals(state) || "Joining".equals(state);
        }
        return state == null;
    }

    /**
     * How many occupants with a nickname the survivor's server holds in its room, as a moderator in the room is told
     * when they ask for the room's lists of moderators and of participants (XEP-0045 muc#admin queries). The asking
     * moderator is the server's administrator, who owns the room and has been in it, silent, since just after the
     * federation was established ({@link #moderator}), so that asking causes no join.
     *
     * Openfire answers each list with one item for each occupant that holds that role, with the occupant's nickname, so
     * an occupant held twice under one nickname is listed twice; Smack keeps one entry for each item. A client's own
     * view of the room keeps one entry per nickname, so it cannot show this. Visitors are not counted: neither list
     * includes them.
     */
    private int occupantsWithNicknameAsAModeratorIsTold(String nickname) throws Exception {
        final List<org.jivesoftware.smackx.muc.Occupant> listed = new ArrayList<>(moderator.room.getModerators());
        listed.addAll(moderator.room.getParticipants());
        return (int) listed.stream().filter(occupant -> nickname.equals(occupant.getNick().toString())).count();
    }

    /**
     * Whether the survivor received, after the server went down, an unavailable presence of the returning user followed
     * by an available one.
     */
    private boolean leaveThenReturnSeen(int presencesBeforeDown) {
        synchronized (survivor.presences) {
            final List<Presence> since = new ArrayList<>(survivor.presences.subList(presencesBeforeDown, survivor.presences.size()));
            boolean left = false;
            for (final Presence presence : since) {
                if (!returningNickname.equals(presence.getFrom().getResourceOrEmpty().toString())) {
                    continue;
                }
                if (presence.getType() == Presence.Type.unavailable) {
                    left = true;
                } else if (left && presence.isAvailable()) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * New messages that the returning user sends are seen by the survivor.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R48")
    @Tag("fmuc-R52")
    void newMessagesFromRestartedServerCrossAgain() {
        final boolean fromRestarted = restartsJoiningServer() ? crossing.firstToSecond() : crossing.secondToFirst();
        Assertions.assertTrue(fromRestarted, context() + "a user in " + survivorRoom() + " expected to see new messages that "
                + returningNickname + " sent, but saw none of those sent over " + crossing.waited().toSeconds() + " seconds.");
    }

    /**
     * New messages that the survivor sends are seen by the returning user.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R48")
    @Tag("fmuc-R52")
    void newMessagesToRestartedServerCrossAgain() {
        final boolean toRestarted = restartsJoiningServer() ? crossing.secondToFirst() : crossing.firstToSecond();
        Assertions.assertTrue(toRestarted, context() + returningNickname + " expected to see new messages that " + survivor.nickname
                + " sent in " + survivorRoom() + ", but saw none of those sent over " + crossing.waited().toSeconds() + " seconds.");
    }

    /**
     * The message that the survivor sent while the other server was down reaches the returning user (as history, or
     * otherwise).
     *
     * XEP-0289 leaves undefined whether nodes catch up on what they missed; that they do is a decision of this project;
     * the XEP does not require it. This outcome also depends on other defects being fixed. When the joining server
     * (the first) is restarted, the message is in muc4's history, and can reach the returning user only in the answer
     * to muc2's new request to join muc4: so muc4 must answer it at all (it treats it as an ordinary join, as it still
     * holds muc2's join from before the restart, OF-2908), muc2 must keep the history in that answer (it discards it),
     * and muc2 must pass it to the user whose join started federation (it sends that user its own history before the
     * answer arrives). When the joined server (the second) is restarted, the message was bounced while it was down, and
     * nothing sends it again; muc4 must also accept muc2 again (it ignores muc2 as an unknown room, OF-2908).
     */
    @Test
    @Tag("fmuc-R64")
    @Tag("fmuc-R63")
    @Tag("fmuc-R36")
    void messageSentWhileServerWasDownArrivesAfterwards() {
        Assertions.assertTrue(missedMessageArrived, context() + returningNickname + " expected to see the message that " + survivor.nickname
                + " sent in " + survivorRoom() + " while " + restartedDescription() + " was down (in the room's history or otherwise), "
                + "but had not seen it " + missedMessageWaitedSeconds + " seconds after the server was back. New messages: "
                + crossing.describe() + ".");
    }

    /**
     * The survivor, who was shown the returning user leave while the other server was down, is shown them return, and
     * the survivor's server holds that user once: it does not hold an entry for the user's old session as well as one
     * for the new.
     *
     * The server is down for longer than the link timeout (the survivor is shown the leave before it is started again),
     * so the profile has the survivor see the user leave and return (R61): the join that follows the restart cannot
     * hide an outage that the survivor has already been shown.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R52")
    @Tag("fmuc-R61")
    void survivorSeesReturningUserOnce() {
        Assertions.assertAll(
                () -> Assertions.assertTrue(survivorSeesReturningUser, context() + survivor.nickname + " in " + survivorRoom()
                        + " expected to see " + returningNickname + " among the occupants, but received the presences "
                        + survivor.describePresencesOf(returningNickname) + " from them since the server went down. The occupants they saw: "
                        + survivorOccupantsAfterReturn + "."),
                () -> Assertions.assertTrue(sawLeaveThenReturn, context() + survivor.nickname + " in " + survivorRoom() + " expected to be shown "
                        + returningNickname + " leaving while the server was down and returning afterwards, but received the presences "
                        + survivor.describePresencesOf(returningNickname) + " from them since the server went down."),
                () -> Assertions.assertEquals(1, survivorServerEntries, context() + "a moderator of " + survivorRoom()
                        + " who asked for the room's moderators and participants expected to be told of one occupant named "
                        + returningNickname + ", but was told of " + survivorServerEntries + "."));
    }

    /**
     * While the other server is down, in a room where nobody speaks, the survivor is shown the users of the other room
     * leaving, within the time that {@link #leaveWithin()} allows for the way the server went down (R58, R59, R61 of
     * the profile of the FMUC rework). When the server crashed or its host failed, nothing announces the leave, so it is
     * shown no sooner than the link timeout after the server went down (R57). A server that is stopped in an orderly way
     * may announce its users' leaves as their sessions end (R21), which the survivor is rightly shown at once.
     */
    @Test
    @Tag("fmuc-R57")
    @Tag("fmuc-R58")
    @Tag("fmuc-R59")
    @Tag("fmuc-R61")
    void survivorIsShownTheOtherServersUsersLeavingWhileItIsDown() {
        Assertions.assertNotNull(leaveSeenAfter, "After " + restartedDescription() + " " + failure().down + ", " + survivor.nickname
                + " in " + survivorRoom() + " expected to be shown " + returningNickname + ", who was in " + restartedRoom()
                + ", leaving within " + leaveWithin().toSeconds() + " seconds, but still saw them. The occupants they saw: " + survivor.describeOccupants() + ".");
        if (failure() != Failure.STOP) {
            Assertions.assertTrue(leaveSeenAfter.compareTo(LINK_TIMEOUT.minusSeconds(1)) >= 0, "After " + restartedDescription() + " " + failure().down + ", "
                    + survivor.nickname + " in " + survivorRoom() + " was shown " + returningNickname + " leaving after " + leaveSeenAfter.toMillis()
                    + " ms, before the link timeout of " + LINK_TIMEOUT.toSeconds() + " seconds had passed since the server went down.");
        }
    }

    /**
     * Once the survivor has been shown the other side leaving, the Federation page of the survivor's room shows that the
     * federation is no longer standing: when the survivor's room is the joining room, Waiting or Joining, as it goes on
     * trying to join again (R14, R59); when it is the joined room, it no longer lists the federation, which it forgot
     * when the link timeout passed (R59).
     */
    @Test
    @Tag("fmuc-R59")
    @Tag("fmuc-R71")
    void survivorsFederationPageShowsTheFederationEndedWhileOtherServerIsDown() {
        final String expected = restartsJoiningServer()
                ? "no longer to list its federation with the other room"
                : "its federation with the other room as Waiting or Joining";
        Assertions.assertTrue(federationEndedAsExpected(), "After " + restartedDescription() + " " + failure().down + " and " + survivor.nickname
                + " was shown its users leaving, the Federation page of " + survivorRoom() + " was expected to show " + expected
                + ", but showed " + (survivorFederationStateAfterLeave == null ? "no federation with it" : "it as " + survivorFederationStateAfterLeave)
                + ": " + survivorFederationPageAfterLeave);
    }

    /**
     * Restores the environment after the last test of the class, whether the scenario succeeded or not: the link is
     * released, both servers are running, the users leave, and federation of both rooms is switched off and on again; last,
     * the server-to-server sessions start again over a clean link, and both servers reach each other
     * ({@link #restoreServerToServer}).
     */
    @AfterAll
    void restoreAfterScenario() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, () -> {
            if (relayHeld) {
                releaseRelayed();
                relayHeld = false;
            }
        });
        for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            attempt(problems, () -> startServer(domain));
        }
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        restoreServerToServer(problems);
        throwIfAny(problems);
    }
}

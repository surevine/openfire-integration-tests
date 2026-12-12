package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.FmucMetrics.Metric;
import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * FMUC over a link that stays up but is poor: a steady high latency, a narrow link carrying a busy room, a narrower one
 * still on which a room joins, loss with jitter and reordering, and one direction degraded while the other is clean.
 * Each scenario is run with the far side played by the second Openfire server (muc2 on the first server joins muc4) and
 * by the reference node that follows only the published XEP ({@link PublishedXepNode}; muc1 on the first server joins a
 * room of the node), so that what goes wrong can be told apart as the XEP's or the implementation's. Stream Management
 * is that of the run (the profile fmuc-stream-management).
 *
 * A link that stays up must not look like a failure: no server logs an interruption of federation, no occupant is shown
 * leaving, and every message and status change arrives, once. A join completes: within the join timeout where the link
 * carries its answer in that time, and otherwise with one join request, its answer progressing (the join timeout bounds
 * the time without progress, not the length of a join). That is what
 * each scenario asserts; everything else (bytes per message, status change and join, the join requests that a join
 * took, delays, what the link dropped) is recorded in the results file ({@link FmucMetrics}), with the far side and the
 * direction in the configuration column. Everything is recorded before anything is asserted, so a failing scenario
 * still leaves its measurements.
 *
 * The servers run with Openfire's default FMUC timings for these tests (a join timeout of 30 seconds, a probe 5 seconds
 * after sending, a probe timeout of 30 seconds), not the shorter ones of the FMUC run, because the question is whether a
 * deployment's link looks failed. They are set back afterwards.
 *
 * The reference node is an external component of the second server. Its stanzas cross the impaired link between the
 * servers once, and its own connection to the second server is not impaired, which
 * {@link #referenceNodeTrafficCrossesTheImpairedLinkOnce} checks. The node never repairs a federation and sends
 * messages without identifiers, so losses and repeats with it are the XEP's.
 *
 * Message bodies are 80 characters, as in the cost floor of the XEP that these figures are compared with. The scenario
 * sizes (occupants, history, messages, rates) are the constants below; together the class takes about ten minutes.
 */
@Tag("fmuc-network")
public class FmucLinkQualityScenarioIT extends BaseFmucNetworkIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucLinkQualityScenarioIT.class);

    // Openfire's default FMUC timings (FMUCHandler), which these tests use, and those that fmuc.sql sets for the FMUC run,
    // to which they are set back.
    private static final Map<String, String> DEFAULT_TIMINGS = timings("30", "5", "60", "5", "300", "30");
    private static final Map<String, String> TIMINGS_OF_THE_RUN = timings("10", "2", "10", "1", "20", "10");

    // The default join timeout, within which a join must complete.
    private static final Duration JOIN_TIMEOUT = Duration.ofSeconds(30);

    // The characters of each message body.
    private static final int BODY_SIZE = 80;

    // Steady high latency: 2 seconds each way. The far room has a few occupants and some history; the join crosses the
    // latency, then messages cross both ways, one each way a second.
    private static final Duration HIGH_LATENCY = Duration.ofSeconds(2);
    private static final int HIGH_LATENCY_OCCUPANTS = 4;
    private static final int HIGH_LATENCY_HISTORY = 10;
    private static final int HIGH_LATENCY_MESSAGES = 10;
    private static final Duration HIGH_LATENCY_INTERVAL = Duration.ofSeconds(1);

    // A busy room on a 64 kbit/s link: 50 occupants (49 on the far side and the near side's user, as in the cost floor),
    // the far room's full history (25 messages, the room's default), a join, then a burst of messages both ways, four a
    // second in all, and ten status changes at once. A room admits 30 occupants unless its limit is raised.
    private static final int BUSY_OCCUPANTS = 49;
    private static final int BUSY_OCCUPANT_LIMIT = 100;
    private static final int BUSY_HISTORY = 25;
    private static final int BUSY_MESSAGES = 20;
    private static final Duration BUSY_INTERVAL = Duration.ofMillis(500);
    private static final int BUSY_STATUS_CHANGES = 10;

    // A join over a 2.4 kbit/s link: the small room of the cost floor (5 occupants, 4 on the far side, and 25 messages
    // of history), watched for long enough for its answer to cross at that rate, with a few messages said in the far
    // room while it crosses, one every interval, then a few messages each way.
    private static final int SLOW_LINK_OCCUPANTS = 4;
    private static final int SLOW_LINK_HISTORY = 25;
    private static final Duration SLOW_LINK_JOIN_OBSERVATION = Duration.ofSeconds(150);
    private static final int SLOW_LINK_MESSAGES_DURING_JOIN = 3;
    private static final int SLOW_LINK_MESSAGES = 2;
    private static final Duration SLOW_LINK_INTERVAL = Duration.ofSeconds(5);

    // The words with which the joining server logs that it gave up a join because nothing of the answer arrived for the
    // join timeout (FMUCCause.JOIN_TIMEOUT, in "The join request to '...' failed: ...").
    private static final String JOIN_GIVEN_UP = "no complete answer within the join timeout";

    // Loss with jitter and reordering: 300 ms each way, varying by up to 150 ms either side, 5% of packets lost and 10%
    // reordered. Messages both ways, two a second in all.
    private static final LinkConditions LOSSY = LinkConditions.NONE.withLatency(Duration.ofMillis(300)).withJitter(Duration.ofMillis(150))
            .withLoss(5).withReordering(10);
    private static final int LOSSY_MESSAGES = 20;
    private static final Duration LOSSY_INTERVAL = Duration.ofSeconds(1);

    // One direction degraded: what reaches the first server (the joining side) crosses a 9.6 kbit/s link with a second of
    // latency, jitter and 3% loss; the other direction is clean.
    private static final LinkConditions DEGRADED = LinkConditions.NONE.withLatency(Duration.ofSeconds(1)).withJitter(Duration.ofMillis(200))
            .withBandwidth(9_600).withLoss(3);
    private static final int DEGRADED_MESSAGES = 10;
    private static final Duration DEGRADED_INTERVAL = Duration.ofSeconds(1);

    // The status changes that each side makes, where a scenario does not say otherwise.
    private static final int STATUS_CHANGES = 2;

    // How long a scenario waits for everything that it sent to be seen.
    private static final Duration DELIVERY_WAIT = Duration.ofSeconds(90);

    // How long the reference node waits for the answer to a ping.
    private static final Duration PING_TIMEOUT = Duration.ofSeconds(20);

    // The state that a room's Federation page shows for a federation that has formed.
    private static final String FEDERATED = "Federated";

    // A join request: a presence that carries the MUC join element (http://jabber.org/protocol/muc, not muc#user).
    private static final Pattern JOIN_ELEMENT = Pattern.compile("xmlns=[\"']http://jabber\\.org/protocol/muc[\"']");

    /**
     * Who plays the far side, joined by a room of the first server.
     */
    enum Peer {
        /** The second Openfire server: muc2 joins muc4. */
        OPENFIRE("far side Openfire"),
        /** The reference node that follows only the published XEP: muc1 joins a room of the node. */
        PUBLISHED_XEP_NODE("far side published-XEP node");

        private final String label;

        Peer(final String label) {
            this.label = label;
        }
    }

    private final List<FarSide> farSides = new ArrayList<>();

    private static Map<String, String> timings(final String join, final String retryInitial, final String retryMax, final String confirmDelay,
                                               final String probeInterval, final String probeTimeout) {
        final Map<String, String> timings = new LinkedHashMap<>();
        timings.put("xmpp.muc.room.fmuc.join.timeout", join);
        timings.put("xmpp.muc.room.fmuc.retry.initial", retryInitial);
        timings.put("xmpp.muc.room.fmuc.retry.max", retryMax);
        timings.put("xmpp.muc.room.fmuc.link.confirm-delay", confirmDelay);
        timings.put("xmpp.muc.room.fmuc.link.probe-interval", probeInterval);
        timings.put("xmpp.muc.room.fmuc.link.probe-timeout", probeTimeout);
        return timings;
    }

    private static void setTimings(final Map<String, String> timings) throws Exception {
        for (final AdminConsole console : List.of(CONSOLE_1, CONSOLE_2)) {
            for (final Map.Entry<String, String> timing : timings.entrySet()) {
                console.setSystemProperty(timing.getKey(), timing.getValue());
            }
        }
    }

    @BeforeAll
    static void useTheDefaultTimings() throws Exception {
        if (isFmuc() && isRelay()) {
            setTimings(DEFAULT_TIMINGS);
        }
    }

    @AfterAll
    static void restoreTheTimingsOfTheRun() throws Exception {
        if (isFmuc() && isRelay()) {
            setTimings(TIMINGS_OF_THE_RUN);
        }
    }

    /**
     * Clears the link before anyone leaves, so that leaving does not wait for a poor link, then ends what the far
     * side set up and the federations, so that the next test starts from none. Last, it closes the server-to-server
     * sessions and breaks the connections through the relay, so that the next test starts on new ones: after a narrow,
     * lossy link, TCP on an old connection can still be backing off its retransmissions, and hold back what is sent on
     * it, for a minute or more after the link is healthy again.
     */
    @AfterEach
    void endTheFederations() throws Exception {
        final List<Exception> problems = new ArrayList<>();
        if (isRelay()) {
            attempt(problems, FederatedTestEnvironment::restoreRelay);
            attempt(problems, FederatedTestEnvironment::clearLinkConditions);
        }
        attempt(problems, this::leaveAll);
        for (final FarSide far : farSides) {
            attempt(problems, far::close);
        }
        farSides.clear();
        if (isFmuc()) {
            attempt(problems, BaseFmucIT::resetFederation);
        }
        // Each scenario starts on sessions of its own. Breaking the relayed connections alone is not enough with Stream
        // Management: a session whose connection breaks is detached and resumed on a new connection, and the resumption
        // of one with the reference node's domain, whose node has just closed, is refused and tried again until the
        // server stops keeping the session (two minutes). Those attempts crossed the next scenario's link: at 2.4 kbit/s
        // they took more than a quarter of it while a window of the join answer had to cross within the probe timeout.
        // The shared teardown closes the sessions in the console, which ends them without resumption.
        restoreServerToServer(problems);
        throwIfAny(problems);
    }

    // ---- The scenarios ----

    /**
     * Steady high latency: with 2 seconds each way, a join completes within the join timeout, and messages and status
     * changes cross both ways, once each, with no interruption of federation and no occupant shown leaving.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C2")
    @DisplayName("C1, C2: over a steady high latency a join completes and nothing looks failed")
    void steadyHighLatency(final Peer peer) throws Exception {
        final FarSide far = farSide(peer, HIGH_LATENCY_OCCUPANTS, HIGH_LATENCY_HISTORY, true);

        setConditions(LinkConditions.NONE.withLatency(HIGH_LATENCY));
        final int interruptionsBefore = federationInterruptions();
        final Join join = joinOverTheLink(far, JOIN_TIMEOUT.plusSeconds(10));
        final Traffic traffic = exchange(far, join.near(), HIGH_LATENCY_MESSAGES, HIGH_LATENCY_INTERVAL, STATUS_CHANGES, STATUS_CHANGES);

        recordAndAssert(peer, interruptionsBefore, join, traffic);
    }

    /**
     * A busy room on a 64 kbit/s link (150 ms each way, 20 ms of jitter, 0.5% loss): the join of a room of 50
     * completes within the join timeout, and a burst of messages and status changes is delivered while the link queues
     * it, with no interruption of federation and no occupant shown leaving.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-xep-C2")
    @Tag("fmuc-xep-C12")
    @DisplayName("C2, C12: a busy room on a 64 kbit/s link joins and keeps its traffic without looking failed")
    void busyRoomOnANarrowLink(final Peer peer) throws Exception {
        if (peer == Peer.OPENFIRE) {
            raiseOccupantLimit(XMPP1_PORT, XMPP1_DOMAIN, FEDERATED_ROOM_1, BUSY_OCCUPANT_LIMIT);
            raiseOccupantLimit(XMPP2_PORT, XMPP2_DOMAIN, FEDERATED_ROOM_2, BUSY_OCCUPANT_LIMIT);
        } else {
            raiseOccupantLimit(XMPP1_PORT, XMPP1_DOMAIN, UNFEDERATED_ROOM_1, BUSY_OCCUPANT_LIMIT);
        }
        final FarSide far = farSide(peer, BUSY_OCCUPANTS, BUSY_HISTORY, true);

        setConditions(LinkConditions.NARROWBAND_64K);
        final int interruptionsBefore = federationInterruptions();
        final Join join = joinOverTheLink(far, JOIN_TIMEOUT.plusSeconds(30));
        final Traffic traffic = exchange(far, join.near(), BUSY_MESSAGES, BUSY_INTERVAL, STATUS_CHANGES, BUSY_STATUS_CHANGES);

        recordAndAssert(peer, interruptionsBefore, join, traffic);
    }

    /**
     * A join over a very slow link, 2.4 kbit/s (500 ms each way, 100 ms of jitter, 1% loss), of the cost floor's small
     * room, while the far room's occupants speak. The answer is larger than the link carries in the join timeout, which
     * bounds the time without progress, not the length of the join: the join completes while its answer keeps arriving,
     * however long that takes. So one join request is sent (none is repeated while the answer progresses), nothing of
     * the answer goes without progress for the join timeout (the joining server gives up no join), every message said in
     * the far room before the join (its history) and during it reaches the near user once, and a few messages then
     * cross both ways, with no interruption of federation and no occupant shown leaving.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-R82")
    @Tag("fmuc-R83")
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C12")
    @DisplayName("C1, C12: over a 2.4 kbit/s link a room joins with one request, its answer progressing, and nothing is lost")
    void joinOverAVerySlowLink(final Peer peer) throws Exception {
        // Arrange
        final FarSide far = farSide(peer, SLOW_LINK_OCCUPANTS, SLOW_LINK_HISTORY, true);
        setConditions(LinkConditions.NARROWBAND_2_4K);
        final int interruptionsBefore = federationInterruptions();
        final List<String> joinsGivenUpBefore = serverLogLinesContaining(XMPP1_DOMAIN, JOIN_GIVEN_UP);

        // Act: the far room's occupants speak while the join is under way, watched by the near user from its start.
        final AtomicReference<Watch> nearWatch = new AtomicReference<>();
        final Sent saidDuringJoin = new Sent();
        final Join join = joinOverTheLink(far, SLOW_LINK_JOIN_OBSERVATION, near -> {
            nearWatch.set(watch(near));
            for (int i = 0; i < SLOW_LINK_MESSAGES_DURING_JOIN; i++) {
                Thread.sleep(SLOW_LINK_INTERVAL.toMillis());
                far.say(i, saidDuringJoin);
            }
        });
        final Traffic traffic = exchange(far, join.near(), nearWatch.get(), SLOW_LINK_MESSAGES, SLOW_LINK_INTERVAL, 0, 0);
        awaitSeen(nearWatch.get(), far.history, false, DELIVERY_WAIT);
        awaitSeen(nearWatch.get(), saidDuringJoin, false, DELIVERY_WAIT);
        final List<String> joinsGivenUp = newServerLogLines(XMPP1_DOMAIN, JOIN_GIVEN_UP, joinsGivenUpBefore).stream()
                .filter(line -> line.contains("(room: '" + far.nearRoom() + "')")).toList();

        // Record, then assert.
        recordDelivery(configuration(peer, "history to the near side"), far.history, nearWatch.get());
        recordDelivery(configuration(peer, "messages said during the join to the near side"), saidDuringJoin, nearWatch.get());
        final List<Executable> slowJoin = new ArrayList<>();
        slowJoin.add(() -> Assertions.assertTrue(join.time().isPresent(), "The join over " + conditionsLabel() + " must complete while its "
                + "answer keeps arriving; it did not complete within " + SLOW_LINK_JOIN_OBSERVATION.toSeconds() + " s, with " + join.requests()
                + " join request(s) on the link."));
        if (!isS2sTls()) {
            // The join requests are counted from the capture, which reads stanzas only with server-to-server TLS off.
            slowJoin.add(() -> Assertions.assertEquals(1, join.requests(), "One join request must be sent while its answer progresses: a "
                    + "request repeated over a slow link makes the far side start its answer again."));
        }
        slowJoin.add(() -> Assertions.assertEquals(List.of(), joinsGivenUp, "No gap without progress in the answer may reach the join "
                + "timeout of " + JOIN_TIMEOUT.toSeconds() + " s while the answer crosses " + conditionsLabel() + ": the joining server gave up "
                + "a join."));
        slowJoin.add(() -> assertDeliveredOnce("message of the far room's history", far.history, nearWatch.get().bodies));
        slowJoin.add(() -> assertDeliveredOnce("message said in the far room during the join", saidDuringJoin, nearWatch.get().bodies));
        slowJoin.add(() -> nearWatch.get().assertOrderPerSender("messages of the far room, from its history through those said during "
                + "the join to those said after it (" + conditionsLabel() + ")", far.history, saidDuringJoin, traffic.toNear()));
        recordAndAssert(peer, interruptionsBefore, join, false, traffic, slowJoin);
    }

    /**
     * Loss with jitter and reordering: 5% of packets lost and 10% reordered, on a link of 300 ms each way that varies by
     * up to 150 ms. TCP repairs the stream, so every message and status change arrives once, with no interruption of
     * federation and no occupant shown leaving.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C2")
    @DisplayName("C1, C2: over loss, jitter and reordering every message arrives once and nothing looks failed")
    void lossAndJitter(final Peer peer) throws Exception {
        final FarSide far = farSide(peer, 1, 0, false);
        final Join join = joinOverTheLink(far, JOIN_TIMEOUT);
        Assertions.assertTrue(join.time().isPresent(), "The rooms did not federate over a healthy link, so the scenario could not show anything.");

        setConditions(LOSSY);
        final int interruptionsBefore = federationInterruptions();
        final Traffic traffic = exchange(far, join.near(), LOSSY_MESSAGES, LOSSY_INTERVAL, STATUS_CHANGES, STATUS_CHANGES);

        recordAndAssert(peer, interruptionsBefore, null, traffic);
    }

    /**
     * One direction degraded: what reaches the joining side's server crosses a slow, lossy 9.6 kbit/s link, and the
     * other direction is clean. The link stays up both ways, so every message and status change arrives once, with no
     * interruption of federation and no occupant shown leaving.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C2")
    @DisplayName("C1, C2: with one direction degraded every message arrives once and nothing looks failed")
    void oneDirectionDegraded(final Peer peer) throws Exception {
        final FarSide far = farSide(peer, 1, 0, false);
        final Join join = joinOverTheLink(far, JOIN_TIMEOUT);
        Assertions.assertTrue(join.time().isPresent(), "The rooms did not federate over a healthy link, so the scenario could not show anything.");

        setConditions(DEGRADED, LinkConditions.NONE);
        final int interruptionsBefore = federationInterruptions();
        final Traffic traffic = exchange(far, join.near(), DEGRADED_MESSAGES, DEGRADED_INTERVAL, STATUS_CHANGES, STATUS_CHANGES);

        recordAndAssert(peer, interruptionsBefore, null, traffic);
    }

    /**
     * What the scenarios with the reference node rely on: its connection to the second server is not impaired (a ping
     * to that server is answered well within the link's latency), what it exchanges with the first server is (a ping
     * to the first server takes the latency both ways), and each message between its room and muc1 crosses the link
     * between the servers once.
     */
    @Test
    void referenceNodeTrafficCrossesTheImpairedLinkOnce() throws Exception {
        Assumptions.assumeFalse(isS2sTls(), "The count of what crosses the link is of stanzas, which a capture reads only with server-to-server TLS off");
        final NodeFarSide far = (NodeFarSide) farSide(Peer.PUBLISHED_XEP_NODE, 1, 0, false);
        final Join join = joinOverTheLink(far, JOIN_TIMEOUT);
        Assertions.assertTrue(join.time().isPresent(), "muc1 did not federate with the reference node over a healthy link, so the test could not show anything.");
        final Duration latency = Duration.ofSeconds(1);
        Assertions.assertTrue(far.ping(XMPP1_DOMAIN).isPresent(), "The node could not reach " + XMPP1_DOMAIN + " over a healthy link.");
        setConditions(LinkConditions.NONE.withLatency(latency));

        final Optional<Duration> componentLeg = far.ping(XMPP2_DOMAIN);
        final Optional<Duration> acrossTheLink = far.ping(XMPP1_DOMAIN);
        final Traffic traffic = exchange(far, join.near(), 3, Duration.ofMillis(500), 0, 0);
        final List<String> keys = new ArrayList<>(traffic.toFar().keys());
        keys.addAll(traffic.toNear().keys());
        final Map<String, Long> crossings = new LinkedHashMap<>();
        for (final String key : keys) {
            crossings.put(key, traffic.outcome().units().stream().filter(FmucMetrics.containing(key)).count());
        }
        logger.info("Observed with {} each way on the link: a ping from the reference node to {} answered in {}, to {} in {}; units of the "
                + "capture that carry each message: {}.", latency, XMPP2_DOMAIN, componentLeg, XMPP1_DOMAIN, acrossTheLink, crossings);

        Assertions.assertAll(
                () -> Assertions.assertTrue(componentLeg.isPresent() && componentLeg.get().compareTo(latency.dividedBy(2)) < 0,
                        "The node's own connection to " + XMPP2_DOMAIN + " must not be impaired: its ping took " + componentLeg),
                () -> Assertions.assertTrue(acrossTheLink.isPresent() && acrossTheLink.get().compareTo(latency.multipliedBy(2)) >= 0,
                        "The node's traffic with " + XMPP1_DOMAIN + " must cross the impaired link: its ping took " + acrossTheLink),
                () -> Assertions.assertTrue(crossings.values().stream().allMatch(count -> count == 1),
                        "Each message between the node's room and muc1 must cross the link once: " + crossings));
    }

    // ---- The two sides ----

    /**
     * Sets up the far side, and, for a scenario that measures a join over the poor link, the server-to-server sessions
     * that the rooms use ({@link #warmTheLink}); then its occupants, then its history, said by its first occupant before
     * the rooms federate.
     */
    private FarSide farSide(final Peer peer, final int occupants, final int history, final boolean warm) throws Exception {
        final FarSide far = peer == Peer.OPENFIRE ? new OpenfireFarSide() : new NodeFarSide();
        farSides.add(far);
        far.prepare();
        if (warm) {
            warmTheLink(far);
        }
        far.addOccupants(occupants);
        for (int i = 0; i < history; i++) {
            far.say(0, far.history);
        }
        return far;
    }

    /**
     * The room on the second server, or a room of the reference node, that a room of the first server joins.
     */
    private abstract class FarSide {
        final List<String> nicknames = new ArrayList<>();
        // The messages said before the rooms federate, which the far room's history holds.
        final Sent history = new Sent();

        abstract Peer peer();

        /** The room of the first server that joins this one. */
        abstract String nearRoom();

        /** This room's address, as the near room's Federation page names it. */
        abstract String address();

        abstract void addOccupants(int count) throws Exception;

        /** Lets the near room join this one. */
        abstract void prepare() throws Exception;

        abstract Watch watcher();

        /** Sends a marked message from one of the occupants (by number, wrapping round). */
        abstract void say(int occupant, Sent sent) throws Exception;

        /** Changes the status of one of the occupants (by number, wrapping round), with a marked status text. */
        abstract void changeStatus(int occupant, Sent sent) throws Exception;

        abstract void close() throws Exception;
    }

    private final class OpenfireFarSide extends FarSide {
        private final List<Occupant> occupants = new ArrayList<>();
        private Watch watch;

        @Override
        Peer peer() {
            return Peer.OPENFIRE;
        }

        @Override
        String nearRoom() {
            return FEDERATED_ROOM_1;
        }

        @Override
        String address() {
            return FEDERATED_ROOM_2;
        }

        @Override
        void addOccupants(final int count) throws Exception {
            final String id = shortId();
            for (int i = 0; i < count; i++) {
                final String nickname = "far-" + id + "-" + i;
                occupants.add(join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_2, nickname, MucEnterConfiguration.Builder::requestNoHistory));
                nicknames.add(nickname);
            }
        }

        @Override
        void prepare() {
        }

        @Override
        Watch watcher() {
            if (watch == null) {
                watch = watch(occupants.get(0));
            }
            return watch;
        }

        @Override
        void say(final int occupant, final Sent sent) throws Exception {
            sendMessage(occupants.get(occupant % occupants.size()), sent, BODY_SIZE);
        }

        @Override
        void changeStatus(final int occupant, final Sent sent) throws Exception {
            sendStatus(occupants.get(occupant % occupants.size()), sent);
        }

        @Override
        void close() {
            // Its occupants leave with the other users.
        }
    }

    private final class NodeFarSide extends FarSide {
        private final String name = "quality-" + shortId();
        private final FakeFmucNode wire;
        private final PublishedXepNode room;
        private boolean joinedByMuc1;
        private Watch watch;

        NodeFarSide() throws Exception {
            wire = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
            room = PublishedXepNode.joined(wire, name);
        }

        @Override
        Peer peer() {
            return Peer.PUBLISHED_XEP_NODE;
        }

        @Override
        String nearRoom() {
            return UNFEDERATED_ROOM_1;
        }

        @Override
        String address() {
            return room.address();
        }

        @Override
        void addOccupants(final int count) throws Exception {
            for (int i = 0; i < count; i++) {
                final String nickname = "far-" + i;
                room.join(nickname, nickname + "-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk", i == 0 ? "moderator" : "participant",
                        i == 0 ? "owner" : "none");
                nicknames.add(nickname);
            }
        }

        @Override
        void prepare() throws Exception {
            joinedByMuc1 = true;
            CONSOLE_1.setRoomFederation(UNFEDERATED_ROOM_1, true, room.address());
        }

        @Override
        Watch watcher() {
            if (watch == null) {
                watch = watch(room);
            }
            return watch;
        }

        @Override
        void say(final int occupant, final Sent sent) throws Exception {
            sendMessage(room, nicknames.get(occupant % nicknames.size()), sent, BODY_SIZE);
        }

        @Override
        void changeStatus(final int occupant, final Sent sent) throws Exception {
            sendStatus(room, nicknames.get(occupant % nicknames.size()), sent);
        }

        /**
         * Pings a server from the node's room, and returns how long the answer took, or empty if none came in time.
         */
        Optional<Duration> ping(final String domain) throws Exception {
            final Instant sent = Instant.now();
            final String id = wire.sendPing(name, domain);
            final Optional<Stanza> answer = wire.await(stanza -> stanza instanceof IQ && id.equals(stanza.getStanzaId()), PING_TIMEOUT);
            if (answer.isEmpty()) {
                return Optional.empty();
            }
            return wire.arrivals().stream().filter(arrival -> id.equals(arrival.stanza().getStanzaId())).findFirst()
                    .map(arrival -> Duration.between(sent, arrival.at()));
        }

        @Override
        void close() throws Exception {
            final List<Exception> problems = new ArrayList<>();
            for (final PublishedXepNode.Occupant occupant : room.localOccupants()) {
                attempt(problems, () -> room.leave(occupant.nickname()));
            }
            if (joinedByMuc1) {
                attempt(problems, () -> CONSOLE_1.setRoomFederation(UNFEDERATED_ROOM_1, false, null));
            }
            wire.close();
            throwIfAny(problems);
        }
    }

    /**
     * Sets up, over the healthy link, the server-to-server sessions that the rooms use, both ways, by federating the
     * rooms once while the far room is empty and ending the federation (a user joins the near room and leaves once the
     * federation has formed), so
     * that a scenario measures FMUC rather than the set-up of server-to-server sessions. Openfire gives up setting up an
     * outgoing session after 10 seconds by default (xmpp.server.session.initialise-timeout), which a dialback set-up does
     * not finish within over a latency of seconds; that is a matter for server-to-server connections, not for FMUC.
     */
    private void warmTheLink(final FarSide far) throws Exception {
        final Occupant visitor = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, far.nearRoom(), USER_1 + "-warm-" + shortId(),
                MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(awaitFederated(far, Instant.now(), JOIN_TIMEOUT).isPresent(), "The rooms did not federate over a healthy link, "
                + "so the scenario could not show anything.");
        visitor.room.leave();
        final Pattern row = Pattern.compile(Pattern.quote(far.address()) + "\\s+(?:This room joins it|It joins this room)");
        final boolean ended = await(() -> {
            try {
                return !row.matcher(CONSOLE_1.roomFederationText(far.nearRoom())).find();
            } catch (Exception e) {
                return false;
            }
        }, JOIN_TIMEOUT);
        Assertions.assertTrue(ended, "The federation did not end when the near room's only user left, so the scenario could not start from none.");
    }

    // ---- The join ----

    /**
     * A join over the link, as a window of its own.
     *
     * @param near     the user whose join in the near room started the federation
     * @param time     from that join to the near room's Federation page showing the federation as formed, or empty if it
     *                 did not within the observation
     * @param outcome  what the link carried meanwhile
     * @param requests the join requests that it carried (more than one where the join was tried again)
     */
    private record Join(Occupant near, Optional<Duration> time, Outcome outcome, int requests) {
    }

    /**
     * The first user joins the near room, which joins the far room; waits until the near room shows the federation as
     * formed (after the answer's last stanza, the subject), or the observation ends.
     */
    private Join joinOverTheLink(final FarSide far, final Duration observation) throws Exception {
        return joinOverTheLink(far, observation, near -> { });
    }

    /**
     * What a scenario does as soon as the near user has joined, while the join over the link is under way.
     */
    @FunctionalInterface
    private interface WhileJoining {
        void run(Occupant near) throws Exception;
    }

    /**
     * As {@link #joinOverTheLink(FarSide, Duration)}, doing something as soon as the near user has joined and before
     * waiting for the federation to form; the join is timed from before the near user joined.
     */
    private Join joinOverTheLink(final FarSide far, final Duration observation, final WhileJoining whileJoining) throws Exception {
        final String name = "join-" + far.peer().name().toLowerCase();
        final Window window = startWindow(name);
        final Instant start = Instant.now();
        final Occupant near = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, far.nearRoom(), USER_1 + "-" + shortId(),
                MucEnterConfiguration.Builder::requestNoHistory);
        whileJoining.run(near);
        final Optional<Duration> time = awaitFederated(far, start, observation);
        final Outcome outcome = window.end();
        final int requests = (int) outcome.units().stream()
                .filter(unit -> "presence".equals(unit.name()) && JOIN_ELEMENT.matcher(unit.text()).find()).count();
        logger.info("Join of {} by {} over {}: formed after {}, {} join request(s) on the link.", far.address(), far.nearRoom(), conditionsLabel(), time, requests);
        return new Join(near, time, outcome, requests);
    }

    private static Optional<Duration> awaitFederated(final FarSide far, final Instant start, final Duration observation) throws Exception {
        final Instant deadline = start.plus(observation);
        final Pattern state = Pattern.compile(Pattern.quote(far.address()) + "\\s+(?:This room joins it|It joins this room)\\s+(\\S+)");
        while (Instant.now().isBefore(deadline)) {
            final Matcher matcher = state.matcher(CONSOLE_1.roomFederationText(far.nearRoom()));
            if (matcher.find() && FEDERATED.equals(matcher.group(1))) {
                return Optional.of(Duration.between(start, Instant.now()));
            }
            Thread.sleep(250);
        }
        return Optional.empty();
    }

    // The bytes of the stanzas in a period: top-level elements other than dialback and stream elements, and fragments.
    private static long stanzaBytes(final Outcome outcome) {
        return FmucMetrics.bytesOf(outcome.units(), FmucMetrics.anyStanza().and(unit -> !unit.name().startsWith("db:") && !unit.name().startsWith("stream:")));
    }

    // ---- Traffic both ways ----

    /**
     * What a scenario sent each way, and what the link carried meanwhile.
     */
    private record Traffic(Watch nearWatch, Watch farWatch, Sent toFar, Sent toNear, Sent statusesToFar, Sent statusesToNear, Outcome outcome) {
    }

    /**
     * Sends marked messages both ways in turn (one from the near user, one from a far occupant, then the interval),
     * then status changes both ways at once, and waits until everything has been seen on the other side or
     * {@link #DELIVERY_WAIT} has passed, in a window of its own.
     */
    private Traffic exchange(final FarSide far, final Occupant near, final int messagesEachWay, final Duration interval,
                             final int nearStatusChanges, final int farStatusChanges) throws Exception {
        return exchange(far, near, watch(near), messagesEachWay, interval, nearStatusChanges, farStatusChanges);
    }

    /**
     * As {@link #exchange(FarSide, Occupant, int, Duration, int, int)}, with the near user already watched.
     */
    private Traffic exchange(final FarSide far, final Occupant near, final Watch nearWatch, final int messagesEachWay, final Duration interval,
                             final int nearStatusChanges, final int farStatusChanges) throws Exception {
        final Watch farWatch = far.watcher();
        final Window window = startWindow("traffic-" + far.peer().name().toLowerCase());
        final Sent toFar = new Sent();
        final Sent toNear = new Sent();
        for (int i = 0; i < messagesEachWay; i++) {
            sendMessage(near, toFar, BODY_SIZE);
            far.say(i, toNear);
            Thread.sleep(interval.toMillis());
        }
        final Sent statusesToFar = new Sent();
        for (int i = 0; i < nearStatusChanges; i++) {
            sendStatus(near, statusesToFar);
        }
        final Sent statusesToNear = new Sent();
        for (int i = 0; i < farStatusChanges; i++) {
            far.changeStatus(i, statusesToNear);
        }
        final Instant deadline = Instant.now().plus(DELIVERY_WAIT);
        awaitSeen(farWatch, toFar, false, remaining(deadline));
        awaitSeen(nearWatch, toNear, false, remaining(deadline));
        awaitSeen(farWatch, statusesToFar, true, remaining(deadline));
        awaitSeen(nearWatch, statusesToNear, true, remaining(deadline));
        return new Traffic(nearWatch, farWatch, toFar, toNear, statusesToFar, statusesToNear, window.end());
    }

    private static Duration remaining(final Instant deadline) {
        final Duration left = Duration.between(Instant.now(), deadline);
        return left.isNegative() ? Duration.ZERO : left;
    }

    // ---- Recording, then asserting ----

    private static String configuration(final Peer peer, final String what) {
        return what.isEmpty() ? peer.label : peer.label + "; " + what;
    }

    /**
     * Records every metric of a scenario, then asserts what a link that stays up must guarantee: the join (if the
     * scenario measured one) completed within the join timeout, every message and status change was seen once, no
     * server logged an interruption of federation, and no occupant was shown leaving.
     */
    private void recordAndAssert(final Peer peer, final int interruptionsBefore, final Join join, final Traffic traffic) throws Exception {
        recordAndAssert(peer, interruptionsBefore, join, true, traffic, List.of());
    }

    /**
     * As {@link #recordAndAssert(Peer, int, Join, Traffic)}, with what a scenario asserts of its own.
     *
     * @param withinJoinTimeout whether the join must complete within the join timeout, which holds where the link
     *                          carries the answer in that time; a scenario on a slower link asserts what holds there
     *                          among its own expectations
     * @param ownExpectations   asserted with the others, after everything is recorded
     */
    private void recordAndAssert(final Peer peer, final int interruptionsBefore, final Join join, final boolean withinJoinTimeout,
                                 final Traffic traffic, final List<Executable> ownExpectations) throws Exception {
        if (join != null) {
            final Map<Metric, Double> values = new LinkedHashMap<>();
            values.put(Metric.JOIN_TIME, join.time().map(time -> (double) time.toMillis()).orElse(Double.NaN));
            values.put(Metric.JOIN_REQUESTS, (double) join.requests());
            // With the join tried more than once, the bytes of each attempt.
            values.put(Metric.BYTES_PER_JOIN, (double) stanzaBytes(join.outcome()) / Math.max(1, join.requests()));
            record(configuration(peer, "join"), values);
            recordWindow(configuration(peer, "join"), join.outcome(), List.of(), List.of());
        }
        recordDelivery(configuration(peer, "messages to the far side"), traffic.toFar(), traffic.farWatch());
        recordDelivery(configuration(peer, "messages to the near side"), traffic.toNear(), traffic.nearWatch());
        if (!traffic.statusesToFar().keys().isEmpty()) {
            recordDelivery(configuration(peer, "status changes to the far side"), traffic.statusesToFar(), traffic.farWatch(), true);
        }
        if (!traffic.statusesToNear().keys().isEmpty()) {
            recordDelivery(configuration(peer, "status changes to the near side"), traffic.statusesToNear(), traffic.nearWatch(), true);
        }
        final List<String> messageKeys = new ArrayList<>(traffic.toFar().keys());
        messageKeys.addAll(traffic.toNear().keys());
        final List<String> statusKeys = new ArrayList<>(traffic.statusesToFar().keys());
        statusKeys.addAll(traffic.statusesToNear().keys());
        recordWindow(configuration(peer, "traffic"), traffic.outcome(), messageKeys, statusKeys);
        final int falseFailures = FmucMetrics.falseFailures(federationInterruptions() - interruptionsBefore, 0);
        record(configuration(peer, ""), Map.of(Metric.FALSE_FAILURES, (double) falseFailures));
        recordOccupantChanges(configuration(peer, ""));

        final List<Executable> expectations = new ArrayList<>(ownExpectations);
        if (join != null && withinJoinTimeout) {
            expectations.add(() -> Assertions.assertTrue(join.time().isPresent() && join.time().get().compareTo(JOIN_TIMEOUT) <= 0,
                    "The join over " + conditionsLabel() + " must complete within the join timeout of " + JOIN_TIMEOUT.toSeconds() + " s; it "
                            + join.time().map(time -> "took " + time.toMillis() + " ms").orElse("did not complete while it was watched")
                            + ", with " + join.requests() + " join request(s) on the link."));
        }
        expectations.add(() -> assertDeliveredOnce("message to the far side", traffic.toFar(), traffic.farWatch().bodies));
        expectations.add(() -> assertDeliveredOnce("message to the near side", traffic.toNear(), traffic.nearWatch().bodies));
        expectations.add(() -> assertDeliveredOnce("status change to the far side", traffic.statusesToFar(), traffic.farWatch().statuses));
        expectations.add(() -> assertDeliveredOnce("status change to the near side", traffic.statusesToNear(), traffic.nearWatch().statuses));
        expectations.add(() -> traffic.farWatch().assertOrderPerSender("messages to the far side (" + conditionsLabel() + ")", traffic.toFar()));
        expectations.add(() -> traffic.nearWatch().assertOrderPerSender("messages to the near side (" + conditionsLabel() + ")", traffic.toNear()));
        expectations.add(() -> Assertions.assertEquals(0, falseFailures,
                "No server may log an interruption of federation while the link stays up (" + conditionsLabel() + ")."));
        expectations.add(() -> {
            final FmucMetrics.OccupantChanges near = FmucMetrics.occupantChanges(List.copyOf(traffic.nearWatch().presences));
            final FmucMetrics.OccupantChanges farSeen = FmucMetrics.occupantChanges(List.copyOf(traffic.farWatch().presences));
            Assertions.assertEquals(0, near.leaves() + farSeen.leaves(),
                    "No occupant may be shown leaving while the link stays up: the near user saw " + near + ", the far side saw " + farSeen);
        });
        Assertions.assertAll(expectations);
    }

    private void assertDeliveredOnce(final String what, final Sent sent, final Map<String, List<Instant>> seen) {
        final FmucMetrics.Delivery delivery = FmucMetrics.delivery(sent.at, seen);
        Assertions.assertAll(
                () -> Assertions.assertEquals(0, delivery.lost(), "Every " + what + " must arrive over " + conditionsLabel() + "; "
                        + delivery.lost() + " of " + delivery.sent() + " did not within " + DELIVERY_WAIT.toSeconds() + " s."),
                () -> Assertions.assertEquals(0, delivery.shownTwice(), "Each " + what + " must be shown once; " + delivery.shownTwice() + " of "
                        + delivery.sent() + " were shown more than once."));
    }
}

package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.FmucMetrics.Metric;
import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.MultiUserChat;
import org.jivesoftware.smackx.muc.MultiUserChatManager;
import org.jivesoftware.smackx.xdata.form.FillableForm;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.jxmpp.jid.impl.JidCreate;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * FMUC through outages of the link between the servers: a link that goes down and up in turn, a node cut off for
 * minutes and for longer, a silent loss of the link set against a clean close of its connections, an outage over a
 * slow link (long delay, or 2.4 kbit/s), and several rooms federated over one link through an outage.
 *
 * As in {@link FmucLinkQualityScenarioIT}, the single-room scenarios are run with the far side played by the second
 * Openfire server (muc2 on the first server joins muc4) and by the reference node that follows only the published XEP
 * ({@link PublishedXepNode}; muc1 on the first server joins a room of the node). The reference node never repairs a
 * federation, because XEP-0289 defines no rejoin or resynchronisation: once Openfire has found the link failed, the
 * node takes Openfire's join request as one more occupant and does not answer it, and nothing said while the link was
 * down is sent later, so after an outage that Openfire noticed the federation does not recover. With that node as the
 * far side, the outage of minutes therefore asserts what Openfire still does (it finds out that the link went, asks the
 * node to join again once the link is back, and logs nothing false), records the loss of what was said during the
 * outage as the known limitation, and asserts that nothing that does arrive is shown twice. The scenarios that only make
 * that outage longer or slower (the long outage and the outage over a slow link), and the several rooms, are run with
 * the second Openfire server only. Stream Management is that of the run.
 *
 * Two kinds of outage. In a silent loss the relay holds everything that it relays, without closing any connection
 * ({@link FederatedTestEnvironment#holdRelayed}), as a network that stops carrying traffic does; when the outage ends
 * it passes on what it held. In a clean close the relay closes every connection between the servers and refuses new
 * ones ({@link FederatedTestEnvironment#cutRelay}); what was in flight is lost, and a new connection is set up
 * afterwards. An outage of hours is simulated by holding the relay; the longest that this class runs is
 * {@link #LONG_OUTAGE} (ten minutes unless {@value #LONG_OUTAGE_PROPERTY} names another, as an ISO-8601 duration of
 * less than an hour, the time for which the relay holds what it is given).
 *
 * Each outage scenario federates the rooms over a healthy link, checks that a message crosses, takes the link down,
 * has occupants on both sides speak during the outage, brings it back, and then watches for {@link #RECOVERY_WAIT}.
 * What it records: the time from the start of the outage to each Openfire server logging that the link failed
 * (detection), the time from the restoration to the first message sent after it being seen on the other side
 * (recovery; a status change that reaches the reference node only inside a join request that it does not answer is not
 * a recovery), and to the last message sent during the outage being seen (repair); what was lost or shown twice of the
 * messages sent during the outage; the bytes that the link carried from the restoration to the end of the observation,
 * the messages that measured the recovery left out (the catch-up); and what occupants were shown of the other side
 * leaving and returning. A server that logs an interruption of federation during the outage, or before the federation
 * has recovered, is right to; one that logs one after it (or, without recovery, during the settling time after the
 * observation) is counted as a false failure.
 *
 * What each asserts, from the requirements and claims review: the federation resumes without an administrator, every
 * message sent during the outage that the sending room's history still holds reaches the other side, and none is
 * shown twice (Q5, C2); the joining Openfire server finds out that the link was lost, silently or cleanly (Q4); and
 * nothing looks failed once the link is back. The flapping link, whose down periods are shorter than the probe
 * timeout, must not look failed at all and must not be shown to occupants as churn (Q7).
 *
 * The servers run with Openfire's default FMUC timings for these tests (a join timeout of 30 seconds, a retry after 5
 * doubling to 60, a probe 5 seconds after sending, a probe every 300 seconds on an idle link, a probe timeout of 30
 * seconds; the link timeout keeps its default of 10), not the shorter ones of the FMUC run, and set them back
 * afterwards. The rooms are federated over the healthy link, so that the server-to-server sessions exist before a link
 * is slowed. After each test the relayed connections are broken, so that the next test starts on new ones.
 *
 * Openfire gives up setting up an outgoing server-to-server session after xmpp.server.session.initialise-timeout (10
 * seconds by default). A clean close over a slow link needs a new session, so {@link #outageOverASlowLink} runs each
 * slow link once at the default and once with the timeout raised to 60 seconds on both servers, and sets it back to
 * the default afterwards. A dialback set-up over the 2.4 kbit/s link takes longer than the default, which is Openfire
 * issue OF-3515 (outside FMUC): where the federation does not recover and the servers' logs show that a direction
 * between them had its set-up attempts timed out and none completed, the case is aborted with a message naming
 * OF-3515 instead of failing; any other failure fails it.
 *
 * The run with the raised timeout also raises xmpp.server.session.stream-management-negotiation-timeout (5 seconds by
 * default) to 60 seconds, which applies with Stream Management. Over the 2.4 kbit/s link, while both servers set up
 * sessions in both directions at once, the answer to a request to resume a stream takes longer than 5 seconds to
 * arrive. At the default every attempt to resume is then given up, the detached sessions are kept until their detach
 * timeout ends them, and only then are new sessions set up, so that the rejoin and the repair it brings end after the
 * observation.
 *
 * The sizes (occupants, messages, durations) are the constants below. Message bodies are 80 characters, as in the cost
 * floor. With the default long outage the class takes about an hour.
 */
@Tag("fmuc-network")
public class FmucOutageScenarioIT extends BaseFmucNetworkIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucOutageScenarioIT.class);

    // Openfire's default FMUC timings (FMUCHandler), which these tests use, and those that fmuc.sql sets for the FMUC run,
    // to which they are set back.
    private static final Map<String, String> DEFAULT_TIMINGS = timings("30", "5", "60", "5", "300", "30");
    private static final Map<String, String> TIMINGS_OF_THE_RUN = timings("10", "2", "10", "1", "20", "10");

    // The time that Openfire allows for setting up an outgoing server-to-server session: its default, and the raised value
    // with which each slow-link outage is run a second time.
    private static final String INITIALISE_TIMEOUT_PROPERTY = "xmpp.server.session.initialise-timeout";
    private static final String DEFAULT_INITIALISE_TIMEOUT = "10";
    private static final String RAISED_INITIALISE_TIMEOUT = "60";
    // The time that Openfire allows the remote server to answer a request to resume the stream of a detached outgoing
    // server-to-server session (in milliseconds): its default, and the value to which it is raised with the set-up timeout.
    private static final String NEGOTIATION_TIMEOUT_PROPERTY = "xmpp.server.session.stream-management-negotiation-timeout";
    private static final String DEFAULT_NEGOTIATION_TIMEOUT = "5000";
    private static final String RAISED_NEGOTIATION_TIMEOUT = "60000";

    // The default join timeout, within which a join over a healthy link completes.
    private static final Duration JOIN_TIMEOUT = Duration.ofSeconds(30);

    // The characters of each message body.
    private static final int BODY_SIZE = 80;

    // The messages that a room's history keeps (Openfire's default), the most that a repair can bring across.
    private static final int ROOM_HISTORY = 25;

    // The far side's occupants in the single-room scenarios.
    private static final int FAR_OCCUPANTS = 3;

    // A flapping link: the 64 kbit/s link without random loss, up for 20 seconds and down for 10, in turn
    // (LinkConditions.FLAPPING), with a message each way every 3 seconds for 90 seconds (three cycles), then status
    // changes both ways.
    private static final int FLAPPING_MESSAGES = 30;
    private static final Duration FLAPPING_INTERVAL = Duration.ofSeconds(3);
    private static final int FLAPPING_STATUS_CHANGES = 2;

    // An outage of minutes, silent or clean, with a few messages on each side, spread over it.
    private static final Duration MINUTES_OUTAGE = Duration.ofMinutes(2);
    private static final int MINUTES_OUTAGE_MESSAGES = 5;

    // The long outage, standing in for hours: by default ten minutes, with more messages on each side than a room's
    // history keeps, so that what is lost beyond the history shows.
    static final String LONG_OUTAGE_PROPERTY = "openfire.it.fmuc.network.long-outage";
    private static final Duration LONG_OUTAGE = Duration.parse(System.getProperty(LONG_OUTAGE_PROPERTY, "PT10M"));
    private static final int LONG_OUTAGE_MESSAGES = 30;
    // The relay holds what it is given for an hour (FederatedTestEnvironment.HOLD_LATENCY); a silent outage must be shorter.
    private static final Duration LONGEST_HOLD = Duration.ofMinutes(55);

    // An outage over a slow link: a clean close of 30 seconds, with two messages on each side.
    private static final Duration SLOW_LINK_OUTAGE = Duration.ofSeconds(30);
    private static final int SLOW_LINK_OUTAGE_MESSAGES = 2;

    // Several rooms over one 64 kbit/s link: a clean close of 30 seconds, then live messages in every room during the
    // repair, one each way every 3 seconds, five times.
    private static final Duration ROOMS_OUTAGE = Duration.ofSeconds(30);
    private static final int LIVE_MESSAGES = 5;
    private static final Duration LIVE_INTERVAL = Duration.ofSeconds(3);

    // The order scenario: an outage longer than a room takes to find a silent loss (a probe 5 seconds after sending, a
    // probe timeout of 30 seconds), and, with Stream Management, a resumption hold that outlasts it by the margin.
    private static final Duration ORDER_OUTAGE = Duration.ofSeconds(45);
    private static final Duration ORDER_HOLD_MARGIN = Duration.ofSeconds(15);
    private static final String RESUMPTION_HOLD_PROPERTY = "xmpp.muc.room.fmuc.link.resumption-hold";
    private static final String NO_RESUMPTION_HOLD = "0";

    // How long a scenario watches, from the restoration, for the federation to recover and what was said to arrive.
    private static final Duration RECOVERY_WAIT = Duration.ofMinutes(3);

    // How often a scenario sends a message to find out whether the federation has recovered.
    private static final Duration RECOVERY_PROBE_INTERVAL = Duration.ofSeconds(5);

    // How long a scenario goes on watching the servers' logs after the federation recovered, for anything that still
    // looks failed.
    private static final Duration SETTLE = Duration.ofSeconds(15);

    // The limit of occupants of a room of the busy size (the default is 30).
    private static final int RAISED_OCCUPANT_LIMIT = 100;

    // The state that a room's Federation page shows for a federation that has formed.
    private static final String FEDERATED = "Federated";

    // The words with which a server logs that the link to another room failed (FMUCHandler), and the time at the start
    // of a line of its log, as the lines of FederatedTestEnvironment.serverLogLinesContaining give it (after the line
    // number). The servers' containers keep UTC.
    private static final String LINK_FAILED = "The link to '";
    // What a server logs when it gives up setting up an outgoing server-to-server session (LocalOutgoingServerSession,
    // at WARN, naming the remote domain): after the fixed session set-up timeout, or, with OF-3515, when the attempt
    // made no progress for the set-up timeout or did not complete within the longest set-up time. Then what it logs
    // when it starts an attempt and when an attempt produced a session (both at DEBUG, in the name of the logger, which
    // names the domains).
    static final List<String> SET_UP_GAVE_UP = List.of("The connection attempt timed out after",
            "The connection attempt made no progress for", "The connection attempt did not complete within");
    // The words that every one of those wordings starts with, by which the log is searched before the wordings are told apart.
    private static final String SET_UP_GAVE_UP_PREFIX = "The connection attempt ";
    private static final String SET_UP_STARTED = "Creating new session...";
    private static final String SET_UP_COMPLETED = "Created a new session.";
    // The domains (local, then remote) that each of those lines names. The rooms federate between the group chat
    // services, so the domains are subdomains of the servers' domains (conference.xmpp1..., for example).
    static final Pattern SET_UP_TIMED_OUT_DOMAINS = Pattern.compile("XMPP domain '([^']+)' \\(from '([^']+)'\\)");
    static final Pattern SET_UP_STARTED_DOMAINS = Pattern.compile("\\{(\\S+) -> (\\S+)}");
    static final Pattern SET_UP_COMPLETED_DOMAINS = Pattern.compile("Authenticate local domain: '([^']+)' to remote domain: '([^']+)'");

    // The Openfire issue that a set-up timing out over a very slow link is (outside FMUC).
    private static final String SET_UP_TIMEOUT_ISSUE = "OF-3515";

    // What the reference node as far side cannot do after an outage that Openfire noticed.
    private static final String NO_REJOIN_IN_THE_XEP = "known limitation: XEP-0289 defines no rejoin, so the published-XEP node does not "
            + "answer the join request after the outage and what was said during it is not caught up";

    private static final Pattern LOG_LINE_TIME =Pattern.compile("^\\d+:(\\d{4}\\.\\d{2}\\.\\d{2} \\d{2}:\\d{2}:\\d{2}\\.\\d{3})");
    private static final DateTimeFormatter LOG_TIME_FORMAT = DateTimeFormatter.ofPattern("yyyy.MM.dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);

    // The name of the rooms that the several-rooms scenario creates: this, the run's short id and a number.
    private static final String ROOM_NAME = "outage-";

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

    /**
     * How the link goes down.
     */
    enum Outage {
        /** The relay holds everything, and closes nothing; afterwards it passes on what it held. */
        SILENT("silent loss"),
        /** The relay closes every connection, and refuses new ones; what was in flight is lost. */
        CLEAN_CLOSE("clean close");

        private final String label;

        Outage(final String label) {
            this.label = label;
        }
    }

    /**
     * A slow link, over which an outage needs a new server-to-server session.
     */
    enum SlowLink {
        /** 300 ms each way at 1 Mbit/s. */
        HIGH_LATENCY(LinkConditions.HIGH_LATENCY_1M),
        /** 2.4 kbit/s, 500 ms each way. */
        NARROWBAND(LinkConditions.NARROWBAND_2_4K);

        private final LinkConditions conditions;

        SlowLink(final LinkConditions conditions) {
            this.conditions = conditions;
        }
    }

    /**
     * The size of each room pair in the several-rooms scenario: the far room's occupants (the near room has one), and
     * the messages said on each side of each pair during the outage.
     */
    enum RoomSize {
        SMALL(4, 2),
        BUSY(49, 10);

        private final int farOccupants;
        private final int outageMessages;

        RoomSize(final int farOccupants, final int outageMessages) {
            this.farOccupants = farOccupants;
            this.outageMessages = outageMessages;
        }
    }

    private final List<FarSide> farSides = new ArrayList<>();
    // The rooms that a test created, by server domain, for the clean-up to end their federation and destroy them.
    private final List<CreatedRoom> createdRooms = new ArrayList<>();
    private boolean held;
    private boolean initialiseTimeoutChanged;
    private boolean holdSet;

    private record CreatedRoom(String domain, String address, String owner) {
    }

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

    private static void setOnBothServers(final Map<String, String> properties) throws Exception {
        for (final AdminConsole console : List.of(CONSOLE_1, CONSOLE_2)) {
            for (final Map.Entry<String, String> property : properties.entrySet()) {
                console.setSystemProperty(property.getKey(), property.getValue());
            }
        }
    }

    @BeforeAll
    static void useTheDefaultTimings() throws Exception {
        if (isFmuc() && isRelay()) {
            setOnBothServers(DEFAULT_TIMINGS);
        }
    }

    @AfterAll
    static void restoreTheTimingsOfTheRun() throws Exception {
        if (isFmuc() && isRelay()) {
            setOnBothServers(TIMINGS_OF_THE_RUN);
        }
    }

    /**
     * Ends an outage that a test left running and clears the link before anyone leaves, so that leaving does not wait
     * for it; sets the session set-up timeout back; ends what the far side set up, the federations and the rooms that
     * the test created, so that the next test starts from none. Last, it closes the server-to-server sessions and
     * breaks the connections through the relay, so that the next test starts on new ones.
     */
    @AfterEach
    void endTheFederations() throws Exception {
        final List<Exception> problems = new ArrayList<>();
        if (isRelay()) {
            if (held) {
                attempt(problems, FederatedTestEnvironment::releaseRelayed);
                held = false;
            }
            attempt(problems, FederatedTestEnvironment::restoreRelay);
            attempt(problems, FederatedTestEnvironment::clearLinkConditions);
        }
        if (initialiseTimeoutChanged) {
            attempt(problems, () -> setOnBothServers(Map.of(INITIALISE_TIMEOUT_PROPERTY, DEFAULT_INITIALISE_TIMEOUT,
                    NEGOTIATION_TIMEOUT_PROPERTY, DEFAULT_NEGOTIATION_TIMEOUT)));
            initialiseTimeoutChanged = false;
        }
        if (holdSet) {
            attempt(problems, () -> setOnBothServers(Map.of(RESUMPTION_HOLD_PROPERTY, NO_RESUMPTION_HOLD)));
            holdSet = false;
        }
        attempt(problems, this::leaveAll);
        for (final FarSide far : farSides) {
            attempt(problems, far::close);
        }
        farSides.clear();
        attempt(problems, this::destroyCreatedRooms);
        if (isFmuc()) {
            attempt(problems, BaseFmucIT::resetFederation);
        }
        // Closed in the console, so that Stream Management does not try to resume them on the next test's link (as
        // FmucLinkQualityScenarioIT#endTheFederations describes).
        restoreServerToServer(problems);
        throwIfAny(problems);
    }

    // ---- The scenarios ----

    /**
     * A flapping link: the 64 kbit/s link goes down for 10 seconds every 30, dropping everything while it is down, and
     * messages and status changes cross both ways throughout. Each down period is shorter than the probe timeout, and
     * TCP carries what was sent once the link is up again, so every message and status change arrives once, no
     * server logs an interruption of federation, and no occupant is shown leaving and returning.
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Peer.class)
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C2")
    @DisplayName("C1, C2: over a flapping link every message arrives once and occupants see no churn")
    void flappingLink(final Peer peer) throws Exception {
        final FarSide far = farSide(peer);
        final Occupant near = federate(far);
        final Watch nearWatch = watch(near);
        final Watch farWatch = far.watcher();

        setConditions(LinkConditions.FLAPPING);
        final int interruptionsBefore = federationInterruptions();
        final Window window = startWindow("flapping-" + peer.name().toLowerCase());
        final Sent toFar = new Sent();
        final Sent toNear = new Sent();
        for (int i = 0; i < FLAPPING_MESSAGES; i++) {
            sendMessage(near, toFar, BODY_SIZE);
            far.say(i, toNear);
            Thread.sleep(FLAPPING_INTERVAL.toMillis());
        }
        final Sent statusesToFar = new Sent();
        final Sent statusesToNear = new Sent();
        for (int i = 0; i < FLAPPING_STATUS_CHANGES; i++) {
            sendStatus(near, statusesToFar);
            far.changeStatus(i, statusesToNear);
        }
        final Instant deadline = Instant.now().plus(RECOVERY_WAIT);
        awaitSeen(farWatch, toFar, false, remaining(deadline));
        awaitSeen(nearWatch, toNear, false, remaining(deadline));
        awaitSeen(farWatch, statusesToFar, true, remaining(deadline));
        awaitSeen(nearWatch, statusesToNear, true, remaining(deadline));
        final Outcome outcome = window.end();

        // Record, then assert.
        final String configuration = peer.label;
        recordDelivery(configuration + "; messages to the far side", toFar, farWatch);
        recordDelivery(configuration + "; messages to the near side", toNear, nearWatch);
        recordDelivery(configuration + "; status changes to the far side", statusesToFar, farWatch, true);
        recordDelivery(configuration + "; status changes to the near side", statusesToNear, nearWatch, true);
        final List<String> messageKeys = new ArrayList<>(toFar.keys());
        messageKeys.addAll(toNear.keys());
        final List<String> statusKeys = new ArrayList<>(statusesToFar.keys());
        statusKeys.addAll(statusesToNear.keys());
        recordWindow(configuration + "; traffic", outcome, messageKeys, statusKeys);
        // The down periods are deliberate, but shorter than the probe timeout: a link that TCP rides out must not look failed.
        final int falseFailures = FmucMetrics.falseFailures(federationInterruptions() - interruptionsBefore, 0);
        record(configuration, Map.of(Metric.FALSE_FAILURES, (double) falseFailures));
        recordOccupantChanges(configuration);

        Assertions.assertAll(
                () -> assertDelivered("message to the far side", toFar, farWatch.bodies, 0),
                () -> assertDelivered("message to the near side", toNear, nearWatch.bodies, 0),
                () -> assertDelivered("status change to the far side", statusesToFar, farWatch.statuses, 0),
                () -> assertDelivered("status change to the near side", statusesToNear, nearWatch.statuses, 0),
                () -> farWatch.assertOrderPerSender("messages to the far side over a flapping link", toFar),
                () -> nearWatch.assertOrderPerSender("messages to the near side over a flapping link", toNear),
                () -> Assertions.assertEquals(0, falseFailures, "No server may log an interruption of federation over a link whose "
                        + "down periods are shorter than the probe timeout (" + conditionsLabel() + ")."),
                () -> {
                    final FmucMetrics.OccupantChanges nearSeen = FmucMetrics.occupantChanges(List.copyOf(nearWatch.presences));
                    final FmucMetrics.OccupantChanges farSeen = FmucMetrics.occupantChanges(List.copyOf(farWatch.presences));
                    Assertions.assertEquals(0, nearSeen.leaves() + farSeen.leaves(), "Occupants may not be shown the other side leaving "
                            + "over a flapping link (Q7): the near user saw " + nearSeen + ", the far side saw " + farSeen);
                });
    }

    /**
     * An outage of minutes, silent or clean. With the second Openfire server as the far side: the federation resumes by
     * itself, the messages said during it reach the other side once each, and the joining Openfire server finds out
     * that the link went. With the reference node that follows only the published XEP, which has no rejoin: the joining
     * server finds out that the link went and asks the node to join again once the link is back, nothing is logged as
     * failed afterwards, and nothing that arrives is shown twice; the loss of what was said during the outage is
     * recorded as the known limitation.
     */
    @ParameterizedTest(name = "{0}, {1}")
    @MethodSource("peersAndOutages")
    @Tag("fmuc-xep-C2")
    @DisplayName("C2: after minutes offline the federation resumes and what was said arrives once (published-XEP node: no rejoin, a known limitation)")
    void outageOfMinutes(final Peer peer, final Outage outage) throws Exception {
        final FarSide far = farSide(peer);
        final Occupant near = federate(far);

        final OutageRun run = runOutage(far, near, outage, MINUTES_OUTAGE, MINUTES_OUTAGE_MESSAGES);

        recordAndAssert(peer, outage.label + ", " + describe(MINUTES_OUTAGE), run);
    }

    static Stream<Arguments> peersAndOutages() {
        final List<Arguments> arguments = new ArrayList<>();
        for (final Peer peer : Peer.values()) {
            final String name = peer == Peer.PUBLISHED_XEP_NODE ? peer.label + " (" + NO_REJOIN_IN_THE_XEP + ")" : peer.label;
            for (final Outage outage : Outage.values()) {
                arguments.add(Arguments.of(Named.of(name, peer), Named.of(outage.label, outage)));
            }
        }
        return arguments.stream();
    }

    /**
     * A long silent outage, standing in for hours offline, with more said on each side than a room's history keeps:
     * the federation resumes by itself, and what the history still holds reaches the other side once.
     */
    @Test
    @Tag("fmuc-xep-C2")
    @DisplayName("C2: after a long silent outage the federation resumes and what the history holds arrives once")
    void longSilentOutage() throws Exception {
        Assertions.assertTrue(LONG_OUTAGE.compareTo(LONGEST_HOLD) <= 0, "The relay holds what it is given for an hour, so a silent outage "
                + "of " + LONG_OUTAGE + " cannot be simulated; " + LONG_OUTAGE_PROPERTY + " must be at most " + LONGEST_HOLD + ".");
        final FarSide far = farSide(Peer.OPENFIRE);
        final Occupant near = federate(far);

        final OutageRun run = runOutage(far, near, Outage.SILENT, LONG_OUTAGE, LONG_OUTAGE_MESSAGES);

        recordAndAssert(Peer.OPENFIRE, Outage.SILENT.label + ", " + describe(LONG_OUTAGE), run);
    }

    /**
     * A clean close over a slow link (a long delay, or 2.4 kbit/s): the rooms federate over the healthy link, the link
     * is slowed and then closed for 30 seconds, and the federation must resume over the slow link, which needs a new
     * server-to-server session. Run with Openfire's default session set-up timeout and with it raised to 60 seconds.
     *
     * Where the federation does not resume because a direction between the servers could not set up a session within
     * the set-up timeout (every attempt in it was given up, none completed), the case is aborted as Openfire issue OF-3515
     * rather than failed: that is the server-to-server layer, not FMUC. Any other failure fails the case.
     */
    @ParameterizedTest(name = "{0}, session set-up timeout {1} s")
    @MethodSource("slowLinksAndTimeouts")
    @Tag("fmuc-xep-C1")
    @Tag("fmuc-xep-C2")
    @DisplayName("C1, C2: after an outage over a slow link the federation resumes (a set-up timeout is OF-3515)")
    void outageOverASlowLink(final SlowLink link, final String initialiseTimeout) throws Exception {
        initialiseTimeoutChanged = true;
        setOnBothServers(Map.of(INITIALISE_TIMEOUT_PROPERTY, initialiseTimeout, NEGOTIATION_TIMEOUT_PROPERTY,
                RAISED_INITIALISE_TIMEOUT.equals(initialiseTimeout) ? RAISED_NEGOTIATION_TIMEOUT : DEFAULT_NEGOTIATION_TIMEOUT));
        final FarSide far = farSide(Peer.OPENFIRE);
        final Occupant near = federate(far);
        setConditions(link.conditions);
        final Map<String, SetUpLines> setUpBefore = setUpLines();

        final OutageRun run = runOutage(far, near, Outage.CLEAN_CLOSE, SLOW_LINK_OUTAGE, SLOW_LINK_OUTAGE_MESSAGES);

        final String what = Outage.CLEAN_CLOSE.label + ", " + describe(SLOW_LINK_OUTAGE) + ", session set-up timeout " + initialiseTimeout + " s";
        final int falseFailures = recordOutage(Peer.OPENFIRE, what, run);
        if (run.recovery().isEmpty()) {
            final Optional<String> setUpTimedOut = setUpNeverCompleted(setUpBefore);
            logger.info("{} over {}: the federation did not recover; set-up attempts that timed out without one completing: {}.", what,
                    conditionsLabel(), setUpTimedOut.orElse("none"));
            Assumptions.assumeTrue(setUpTimedOut.isEmpty(), () -> SET_UP_TIMEOUT_ISSUE + ": the federation did not resume after " + what
                    + " because no server-to-server session could be set up within the set-up timeout (" + setUpTimedOut.orElse("") + "). "
                    + "Openfire allows a fixed time for the whole set-up, which a dialback set-up over " + conditionsLabel() + " exceeds; "
                    + "that is " + SET_UP_TIMEOUT_ISSUE + ", outside FMUC.");
        }
        assertOutage(Peer.OPENFIRE, what, run, falseFailures);
    }

    static Stream<Arguments> slowLinksAndTimeouts() {
        final List<Arguments> arguments = new ArrayList<>();
        for (final SlowLink link : SlowLink.values()) {
            for (final String timeout : List.of(DEFAULT_INITIALISE_TIMEOUT, RAISED_INITIALISE_TIMEOUT)) {
                arguments.add(Arguments.of(link, timeout));
            }
        }
        return arguments.stream();
    }

    /**
     * Several room pairs federated over one 64 kbit/s link between the same two servers, through a clean close of 30
     * seconds: occupants on both sides of every pair speak during the outage, and occupants speak live in every pair
     * while the federations are repaired. Every federation resumes, what was said during the outage reaches the other
     * side once, and nothing looks failed afterwards; the time and bytes of the whole repair, and the delay of the live
     * messages, are recorded. Each pair is a room of the first server that joins a room of the second, both created for
     * the test (made persistent by their creator, and configured on their Federation pages) and destroyed after it.
     */
    @ParameterizedTest(name = "{0} room pairs, {1}")
    @MethodSource("roomPairsAndSizes")
    @Tag("fmuc-R82")
    @Tag("fmuc-xep-C2")
    @Tag("fmuc-xep-C12")
    @DisplayName("C2, C12: several rooms federated over one link are all repaired after an outage")
    void severalRoomsThroughAnOutage(final int pairs, final RoomSize size) throws Exception {
        final List<RoomPair> roomPairs = federateRoomPairs(pairs, size);
        setConditions(LinkConditions.NARROWBAND_64K);
        final int interruptionsBefore = federationInterruptions();

        // The outage, with occupants of both sides of every pair speaking during it.
        cutRelay();
        final Instant start = Instant.now();
        final Duration interval = ROOMS_OUTAGE.dividedBy(size.outageMessages + 1);
        for (int i = 0; i < size.outageMessages; i++) {
            Thread.sleep(interval.toMillis());
            for (final RoomPair pair : roomPairs) {
                sendMessage(pair.near, pair.toFar, BODY_SIZE);
                sendMessage(pair.far.get(i % pair.far.size()), pair.toNear, BODY_SIZE);
            }
        }
        sleepUntil(start.plus(ROOMS_OUTAGE));
        // The capture starts before the restoration, as in runOutage.
        final Window window = startWindow("repair-" + pairs + "-" + size.name().toLowerCase());
        final Instant restoredAt = restoreLink();

        // The repair, with live messages both ways in every pair while it runs.
        for (int i = 0; i < LIVE_MESSAGES; i++) {
            for (final RoomPair pair : roomPairs) {
                sendMessage(pair.near, pair.liveToFar, BODY_SIZE);
                sendMessage(pair.far.get(0), pair.liveToNear, BODY_SIZE);
            }
            Thread.sleep(LIVE_INTERVAL.toMillis());
        }
        final Instant deadline = restoredAt.plus(RECOVERY_WAIT);
        for (final RoomPair pair : roomPairs) {
            awaitSeen(pair.farWatch, pair.toFar, false, remaining(deadline));
            awaitSeen(pair.nearWatch, pair.toNear, false, remaining(deadline));
            awaitSeen(pair.farWatch, pair.liveToFar, false, remaining(deadline));
            awaitSeen(pair.nearWatch, pair.liveToNear, false, remaining(deadline));
        }
        final int interruptionsByRepair = federationInterruptions();
        Thread.sleep(SETTLE.toMillis());
        final Outcome outcome = window.end();

        // Record, then assert.
        final Map<String, Instant> outageToFar = new LinkedHashMap<>();
        final Map<String, Instant> outageToNear = new LinkedHashMap<>();
        final Map<String, Instant> liveSent = new LinkedHashMap<>();
        final List<String> liveKeys = new ArrayList<>();
        // Each message as the other side of its pair saw it (a client also sees what its own room's occupants say).
        final Map<Sent, Watch> receivers = new HashMap<>();
        for (final RoomPair pair : roomPairs) {
            outageToFar.putAll(pair.toFar.at);
            outageToNear.putAll(pair.toNear.at);
            liveSent.putAll(pair.liveToFar.at);
            liveSent.putAll(pair.liveToNear.at);
            liveKeys.addAll(pair.liveToFar.keys());
            liveKeys.addAll(pair.liveToNear.keys());
            receivers.put(pair.toFar, pair.farWatch);
            receivers.put(pair.liveToFar, pair.farWatch);
            receivers.put(pair.toNear, pair.nearWatch);
            receivers.put(pair.liveToNear, pair.nearWatch);
        }
        final Map<String, List<Instant>> seen = seenOnTheOtherSide(receivers);
        final Map<String, Instant> outageSent = new LinkedHashMap<>(outageToFar);
        outageSent.putAll(outageToNear);
        final Optional<Duration> repair = repairTime(restoredAt, outageSent, seen);
        final long liveBytes = FmucMetrics.bytesOf(outcome.units(), unit -> liveKeys.stream().anyMatch(unit.text()::contains));
        final long repairBytes = stanzaBytes(outcome) - liveBytes;
        final String configuration = pairs + " room pairs, " + size.name().toLowerCase() + " (" + size.farOccupants
                + " far occupants and 1 near each, " + size.outageMessages + " messages each side during the outage)";
        final Map<Metric, Double> values = new LinkedHashMap<>();
        values.put(Metric.RECOVERY_TIME, millis(FmucMetrics.recoveryTime(restoredAt, liveSent, seen)));
        values.put(Metric.REPAIR_TIME, millis(repair));
        values.put(Metric.REPAIR_BYTES, (double) repairBytes);
        values.put(Metric.BYTES_PER_CATCH_UP, (double) repairBytes / pairs);
        record(configuration, values);
        final FmucMetrics.Delivery toFar = FmucMetrics.delivery(outageToFar, seen);
        final FmucMetrics.Delivery toNear = FmucMetrics.delivery(outageToNear, seen);
        recordDelivery(configuration + "; messages sent during the outage to the far side", toFar);
        recordDelivery(configuration + "; messages sent during the outage to the near side", toNear);
        final Map<String, Instant> liveToFar = new LinkedHashMap<>();
        final Map<String, Instant> liveToNear = new LinkedHashMap<>();
        for (final RoomPair pair : roomPairs) {
            liveToFar.putAll(pair.liveToFar.at);
            liveToNear.putAll(pair.liveToNear.at);
        }
        recordDelivery(configuration + "; live messages during the repair to the far side", FmucMetrics.delivery(liveToFar, seen));
        recordDelivery(configuration + "; live messages during the repair to the near side", FmucMetrics.delivery(liveToNear, seen));
        recordWindow(configuration + "; repair", outcome, List.of(), List.of());
        final int falseFailures = FmucMetrics.falseFailures(federationInterruptions() - interruptionsBefore, interruptionsByRepair - interruptionsBefore);
        record(configuration, Map.of(Metric.FALSE_FAILURES, (double) falseFailures));
        recordOccupantChanges(configuration);
        logger.info("{} room pairs ({}) through a clean close of {} over {}: repaired after {}, {} bytes of repair.", pairs, size, ROOMS_OUTAGE,
                conditionsLabel(), repair, repairBytes);

        final List<Executable> expectations = new ArrayList<>();
        expectations.add(() -> Assertions.assertTrue(repair.isPresent(), "Every federation over the link must be repaired, and every message said "
                + "during the outage reach the other side, within " + RECOVERY_WAIT.toSeconds() + " s of the link's restoration (Q5)."));
        expectations.add(() -> assertDelivery("message sent during the outage to the far side", toFar, 0));
        expectations.add(() -> assertDelivery("message sent during the outage to the near side", toNear, 0));
        for (int i = 0; i < roomPairs.size(); i++) {
            final RoomPair pair = roomPairs.get(i);
            final String which = " of room pair " + i + ", said during the outage and then live during the repair";
            expectations.add(() -> pair.farWatch.assertOrderPerSender("messages to the far side" + which, pair.toFar, pair.liveToFar));
            expectations.add(() -> pair.nearWatch.assertOrderPerSender("messages to the near side" + which, pair.toNear, pair.liveToNear));
        }
        expectations.add(() -> Assertions.assertEquals(0, falseFailures, "No server may log an interruption of federation once the federations "
                + "have been repaired."));
        Assertions.assertAll(expectations);
    }

    static Stream<Arguments> roomPairsAndSizes() {
        final List<Arguments> arguments = new ArrayList<>();
        for (final int pairs : List.of(1, 5, 10)) {
            for (final RoomSize size : RoomSize.values()) {
                arguments.add(Arguments.of(pairs, size));
            }
        }
        return arguments.stream();
    }

    /**
     * One sender on each side, across an outage over the 64 kbit/s link and the repair that follows it: each says a
     * message before the outage, one during it, one straight after the link returns (before the federation has been
     * re-established), and one once the near room's Federation page shows the federation as Federated again. The other
     * side's client must be shown each of them once, in the order in which they were said.
     *
     * Without Stream Management the outage interrupts the federation, so the near room joins again: what was said
     * during the outage and straight after it crosses as the repair (the joined room's answer, and what the joining
     * room sends back after it), and the last message crosses live. With Stream Management, the servers are given a
     * resumption hold longer than the outage, so that the session that waits for resumption keeps the federation
     * standing and delivers what it held in order. Run with a clean close and with a silent loss; the outage is longer
     * than it takes the rooms to find a silent loss (a probe 5 seconds after sending, and a probe timeout of 30).
     */
    @ParameterizedTest(name = "{0}")
    @EnumSource(Outage.class)
    @Tag("fmuc-R63")
    @Tag("fmuc-R76")
    @Tag("fmuc-R82")
    @DisplayName("One sender's messages are shown in the order sent across an outage and its repair")
    void oneSendersMessagesKeepTheirOrderAcrossAnOutage(final Outage outage) throws Exception {
        // Arrange: the rooms federate over the healthy link; with Stream Management the hold outlasts the outage.
        if (isStreamManagement()) {
            holdSet = true;
            setOnBothServers(Map.of(RESUMPTION_HOLD_PROPERTY, Long.toString(ORDER_OUTAGE.plus(ORDER_HOLD_MARGIN).toSeconds())));
        }
        final FarSide far = farSide(Peer.OPENFIRE);
        final Occupant near = federate(far);
        final Watch nearWatch = watch(near);
        final Watch farWatch = far.watcher();
        setConditions(LinkConditions.NARROWBAND_64K);
        final Sent toFar = new Sent();
        final Sent toNear = new Sent();
        final Map<String, String> caseOf = new LinkedHashMap<>();

        // Act: a message each way before the outage, seen on the other side before the link goes.
        caseOf.put(sendMessage(near, toFar, BODY_SIZE), "before the outage");
        far.say(0, toNear);
        caseOf.put(toNear.keys().get(toNear.keys().size() - 1), "before the outage");
        Assertions.assertTrue(awaitSeen(farWatch, toFar, false, JOIN_TIMEOUT) && awaitSeen(nearWatch, toNear, false, JOIN_TIMEOUT),
                "A message did not cross each way before the outage, so the scenario could not show anything.");

        // During the outage.
        final Instant start = Instant.now();
        if (outage == Outage.SILENT) {
            held = true;
            holdRelayed();
        } else {
            cutRelay();
        }
        Thread.sleep(ORDER_OUTAGE.dividedBy(3).toMillis());
        sayEachWay(near, far, toFar, toNear, caseOf, "during the outage");
        sleepUntil(start.plus(ORDER_OUTAGE));

        // Straight after the link returns, before the federation has been re-established.
        if (outage == Outage.SILENT) {
            releaseRelayed();
            held = false;
        } else {
            restoreLink();
        }
        sayEachWay(near, far, toFar, toNear, caseOf, "after the link returned");
        final String stateAfterTheLinkReturned = federationState(far.nearRoom(), far.address());

        // Once the near room shows the federation as Federated again.
        final Optional<Duration> federatedAgain = awaitFederated(far.nearRoom(), far.address(), Instant.now(), RECOVERY_WAIT);
        sayEachWay(near, far, toFar, toNear, caseOf, "after the federation was re-established");
        final Instant deadline = Instant.now().plus(RECOVERY_WAIT);
        awaitSeen(farWatch, toFar, false, remaining(deadline));
        awaitSeen(nearWatch, toNear, false, remaining(deadline));
        // Long enough for a message shown twice to be seen a second time.
        Thread.sleep(ABSENCE_WINDOW.toMillis());
        logger.info("{} of {} over {}, Stream Management {}: the near room's federation was '{}' straight after the link returned, and showed "
                        + "Federated again {} later; what each side was shown, in the order said: to the far side {}, to the near side {}.",
                outage.label, describe(ORDER_OUTAGE), conditionsLabel(), isStreamManagement() ? "on" : "off", stateAfterTheLinkReturned,
                federatedAgain.map(Duration::toString).orElse("never"), shown(toFar, farWatch, caseOf), shown(toNear, nearWatch, caseOf));

        // Assert
        final String what = outage.label + " of " + describe(ORDER_OUTAGE) + ", Stream Management " + (isStreamManagement() ? "on" : "off");
        Assertions.assertAll(
                () -> Assertions.assertTrue(federatedAgain.isPresent(), "The near room must show the federation as Federated again within "
                        + RECOVERY_WAIT.toSeconds() + " s of the link's restoration after " + what + "."),
                () -> assertDelivered("message to the far side, " + what, toFar, farWatch.bodies, 0),
                () -> assertDelivered("message to the near side, " + what, toNear, nearWatch.bodies, 0),
                () -> farWatch.assertOrderPerSender("messages to the far side, said before, during and after " + what + " (" + caseOf.values() + ")", toFar),
                () -> nearWatch.assertOrderPerSender("messages to the near side, said before, during and after " + what + " (" + caseOf.values() + ")", toNear));
    }

    /**
     * The near user and the far side's first occupant each say a message, noted with the case it belongs to.
     */
    private void sayEachWay(final Occupant near, final FarSide far, final Sent toFar, final Sent toNear, final Map<String, String> caseOf,
                            final String when) throws Exception {
        caseOf.put(sendMessage(near, toFar, BODY_SIZE), when);
        far.say(0, toNear);
        caseOf.put(toNear.keys().get(toNear.keys().size() - 1), when);
    }

    /**
     * Each message of a sender, in the order said, with its case and the time it was first seen (or "not seen") and how
     * often, for the log.
     */
    private static String shown(final Sent sent, final Watch watch, final Map<String, String> caseOf) {
        final List<String> lines = new ArrayList<>();
        final Map<String, List<Instant>> seen = copy(watch.bodies);
        for (final String key : sent.keys()) {
            final List<Instant> times = seen.getOrDefault(key, List.of());
            lines.add(key + " (" + caseOf.get(key) + ", sent " + sent.at.get(key) + "): "
                    + (times.isEmpty() ? "not seen" : "first seen " + times.stream().min(Instant::compareTo).orElseThrow() + ", " + times.size() + " time(s)"));
        }
        return lines.toString();
    }

    // ---- One outage of one federation ----

    /**
     * What an outage of one federation showed.
     *
     * @param restoredAt             when the link was restored
     * @param check                  the message from the near side that crossed before the outage
     * @param toFar                  the messages said on the near side during the outage
     * @param toNear                 the messages said on the far side during the outage
     * @param probes                 the status changes that the near side made after the restoration to find out whether
     *                               the federation had recovered (a room keeps no history of them)
     * @param recovery               from the restoration to the first probe being seen on the far side, other than inside
     *                               a join request that the far side did not answer
     * @param repair                 from the restoration to the last message said during the outage being seen on the
     *                               other side, if all were
     * @param detection              for each Openfire server, from the start of the outage to its log saying that the link
     *                               to the other room failed
     * @param outcome                what the link carried from the restoration to the end of the observation
     * @param interruptionsBefore    {@link #federationInterruptions()} before the outage
     * @param interruptionsJustified the interruptions logged from the start of the outage until the federation recovered
     *                               (or the observation ended)
     * @param joinRequestsAfter      with the reference node as the far side, the join requests that it received after the
     *                               restoration; otherwise empty
     */
    private record OutageRun(Instant restoredAt, Sent check, Sent toFar, Sent toNear, Sent probes, Optional<Duration> recovery, Optional<Duration> repair,
                             Map<String, Optional<Duration>> detection, Outcome outcome, int interruptionsBefore, int interruptionsJustified,
                             Watch nearWatch, Watch farWatch, Optional<Integer> joinRequestsAfter) {
    }

    /**
     * Checks that a message crosses, takes the link down for a time while both sides speak (the messages spread over
     * it), brings it back, and watches the federation recover and the messages arrive, for up to {@link #RECOVERY_WAIT}
     * and then {@link #SETTLE} more.
     */
    private OutageRun runOutage(final FarSide far, final Occupant near, final Outage outage, final Duration length,
                                final int messagesEachSide) throws Exception {
        final Watch nearWatch = watch(near);
        final Watch farWatch = far.watcher();
        final Sent check = new Sent();
        sendMessage(near, check, BODY_SIZE);
        Assertions.assertTrue(awaitSeen(farWatch, check, false, JOIN_TIMEOUT), "A message did not cross the federation before the outage, "
                + "so the scenario could not show anything.");

        final Map<String, List<String>> failuresBefore = new LinkedHashMap<>();
        for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            failuresBefore.put(domain, serverLogLinesContaining(domain, LINK_FAILED));
        }
        final int interruptionsBefore = federationInterruptions();
        final Instant start = Instant.now();
        if (outage == Outage.SILENT) {
            held = true;
            holdRelayed();
        } else {
            cutRelay();
        }
        final Sent toFar = new Sent();
        final Sent toNear = new Sent();
        final Duration interval = length.dividedBy(messagesEachSide + 1);
        for (int i = 0; i < messagesEachSide; i++) {
            Thread.sleep(interval.toMillis());
            sendMessage(near, toFar, BODY_SIZE);
            far.say(i, toNear);
        }
        sleepUntil(start.plus(length));
        // The capture starts before the restoration, since the repair can begin within a second of it and a capture
        // takes about that to start; nothing crosses the link before the restoration.
        final Window window = startWindow("repair-" + far.peer().name().toLowerCase());
        final Instant restoredAt;
        if (outage == Outage.SILENT) {
            releaseRelayed();
            held = false;
            restoredAt = Instant.now();
        } else {
            restoredAt = restoreLink();
        }

        final Sent probes = new Sent();
        final Instant deadline = restoredAt.plus(RECOVERY_WAIT);
        Optional<Duration> recovery = Optional.empty();
        while (recovery.isEmpty() && Instant.now().isBefore(deadline)) {
            // A status change, which a room keeps no history of, so that the probes do not take the places of the messages
            // said during the outage that the repair brings across.
            sendStatus(near, probes);
            Thread.sleep(RECOVERY_PROBE_INTERVAL.toMillis());
            recovery = recoveryTime(far, restoredAt, probes, farWatch);
        }
        awaitSeen(farWatch, toFar, false, remaining(deadline));
        awaitSeen(nearWatch, toNear, false, remaining(deadline));
        final int interruptionsJustified = federationInterruptions() - interruptionsBefore;
        Thread.sleep(SETTLE.toMillis());
        final Outcome outcome = window.end();

        final Map<String, Instant> said = new LinkedHashMap<>(toFar.at);
        said.putAll(toNear.at);
        final Map<String, List<Instant>> seen = seenOnTheOtherSide(Map.of(toFar, farWatch, toNear, nearWatch));
        final Map<String, Optional<Duration>> detection = new LinkedHashMap<>();
        detection.put(XMPP1_DOMAIN, detection(XMPP1_DOMAIN, failuresBefore.get(XMPP1_DOMAIN), far.nearRoom(), start));
        if (far.peer() == Peer.OPENFIRE) {
            detection.put(XMPP2_DOMAIN, detection(XMPP2_DOMAIN, failuresBefore.get(XMPP2_DOMAIN), far.address(), start));
        }
        final Optional<Integer> joinRequestsAfter = far instanceof NodeFarSide node
                ? Optional.of(node.joinRequestsSince(restoredAt).size()) : Optional.empty();
        logger.info("{} of {} between {} and {}: detected after {}, recovered {} after the restoration, repaired after {}; join requests "
                + "received by the reference node after the restoration: {}.", outage.label, describe(length), far.nearRoom(), far.address(),
                detection, recovery, repairTime(restoredAt, said, seen), joinRequestsAfter.map(String::valueOf).orElse("not applicable"));
        return new OutageRun(restoredAt, check, toFar, toNear, probes, recovery, repairTime(restoredAt, said, seen), detection, outcome,
                interruptionsBefore, interruptionsJustified, nearWatch, farWatch, joinRequestsAfter);
    }

    /**
     * From the restoration to the first probe sent after it being seen on the far side. A probe that reaches the
     * reference node only as the status of a join request does not count: the node takes a join request after a break
     * as one more occupant joining and does not answer it (the XEP has no rejoin), so seeing it there shows only that
     * Openfire asked to join again, not that the federation recovered.
     */
    private static Optional<Duration> recoveryTime(final FarSide far, final Instant restoredAt, final Sent probes, final Watch farWatch) {
        final Set<String> inJoinRequests = far instanceof NodeFarSide node ? node.statusesInJoinRequestsSince(restoredAt) : Set.of();
        final Map<String, Instant> counted = new LinkedHashMap<>();
        synchronized (probes.at) {
            probes.at.forEach((key, at) -> {
                if (!inJoinRequests.contains(key)) {
                    counted.put(key, at);
                }
            });
        }
        return FmucMetrics.recoveryTime(restoredAt, counted, farWatch.statuses);
    }

    /**
     * Records every metric of an outage, and returns the number of false failures (interruptions of federation logged
     * after the federation recovered, or, without recovery, during the settling time).
     */
    private int recordOutage(final Peer peer, final String what, final OutageRun run) throws Exception {
        final String configuration = peer.label + "; " + what;
        final long probeBytes = FmucMetrics.bytesOf(run.outcome().units(),
                unit -> run.probes().keys().stream().anyMatch(unit.text()::contains));
        final Map<Metric, Double> values = new LinkedHashMap<>();
        values.put(Metric.RECOVERY_TIME, millis(run.recovery()));
        values.put(Metric.REPAIR_TIME, millis(run.repair()));
        values.put(Metric.BYTES_PER_CATCH_UP, (double) (stanzaBytes(run.outcome()) - probeBytes));
        run.joinRequestsAfter().ifPresent(count -> values.put(Metric.JOIN_REQUESTS, (double) count));
        record(configuration, values);
        for (final Map.Entry<String, Optional<Duration>> detected : run.detection().entrySet()) {
            final String side = XMPP1_DOMAIN.equals(detected.getKey()) ? "the joining server" : "the joined server";
            record(configuration + "; detected by " + side, Map.of(Metric.DETECTION_TIME, millis(detected.getValue())));
        }
        recordDelivery(configuration + "; messages sent during the outage to the far side", run.toFar(), run.farWatch());
        recordDelivery(configuration + "; messages sent during the outage to the near side", run.toNear(), run.nearWatch());
        recordWindow(configuration + "; repair", run.outcome(), List.of(), List.of());
        final int falseFailures = FmucMetrics.falseFailures(federationInterruptions() - run.interruptionsBefore(), run.interruptionsJustified());
        record(configuration, Map.of(Metric.FALSE_FAILURES, (double) falseFailures));
        recordOccupantChanges(configuration);
        return falseFailures;
    }

    /**
     * Records every metric of an outage, then asserts what it must leave ({@link #assertOutage}).
     */
    private void recordAndAssert(final Peer peer, final String what, final OutageRun run) throws Exception {
        final int falseFailures = recordOutage(peer, what, run);
        assertOutage(peer, what, run, falseFailures);
    }

    /**
     * Asserts what an outage must leave. With the second Openfire server as the far side: the federation resumed, what
     * the history still holds of what was said during it arrived once each way, the joining server found out that the
     * link went, and nothing looked failed once the federation had recovered. With the reference node, which has no
     * rejoin ({@link #NO_REJOIN_IN_THE_XEP}): the joining server found out that the link went and asked the node to join
     * again after the restoration, nothing that arrived was shown twice, and nothing looked failed afterwards; what was
     * said during the outage is not expected to arrive.
     */
    private void assertOutage(final Peer peer, final String what, final OutageRun run, final int falseFailures) {
        final List<Executable> expectations = new ArrayList<>();
        if (peer == Peer.PUBLISHED_XEP_NODE) {
            final FmucMetrics.Delivery toFar = FmucMetrics.delivery(run.toFar().at, copy(run.farWatch().bodies));
            final FmucMetrics.Delivery toNear = FmucMetrics.delivery(run.toNear().at, copy(run.nearWatch().bodies));
            logger.info("{} with the published-XEP node ({}): of the messages said during the outage, {} of {} to the far side and {} of {} "
                    + "to the near side were lost.", what, NO_REJOIN_IN_THE_XEP, toFar.lost(), toFar.sent(), toNear.lost(), toNear.sent());
            expectations.add(() -> Assertions.assertTrue(run.joinRequestsAfter().orElse(0) > 0, "After " + what + " the joining server must ask "
                    + "the published-XEP node to join again once the link is back; the node received no join request after the restoration."));
            expectations.add(() -> assertShownOnce("message sent during the outage to the far side (" + NO_REJOIN_IN_THE_XEP + ")",
                    run.toFar(), run.farWatch().bodies));
            expectations.add(() -> assertShownOnce("message sent during the outage to the near side (" + NO_REJOIN_IN_THE_XEP + ")",
                    run.toNear(), run.nearWatch().bodies));
        } else {
            // What the history can no longer hold: the messages said during the outage beyond the room's history.
            final int nearAllowance = Math.max(0, run.toFar().keys().size() - ROOM_HISTORY);
            final int farAllowance = Math.max(0, run.toNear().keys().size() - ROOM_HISTORY);
            expectations.add(() -> Assertions.assertTrue(run.recovery().isPresent(), "The federation must resume without an administrator after "
                    + what + " (Q5): no message sent after the link's restoration crossed within " + RECOVERY_WAIT.toSeconds() + " s."));
            expectations.add(() -> assertDelivered("message sent during the outage to the far side", run.toFar(), run.farWatch().bodies, nearAllowance));
            expectations.add(() -> assertDelivered("message sent during the outage to the near side", run.toNear(), run.nearWatch().bodies, farAllowance));
        }
        expectations.add(() -> run.farWatch().assertOrderPerSender("messages to the far side, from before the outage to after it (" + what + ")",
                run.check(), run.toFar()));
        expectations.add(() -> run.nearWatch().assertOrderPerSender("messages to the near side during and after the outage (" + what + ")", run.toNear()));
        expectations.add(() -> Assertions.assertTrue(run.detection().get(XMPP1_DOMAIN).isPresent(), "The joining server must find out that "
                + "the link was lost (Q4) after " + what + ": " + XMPP1_DOMAIN + " logged no failure of the link."));
        expectations.add(() -> Assertions.assertEquals(0, falseFailures, "No server may log an interruption of federation once the federation "
                + "has recovered after " + what + " (or, where it does not recover, after the observation)."));
        Assertions.assertAll(expectations);
    }

    private void assertShownOnce(final String what, final Sent sent, final Map<String, List<Instant>> seen) {
        final FmucMetrics.Delivery delivery = FmucMetrics.delivery(sent.at, copy(seen));
        Assertions.assertEquals(0, delivery.shownTwice(), "Each " + what + " that arrives must be shown once; " + delivery.shownTwice() + " of "
                + delivery.sent() + " were shown more than once.");
    }

    // ---- Server-to-server set-up, for the outage over a slow link ----

    /**
     * The lines of one server's log about setting up outgoing sessions: attempts started, attempts that timed out, and
     * attempts that produced a session.
     */
    private record SetUpLines(List<String> started, List<String> timedOut, List<String> completed) {
    }

    /**
     * The set-up lines of each server's log, by domain, read from the rolled-over log files too: at the most detailed log
     * level the current file may hold only the last minute, and the set-up attempts start at the outage.
     */
    private static Map<String, SetUpLines> setUpLines() throws Exception {
        final Map<String, SetUpLines> lines = new LinkedHashMap<>();
        for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            lines.put(domain, new SetUpLines(serverLogLinesContainingInAnyLogFile(domain, SET_UP_STARTED),
                    setUpGaveUpLines(domain), serverLogLinesContainingInAnyLogFile(domain, SET_UP_COMPLETED)));
        }
        return lines;
    }

    /**
     * The lines of a server's log, in any of its files, in which it gave up setting up an outgoing session, whichever
     * of the {@link #SET_UP_GAVE_UP} wordings it used.
     */
    private static List<String> setUpGaveUpLines(final String domain) throws Exception {
        return serverLogLinesContainingInAnyLogFile(domain, SET_UP_GAVE_UP_PREFIX).stream().filter(FmucOutageScenarioIT::gaveUpSettingUp).toList();
    }

    /**
     * Whether a log line says that the server gave up setting up an outgoing session, in any of the
     * {@link #SET_UP_GAVE_UP} wordings.
     */
    static boolean gaveUpSettingUp(final String line) {
        return SET_UP_GAVE_UP.stream().anyMatch(line::contains);
    }

    /**
     * The set-up lines of a server's log, in any of its files, that contain a text and were not among the lines found
     * before.
     */
    private static List<String> newSetUpLines(final String domain, final String text, final List<String> before) throws Exception {
        final Set<String> earlier = new HashSet<>(before);
        return serverLogLinesContainingInAnyLogFile(domain, text).stream().filter(line -> !earlier.contains(line)).toList();
    }

    /**
     * Finds a direction between the servers in which, since the given lines, the sending server started set-up attempts
     * (so its log records them), at least one timed out after the set-up timeout, and none produced a session. Such a
     * direction has had no server-to-server session since: the federation cannot recover until one is set up.
     *
     * @return a description of the first such direction, or empty if every direction set up a session or none timed out
     */
    private static Optional<String> setUpNeverCompleted(final Map<String, SetUpLines> before) throws Exception {
        for (final String local : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            final String remote = XMPP1_DOMAIN.equals(local) ? XMPP2_DOMAIN : XMPP1_DOMAIN;
            final SetUpLines earlier = before.get(local);
            final long started = newSetUpLines(local, SET_UP_STARTED, earlier.started()).stream()
                    .filter(line -> names(line, SET_UP_STARTED_DOMAINS, 1, 2, local, remote)).count();
            final Set<String> gaveUpBefore = new HashSet<>(earlier.timedOut());
            final long timedOut = setUpGaveUpLines(local).stream().filter(line -> !gaveUpBefore.contains(line))
                    .filter(line -> names(line, SET_UP_TIMED_OUT_DOMAINS, 2, 1, local, remote)).count();
            final long completed = newSetUpLines(local, SET_UP_COMPLETED, earlier.completed()).stream()
                    .filter(line -> names(line, SET_UP_COMPLETED_DOMAINS, 1, 2, local, remote)).count();
            logger.info("Session set-up from {} to {} since before the outage: {} attempt(s) started, {} given up, {} completed.", local, remote,
                    started, timedOut, completed);
            if (started > 0 && timedOut > 0 && completed == 0) {
                return Optional.of(local + " to " + remote + ": " + started + " attempt(s) started, " + timedOut + " given up, none completed");
            }
        }
        return Optional.empty();
    }

    /**
     * Whether a log line names, in the given groups of a pattern, a local domain of one server and a remote domain of
     * the other: the server's own domain or a subdomain of it, such as that of its group chat service.
     */
    static boolean names(final String line, final Pattern domains, final int localGroup, final int remoteGroup, final String local, final String remote) {
        final Matcher matcher = domains.matcher(line);
        return matcher.find() && ofServer(matcher.group(localGroup), local) && ofServer(matcher.group(remoteGroup), remote);
    }

    private static boolean ofServer(final String domain, final String server) {
        return domain.equals(server) || domain.endsWith("." + server);
    }

    private void assertDelivered(final String what, final Sent sent, final Map<String, List<Instant>> seen, final int lossAllowed) {
        assertDelivery(what, FmucMetrics.delivery(sent.at, copy(seen)), lossAllowed);
    }

    private void assertDelivery(final String what, final FmucMetrics.Delivery delivery, final int lossAllowed) {
        Assertions.assertAll(
                () -> Assertions.assertTrue(delivery.lost() <= lossAllowed, "Every " + what + " that the room's history still holds must "
                        + "arrive (" + conditionsLabel() + "); " + delivery.lost() + " of " + delivery.sent() + " did not, where at most "
                        + lossAllowed + " were beyond the history."),
                () -> Assertions.assertEquals(0, delivery.shownTwice(), "Each " + what + " must be shown once; " + delivery.shownTwice()
                        + " of " + delivery.sent() + " were shown more than once."));
    }

    /**
     * From the restoration to the first sight of the last message said during the outage, if every one was seen.
     */
    private static Optional<Duration> repairTime(final Instant restoredAt, final Map<String, Instant> said, final Map<String, List<Instant>> seen) {
        Instant last = restoredAt;
        for (final String key : said.keySet()) {
            final Optional<Instant> first = seen.getOrDefault(key, List.of()).stream().min(Instant::compareTo);
            if (first.isEmpty()) {
                return Optional.empty();
            }
            if (first.get().isAfter(last)) {
                last = first.get();
            }
        }
        return Optional.of(Duration.between(restoredAt, last));
    }

    /**
     * From the start of an outage to the first new line of a server's log that says that the room's link failed.
     */
    private static Optional<Duration> detection(final String domain, final List<String> before, final String room, final Instant start)
            throws Exception {
        return newServerLogLines(domain, LINK_FAILED, before).stream()
                .filter(line -> !line.contains("<") && line.contains("(room: '" + room + "')"))
                .map(FmucOutageScenarioIT::timeOf)
                .flatMap(Optional::stream)
                .min(Instant::compareTo)
                .map(at -> Duration.between(start, at));
    }

    private static Optional<Instant> timeOf(final String line) {
        final Matcher matcher = LOG_LINE_TIME.matcher(line);
        if (!matcher.find()) {
            return Optional.empty();
        }
        try {
            return Optional.of(Instant.from(LOG_TIME_FORMAT.parse(matcher.group(1))));
        } catch (DateTimeParseException e) {
            return Optional.empty();
        }
    }

    // ---- Several room pairs ----

    /**
     * A room of the first server that joins a room of the second: the near room's one occupant, the far room's
     * occupants, what each side's first occupant sees, and what was said.
     */
    private static final class RoomPair {
        final Occupant near;
        final List<Occupant> far;
        final Watch nearWatch;
        final Watch farWatch;
        final Sent toFar = new Sent();
        final Sent toNear = new Sent();
        final Sent liveToFar = new Sent();
        final Sent liveToNear = new Sent();

        RoomPair(final Occupant near, final List<Occupant> far, final Watch nearWatch, final Watch farWatch) {
            this.near = near;
            this.far = far;
            this.nearWatch = nearWatch;
            this.farWatch = farWatch;
        }
    }

    /**
     * Creates the room pairs, each a persistent room on each server, made so by its creator (user2 on the first, user3
     * on the second) and configured on its Federation page: the far room permits the near room to join it, and the
     * near room joins the far room. The far rooms' occupants join (each a connection of user4, in every far room), then
     * user1 joins every near room, which federates each pair over the healthy link.
     */
    private List<RoomPair> federateRoomPairs(final int pairs, final RoomSize size) throws Exception {
        final String id = shortId();
        final AbstractXMPPConnection nearOwner = connect(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD);
        final AbstractXMPPConnection farOwner = connect(XMPP2_PORT, XMPP2_DOMAIN, USER_3, PASSWORD);
        final List<String> nearRooms = new ArrayList<>();
        final List<String> farRooms = new ArrayList<>();
        for (int i = 0; i < pairs; i++) {
            final String nearRoom = ROOM_NAME + id + "-" + i + "@conference." + XMPP1_DOMAIN;
            final String farRoom = ROOM_NAME + id + "-" + i + "@conference." + XMPP2_DOMAIN;
            createPersistentRoom(nearOwner, XMPP1_DOMAIN, nearRoom, USER_2, size);
            createPersistentRoom(farOwner, XMPP2_DOMAIN, farRoom, USER_3, size);
            final AdminConsole.SaveResult saved = CONSOLE_2.saveRoomFederation(farRoom, true, null, List.of(nearRoom));
            Assertions.assertTrue(saved.saved(), "The far room's Federation page did not save: " + saved.pageText());
            CONSOLE_1.setRoomFederation(nearRoom, true, farRoom);
            nearRooms.add(nearRoom);
            farRooms.add(farRoom);
        }

        final List<List<Occupant>> farOccupants = new ArrayList<>();
        for (int i = 0; i < pairs; i++) {
            farOccupants.add(new ArrayList<>());
        }
        for (int j = 0; j < size.farOccupants; j++) {
            final String nickname = "far-" + id + "-" + j;
            final Occupant first = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, farRooms.get(0), nickname, MucEnterConfiguration.Builder::requestNoHistory);
            farOccupants.get(0).add(first);
            for (int i = 1; i < pairs; i++) {
                farOccupants.get(i).add(joinOnTheSameConnection(first, farRooms.get(i), nickname));
            }
        }
        final List<Watch> farWatches = new ArrayList<>();
        for (int i = 0; i < pairs; i++) {
            farWatches.add(watch(farOccupants.get(i).get(0)));
        }

        final Instant start = Instant.now();
        final String nearNickname = USER_1 + "-" + id;
        final List<Occupant> near = new ArrayList<>();
        near.add(join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, nearRooms.get(0), nearNickname, MucEnterConfiguration.Builder::requestNoHistory));
        for (int i = 1; i < pairs; i++) {
            near.add(joinOnTheSameConnection(near.get(0), nearRooms.get(i), nearNickname));
        }
        final List<RoomPair> roomPairs = new ArrayList<>();
        for (int i = 0; i < pairs; i++) {
            final Optional<Duration> formed = awaitFederated(nearRooms.get(i), farRooms.get(i), start, JOIN_TIMEOUT.multipliedBy(2));
            Assertions.assertTrue(formed.isPresent(), "Room pair " + i + " did not federate over a healthy link, so the scenario could not show anything.");
            roomPairs.add(new RoomPair(near.get(i), farOccupants.get(i), watch(near.get(i)), farWatches.get(i)));
        }
        logger.info("{} room pairs ({}) federated over the healthy link after {}.", pairs, size, Duration.between(start, Instant.now()));
        return roomPairs;
    }

    /**
     * Creates a room as its owner, makes it persistent, so that it stays when the owner leaves, and leaves it.
     */
    private void createPersistentRoom(final AbstractXMPPConnection owner, final String domain, final String room, final String ownerUser,
                                      final RoomSize size) throws Exception {
        final MultiUserChat muc = MultiUserChatManager.getInstanceFor(owner).getMultiUserChat(JidCreate.entityBareFrom(room));
        createdRooms.add(new CreatedRoom(domain, room, ownerUser));
        muc.create(Resourcepart.from(ownerUser + "-owner"));
        final FillableForm form = muc.getConfigurationForm().getFillableForm();
        form.setAnswer("muc#roomconfig_persistentroom", true);
        if (size.farOccupants + 1 > DEFAULT_OCCUPANT_LIMIT) {
            // A room admits 30 occupants unless its limit is raised; every occupant of the far room is in the near room too.
            form.setAnswer("muc#roomconfig_maxusers", Integer.toString(RAISED_OCCUPANT_LIMIT));
        }
        muc.sendConfigurationForm(form);
        muc.leave();
    }

    /**
     * Joins another room with a connection that is already in one, under the same nickname. The connection leaves the
     * room when it disconnects.
     */
    private Occupant joinOnTheSameConnection(final Occupant joined, final String room, final String nickname) throws Exception {
        final MultiUserChat muc = MultiUserChatManager.getInstanceFor(joined.connection).getMultiUserChat(JidCreate.entityBareFrom(room));
        muc.join(muc.getEnterConfigurationBuilder(Resourcepart.from(nickname)).requestNoHistory().build());
        return new Occupant(joined.connection, muc, nickname);
    }

    /**
     * Ends the federation of each room that the test created and destroys it, as its owner, who joins it to do so.
     */
    private void destroyCreatedRooms() throws Exception {
        final List<Exception> problems = new ArrayList<>();
        final Map<String, AbstractXMPPConnection> owners = new HashMap<>();
        for (final CreatedRoom room : createdRooms) {
            attempt(problems, () -> (XMPP1_DOMAIN.equals(room.domain()) ? CONSOLE_1 : CONSOLE_2).setRoomFederation(room.address(), false, null));
        }
        for (final CreatedRoom room : createdRooms) {
            attempt(problems, () -> {
                final AbstractXMPPConnection owner = owners.computeIfAbsent(room.domain(), domain -> {
                    try {
                        return XMPP1_DOMAIN.equals(domain) ? connect(XMPP1_PORT, XMPP1_DOMAIN, room.owner(), PASSWORD)
                                : connect(XMPP2_PORT, XMPP2_DOMAIN, room.owner(), PASSWORD);
                    } catch (Exception e) {
                        throw new IllegalStateException("The owner of " + room.address() + " could not connect.", e);
                    }
                });
                final MultiUserChat muc = MultiUserChatManager.getInstanceFor(owner).getMultiUserChat(JidCreate.entityBareFrom(room.address()));
                muc.join(muc.getEnterConfigurationBuilder(Resourcepart.from(room.owner() + "-owner")).requestNoHistory().build());
                muc.destroy("The test is over.", null);
            });
        }
        createdRooms.clear();
        for (final AbstractXMPPConnection owner : owners.values()) {
            if (owner.isConnected()) {
                owner.disconnect();
            }
        }
        throwIfAny(problems);
    }

    // ---- The two sides ----

    /**
     * Sets up the far side with its occupants (no history).
     */
    private FarSide farSide(final Peer peer) throws Exception {
        final FarSide far = peer == Peer.OPENFIRE ? new OpenfireFarSide() : new NodeFarSide();
        farSides.add(far);
        far.prepare();
        far.addOccupants(FAR_OCCUPANTS);
        return far;
    }

    /**
     * The first user joins the near room, which joins the far room over the healthy link; returns the user once the
     * near room shows the federation as formed.
     */
    private Occupant federate(final FarSide far) throws Exception {
        final Instant start = Instant.now();
        final Occupant near = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, far.nearRoom(), USER_1 + "-" + shortId(),
                MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(awaitFederated(far.nearRoom(), far.address(), start, JOIN_TIMEOUT).isPresent(),
                "The rooms did not federate over a healthy link, so the scenario could not show anything.");
        return near;
    }

    private static Optional<Duration> awaitFederated(final String nearRoom, final String farAddress, final Instant start, final Duration observation)
            throws Exception {
        final Instant deadline = start.plus(observation);
        while (Instant.now().isBefore(deadline)) {
            if (FEDERATED.equals(federationState(nearRoom, farAddress))) {
                return Optional.of(Duration.between(start, Instant.now()));
            }
            Thread.sleep(250);
        }
        return Optional.empty();
    }

    /**
     * The state that the near room's Federation page shows for its federation with the far room, or "none" when the
     * page lists no such federation.
     */
    private static String federationState(final String nearRoom, final String farAddress) throws Exception {
        final Pattern state = Pattern.compile(Pattern.quote(farAddress) + "\\s+(?:This room joins it|It joins this room)\\s+(\\S+)");
        final Matcher matcher = state.matcher(CONSOLE_1.roomFederationText(nearRoom));
        return matcher.find() ? matcher.group(1) : "none";
    }

    /**
     * The room on the second server, or a room of the reference node, that a room of the first server joins.
     */
    private abstract class FarSide {
        final List<String> nicknames = new ArrayList<>();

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
        private final String name = "outage-" + shortId();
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
         * The join requests addressed to this room that the node received since a time, in order of arrival.
         */
        List<Presence> joinRequestsSince(final Instant since) {
            return wire.arrivals().stream()
                    .filter(arrival -> !arrival.at().isBefore(since) && FakeFmucNode.isJoinRequest(arrival.stanza())
                            && arrival.stanza().getTo() != null && arrival.stanza().getTo().asBareJid().toString().equals(room.address()))
                    .map(arrival -> (Presence) arrival.stanza())
                    .toList();
        }

        /**
         * The keys of the status texts carried by the join requests that the node received since a time.
         */
        Set<String> statusesInJoinRequestsSince(final Instant since) {
            final Set<String> keys = new HashSet<>();
            for (final Presence request : joinRequestsSince(since)) {
                final String status = request.getStatus();
                if (status != null) {
                    final int space = status.indexOf(' ');
                    keys.add(space < 0 ? status : status.substring(0, space));
                }
            }
            return keys;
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

    // ---- Small helpers ----

    // The bytes of the stanzas in a period: top-level elements other than dialback and stream elements, and fragments.
    private static long stanzaBytes(final Outcome outcome) {
        return FmucMetrics.bytesOf(outcome.units(), FmucMetrics.anyStanza().and(unit -> !unit.name().startsWith("db:") && !unit.name().startsWith("stream:")));
    }

    private void recordDelivery(final String configuration, final FmucMetrics.Delivery delivery) throws Exception {
        final Map<Metric, Double> values = new LinkedHashMap<>();
        values.put(Metric.MESSAGES_SENT, (double) delivery.sent());
        values.put(Metric.MESSAGES_LOST, (double) delivery.lost());
        values.put(Metric.MESSAGES_SHOWN_TWICE, (double) delivery.shownTwice());
        values.put(Metric.DELIVERY_DELAY_MEDIAN, FmucMetrics.medianMillis(delivery.delays()));
        values.put(Metric.DELIVERY_DELAY_P95, FmucMetrics.percentileMillis(delivery.delays(), 95));
        values.put(Metric.DELIVERY_DELAY_MAX, FmucMetrics.maxMillis(delivery.delays()));
        record(configuration, values);
    }

    /**
     * When each message was seen by the watcher on the other side from its sender, given which watcher that is for
     * each group of messages sent. A client also sees what its own room's occupants say, so the watchers' sights cannot
     * simply be merged.
     */
    private static Map<String, List<Instant>> seenOnTheOtherSide(final Map<Sent, Watch> receivers) {
        final Map<String, List<Instant>> seen = new HashMap<>();
        receivers.forEach((sent, watch) -> {
            final Map<String, List<Instant>> sights = copy(watch.bodies);
            for (final String key : sent.keys()) {
                final List<Instant> times = sights.get(key);
                if (times != null) {
                    seen.put(key, times);
                }
            }
        });
        return seen;
    }

    private static Map<String, List<Instant>> copy(final Map<String, List<Instant>> seen) {
        final Map<String, List<Instant>> copy = new HashMap<>();
        seen.forEach((key, times) -> {
            synchronized (times) {
                copy.put(key, List.copyOf(times));
            }
        });
        return copy;
    }

    private static double millis(final Optional<Duration> duration) {
        return duration.map(value -> (double) value.toMillis()).orElse(Double.NaN);
    }

    private static Duration remaining(final Instant deadline) {
        final Duration left = Duration.between(Instant.now(), deadline);
        return left.isNegative() ? Duration.ZERO : left;
    }

    private static void sleepUntil(final Instant until) throws InterruptedException {
        final Duration left = remaining(until);
        if (!left.isZero()) {
            Thread.sleep(left.toMillis());
        }
    }

    private static String describe(final Duration duration) {
        return duration.toSeconds() % 60 == 0 ? duration.toMinutes() + " min" : duration.toSeconds() + " s";
    }
}

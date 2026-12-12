package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.SmackException;
import org.jivesoftware.smack.filter.AndFilter;
import org.jivesoftware.smack.filter.FromMatchesFilter;
import org.jivesoftware.smack.filter.StanzaTypeFilter;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smack.tcp.XMPPTCPConnectionConfiguration;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.MultiUserChat;
import org.jivesoftware.smackx.muc.MultiUserChatManager;
import org.jivesoftware.smackx.ping.PingManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.jxmpp.jid.EntityBareJid;
import org.jxmpp.jid.EntityFullJid;
import org.jxmpp.jid.impl.JidCreate;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class for integration tests of FMUC (XEP-0289, federated MUC): users who join the federated rooms on either
 * server, and a wait for federation between the rooms to carry messages.
 *
 * Room muc2 on the first server is federated with room muc4 on the second ({@value FederatedTestEnvironment#FMUC_PROPERTY}
 * enables this). Federation between the rooms starts only when the first occupant joins muc2, so a test that needs
 * federation to be in place waits until a message crosses between the rooms ({@link #awaitFederation}).
 *
 * Before the first test of each class, FMUC is switched on for both servers, muc3 is set back to not federated, and
 * federation of muc2 and muc4 is switched off and on again in the admin console ({@link #resetFederation()}), which
 * clears what each server remembers of earlier federation; the rooms' lists of the rooms that may join them are then
 * checked in the database ({@link #requireInboundNodes()}). No class therefore depends on the state that the class
 * before it left.
 *
 * The rooms, their subject and their history persist from one test to the next within a run, so each run of a test
 * uses text of its own ({@link #prefix}) for message bodies, status texts and subjects, so that something left by an
 * earlier test, or by the history of a room, cannot satisfy an assertion. After each test, every user leaves the rooms
 * that they joined before disconnecting, so that each test starts with no occupants in the federated rooms (a class
 * that performs one scenario for several tests keeps its users until the end of the class instead,
 * {@link #keepUsersBetweenTests()}).
 *
 * Tests skip themselves unless {@value FederatedTestEnvironment#FMUC_PROPERTY} is {@code true}, which the Failsafe
 * execution of the Maven profile {@code fmuc} sets.
 *
 * Tags. Besides the tag of the profile that runs a class ({@code fmuc}, {@code fmuc-network}, {@code fmuc-soak}), a test
 * carries one tag for each thing that it shows, in one of three forms, each read by a tool of its own:
 *
 * - {@code fmuc-R<n>}: the test shows rule R<n> of the FMUC profile (Openfire's doc/plans), as the unit tests' tags do;
 *   a rule's tests are found by this tag;
 * - {@code fmuc-baseline-R<n>}: the test shows rule R<n> and passed before the rework, so it runs whatever the rules in
 *   force;
 * - {@code fmuc-xep-C<n>}: the test shows claim C<n> of the claims the change makes about XEP-0289 (several claims can
 *   rest on one test).
 *
 * A test may carry tags of more than one form.
 */
public abstract class BaseFmucIT extends BaseFederationIT {
    private static final Logger logger = LoggerFactory.getLogger(BaseFmucIT.class);

    // Time for federation between the rooms to be set up, after the occupants have joined.
    protected static final Duration FEDERATION_TIMEOUT = Duration.ofSeconds(60);

    // Time between probe messages while waiting for federation to be set up.
    protected static final Duration PROBE_INTERVAL = Duration.ofSeconds(2);

    // Time for a stanza to cross between federated rooms once federation is set up.
    protected static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(30);

    // How long, from the moment it was sent, a user is watched for something that must not arrive. A message between
    // federated rooms arrives within a second or two in this environment, also over two server-to-server hops.
    protected static final Duration ABSENCE_WINDOW = Duration.ofSeconds(10);

    // Time for the servers to process the leaves at the end of a test (and for the joined room to tell the joining room
    // that it has left the federation, when no occupants are left), before the next test joins.
    private static final Duration SETTLE_AFTER_LEAVING = Duration.ofSeconds(2);

    // Time for a line to appear in a server's log once what it records has happened.
    protected static final Duration SERVER_LOG_TIMEOUT = Duration.ofSeconds(10);

    // Time for the first server to deliver to a fake FMUC node that has just connected: long enough for an attempt to
    // connect to the node's domain, begun before the node connected, to be given up (the server's connection timeout is
    // 10 seconds) and a new one to succeed.
    private static final Duration FAKE_NODE_REACHABLE_TIMEOUT = Duration.ofSeconds(30);

    // How long the teardown waits for each server to reach the other again (restoreServerToServer), and for one ping to
    // be answered. A new server-to-server session takes a second or two in this environment, but a set-up attempt that a
    // test started with a raised session set-up timeout (FmucOutageScenarioIT uses 60 s) can still be running when the
    // teardown starts (after the 2.4 kbit/s outage with Stream Management, pings went unanswered for over 60 s); the wait
    // covers that timeout twice.
    private static final Duration SERVERS_REACH_EACH_OTHER_TIMEOUT = Duration.ofSeconds(120);
    private static final Duration PING_TIMEOUT = Duration.ofSeconds(10);

    // How often an await checks its condition. Fine enough not to add noticeably to the time a stanza takes, coarse
    // enough not to load the test machine.
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);

    // The administrator of each server, who owns the rooms of that server in the seed data (and so is a moderator in them).
    protected static final String ADMIN = "admin";
    protected static final String ADMIN_PASSWORD = "admin";

    // The system property that switches FMUC on and off for a whole server.
    protected static final String FMUC_ENABLED_PROPERTY = "xmpp.muc.room.fmuc.enabled";

    // The admin console of each server.
    protected static final AdminConsole CONSOLE_1 = new AdminConsole(XMPP1_ADMIN_CONSOLE_PORT);
    protected static final AdminConsole CONSOLE_2 = new AdminConsole(XMPP2_ADMIN_CONSOLE_PORT);

    // The rooms that may join each federated room, as fmuc.sql stores them (fmucInboundNodes), by server and room name.
    private static final Map<String, Map<String, String>> EXPECTED_INBOUND_NODES = Map.of(
            XMPP1_DOMAIN, Map.of("muc2", FMUC_PERMITTED_PEER_ROOM),
            XMPP2_DOMAIN, Map.of("muc4", FEDERATED_ROOM_1));

    private final List<AbstractXMPPConnection> connections = new ArrayList<>();
    private final List<Occupant> occupants = new ArrayList<>();

    /**
     * The start of the text (message bodies, status texts, subjects) that this run of a test sends; unique per run.
     */
    protected String prefix;

    /**
     * Resets FMUC on both servers before the first test of a class, and checks the lists of rooms that may join the
     * federated rooms, so that the class does not depend on what the class before it left.
     */
    @BeforeAll
    static void resetFederationBeforeClass() throws Exception {
        if (!isFmuc()) {
            return;
        }
        for (final AdminConsole console : List.of(CONSOLE_1, CONSOLE_2)) {
            console.setSystemProperty(FMUC_ENABLED_PROPERTY, "true");
        }
        CONSOLE_2.setRoomFederation(UNFEDERATED_ROOM_2, false, null);
        resetFederation();
        requireInboundNodes();
    }

    /**
     * Switches federation of muc2 and muc4 off and then on again in the admin console, which clears what each server
     * remembers of the federation between them (and of any other room that joined them), such as a federation that the
     * other server no longer knows of after a restart, or occupants that never left. Call it with no users in the rooms.
     *
     * The joining room is switched off first, so that it does not process the joined room's notice that the federation
     * ended, and on last.
     */
    protected static void resetFederation() throws Exception {
        CONSOLE_1.setRoomFederation(FEDERATED_ROOM_1, false, FEDERATED_ROOM_2);
        CONSOLE_2.setRoomFederation(FEDERATED_ROOM_2, false, null);
        CONSOLE_2.setRoomFederation(FEDERATED_ROOM_2, true, null);
        CONSOLE_1.setRoomFederation(FEDERATED_ROOM_1, true, FEDERATED_ROOM_2);
    }

    /**
     * Checks, in each server's database, that the federated rooms list the rooms that may join them as fmuc.sql sets
     * them, after the admin console has saved their Federation pages. The console saves the list that the server holds
     * in memory, so a list that survives that save is the list that the server loaded.
     *
     * @throws AssertionError if a list is not as expected
     */
    protected static void requireInboundNodes() throws Exception {
        for (final Map.Entry<String, Map<String, String>> server : EXPECTED_INBOUND_NODES.entrySet()) {
            for (final Map.Entry<String, String> room : server.getValue().entrySet()) {
                final String stored = fmucInboundNodes(server.getKey(), room.getKey());
                Assertions.assertEquals(room.getValue(), stored, "Room " + room.getKey() + " on " + server.getKey()
                        + " does not list the rooms that may join it as fmuc.sql sets them (fmucInboundNodes), after its Federation "
                        + "page was saved, so the FMUC tests cannot show what they state.");
            }
        }
    }

    @BeforeEach
    void requireFmuc() {
        Assumptions.assumeTrue(isFmuc(), "FMUC is not enabled for this run");
        if (prefix == null || !keepUsersBetweenTests()) {
            prefix = newPrefix();
        }
    }

    /**
     * A new, unique start for the text that a run of a test sends.
     */
    protected static String newPrefix() {
        return "fmuc-" + UUID.randomUUID() + "-";
    }

    /**
     * Connects the fake FMUC node as an external component of the second server, and returns once the conference
     * service of the first server delivers to it ({@link FakeFmucNode#awaitReachableFrom}).
     *
     * Each test connects a node of its own, so between two tests nothing serves the node's domain. A stanza of an earlier
     * node that reaches the first server late (one that the second server sends again after a server-to-server
     * connection was lost, as it does with Stream Management) makes a room answer that domain then, and the first
     * server's attempt to connect to it is given up only after its connection timeout. Whatever a room sends the new
     * node meanwhile is returned with an error, which the room reads as a failed link to the node. Waiting here keeps a
     * test from starting inside that window.
     *
     * @throws AssertionError if the first server does not deliver to the node in time
     */
    protected static FakeFmucNode connectFakeNode() throws Exception {
        final FakeFmucNode connected = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
        final boolean reachable;
        try {
            reachable = connected.awaitReachableFrom(CONFERENCE_SERVICE_1, FAKE_NODE_REACHABLE_TIMEOUT);
        } catch (Exception e) {
            connected.close();
            throw e;
        }
        if (!reachable) {
            connected.close();
        }
        Assertions.assertTrue(reachable, "The conference service of the first server did not deliver to the fake FMUC node "
                + FMUC_PEER_COMPONENT_DOMAIN + " within " + FAKE_NODE_REACHABLE_TIMEOUT.toSeconds() + " seconds of the node connecting, "
                + "so the test could not show anything.");
        return connected;
    }

    /**
     * Whether the users that a test joins stay joined after it, for the next test of the class. A class that performs
     * one scenario before all of its tests, and reports each outcome as a test of its own, returns true, and calls
     * {@link #leaveAll()} when it is done.
     */
    protected boolean keepUsersBetweenTests() {
        return false;
    }

    /**
     * After each test, every user leaves the rooms that they joined, and disconnects (unless the class keeps its users
     * between tests).
     */
    @AfterEach
    void leaveAndDisconnect() throws InterruptedException {
        if (!keepUsersBetweenTests()) {
            leaveAll();
        }
    }

    /**
     * Every user leaves the rooms that they joined, and disconnects. Does nothing more when called again, so that a
     * subclass can call it before it restores what a test changed.
     */
    protected void leaveAll() throws InterruptedException {
        boolean left = false;
        for (final Occupant occupant : occupants) {
            if (occupant.connection.isConnected() && occupant.room.isJoined()) {
                try {
                    occupant.room.leave();
                    left = true;
                } catch (Exception e) {
                    logger.warn("{} could not leave {}.", occupant.nickname, occupant.room.getRoom(), e);
                }
            }
        }
        occupants.clear();
        if (left) {
            Thread.sleep(SETTLE_AFTER_LEAVING.toMillis());
        }
        for (final AbstractXMPPConnection connection : connections) {
            if (connection.isConnected()) {
                connection.disconnect();
            }
        }
        connections.clear();
    }

    /**
     * Connects a user to a server and joins a room as that user, with the username as nickname, asking for no history.
     */
    protected Occupant join(int port, String domain, String user, String room) throws Exception {
        return join(port, domain, user, PASSWORD, room, user, MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * Connects a user to a server and joins a room as that user.
     *
     * Everything that the user receives from the room (presences, messages, subject changes) is recorded from before
     * the join, so that the presences and history that the room sends on joining are recorded too, as is every error
     * stanza that the user's connection receives, from any address.
     *
     * @param enter changes to the request to join (for example, the history to ask for, or the presence to join with)
     */
    protected Occupant join(int port, String domain, String user, String password, String room, String nickname,
                            Consumer<MucEnterConfiguration.Builder> enter) throws Exception {
        return join(port, domain, user, password, room, nickname, enter, true);
    }

    /**
     * As {@link #join(int, String, String, String, String, String, Consumer)}, with or without Stream Management
     * (XEP-0198) on the client's connection. Smack uses it with resumption when the server offers it, and Openfire then
     * keeps the session of a client whose connection breaks, for the client to resume, so the user stays in the room.
     *
     * @param streamManagement whether the client uses Stream Management
     */
    protected Occupant join(int port, String domain, String user, String password, String room, String nickname,
                            Consumer<MucEnterConfiguration.Builder> enter, boolean streamManagement) throws Exception {
        final AbstractXMPPConnection connection = connect(port, domain, user, password, streamManagement);

        final EntityBareJid roomJid = JidCreate.entityBareFrom(room);
        final MultiUserChat muc = MultiUserChatManager.getInstanceFor(connection).getMultiUserChat(roomJid);
        final Occupant occupant = new Occupant(connection, muc, nickname);
        occupants.add(occupant);

        // Every presence from the room, as the client receives it, in order (including those of occupants that leave).
        connection.addStanzaListener(stanza -> {
            occupant.presences.add((Presence) stanza);
            logger.info("{} in {} received presence: {}", nickname, room, stanza.toXML());
        }, new AndFilter(StanzaTypeFilter.PRESENCE, FromMatchesFilter.create(roomJid)));
        // Every error stanza that the connection receives, from any address (the room, the other room, either server).
        connection.addStanzaListener(stanza -> {
            occupant.errors.add(stanza);
            logger.info("{} in {} received an error stanza: {}", nickname, room, stanza.toXML());
        }, BaseFmucIT::isErrorMessageOrPresence);
        muc.addMessageListener(message -> {
            occupant.received.add(message);
            logger.info("{} in {} received message: {}", nickname, room, message.toXML());
        });
        muc.addSubjectUpdatedListener((subject, from) -> occupant.subjects.add(subject));

        final MucEnterConfiguration.Builder builder = muc.getEnterConfigurationBuilder(Resourcepart.from(nickname));
        enter.accept(builder);
        muc.join(builder.build());
        logger.info("{}@{} joined {} as {}.", user, domain, room, nickname);
        return occupant;
    }

    private static boolean isErrorMessageOrPresence(Stanza stanza) {
        return (stanza instanceof Message message && message.getType() == Message.Type.error)
                || (stanza instanceof Presence presence && presence.getType() == Presence.Type.error);
    }

    /**
     * Connects a user to a server and logs in, without joining a room. The connection is closed after the test.
     */
    protected AbstractXMPPConnection connect(int port, String domain, String user, String password) throws Exception {
        return connect(port, domain, user, password, true);
    }

    private AbstractXMPPConnection connect(int port, String domain, String user, String password, boolean streamManagement) throws Exception {
        final XMPPTCPConnectionConfiguration config = XMPPTCPConnectionConfiguration.builder()
                .setHost("localhost")
                .setPort(port)
                .setXmppDomain(domain)
                .setUsernameAndPassword(user, password)
                .setSecurityMode(XMPPTCPConnectionConfiguration.SecurityMode.disabled)
                .setConnectTimeout(5000)
                .build();
        final XMPPTCPConnection connection = new XMPPTCPConnection(config);
        connection.setUseStreamManagement(streamManagement);
        connections.add(connection);
        // A join in a federated room can wait for the other server.
        connection.setReplyTimeout(30_000);
        connection.connect();
        connection.login();
        return connection;
    }

    /**
     * One user in each federated room (user1 in muc2, user4 in muc4), with federation between the rooms carrying
     * messages in both directions.
     */
    protected record Federated(Occupant first, Occupant second) {
    }

    /**
     * Puts user1 in muc2 and user4 in muc4, with nicknames of this run's own, asking for no history, and waits until
     * messages cross between the rooms in both directions.
     */
    protected Federated federate() throws Exception {
        final String id = shortId();
        final Occupant first = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + id,
                MucEnterConfiguration.Builder::requestNoHistory);
        final Occupant second = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_2, USER_4 + "-" + id,
                MucEnterConfiguration.Builder::requestNoHistory);
        awaitFederation(first, second);
        awaitFederation(second, first);
        return new Federated(first, second);
    }

    /**
     * Sends probe messages from the sender's room until one is seen in the recipient's room, as federation between the
     * rooms starts only when an occupant joins.
     */
    protected void awaitFederation(Occupant sender, Occupant recipient) throws Exception {
        final Instant start = Instant.now();
        final Instant deadline = start.plus(FEDERATION_TIMEOUT);
        int probes = 0;
        while (Instant.now().isBefore(deadline)) {
            final String probe = prefix + "probe-" + (++probes);
            sender.room.sendMessage(probe);
            if (recipient.awaitBody(probe, PROBE_INTERVAL).isPresent()) {
                logger.info("Federation from {} to {} carried probe {} of {}.", sender.room.getRoom(), recipient.room.getRoom(), probes, probes);
                return;
            }
        }
        Assertions.fail("No message sent in " + sender.room.getRoom() + " was seen in " + recipient.room.getRoom()
                + " within " + Duration.between(start, Instant.now()).toSeconds() + " seconds of both occupants joining ("
                + probes + " probes sent).");
    }

    /**
     * Whether probes sent in each direction were seen on the other side, how long after the first probe the first one
     * to be seen was sent (null if none was seen), to within the interval between probes, and how long the probing took.
     */
    protected record Crossing(boolean firstToSecond, boolean secondToFirst, Duration firstToSecondAfter, Duration secondToFirstAfter,
                              Duration waited) {
        boolean both() {
            return firstToSecond && secondToFirst;
        }

        String describe() {
            return "messages from muc2 on the first server to muc4 on the second " + (firstToSecond ? "crossed" : "did not cross")
                    + ", from muc4 to muc2 " + (secondToFirst ? "crossed" : "did not cross")
                    + " (probes sent for " + waited.toSeconds() + " seconds)";
        }
    }

    /**
     * Sends a probe message from each user every {@link #PROBE_INTERVAL}, as a busy room would, until a probe from each
     * has been seen by the other, or the timeout passes.
     *
     * @param first  the user in muc2 on the first server
     * @param second the user in muc4 on the second server
     */
    protected Crossing awaitCrossing(Occupant first, Occupant second, Duration timeout) throws Exception {
        final List<String> fromFirst = new ArrayList<>();
        final List<String> fromSecond = new ArrayList<>();
        final List<Instant> sentAt = new ArrayList<>();
        final Instant start = Instant.now();
        final Instant deadline = start.plus(timeout);
        Duration firstToSecondAfter = null;
        Duration secondToFirstAfter = null;
        int probes = 0;
        while (true) {
            probes++;
            sentAt.add(Instant.now());
            if (firstToSecondAfter == null) {
                fromFirst.add(prefix + "crossing-probe-" + probes + "-from-muc2");
                sendIfConnected(first, fromFirst.get(fromFirst.size() - 1));
            }
            if (secondToFirstAfter == null) {
                fromSecond.add(prefix + "crossing-probe-" + probes + "-from-muc4");
                sendIfConnected(second, fromSecond.get(fromSecond.size() - 1));
            }
            Thread.sleep(PROBE_INTERVAL.toMillis());
            if (firstToSecondAfter == null) {
                firstToSecondAfter = firstSeen(fromFirst, second, sentAt, start);
            }
            if (secondToFirstAfter == null) {
                secondToFirstAfter = firstSeen(fromSecond, first, sentAt, start);
            }
            if ((firstToSecondAfter != null && secondToFirstAfter != null) || !Instant.now().isBefore(deadline)) {
                break;
            }
        }
        final Crossing crossing = new Crossing(firstToSecondAfter != null, secondToFirstAfter != null, firstToSecondAfter,
                secondToFirstAfter, Duration.between(start, Instant.now()));
        logger.info("Observed: after {} probe round(s), {}; the first probe seen from muc2 was sent {} s after the first probe, the first seen from muc4 {} s after it.",
                probes, crossing.describe(), crossing.firstToSecondAfter() == null ? "-" : crossing.firstToSecondAfter().toSeconds(),
                crossing.secondToFirstAfter() == null ? "-" : crossing.secondToFirstAfter().toSeconds());
        return crossing;
    }

    /**
     * The time after the first probe round at which the earliest of the probes that the recipient has seen was sent, or
     * null if it has seen none. Probes are sent one per round, so the n-th probe in the list was sent in the n-th round.
     */
    private static Duration firstSeen(List<String> probes, Occupant recipient, List<Instant> sentAt, Instant start) {
        for (int i = 0; i < probes.size(); i++) {
            if (recipient.hasBody(probes.get(i))) {
                return Duration.between(start, sentAt.get(i));
            }
        }
        return null;
    }

    private static void sendIfConnected(Occupant sender, String body) {
        try {
            sender.room.sendMessage(body);
        } catch (Exception e) {
            // A user whose connection is gone cannot send; the probe is simply not seen.
            logger.warn("{} could not send {}: {}", sender.nickname, body, e.toString());
        }
    }

    /**
     * The part of the run's prefix that tests use in nicknames and in the names of other things they create.
     */
    protected String shortId() {
        return prefix.substring("fmuc-".length(), "fmuc-".length() + 8);
    }

    /**
     * What is left of the {@link #ABSENCE_WINDOW} that started when something was sent: how long a user must still be
     * watched for it, so that every check that it did not arrive has the whole window from the send.
     */
    protected static Duration absenceWindowFrom(Instant sent) {
        final Duration remaining = Duration.between(Instant.now(), sent.plus(ABSENCE_WINDOW));
        return remaining.isNegative() ? Duration.ZERO : remaining;
    }

    /**
     * Waits until a condition holds, checking it every {@link #POLL_INTERVAL}, or the timeout passes.
     *
     * @return whether the condition held in time
     */
    protected static boolean await(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        final Instant deadline = Instant.now().plus(timeout);
        while (true) {
            if (condition.getAsBoolean()) {
                return true;
            }
            if (!Instant.now().isBefore(deadline)) {
                return false;
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    /**
     * The lines of a server's log that contain a text and were not among the lines found before (by line number and
     * content), so that a comparison cannot fail if the log is rotated in between.
     */
    protected static List<String> newServerLogLines(String domain, String text, List<String> before) throws Exception {
        final Set<String> earlier = new HashSet<>(before);
        return serverLogLinesContaining(domain, text).stream().filter(line -> !earlier.contains(line)).toList();
    }

    /**
     * Waits until a server's log has a line that contains each of the given texts and was not among the lines found
     * before.
     *
     * @param before the lines that contained the first text before (see {@link FederatedTestEnvironment#serverLogLinesContaining})
     * @return the first such line, or empty if none appeared in time
     */
    protected static Optional<String> awaitNewServerLogLine(String domain, List<String> before, Duration timeout, String text,
                                                            String... alsoContaining) throws Exception {
        final AtomicReference<String> found = new AtomicReference<>();
        final Instant deadline = Instant.now().plus(timeout);
        while (true) {
            newServerLogLines(domain, text, before).stream()
                    .filter(line -> List.of(alsoContaining).stream().allMatch(line::contains))
                    .findFirst()
                    .ifPresent(found::set);
            if (found.get() != null || !Instant.now().isBefore(deadline)) {
                return Optional.ofNullable(found.get());
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    /**
     * Waits until a server's log has a new line that contains each of the given texts and is not a dump of a stanza (it
     * contains no '<'). A server at the log level of the tests also writes every stanza that it sends or receives; such
     * a line names the rooms of a stanza without saying what a room did.
     *
     * Tests use this to find the line in which a server says that one room asked another to join it, by the names of
     * the two rooms (and of the occupant whose join caused it, where it says), so that they do not depend on the exact
     * wording of that line.
     *
     * @param before the lines that contained the first text before (see {@link FederatedTestEnvironment#serverLogLinesContaining})
     * @return the first such line, or empty if none appeared in time
     */
    protected static Optional<String> awaitNewServerLogStatement(String domain, List<String> before, Duration timeout, String text,
                                                                 String... alsoContaining) throws Exception {
        final AtomicReference<String> found = new AtomicReference<>();
        final Instant deadline = Instant.now().plus(timeout);
        while (true) {
            newServerLogLines(domain, text, before).stream()
                    .filter(line -> !line.contains("<"))
                    .filter(line -> List.of(alsoContaining).stream().allMatch(line::contains))
                    .findFirst()
                    .ifPresent(found::set);
            if (found.get() != null || !Instant.now().isBefore(deadline)) {
                return Optional.ofNullable(found.get());
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    /**
     * A step of restoring the environment after a test, which may throw.
     */
    protected interface Step {
        void run() throws Exception;
    }

    /**
     * Runs a step of restoring the environment, recording rather than throwing what goes wrong, so that the steps after
     * it are still attempted.
     */
    protected static void attempt(List<Exception> problems, Step step) {
        try {
            step.run();
        } catch (Exception e) {
            logger.error("A step of restoring the environment failed.", e);
            problems.add(e);
        }
    }

    /**
     * Leaves the link between the servers as the next test expects to find it, whatever a test did to it, recording
     * rather than throwing what goes wrong (see {@link #attempt}). Every class that changes the relay or the servers
     * calls it last in its teardown, once a held relay has been released ({@link FederatedTestEnvironment#releaseRelayed})
     * and a stopped server started again:
     *
     * 1. the relay relays again, with no toxics and no link conditions;
     * 2. every server-to-server session of each server is closed in its admin console, which ends it without resumption
     *    (with Stream Management, a session whose connection merely breaks is detached and resumed, and its attempts to
     *    resume would cross the next test's link);
     * 3. every connection through the relay is broken, so that none that a test slowed or held carries anything more;
     * 4. it waits until the relay reports every proxy enabled and clean, and each server reaches the other: a ping from a
     *    user of each server to the other server's domain is answered, over new sessions.
     *
     * It does not wait for the servers to list no sessions: a server can open a new session at once after the close, to
     * send again what it still held, and that session is as good as any for the next test.
     */
    protected static void restoreServerToServer(final List<Exception> problems) {
        if (isRelay()) {
            attempt(problems, FederatedTestEnvironment::restoreRelay);
            attempt(problems, FederatedTestEnvironment::clearLinkConditions);
        }
        attempt(problems, () -> {
            CONSOLE_1.closeServerSessions();
            CONSOLE_2.closeServerSessions();
        });
        if (isRelay()) {
            attempt(problems, FederatedTestEnvironment::breakRelayedConnections);
        }
        attempt(problems, BaseFmucIT::awaitServersReachEachOther);
    }

    /**
     * Waits until the relay reports every server-to-server proxy enabled and without toxics (where the servers reach
     * each other through it), and a ping from a user of each server to the other server's domain is answered.
     *
     * @throws IllegalStateException if that does not happen within {@link #SERVERS_REACH_EACH_OTHER_TIMEOUT}
     */
    protected static void awaitServersReachEachOther() throws Exception {
        final Instant deadline = Instant.now().plus(SERVERS_REACH_EACH_OTHER_TIMEOUT);
        if (isRelay() && !await(() -> relayProblems() == null, SERVERS_REACH_EACH_OTHER_TIMEOUT)) {
            throw new IllegalStateException("The relay was not left with every server-to-server proxy enabled and clean: " + relayProblems());
        }
        awaitReaches(XMPP1_PORT, XMPP1_DOMAIN, XMPP2_DOMAIN, deadline);
        awaitReaches(XMPP2_PORT, XMPP2_DOMAIN, XMPP1_DOMAIN, deadline);
    }

    /**
     * Pings the other server's domain as the administrator of a server, until a ping is answered or the deadline passes.
     */
    private static void awaitReaches(final int port, final String domain, final String other, final Instant deadline) throws Exception {
        final XMPPTCPConnection connection = new XMPPTCPConnection(XMPPTCPConnectionConfiguration.builder()
                .setHost("localhost").setPort(port).setXmppDomain(domain).setUsernameAndPassword(ADMIN, ADMIN_PASSWORD)
                .setSecurityMode(XMPPTCPConnectionConfiguration.SecurityMode.disabled).setConnectTimeout(5000).build());
        try {
            connection.connect();
            connection.login();
            final PingManager pings = PingManager.getInstanceFor(connection);
            boolean answered = false;
            int attempts = 0;
            while (!answered && Instant.now().isBefore(deadline)) {
                attempts++;
                try {
                    answered = pings.ping(JidCreate.domainBareFrom(other), PING_TIMEOUT.toMillis());
                } catch (SmackException.NoResponseException e) {
                    answered = false;
                }
                if (!answered) {
                    logger.info("{} does not reach {} yet (ping {} unanswered or refused).", domain, other, attempts);
                    Thread.sleep(PROBE_INTERVAL.toMillis());
                }
            }
            if (!answered) {
                throw new IllegalStateException(domain + " did not reach " + other + " within " + SERVERS_REACH_EACH_OTHER_TIMEOUT.toSeconds()
                        + " s after the teardown (" + attempts + " pings unanswered or refused).");
            }
            logger.info("{} reaches {} again (ping {} answered).", domain, other, attempts);
        } finally {
            if (connection.isConnected()) {
                connection.disconnect();
            }
        }
    }

    /**
     * Throws the problems that {@link #attempt} recorded, if there were any.
     */
    protected static void throwIfAny(List<Exception> problems) {
        if (!problems.isEmpty()) {
            final IllegalStateException failure = new IllegalStateException("Could not restore the environment after the test.");
            problems.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    /**
     * A user in a room, and what the user has received from the room since just before joining.
     */
    protected static final class Occupant {
        final AbstractXMPPConnection connection;
        final MultiUserChat room;
        final String nickname;
        final List<Message> received = Collections.synchronizedList(new ArrayList<>());
        final List<Presence> presences = Collections.synchronizedList(new ArrayList<>());
        final List<String> subjects = Collections.synchronizedList(new ArrayList<>());
        // Every error message and error presence that the user's connection received, from any address.
        final List<Stanza> errors = Collections.synchronizedList(new ArrayList<>());

        Occupant(AbstractXMPPConnection connection, MultiUserChat room, String nickname) {
            this.connection = connection;
            this.room = room;
            this.nickname = nickname;
        }

        /**
         * Waits until a message with the given body has been seen, or the timeout passes.
         *
         * @return the message, or empty if it was not seen in time
         */
        Optional<Message> awaitBody(String body, Duration timeout) throws InterruptedException {
            final AtomicReference<Message> found = new AtomicReference<>();
            await(() -> {
                synchronized (received) {
                    received.stream().filter(message -> body.equals(message.getBody())).findFirst().ifPresent(found::set);
                }
                return found.get() != null;
            }, timeout);
            return Optional.ofNullable(found.get());
        }

        /**
         * Whether a message with the given body has been seen.
         */
        boolean hasBody(String body) {
            synchronized (received) {
                return received.stream().anyMatch(message -> body.equals(message.getBody()));
            }
        }

        /**
         * The address of an occupant of this user's room, by nickname.
         */
        EntityFullJid occupantAddress(String nickname) throws Exception {
            return JidCreate.entityFullFrom(room.getRoom(), Resourcepart.from(nickname));
        }

        /**
         * Whether this user sees an occupant with the given nickname in the room (the room's occupant list as the
         * user's client holds it).
         */
        boolean seesOccupant(String nickname) throws Exception {
            return room.getOccupants().contains(occupantAddress(nickname));
        }

        /**
         * Waits until this user sees, or no longer sees, an occupant with the given nickname in the room.
         *
         * @return whether that happened in time
         */
        boolean awaitOccupant(String nickname, boolean present, Duration timeout) throws Exception {
            final EntityFullJid address = occupantAddress(nickname);
            return await(() -> room.getOccupants().contains(address) == present, timeout);
        }

        /**
         * Waits until the latest presence that this user's client holds for an occupant matches a condition.
         *
         * @return whether that happened in time
         */
        boolean awaitOccupantPresence(String nickname, Predicate<Presence> condition, Duration timeout) throws Exception {
            final EntityFullJid address = occupantAddress(nickname);
            return await(() -> {
                final Presence presence = room.getOccupantPresence(address);
                return presence != null && condition.test(presence);
            }, timeout);
        }

        /**
         * Waits until the subject of the room, as this user's client holds it, is the given subject.
         *
         * @return whether that happened in time
         */
        boolean awaitSubject(String subject, Duration timeout) throws InterruptedException {
            return await(() -> subject.equals(room.getSubject()), timeout);
        }

        /**
         * The nicknames of the occupants that this user sees in the room, for failure messages.
         */
        String describeOccupants() {
            return room.getOccupants().stream()
                    .map(address -> address.getResourceOrEmpty().toString())
                    .sorted()
                    .collect(Collectors.joining(", ", "[", "]"));
        }

        /**
         * The error stanzas that this user's connection received, for failure messages.
         */
        String describeErrors() {
            synchronized (errors) {
                return errors.stream().map(stanza -> stanza.toXML().toString()).collect(Collectors.joining(", ", "[", "]"));
            }
        }

        /**
         * The presences that this user received from an occupant, as mode and status, for failure messages.
         */
        String describePresencesOf(String nickname) {
            synchronized (presences) {
                return presences.stream()
                        .filter(presence -> nickname.equals(presence.getFrom().getResourceOrEmpty().toString()))
                        .map(presence -> presence.getType() + (presence.getType() == Presence.Type.available
                                ? "/" + presence.getMode() + (presence.getStatus() != null ? " '" + presence.getStatus() + "'" : "")
                                : ""))
                        .collect(Collectors.joining(", ", "[", "]"));
            }
        }

        /**
         * The subjects that this user received from the room, in order, for failure messages.
         */
        String describeSubjects() {
            synchronized (subjects) {
                return subjects.stream().map(subject -> "'" + subject + "'").collect(Collectors.joining(", ", "[", "]"));
            }
        }
    }
}

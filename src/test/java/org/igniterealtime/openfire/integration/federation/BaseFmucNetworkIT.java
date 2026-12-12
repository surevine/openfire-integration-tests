package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.FmucMetrics.Metric;
import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MultiUserChat;
import org.jivesoftware.smackx.muc.MultiUserChatManager;
import org.jivesoftware.smackx.xdata.form.FillableForm;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.TestInfo;
import org.jxmpp.jid.impl.JidCreate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class for the scenarios that measure FMUC over an impaired link between the servers. It extends {@link BaseFmucIT}
 * (the federated rooms, {@code join}, {@code awaitFederation}, and users who leave after each test) and adds what a
 * measurement needs:
 *
 * <ul>
 * <li>link conditions per test ({@link #setConditions}), cleared after it, with the scenario's tests skipped where the
 * conditions need netem and the Docker host has none;</li>
 * <li>a capture of the link over a period ({@link #startWindow}, {@link Window#end()}), which gives the units of the
 * stanzas that crossed (where server-to-server TLS is off; with it on, only the bytes the link carried), and the
 * packets that the link dropped and the bytes it carried again;</li>
 * <li>marked messages and status changes, sent by an occupant and timed when an occupant on the other side receives them
 * ({@link #watch}, {@link #sendMessage}, {@link #sendStatus}, {@link #awaitSeen}), also by and at an occupant of a room
 * of the published-XEP reference node ({@link PublishedXepNode}) in place of the far server;</li>
 * <li>a count of the times that the servers logged an interruption of federation ({@link #federationInterruptions()});</li>
 * <li>recording the outcome in the results file ({@link #record}, {@link #recordDelivery}, {@link #recordWindow},
 * {@link #recordOccupantChanges}), one row per metric, see {@link FmucMetrics}.</li>
 * </ul>
 *
 * A scenario is a test method: join occupants, {@link #awaitFederation} and {@link #watch} the receivers, set the
 * conditions, open a window, send, wait, close the window, record. Nothing is asserted by the base class; a scenario
 * asserts what it must guarantee, and records the rest.
 *
 * Tagged {@code fmuc-network}: only the Maven profile {@code fmuc-network} runs these classes (a subclass inherits the tag,
 * though it should state it too). Between tests the rooms hold what earlier tests left, as in {@link BaseFmucIT}; the text
 * that a test sends starts with {@link #prefix}, and every marked message and status carries a key of its own.
 */
@Tag("fmuc-network")
public abstract class BaseFmucNetworkIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(BaseFmucNetworkIT.class);

    // The log lines in which a server says that federation with another was interrupted (FMUCHandler): a failed link,
    // a join request that failed, and a federation given up because the link timeout passed. A line that contains a stanza
    // is a dump, not a statement. (A federation that ends because its last occupant left is not an interruption.)
    private static final List<String> INTERRUPTION_TEXTS = List.of("The link to '", "The join request to '", "The link timeout passed");

    // The run's header, the same for every row of the run.
    private static final FmucMetrics.RunHeader RUN_HEADER = FmucMetrics.RunHeader.ofEnvironment();

    private String scenario;
    private LinkConditions conditionsTowardsFirst = LinkConditions.NONE;
    private LinkConditions conditionsTowardsSecond = LinkConditions.NONE;
    private final List<Window> openWindows = new ArrayList<>();
    private final List<Watch> watches = new ArrayList<>();
    private int captureNumber;
    private final List<RoomOfAServer> roomsWithRaisedLimit = new ArrayList<>();
    private final java.util.concurrent.atomic.AtomicInteger keyNumber = new java.util.concurrent.atomic.AtomicInteger();

    // The number that makes a key unique within the test. A key ends in a full stop, so that no key is contained in another
    // ("m1." is not in "m10.") when the capture's stanzas are searched for it.
    private int nextKeyNumber() {
        return keyNumber.incrementAndGet();
    }

    // Openfire's default limit of occupants of a room, which the rooms of the environment have.
    protected static final int DEFAULT_OCCUPANT_LIMIT = 30;

    private record RoomOfAServer(int port, String domain, String room) {
    }

    /**
     * Raises the limit of occupants of a room (30 by default, which a room of 50 occupants exceeds) by the room's
     * configuration form, as its owner (the administrator) would, and sets it back after the test.
     */
    protected void raiseOccupantLimit(final int port, final String domain, final String room, final int limit) throws Exception {
        roomsWithRaisedLimit.add(new RoomOfAServer(port, domain, room));
        setOccupantLimit(port, domain, room, limit);
    }

    private void setOccupantLimit(final int port, final String domain, final String room, final int limit) throws Exception {
        final AbstractXMPPConnection owner = connect(port, domain, "admin", ADMIN_PASSWORD);
        final MultiUserChat muc = MultiUserChatManager.getInstanceFor(owner).getMultiUserChat(JidCreate.entityBareFrom(room));
        final FillableForm form = muc.getConfigurationForm().getFillableForm();
        form.setAnswer("muc#roomconfig_maxusers", Integer.toString(limit));
        muc.sendConfigurationForm(form);
    }

    /**
     * The name of the running scenario, for the results file: the test's class and method.
     */
    protected String scenario() {
        return scenario;
    }

    @BeforeEach
    void requireTheRelay(final TestInfo testInfo) {
        Assumptions.assumeTrue(isRelay(), "The servers do not reach each other through the relay in this run");
        scenario = getClass().getSimpleName() + "." + testInfo.getTestMethod().orElseThrow().getName();
    }

    /**
     * Ends what a test left running: windows still open, and the link conditions. Runs before the base class has the
     * users leave, so that they leave over a healthy link.
     */
    @AfterEach
    void endWindowsAndClearConditions() throws Exception {
        try {
            for (final Window window : List.copyOf(openWindows)) {
                try {
                    window.end();
                } catch (Exception e) {
                    logger.warn("Could not end the capture {} of {}.", window.name, scenario, e);
                }
            }
        } finally {
            if (isRelay()) {
                restoreRelay();
                clearLinkConditions();
            }
            for (final RoomOfAServer room : List.copyOf(roomsWithRaisedLimit)) {
                try {
                    setOccupantLimit(room.port(), room.domain(), room.room(), DEFAULT_OCCUPANT_LIMIT);
                } catch (Exception e) {
                    logger.warn("Could not set the occupant limit of {} back to {}.", room.room(), DEFAULT_OCCUPANT_LIMIT, e);
                }
            }
            roomsWithRaisedLimit.clear();
        }
    }

    // ---- Link conditions ----

    /**
     * Sets the same conditions on both directions of the link. The test is skipped where they need netem and the
     * Docker host has none.
     */
    protected void setConditions(final LinkConditions conditions) throws Exception {
        setConditions(conditions, conditions);
    }

    /**
     * Sets the conditions of each direction of the link (what reaches the first server, what reaches the second). The
     * test is skipped where they need netem and the Docker host has none.
     */
    protected void setConditions(final LinkConditions towardsFirst, final LinkConditions towardsSecond) throws Exception {
        if (towardsFirst.needsNetem() || towardsSecond.needsNetem()) {
            Assumptions.assumeTrue(isNetemAvailable(), "The conditions need netem, which the Docker host does not provide");
        }
        setLinkConditions(towardsFirst, towardsSecond);
        conditionsTowardsFirst = towardsFirst;
        conditionsTowardsSecond = towardsSecond;
    }

    /**
     * The conditions as the results file names them: one set where both directions have the same, otherwise both.
     */
    protected String conditionsLabel() {
        return conditionsTowardsFirst.equals(conditionsTowardsSecond) ? conditionsTowardsFirst.toString()
                : "towards " + XMPP1_DOMAIN + ": " + conditionsTowardsFirst + "; towards " + XMPP2_DOMAIN + ": " + conditionsTowardsSecond;
    }

    // ---- A window of the link ----

    /**
     * Starts capturing the link, and reading netem's counters, for a period. End it with {@link Window#end()} (any
     * window still open at the end of the test is ended).
     *
     * @param name what the period is, such as "messages" or "join"; part of the capture's file name
     */
    protected Window startWindow(final String name) throws Exception {
        final Window window = new Window(name, LinkCapture.start(scenario + "." + name + "." + (++captureNumber)), currentNetemDrops());
        openWindows.add(window);
        return window;
    }

    private long currentNetemDrops() throws Exception {
        long dropped = 0;
        if (conditionsTowardsFirst.needsNetem() || conditionsTowardsSecond.needsNetem()) {
            dropped += netemStatistics(XMPP1_DOMAIN).dropped() + netemStatistics(XMPP2_DOMAIN).dropped();
        }
        return dropped;
    }

    /**
     * A period of capturing the link.
     */
    protected final class Window {
        private final String name;
        private final LinkCapture capture;
        private final long droppedBefore;
        private boolean ended;

        private Window(final String name, final LinkCapture capture, final long droppedBefore) {
            this.name = name;
            this.capture = capture;
            this.droppedBefore = droppedBefore;
        }

        /**
         * Stops the capture and reads it, and netem's counters.
         */
        public Outcome end() throws Exception {
            if (ended) {
                throw new IllegalStateException("The window " + name + " has ended.");
            }
            ended = true;
            openWindows.remove(this);
            // Let the servers acknowledge the last bytes, so that a retransmission still to come is in the capture.
            Thread.sleep(Duration.ofMillis(500).toMillis());
            final long dropped = currentNetemDrops() - droppedBefore;
            final LinkCapture.Result result = capture.stop();
            final List<LinkCapture.Unit> units = new ArrayList<>();
            long retransmitted = 0;
            long outOfOrder = 0;
            long streamBytes = 0;
            for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
                units.addAll(result.unitsTowards(domain));
                streamBytes += result.payloadBytesTowards(domain);
                for (final LinkCapture.Flow flow : result.towards(domain)) {
                    retransmitted += flow.retransmittedBytes();
                    outOfOrder += flow.outOfOrderSegments();
                }
            }
            return new Outcome(name, units, dropped, retransmitted, outOfOrder, streamBytes);
        }
    }

    /**
     * What a window saw of the link.
     *
     * @param name               the window's name
     * @param units              the units of the XML streams that the relay passed on, towards both servers (none where
     *                           server-to-server connections are encrypted)
     * @param packetsDropped     the packets that netem dropped in the period (loss, down periods, queue overflow on a narrow
     *                           link; packets, not stanzas)
     * @param retransmittedBytes the bytes of the streams that the capture saw more than once (not stanzas)
     * @param outOfOrderSegments the segments that arrived below the highest sequence number already seen
     * @param streamBytes        the bytes of the streams that the relay passed on towards both servers, each counted once,
     *                           whatever they held
     */
    protected record Outcome(String name, List<LinkCapture.Unit> units, long packetsDropped, long retransmittedBytes, long outOfOrderSegments,
                             long streamBytes) {
    }

    // ---- Marked messages and status changes ----

    /**
     * What an occupant's client sees of the room, with the time of each sight, from {@link #watch(Occupant)} on.
     */
    protected static final class Watch {
        final Occupant occupant;
        // For each key (the start of a body or status that a sender made), every time a client saw it.
        final Map<String, List<Instant>> bodies = new ConcurrentHashMap<>();
        final Map<String, List<Instant>> statuses = new ConcurrentHashMap<>();
        // Every presence from another occupant, as available or unavailable, in order.
        final List<FmucMetrics.PresenceEvent> presences = Collections.synchronizedList(new ArrayList<>());
        // For each message key, the place of its first sight among all the message sights of this watch (1 for the
        // first). A client's listener is called in the order in which its stanzas arrive, so this is the order in which
        // the client was shown the messages, which the times of the sights give only to the clock's resolution.
        private final Map<String, Long> firstSight = new ConcurrentHashMap<>();
        private long sights;

        Watch(final Occupant occupant) {
            this.occupant = occupant;
        }

        synchronized void sawBody(final String key, final Instant at) {
            bodies.computeIfAbsent(key, k -> Collections.synchronizedList(new ArrayList<>())).add(at);
            firstSight.putIfAbsent(key, ++sights);
        }

        /**
         * Asserts that one sender's messages were first seen here in the order in which they were sent, for each sender
         * of the given messages: the messages that a sender sent, across all the given groups, ordered by when they were
         * sent, have first sights in that order. A message not seen is left out (what a scenario asserts of loss is
         * asserted separately), and a message shown twice counts by its first sight.
         *
         * @param what     what the messages are, for the failure message
         * @param messages the messages, in groups as the scenario sent them; a message sent by a node is attributed to the
         *                 node's occupant by nickname
         */
        void assertOrderPerSender(final String what, final Sent... messages) {
            final Map<String, List<Sent.Said>> bySender = new LinkedHashMap<>();
            for (final Sent sent : messages) {
                for (final Sent.Said said : sent.said()) {
                    bySender.computeIfAbsent(said.sender(), sender -> new ArrayList<>()).add(said);
                }
            }
            final List<String> outOfOrder = new ArrayList<>();
            for (final Map.Entry<String, List<Sent.Said>> sender : bySender.entrySet()) {
                final List<Sent.Said> inSendOrder = sender.getValue().stream().sorted(java.util.Comparator.comparingInt(Sent.Said::number)).toList();
                // The latest first sight so far among the messages sent before, and which message it was.
                long latestSight = 0;
                String latestKey = null;
                final List<String> ofThisSender = new ArrayList<>();
                for (final Sent.Said said : inSendOrder) {
                    final Long sight = firstSight.get(said.key());
                    if (sight == null) {
                        continue;
                    }
                    if (sight < latestSight) {
                        ofThisSender.add(said.key() + " was shown (sight " + sight + ") before " + latestKey + " (sight " + latestSight + "), which was sent earlier");
                    } else {
                        latestSight = sight;
                        latestKey = said.key();
                    }
                }
                if (!ofThisSender.isEmpty()) {
                    outOfOrder.add("sender " + sender.getKey() + ": " + String.join(", ", ofThisSender) + "; in the order sent: " + describe(inSendOrder));
                }
            }
            Assertions.assertTrue(outOfOrder.isEmpty(), "One sender's " + what + " must be shown in the order in which they were sent; "
                    + "a message sent later was shown before one sent earlier: " + String.join("; ", outOfOrder));
        }

        private String describe(final List<Sent.Said> inSendOrder) {
            final StringBuilder text = new StringBuilder("[");
            for (final Sent.Said said : inSendOrder) {
                if (text.length() > 1) {
                    text.append(", ");
                }
                final List<Instant> seen = bodies.get(said.key());
                text.append(said.key()).append(" sent ").append(said.at()).append(", first seen ")
                        .append(seen == null || seen.isEmpty() ? "never" : seen.get(0) + " (sight " + firstSight.get(said.key()) + ")");
            }
            return text.append("]").toString();
        }
    }

    /**
     * Starts timing what an occupant sees: messages by their key and status changes by their key, and who leaves and
     * comes back. Watch the receivers before the senders send.
     */
    protected Watch watch(final Occupant occupant) {
        final Watch watch = new Watch(occupant);
        occupant.room.addMessageListener(message -> {
            final Instant now = Instant.now();
            if (message.getBody() != null) {
                watch.sawBody(keyOf(message.getBody()), now);
            }
        });
        occupant.connection.addStanzaListener(stanza -> {
            final Presence presence = (Presence) stanza;
            final Instant now = Instant.now();
            final String nickname = presence.getFrom().getResourceOrEmpty().toString();
            if (nickname.equals(occupant.nickname) || nickname.isEmpty() || presence.getType() == Presence.Type.error) {
                return;
            }
            watch.presences.add(new FmucMetrics.PresenceEvent(nickname, presence.getType() == Presence.Type.available));
            if (presence.getStatus() != null) {
                watch.statuses.computeIfAbsent(keyOf(presence.getStatus()), key -> Collections.synchronizedList(new ArrayList<>())).add(now);
            }
        }, stanza -> stanza instanceof Presence presence && presence.getFrom() != null
                && presence.getFrom().asBareJid().equals(occupant.room.getRoom()));
        watches.add(watch);
        return watch;
    }

    /**
     * Starts timing what the occupants of a room of the published-XEP reference node see, as {@link #watch(Occupant)}
     * does for a client: the messages that reach the room from the other room (history included, so that history sent
     * again counts as shown twice), status changes and leaves of the other room's occupants. It lets a scenario put the
     * reference node in place of the far server: the node is an external component of the second server, so its
     * traffic with a room on the first server crosses the link.
     */
    protected Watch watch(final PublishedXepNode node) {
        final Watch watch = new Watch(null);
        node.addListener(new PublishedXepNode.Listener() {
            @Override
            public void message(final PublishedXepNode.Delivery delivery) {
                if (delivery.privateTo() == null) {
                    watch.sawBody(keyOf(delivery.body()), delivery.at());
                }
            }

            @Override
            public void presence(final PublishedXepNode.PresenceChange change) {
                watch.presences.add(new FmucMetrics.PresenceEvent(change.nickname(), change.available()));
                if (change.status() != null) {
                    watch.statuses.computeIfAbsent(keyOf(change.status()), key -> Collections.synchronizedList(new ArrayList<>())).add(change.at());
                }
            }
        });
        watches.add(watch);
        return watch;
    }

    // The key of a text: its first word (keys have no spaces).
    private static String keyOf(final String text) {
        final int space = text.indexOf(' ');
        return space < 0 ? text : text.substring(0, space);
    }

    /**
     * What a sender sent, and when: the keys, in order, with the time just before each was sent.
     */
    protected static final class Sent {
        final Map<String, Instant> at = Collections.synchronizedMap(new LinkedHashMap<>());
        private final List<Said> said = Collections.synchronizedList(new ArrayList<>());

        /**
         * One message or status change: its key, who sent it, the number that orders it among everything the test
         * sent, and when.
         */
        record Said(String key, String sender, int number, Instant at) {
        }

        /** The keys, in the order sent. */
        public List<String> keys() {
            synchronized (at) {
                return List.copyOf(at.keySet());
            }
        }

        /** What was sent, in the order sent, with its sender. */
        List<Said> said() {
            synchronized (said) {
                return List.copyOf(said);
            }
        }

        void note(final String key, final String sender, final int number) {
            final Instant now = Instant.now();
            at.put(key, now);
            said.add(new Said(key, sender, number, now));
        }
    }

    /**
     * Sends a message in the sender's room with a key of its own, a body that starts with the key and the run's
     * {@link #prefix} and a number, optionally padded to a body of the given size.
     *
     * @param sender the sender
     * @param sent   where to note the key and the time
     * @param size   the number of characters of the body, or 0 for the shortest
     * @return the key
     */
    protected String sendMessage(final Occupant sender, final Sent sent, final int size) throws Exception {
        final int number = nextKeyNumber();
        final String key = prefix + "m" + number + ".";
        sent.note(key, sender.room.getRoom() + "/" + sender.nickname, number);
        sender.room.sendMessage(markedBody(key, size));
        return key;
    }

    /**
     * As {@link #sendMessage(Occupant, Sent, int)}, from a local occupant of a room of the published-XEP reference node.
     */
    protected String sendMessage(final PublishedXepNode node, final String nickname, final Sent sent, final int size) throws Exception {
        final int number = nextKeyNumber();
        final String key = prefix + "m" + number + ".";
        sent.note(key, node.address() + "/" + nickname, number);
        node.say(nickname, markedBody(key, size));
        return key;
    }

    private static String markedBody(final String key, final int size) {
        String body = key + " message";
        if (size > body.length()) {
            body += "x".repeat(size - body.length());
        }
        return body;
    }

    /**
     * Changes the sender's status in its room, with a key of its own (the status text starts with the key).
     *
     * @return the key
     */
    protected String sendStatus(final Occupant sender, final Sent sent) throws Exception {
        final int number = nextKeyNumber();
        final String key = prefix + "s" + number + ".";
        sent.note(key, sender.room.getRoom() + "/" + sender.nickname, number);
        sender.room.changeAvailabilityStatus(key + " status", Presence.Mode.available);
        return key;
    }

    /**
     * As {@link #sendStatus(Occupant, Sent)}, for a local occupant of a room of the published-XEP reference node.
     */
    protected String sendStatus(final PublishedXepNode node, final String nickname, final Sent sent) throws Exception {
        final int number = nextKeyNumber();
        final String key = prefix + "s" + number + ".";
        sent.note(key, node.address() + "/" + nickname, number);
        node.setStatus(nickname, null, key + " status");
        return key;
    }

    /**
     * Waits until every key that was sent has been seen by a watcher once, or the timeout passes (a lost message is
     * therefore a wait for the whole timeout).
     *
     * @param statuses whether the keys are status changes (otherwise messages)
     * @return whether every key was seen
     */
    protected boolean awaitSeen(final Watch watch, final Sent sent, final boolean statuses, final Duration timeout) throws InterruptedException {
        final Map<String, List<Instant>> seen = statuses ? watch.statuses : watch.bodies;
        return await(() -> seen.keySet().containsAll(sent.keys()), timeout);
    }

    /**
     * Sends marked messages one after another and waits for every one to be seen, or the timeout passes. Nothing is
     * thrown for a message that does not arrive: that is a measurement.
     */
    protected Sent sendMessagesAndAwait(final Occupant sender, final Watch receiver, final int count, final Duration interval,
                                        final Duration timeout) throws Exception {
        final Sent sent = new Sent();
        for (int i = 0; i < count; i++) {
            sendMessage(sender, sent, 0);
            Thread.sleep(interval.toMillis());
        }
        awaitSeen(receiver, sent, false, timeout);
        return sent;
    }

    /**
     * Restores the link after {@link FederatedTestEnvironment#cutRelay()}, and returns when it was.
     */
    protected Instant restoreLink() throws IOException {
        restoreRelay();
        return Instant.now();
    }

    /**
     * Sends a marked status change every interval until a watcher has seen one sent after a time, or the timeout passes,
     * and returns the recovery time from then (see {@link FmucMetrics#recoveryTime}). A status change is the probe because
     * a room keeps no history of it, so the probes do not take the places of the messages that a repair brings across.
     *
     * @param since when the link was restored
     */
    protected Optional<Duration> awaitRecovery(final Occupant sender, final Watch receiver, final Instant since, final Duration interval,
                                               final Duration timeout) throws Exception {
        final Sent probes = new Sent();
        final Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            sendStatus(sender, probes);
            Thread.sleep(interval.toMillis());
            final Optional<Duration> recovery = FmucMetrics.recoveryTime(since, probes.at, receiver.statuses);
            if (recovery.isPresent()) {
                return recovery;
            }
        }
        return FmucMetrics.recoveryTime(since, probes.at, receiver.statuses);
    }

    // ---- Interruptions found in the servers' logs ----

    /**
     * The lines of both servers' logs in which a server says that federation was interrupted: take the count before the
     * period and after, and the difference is what happened in it.
     */
    protected static int federationInterruptions() throws Exception {
        int count = 0;
        for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            final java.util.Set<String> lines = new java.util.HashSet<>();
            for (final String text : INTERRUPTION_TEXTS) {
                serverLogLinesContaining(domain, text).stream().filter(line -> !line.contains("<")).forEach(lines::add);
            }
            count += lines.size();
        }
        return count;
    }

    // ---- Recording ----

    /**
     * The results file of the run, in its log directory, next to the captures.
     */
    protected static Path metricsFile() {
        return Path.of(System.getProperty(LOG_DIRECTORY_PROPERTY, ".")).toAbsolutePath().resolve(FmucMetrics.FILE_NAME);
    }

    /**
     * Records metrics of this scenario in the results file.
     *
     * @param configuration what this scenario varies, such as "2 rooms"; empty if nothing
     * @param values        the value of each metric (NaN where it could not be measured); a value attributed to stanzas
     *                      is recorded as NaN where server-to-server connections are encrypted
     */
    protected void record(final String configuration, final Map<Metric, Double> values) throws IOException {
        final List<FmucMetrics.Row> rows = new ArrayList<>();
        values.forEach((metric, value) -> rows.add(new FmucMetrics.Row(scenario, configuration, conditionsLabel(), metric,
                FmucMetrics.valueFor(RUN_HEADER, metric, value))));
        FmucMetrics.append(metricsFile(), RUN_HEADER, rows);
        logger.info("Recorded for {} ({}), {}: {}", scenario, configuration, conditionsLabel(), values);
    }

    /**
     * Records what happened to the messages that a scenario sent: how many, lost, shown twice, and the delay to their
     * first sight (the metrics are named for messages whichever kind was sent).
     */
    protected void recordDelivery(final String configuration, final Sent sent, final Watch receiver) throws IOException {
        recordDelivery(configuration, sent, receiver, false);
    }

    /**
     * As {@link #recordDelivery(String, Sent, Watch)}, for status changes when {@code statuses} is true.
     */
    protected void recordDelivery(final String configuration, final Sent sent, final Watch receiver, final boolean statuses) throws IOException {
        final FmucMetrics.Delivery delivery = FmucMetrics.delivery(sent.at, statuses ? receiver.statuses : receiver.bodies);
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
     * Records what a window saw of the link: the link-level counts, and the bytes per message and per status change for
     * the keys given (leave a list empty if the window held none).
     */
    protected void recordWindow(final String configuration, final Outcome outcome, final List<String> messageKeys, final List<String> statusKeys)
            throws IOException {
        final Map<Metric, Double> values = new LinkedHashMap<>();
        if (!messageKeys.isEmpty()) {
            values.put(Metric.BYTES_PER_MESSAGE, FmucMetrics.bytesPerOperation(outcome.units(), messageKeys));
        }
        if (!statusKeys.isEmpty()) {
            values.put(Metric.BYTES_PER_STATUS_CHANGE, FmucMetrics.bytesPerOperation(outcome.units(), statusKeys));
        }
        values.put(Metric.LINK_BYTES, (double) outcome.streamBytes());
        values.put(Metric.LINK_PACKETS_DROPPED, (double) outcome.packetsDropped());
        values.put(Metric.LINK_RETRANSMITTED_BYTES, (double) outcome.retransmittedBytes());
        values.put(Metric.LINK_OUT_OF_ORDER_SEGMENTS, (double) outcome.outOfOrderSegments());
        record(configuration, values);
    }

    /**
     * Records the bytes per join, or per catch-up, of a window that held only those operations.
     *
     * @param metric     {@link Metric#BYTES_PER_JOIN} or {@link Metric#BYTES_PER_CATCH_UP}
     * @param operations how many the window held
     */
    protected void recordOperationBytes(final String configuration, final Metric metric, final Outcome outcome, final int operations) throws IOException {
        record(configuration, Map.of(metric, FmucMetrics.bytesPerOperationInPeriod(outcome.units(), operations)));
    }

    /**
     * Records the times that servers logged an interruption of federation, minus those that the scenario's outages justify.
     *
     * @param before    {@link #federationInterruptions()} before the period
     * @param justified the interruptions that the period's deliberate outages account for (0 where the link stays up)
     */
    protected void recordFalseFailures(final String configuration, final int before, final int justified) throws Exception {
        record(configuration, Map.of(Metric.FALSE_FAILURES, (double) FmucMetrics.falseFailures(federationInterruptions() - before, justified)));
    }

    /**
     * Records the recovery time (empty where no message sent after the restoration was seen).
     */
    protected void recordRecovery(final String configuration, final Optional<Duration> recovery) throws IOException {
        record(configuration, Map.of(Metric.RECOVERY_TIME, recovery.map(duration -> (double) duration.toMillis()).orElse(Double.NaN)));
    }

    /**
     * Records what each watched occupant saw of others leaving and coming back, summed over the watchers.
     */
    protected void recordOccupantChanges(final String configuration) throws IOException {
        int leaves = 0;
        int rejoins = 0;
        for (final Watch watch : watches) {
            final FmucMetrics.OccupantChanges changes = FmucMetrics.occupantChanges(List.copyOf(watch.presences));
            leaves += changes.leaves();
            rejoins += changes.rejoins();
        }
        final Map<Metric, Double> values = new LinkedHashMap<>();
        values.put(Metric.OCCUPANT_LEAVES, (double) leaves);
        values.put(Metric.OCCUPANT_REJOINS, (double) rejoins);
        record(configuration, values);
    }
}

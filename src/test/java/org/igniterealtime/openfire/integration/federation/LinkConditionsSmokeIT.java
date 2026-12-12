package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.filter.StanzaTypeFilter;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smack.tcp.XMPPTCPConnectionConfiguration;
import org.jivesoftware.smackx.ping.packet.Ping;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.jxmpp.jid.impl.JidCreate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Proves the tools that impair and capture the link between the servers, before any test depends on them: each kind of
 * link condition ({@link LinkConditions}) measurably changes the round-trip time over the link, the time to carry a
 * message, or what is lost or reordered on it, in the direction it was set for; and a capture ({@link LinkCapture})
 * counts the same bytes as the relay and finds a stanza in them.
 *
 * Round trips are XMPP pings (XEP-0199) from a user of the first server to the second server, which cross the link once
 * each way. Messages go from a user of one server to a user of the other.
 *
 * Tagged {@code fmuc-network}, which only the Maven profile {@code fmuc-network} runs; it needs the relay between the
 * servers, and netem for every condition but latency (skipped where the Docker host has no netem).
 */
@Tag("fmuc-network")
public class LinkConditionsSmokeIT extends BaseFederationIT {
    private static final Logger logger = LoggerFactory.getLogger(LinkConditionsSmokeIT.class);

    // Time for the first ping to cross the link, which also sets up the connections between the servers.
    private static final Duration WARM_UP_TIMEOUT = Duration.ofSeconds(60);

    // Time for a ping or a message over an impaired link: a slow link, or one that is down for a while.
    private static final Duration ROUND_TRIP_TIMEOUT = Duration.ofSeconds(30);

    // How many round trips a measurement takes.
    private static final int ROUND_TRIPS = 10;

    // The size of the body of the message that measures bandwidth and reordering: many packets.
    private static final int LARGE_BODY = 16 * 1024;

    // How far the bytes that a capture counts may exceed those that the relay counts in the same period: the capture
    // starts before and stops after the relay's counters are read, so it can hold a little more (such as a keepalive).
    private static final long CAPTURE_SLACK_BYTES = 1024;

    // Time for a server to acknowledge the last bytes that the relay passed on to it (TCP may delay an acknowledgement
    // by up to 40 ms on Linux, or 200 ms by the standard).
    private static final Duration ACKNOWLEDGEMENT_WAIT = Duration.ofMillis(500);

    // The length of the UUID at the start of each message body, by which the users' listeners recognise it.
    private static final int BODY_KEY_LENGTH = 36;

    private AbstractXMPPConnection first;
    private AbstractXMPPConnection second;
    private final Map<String, CompletableFuture<Instant>> awaited = new ConcurrentHashMap<>();
    private String testName;

    @BeforeEach
    void connectAndWarmUp(final TestInfo testInfo) throws Exception {
        Assumptions.assumeTrue(isRelay(), "The servers do not reach each other through the relay in this run");
        testName = getClass().getSimpleName() + "." + testInfo.getTestMethod().orElseThrow().getName();
        clearLinkConditions();
        first = connect(XMPP1_PORT, XMPP1_DOMAIN, USER_1);
        second = connect(XMPP2_PORT, XMPP2_DOMAIN, USER_3);
        for (final AbstractXMPPConnection connection : List.of(first, second)) {
            connection.addAsyncStanzaListener(stanza -> {
                final String body = ((Message) stanza).getBody();
                if (body != null) {
                    final CompletableFuture<Instant> future = body.length() >= BODY_KEY_LENGTH ? awaited.get(body.substring(0, BODY_KEY_LENGTH)) : null;
                    if (future != null) {
                        future.complete(Instant.now());
                    }
                }
            }, StanzaTypeFilter.MESSAGE);
        }
        roundTrip(WARM_UP_TIMEOUT);
    }

    @AfterEach
    void clearAndDisconnect() throws Exception {
        try {
            if (isRelay()) {
                clearLinkConditions();
            }
        } finally {
            for (final AbstractXMPPConnection connection : new AbstractXMPPConnection[]{first, second}) {
                if (connection != null && connection.isConnected()) {
                    connection.disconnect();
                }
            }
        }
    }

    /**
     * A latency on both directions adds to the round trip once each way.
     */
    @Test
    void latencyAddsToTheRoundTripInEachDirection() throws Exception {
        final Duration before = median(roundTrips(ROUND_TRIPS));

        setLinkConditions(LinkConditions.NONE.withLatency(Duration.ofMillis(200)));
        final Duration after = median(roundTrips(ROUND_TRIPS));

        logger.info("Median round trip without latency {} ms, with 200 ms each way {} ms.", before.toMillis(), after.toMillis());
        Assertions.assertTrue(after.minus(before).toMillis() >= 350, "A latency of 200 ms each way must add about 400 ms to the "
                + "median round trip; it added " + after.minus(before).toMillis() + " ms.");
    }

    /**
     * A latency on one direction adds to the round trip once, so the mapping of directions to the relay's proxies holds.
     */
    @Test
    void latencyTowardsOneServerAddsToTheRoundTripOnce() throws Exception {
        final Duration before = median(roundTrips(ROUND_TRIPS));

        setLinkConditions(LinkConditions.NONE, LinkConditions.NONE.withLatency(Duration.ofMillis(300)));
        final Duration after = median(roundTrips(ROUND_TRIPS));

        final long added = after.minus(before).toMillis();
        logger.info("Median round trip without latency {} ms, with 300 ms towards the second server {} ms.", before.toMillis(), after.toMillis());
        Assertions.assertTrue(added >= 250 && added < 500, "A latency of 300 ms towards the second server only must add about 300 ms "
                + "to the median round trip (not 600 ms, which would mean both directions); it added " + added + " ms.");
    }

    /**
     * Jitter spreads the round trips: the range between the fastest and slowest tenth widens.
     */
    @Test
    void jitterSpreadsTheRoundTrips() throws Exception {
        requireNetem();
        final long before = spread(roundTrips(2 * ROUND_TRIPS));

        setLinkConditions(LinkConditions.NONE.withLatency(Duration.ofMillis(150)).withJitter(Duration.ofMillis(100)));
        final long after = spread(roundTrips(2 * ROUND_TRIPS));

        logger.info("Spread of the round trips (90th less 10th percentile) without jitter {} ms, with 100 ms each way {} ms.", before, after);
        Assertions.assertTrue(after >= before + 60, "Jitter of 100 ms each way must widen the spread of the round trips; it went from "
                + before + " ms to " + after + " ms.");
    }

    /**
     * A bandwidth of 64 kbit/s towards the second server slows a large message to it to about the time its bytes take at
     * that rate.
     */
    @Test
    void bandwidthSlowsALargeMessage() throws Exception {
        requireNetem();
        final Duration before = deliver(first, USER_3 + "@" + XMPP2_DOMAIN, LARGE_BODY);

        setLinkConditions(LinkConditions.NONE, LinkConditions.NONE.withBandwidth(64_000));
        final Duration after = deliver(first, USER_3 + "@" + XMPP2_DOMAIN, LARGE_BODY);

        // 16 KiB at 64 kbit/s takes about two seconds, before the headers.
        logger.info("A message of {} bytes took {} ms without a limit and {} ms at 64 kbit/s.", LARGE_BODY, before.toMillis(), after.toMillis());
        Assertions.assertTrue(after.toMillis() >= 1_500, "A message of " + LARGE_BODY + " bytes must take about two seconds at 64 kbit/s; it took "
                + after.toMillis() + " ms (" + before.toMillis() + " ms without a limit).");
    }

    /**
     * Loss drops packets in both directions, which netem counts, and TCP still carries every ping.
     */
    @Test
    void lossDropsPacketsAndTcpRecovers() throws Exception {
        requireNetem();
        setLinkConditions(LinkConditions.NONE.withLoss(10));

        final List<Duration> roundTrips = roundTrips(3 * ROUND_TRIPS);

        final NetemStatistics towardsFirst = netemStatistics(XMPP1_DOMAIN);
        final NetemStatistics towardsSecond = netemStatistics(XMPP2_DOMAIN);
        logger.info("With 10% loss: towards the first server {}, towards the second {}; round trips {} ms.", towardsFirst, towardsSecond,
                roundTrips.stream().map(Duration::toMillis).toList());
        Assertions.assertAll(
                () -> Assertions.assertEquals(3 * ROUND_TRIPS, roundTrips.size(), "Every ping must be answered over a link with 10% loss"),
                () -> Assertions.assertTrue(towardsFirst.dropped() > 0 && towardsFirst.lossRatio() < 0.3,
                        "netem must drop about 10% of the packets towards the first server: " + towardsFirst),
                () -> Assertions.assertTrue(towardsSecond.dropped() > 0 && towardsSecond.lossRatio() < 0.3,
                        "netem must drop about 10% of the packets towards the second server: " + towardsSecond));
    }

    /**
     * Loss towards one server drops packets in that direction only.
     */
    @Test
    void lossTowardsOneServerDropsOnlyThere() throws Exception {
        requireNetem();
        setLinkConditions(LinkConditions.NONE, LinkConditions.NONE.withLoss(20));

        roundTrips(2 * ROUND_TRIPS);

        final NetemStatistics towardsFirst = netemStatistics(XMPP1_DOMAIN);
        final NetemStatistics towardsSecond = netemStatistics(XMPP2_DOMAIN);
        Assertions.assertAll(
                () -> Assertions.assertTrue(towardsSecond.dropped() > 0, "netem must drop packets towards the second server: " + towardsSecond),
                () -> Assertions.assertTrue(towardsFirst.sentPackets() > 0, "Packets towards the first server must go through netem's "
                        + "class for that direction, or the filters do not match them: " + towardsFirst),
                () -> Assertions.assertEquals(0, towardsFirst.dropped(), "netem must drop nothing towards the first server: " + towardsFirst));
    }

    /**
     * Reordering makes the relay pass segments of a large message on out of order, which the capture sees; without it,
     * none are.
     */
    @Test
    void reorderingPassesSegmentsOnOutOfOrder() throws Exception {
        requireNetem();
        // Four large messages: enough segments that reordering cannot miss them all by chance.
        final LinkCapture before = LinkCapture.start(testName + ".before");
        deliverLarge(4);
        final long outOfOrderBefore = outOfOrder(before.stop().towards(XMPP2_DOMAIN));

        setLinkConditions(LinkConditions.NONE, LinkConditions.NONE.withLatency(Duration.ofMillis(20)).withReordering(50));
        final LinkCapture after = LinkCapture.start(testName + ".after");
        deliverLarge(4);
        final long outOfOrderAfter = outOfOrder(after.stop().towards(XMPP2_DOMAIN));

        Assertions.assertAll(
                () -> Assertions.assertEquals(0, outOfOrderBefore, "Without reordering, the relay must pass segments on in order"),
                () -> Assertions.assertTrue(outOfOrderAfter > 0, "With 50% reordering towards the second server, the capture must see "
                        + "segments out of order towards it"));
    }

    /**
     * A flapping link holds up the pings sent while it is down, and passes on those sent while it is up at once.
     */
    @Test
    void flappingHoldsUpPingsWhileTheLinkIsDown() throws Exception {
        requireNetem();
        // Down for less time than TCP's first few retransmissions take together, so that a retransmission falls in the
        // next up period rather than being put off, by the doubling of the timeout, beyond the ping's time limit.
        setLinkConditions(LinkConditions.NONE.withFlapping(Duration.ofSeconds(6), Duration.ofSeconds(2)));

        final List<Duration> roundTrips = new ArrayList<>();
        final Instant end = Instant.now().plusSeconds(24);
        while (Instant.now().isBefore(end)) {
            roundTrips.add(roundTrip(ROUND_TRIP_TIMEOUT));
            Thread.sleep(250);
        }

        final NetemStatistics towardsSecond = netemStatistics(XMPP2_DOMAIN);
        final long slowest = roundTrips.stream().mapToLong(Duration::toMillis).max().orElseThrow();
        final long fastest = roundTrips.stream().mapToLong(Duration::toMillis).min().orElseThrow();
        logger.info("Round trips over a link up 6 s and down 2 s: {} ms; towards the second server {}.",
                roundTrips.stream().map(Duration::toMillis).toList(), towardsSecond);
        Assertions.assertAll(
                () -> Assertions.assertTrue(slowest >= 1_000, "A ping sent while the link is down must wait for it to come up; the slowest took " + slowest + " ms"),
                () -> Assertions.assertTrue(fastest < 500, "A ping sent while the link is up must be answered at once; the fastest took " + fastest + " ms"),
                () -> Assertions.assertTrue(towardsSecond.dropped() > 0, "netem must drop what it is given while the link is down: " + towardsSecond));
    }

    /**
     * Each preset makes every round trip take at least its shortest latency each way ({@link LinkConditions#minimumLatency()}).
     *
     * The preset's latency is the mean one way, not a minimum: netem's jitter adds from zero to twice the jitter to the
     * relay's fixed latency, so a round trip of the 300 ms preset takes from 560 ms to 640 ms (plus the time to process
     * and send the ping), around 600 ms, and a median of a few round trips falls either side of 600 ms by chance.
     */
    @Test
    void presetsSlowTheRoundTrip() throws Exception {
        requireNetem();
        final Map<String, LinkConditions> presets = Map.of("300 ms at 1 Mbit/s", LinkConditions.HIGH_LATENCY_1M, "64 kbit/s", LinkConditions.NARROWBAND_64K,
                "2.4 kbit/s", LinkConditions.NARROWBAND_2_4K);
        final List<org.junit.jupiter.api.function.Executable> assertions = new ArrayList<>();
        for (final Map.Entry<String, LinkConditions> preset : presets.entrySet()) {
            setLinkConditions(preset.getValue());
            roundTrip(ROUND_TRIP_TIMEOUT);
            final List<Duration> roundTrips = roundTrips(3);
            final long fastest = roundTrips.stream().mapToLong(Duration::toMillis).min().orElseThrow();
            final long floor = 2 * preset.getValue().minimumLatency().toMillis();
            logger.info("Round trips over the {} preset ({}): {} ms; median {} ms.", preset.getKey(), preset.getValue(),
                    roundTrips.stream().map(Duration::toMillis).toList(), median(roundTrips).toMillis());
            assertions.add(() -> Assertions.assertTrue(fastest >= floor, "The " + preset.getKey() + " preset must make every round trip "
                    + "take at least its shortest latency each way (" + floor + " ms); the fastest took " + fastest + " ms."));
        }
        Assertions.assertAll(assertions);
    }

    /**
     * A capture counts the bytes that the relay counts in each direction, and finds a message in them, once, by its
     * content.
     */
    @Test
    void captureAgreesWithTheRelayAndFindsAStanza() throws Exception {
        final String marker = UUID.randomUUID().toString();
        final LinkCapture capture = LinkCapture.start(testName);
        final long relayedToFirstBefore = relayedBytesTowards(XMPP1_DOMAIN);
        final long relayedToSecondBefore = relayedBytesTowards(XMPP2_DOMAIN);

        for (int i = 0; i < 5; i++) {
            deliver(first, USER_3 + "@" + XMPP2_DOMAIN, 4096);
            deliver(second, USER_1 + "@" + XMPP1_DOMAIN, 4096);
        }
        deliver(first, USER_3 + "@" + XMPP2_DOMAIN, marker);
        // The relay's count is of acknowledged bytes; a server may delay its acknowledgement of the last of them.
        Thread.sleep(ACKNOWLEDGEMENT_WAIT.toMillis());
        final long relayedToFirst = relayedBytesTowards(XMPP1_DOMAIN) - relayedToFirstBefore;
        final long relayedToSecond = relayedBytesTowards(XMPP2_DOMAIN) - relayedToSecondBefore;
        final LinkCapture.Result result = capture.stop();

        final long capturedToFirst = result.payloadBytesTowards(XMPP1_DOMAIN);
        final long capturedToSecond = result.payloadBytesTowards(XMPP2_DOMAIN);
        final List<LinkCapture.Unit> markerUnits = result.unitsTowards(XMPP2_DOMAIN).stream()
                .filter(unit -> unit.text().contains(marker)).toList();
        logger.info("Relayed towards the first server {} bytes, captured {}; towards the second {}, captured {}. The marked message: {}",
                relayedToFirst, capturedToFirst, relayedToSecond, capturedToSecond, markerUnits);
        Assertions.assertAll(
                () -> Assertions.assertTrue(relayedToFirst >= 5 * 4096 && relayedToSecond >= 5 * 4096, "The relay must count at least "
                        + "the bodies of the messages it passed on in each direction: " + relayedToFirst + " and " + relayedToSecond + " bytes"),
                () -> Assertions.assertTrue(capturedToFirst >= relayedToFirst && capturedToFirst <= relayedToFirst + CAPTURE_SLACK_BYTES,
                        "The capture must count the bytes that the relay passed on towards the first server (" + relayedToFirst + "), "
                                + "and no more than a keepalive or two besides: it counted " + capturedToFirst),
                () -> Assertions.assertTrue(capturedToSecond >= relayedToSecond && capturedToSecond <= relayedToSecond + CAPTURE_SLACK_BYTES,
                        "The capture must count the bytes that the relay passed on towards the second server (" + relayedToSecond + "), "
                                + "and no more than a keepalive or two besides: it counted " + capturedToSecond),
                () -> Assertions.assertEquals(1, markerUnits.size(), "The marked message must be found once in what reached the second server"),
                () -> Assertions.assertEquals(LinkCapture.Kind.ELEMENT, markerUnits.get(0).kind(), "The marked message must be read as a top-level element"),
                () -> Assertions.assertEquals("message", markerUnits.get(0).name(), "The marked message must be read as a message stanza"),
                () -> Assertions.assertTrue(markerUnits.get(0).text().startsWith("<message") && markerUnits.get(0).text().endsWith("</message>"),
                        "The bytes attributed to the marked message must be the whole stanza: " + markerUnits.get(0).text()));
    }

    private void requireNetem() throws Exception {
        Assumptions.assumeTrue(isNetemAvailable(), "The kernel of the Docker host does not provide netem (sch_netem)");
    }

    private static AbstractXMPPConnection connect(final int port, final String domain, final String user) throws Exception {
        final XMPPTCPConnectionConfiguration config = XMPPTCPConnectionConfiguration.builder()
                .setHost("localhost")
                .setPort(port)
                .setXmppDomain(domain)
                .setUsernameAndPassword(user, PASSWORD)
                .setResource("link-" + UUID.randomUUID().toString().substring(0, 8))
                .setSecurityMode(XMPPTCPConnectionConfiguration.SecurityMode.disabled)
                .setConnectTimeout(5000)
                .build();
        final AbstractXMPPConnection connection = new XMPPTCPConnection(config);
        connection.setReplyTimeout(ROUND_TRIP_TIMEOUT.toMillis());
        connection.connect();
        connection.login();
        return connection;
    }

    /**
     * How long a ping from the first server's user to the second server takes to be answered.
     */
    private Duration roundTrip(final Duration timeout) throws Exception {
        final Ping ping = new Ping(JidCreate.domainBareFrom(XMPP2_DOMAIN));
        final long start = System.nanoTime();
        first.createStanzaCollectorAndSend(ping).nextResultOrThrow(timeout.toMillis());
        return Duration.ofNanos(System.nanoTime() - start);
    }

    private List<Duration> roundTrips(final int count) throws Exception {
        final List<Duration> roundTrips = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            roundTrips.add(roundTrip(ROUND_TRIP_TIMEOUT));
        }
        return roundTrips;
    }

    private static Duration median(final List<Duration> durations) {
        final List<Duration> sorted = durations.stream().sorted().toList();
        return sorted.get(sorted.size() / 2);
    }

    // The 90th percentile less the 10th, in milliseconds.
    private static long spread(final List<Duration> durations) {
        final List<Long> sorted = durations.stream().map(Duration::toMillis).sorted().toList();
        return sorted.get((int) Math.floor(0.9 * (sorted.size() - 1))) - sorted.get((int) Math.ceil(0.1 * (sorted.size() - 1)));
    }

    private static long outOfOrder(final List<LinkCapture.Flow> flows) {
        return flows.stream().mapToLong(LinkCapture.Flow::outOfOrderSegments).sum();
    }

    // Sends large messages from the first server's user to the second's, one after the other.
    private void deliverLarge(final int count) throws Exception {
        for (int i = 0; i < count; i++) {
            deliver(first, USER_3 + "@" + XMPP2_DOMAIN, LARGE_BODY);
        }
    }

    /**
     * Sends a message with a body of a size from one user to another, and returns how long it took to arrive.
     */
    private Duration deliver(final AbstractXMPPConnection from, final String to, final int bodyBytes) throws Exception {
        final String id = UUID.randomUUID().toString();
        return deliver(from, to, id + "x".repeat(Math.max(0, bodyBytes - id.length())));
    }

    /**
     * Sends a message with a body that starts with a UUID from one user to another, waits until it arrives, and returns
     * how long it took. The users' listeners recognise the message by that UUID.
     */
    private Duration deliver(final AbstractXMPPConnection from, final String to, final String body) throws Exception {
        final String key = body.substring(0, BODY_KEY_LENGTH);
        final CompletableFuture<Instant> arrival = new CompletableFuture<>();
        awaited.put(key, arrival);
        try {
            final Instant sent = Instant.now();
            send(from, to, body);
            return Duration.between(sent, arrival.get(ROUND_TRIP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
        } finally {
            awaited.remove(key);
        }
    }

    private static void send(final AbstractXMPPConnection from, final String to, final String body) throws Exception {
        final Message message = from.getStanzaFactory()
                .buildMessageStanza()
                .to(JidCreate.from(to))
                .ofType(Message.Type.chat)
                .setBody(body)
                .build();
        from.sendStanza(message);
    }
}

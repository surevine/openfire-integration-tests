package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.FmucMetrics.Metric;
import org.igniterealtime.openfire.integration.federation.FmucMetrics.PresenceEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of the calculations and the file format of {@link FmucMetrics}. No containers are used.
 */
class FmucMetricsTest {
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private static List<LinkCapture.Unit> units(final String xml) {
        return LinkCapture.XmlStreamUnits.split(xml.getBytes(StandardCharsets.UTF_8), false);
    }

    @Test
    void shaIsTakenFromTheEndOfTheImageTag() {
        assertEquals("e126c08f8", FmucMetrics.shaOfTag("fmuc-rework-e126c08f8"));
        assertEquals("e126c08f8", FmucMetrics.shaOfTag("e126c08f8"));
        assertEquals("latest", FmucMetrics.shaOfTag("latest"));
        assertEquals("5.0.0-beta", FmucMetrics.shaOfTag("5.0.0-beta"));
        assertEquals("unknown", FmucMetrics.shaOfTag(null));
        assertEquals("unknown", FmucMetrics.shaOfTag(" "));
    }

    @Test
    void bytesPerMessageCountsOnlyTheStanzasThatCarryTheMessages() {
        final String one = "<message to='a'><body>key-1 hello</body></message>";
        final String two = "<message to='a'><body>key-2 hello</body></message>";
        final String other = "<presence to='a'/>";
        final List<LinkCapture.Unit> units = units(one + " " + other + two + one);

        // key-1 is in two stanzas and key-2 in one; the presence and the whitespace belong to neither.
        final double perMessage = FmucMetrics.bytesPerOperation(units, List.of("key-1", "key-2"));

        assertEquals((2.0 * one.length() + two.length()) / 2, perMessage, 0.0001);
    }

    @Test
    void bytesPerOperationWithoutOperationsIsNotMeasured() {
        assertTrue(Double.isNaN(FmucMetrics.bytesPerOperation(units("<message/>"), List.of())));
        assertTrue(Double.isNaN(FmucMetrics.bytesPerOperationInPeriod(units("<message/>"), 0)));
    }

    @Test
    void bytesOfAPeriodCountStanzasAndNotKeepalives() {
        final String join = "<presence to='room'><x xmlns='urn:xmpp:fmuc:0'/></presence>";
        final String answer = "<presence from='room'/>";
        final List<LinkCapture.Unit> units = units("   " + join + "\n" + answer + " ");

        assertEquals((join.length() + answer.length()) / 2.0, FmucMetrics.bytesPerOperationInPeriod(units, 2), 0.0001);
    }

    @Test
    void deliveryFindsLostMessagesDuplicatesAndFirstReceipt() {
        final Map<String, Instant> sent = Map.of("a", T0, "b", T0, "c", T0.plusSeconds(1), "d", T0.plusSeconds(1));
        final Map<String, List<Instant>> seen = Map.of(
                "a", List.of(T0.plusMillis(300)),
                "b", List.of(T0.plusMillis(900), T0.plusMillis(500)),
                "c", List.of(T0.plusSeconds(1).plusMillis(100), T0.plusSeconds(5)));

        final FmucMetrics.Delivery delivery = FmucMetrics.delivery(sent, seen);

        assertEquals(4, delivery.sent());
        assertEquals(1, delivery.lost(), "d was never seen");
        assertEquals(2, delivery.shownTwice(), "b and c were seen twice");
        assertEquals(List.of(100L, 300L, 500L), delivery.delays().stream().map(Duration::toMillis).sorted().toList(),
                "the delay is to the first receipt");
    }

    @Test
    void medianPercentileAndMaximumOfDelays() {
        final List<Duration> odd = List.of(ms(30), ms(10), ms(20));
        final List<Duration> even = List.of(ms(10), ms(20), ms(30), ms(40));
        final List<Duration> twenty = java.util.stream.IntStream.rangeClosed(1, 20).mapToObj(i -> ms(i * 10)).toList();

        assertEquals(20, FmucMetrics.medianMillis(odd), 0);
        assertEquals(25, FmucMetrics.medianMillis(even), 0);
        assertEquals(190, FmucMetrics.percentileMillis(twenty, 95), 0, "the 19th of 20 values");
        assertEquals(10, FmucMetrics.percentileMillis(twenty, 0.1), 0, "never below the first value");
        assertEquals(200, FmucMetrics.percentileMillis(twenty, 100), 0);
        assertEquals(30, FmucMetrics.maxMillis(odd), 0);
        assertTrue(Double.isNaN(FmucMetrics.medianMillis(List.of())));
        assertTrue(Double.isNaN(FmucMetrics.percentileMillis(List.of(), 95)));
        assertTrue(Double.isNaN(FmucMetrics.maxMillis(List.of())));
    }

    @Test
    void recoveryTimeRunsFromRestorationToTheFirstSightOfALaterMessage() {
        final Instant restored = T0.plusSeconds(10);
        final Map<String, Instant> sent = Map.of(
                "before", T0.plusSeconds(5),
                "after-1", restored.plusSeconds(1),
                "after-2", restored.plusSeconds(3));
        final Map<String, List<Instant>> seen = Map.of(
                "before", List.of(restored.plusMillis(200)), // held by the link, delivered once it was back: not a sign of recovery
                "after-1", List.of(restored.plusSeconds(8)),
                "after-2", List.of(restored.plusSeconds(4)));

        assertEquals(java.util.Optional.of(Duration.ofSeconds(4)), FmucMetrics.recoveryTime(restored, sent, seen));
        assertEquals(java.util.Optional.empty(), FmucMetrics.recoveryTime(restored, sent, Map.of("before", List.of(T0.plusSeconds(6)))));
    }

    @Test
    void occupantChangesCountLeavesAndRejoinsButNotStatusChanges() {
        final List<PresenceEvent> events = List.of(
                new PresenceEvent("alice", true),
                new PresenceEvent("bob", true),
                new PresenceEvent("bob", true), // a status change
                new PresenceEvent("bob", false),
                new PresenceEvent("bob", true), // back
                new PresenceEvent("alice", false),
                new PresenceEvent("carol", true)); // first seen: not a rejoin

        final FmucMetrics.OccupantChanges changes = FmucMetrics.occupantChanges(events);

        assertEquals(2, changes.leaves());
        assertEquals(1, changes.rejoins());
    }

    @Test
    void falseFailuresAreThoseThatOutagesDoNotExplain() {
        assertEquals(3, FmucMetrics.falseFailures(3, 0));
        assertEquals(1, FmucMetrics.falseFailures(3, 2));
        assertEquals(0, FmucMetrics.falseFailures(1, 2));
    }

    @Test
    void valuesAreFormattedForTheFile() {
        assertEquals("42", FmucMetrics.formatValue(42.0));
        assertEquals("42.500", FmucMetrics.formatValue(42.5));
        assertEquals("", FmucMetrics.formatValue(Double.NaN));
        assertEquals("0", FmucMetrics.formatValue(0));
    }

    @Test
    void rowsRepeatTheRunHeaderAndQuoteWhatNeedsIt() {
        final FmucMetrics.RunHeader header = new FmucMetrics.RunHeader("run-1", "fmuc-rework-e126c08f8", "e126c08f8", true, false, false);
        final FmucMetrics.Row row = new FmucMetrics.Row("Smoke.test", "2 rooms, 1 each", "latency 200ms, loss \"5%\"", Metric.LINK_PACKETS_DROPPED, 7);

        assertEquals("run_id,openfire_image_tag,openfire_sha,stream_management,hold_and_repeat,s2s_tls,scenario,configuration,link_conditions,metric,value,unit,basis",
                FmucMetrics.csvHeaderLine());
        assertEquals("run-1,fmuc-rework-e126c08f8,e126c08f8,on,off,off,Smoke.test,\"2 rooms, 1 each\",\"latency 200ms, loss \"\"5%\"\"\","
                + "link_packets_dropped,7,packets,link-level", FmucMetrics.csvLine(header, row));
    }

    @Test
    void linkLevelMetricsAreLabelledAsSuch() {
        for (final Metric metric : List.of(Metric.LINK_PACKETS_DROPPED, Metric.LINK_RETRANSMITTED_BYTES, Metric.LINK_OUT_OF_ORDER_SEGMENTS)) {
            assertEquals(FmucMetrics.Basis.LINK, metric.basis(), metric.metricName());
        }
        assertEquals(FmucMetrics.Basis.STANZA, Metric.BYTES_PER_MESSAGE.basis());
    }

    @Test
    void stanzaBasedValuesAreDroppedWhereTheLinkIsEncrypted() {
        final FmucMetrics.RunHeader plain = new FmucMetrics.RunHeader("run-1", "latest", "latest", false, false, false);
        final FmucMetrics.RunHeader encrypted = new FmucMetrics.RunHeader("run-2", "latest", "latest", false, false, true);

        assertEquals(572.0, FmucMetrics.valueFor(plain, Metric.BYTES_PER_MESSAGE, 572.0));
        assertTrue(Double.isNaN(FmucMetrics.valueFor(encrypted, Metric.BYTES_PER_MESSAGE, 572.0)));
        assertTrue(Double.isNaN(FmucMetrics.valueFor(encrypted, Metric.JOIN_REQUESTS, 1.0)));
        assertEquals(4.0, FmucMetrics.valueFor(encrypted, Metric.MESSAGES_LOST, 4.0), "what clients saw does not depend on encryption");
        assertEquals(90_000.0, FmucMetrics.valueFor(encrypted, Metric.LINK_BYTES, 90_000.0), "the link's own bytes do not either");
        assertEquals(FmucMetrics.Basis.LINK, Metric.LINK_BYTES.basis());
    }

    @Test
    void appendingWritesTheColumnNamesOnceAndEveryRow(@TempDir final Path directory) throws Exception {
        final Path file = directory.resolve("logs").resolve(FmucMetrics.FILE_NAME);
        final FmucMetrics.RunHeader header = new FmucMetrics.RunHeader("run-1", "latest", "latest", false, false, false);

        FmucMetrics.append(file, header, List.of(new FmucMetrics.Row("S.a", "", "none", Metric.MESSAGES_LOST, 0)));
        FmucMetrics.append(file, header, List.of(new FmucMetrics.Row("S.b", "", "none", Metric.MESSAGES_SENT, 5),
                new FmucMetrics.Row("S.b", "", "none", Metric.RECOVERY_TIME, Double.NaN)));

        final List<String> lines = Files.readAllLines(file);
        assertEquals(4, lines.size());
        assertEquals(FmucMetrics.csvHeaderLine(), lines.get(0));
        assertTrue(lines.get(1).contains("messages_lost,0,messages,client"));
        assertTrue(lines.get(3).contains("recovery_time,,ms,client"), "an unmeasured value is empty: " + lines.get(3));
    }

    private static Duration ms(final long millis) {
        return Duration.ofMillis(millis);
    }
}

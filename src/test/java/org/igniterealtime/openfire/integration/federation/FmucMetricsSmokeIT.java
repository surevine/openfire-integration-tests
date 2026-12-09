package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.FmucMetrics.Metric;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.time.Duration;
import java.util.List;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Proves {@link BaseFmucNetworkIT} before a scenario depends on it: with conditions set on the link, a few marked
 * messages and status changes cross between the rooms, are timed at the other side, are found in the capture, and are
 * recorded in the results file with every metric of the scenario.
 *
 * Two runs of the same scenario: with a latency only (which needs no netem), and on a 64 kbit/s link (which does, and is
 * skipped without it).
 */
@Tag("fmuc-network")
public class FmucMetricsSmokeIT extends BaseFmucNetworkIT {
    private static final int MESSAGES = 5;
    private static final int STATUS_CHANGES = 2;

    // Time for a message to cross a slow link, and for the capture to hold it.
    private static final Duration CROSSING_TIMEOUT = Duration.ofSeconds(30);

    /**
     * Messages and status changes crossing a link with a latency of 200 ms each way are all seen, no sooner than the
     * latency allows, and are recorded.
     */
    @Test
    void measuresMessagesAndStatusChangesOverALatency() throws Exception {
        measureAndRecord(LinkConditions.NONE.withLatency(Duration.ofMillis(200)), 150);
    }

    /**
     * The same on the 64 kbit/s link, where netem's counters are read as well.
     */
    @Test
    void measuresMessagesAndStatusChangesOverANarrowLink() throws Exception {
        measureAndRecord(LinkConditions.NARROWBAND_64K, 100);
    }

    private void measureAndRecord(final LinkConditions conditions, final long minimumDelayMillis) throws Exception {
        final Occupant sender = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, FEDERATED_ROOM_1);
        final Occupant recipient = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, FEDERATED_ROOM_2);
        awaitFederation(sender, recipient);
        final Watch seen = watch(recipient);

        setConditions(conditions);
        final int interruptionsBefore = federationInterruptions();
        final Window window = startWindow("traffic");
        final Sent messages = new Sent();
        for (int i = 0; i < MESSAGES; i++) {
            sendMessage(sender, messages, 200);
        }
        final Sent statuses = new Sent();
        for (int i = 0; i < STATUS_CHANGES; i++) {
            sendStatus(sender, statuses);
        }
        Assertions.assertTrue(awaitSeen(seen, messages, false, CROSSING_TIMEOUT), "Not every message was seen over " + conditions);
        Assertions.assertTrue(awaitSeen(seen, statuses, true, CROSSING_TIMEOUT), "Not every status change was seen over " + conditions);
        final Outcome outcome = window.end();

        recordDelivery("", messages, seen);
        recordDelivery("status changes", statuses, seen, true);
        recordWindow("", outcome, messages.keys(), statuses.keys());
        recordFalseFailures("", interruptionsBefore, 0);
        recordOccupantChanges("");

        // What was recorded: every metric of the scenario is in the file, with plausible values.
        final List<String> rows = Files.readAllLines(metricsFile()).stream().filter(line -> line.contains("," + scenario() + ",")).toList();
        for (final Metric metric : List.of(Metric.MESSAGES_SENT, Metric.MESSAGES_LOST, Metric.MESSAGES_SHOWN_TWICE, Metric.DELIVERY_DELAY_MEDIAN,
                Metric.DELIVERY_DELAY_P95, Metric.DELIVERY_DELAY_MAX, Metric.BYTES_PER_MESSAGE, Metric.BYTES_PER_STATUS_CHANGE,
                Metric.LINK_PACKETS_DROPPED, Metric.LINK_RETRANSMITTED_BYTES, Metric.LINK_OUT_OF_ORDER_SEGMENTS, Metric.FALSE_FAILURES,
                Metric.OCCUPANT_LEAVES, Metric.OCCUPANT_REJOINS)) {
            Assertions.assertTrue(rows.stream().anyMatch(row -> row.contains("," + metric.metricName() + ",")),
                    "The results file has no row for " + metric.metricName() + " of " + scenario() + ": " + rows);
        }
        final FmucMetrics.Delivery delivery = FmucMetrics.delivery(messages.at, seen.bodies);
        Assertions.assertEquals(MESSAGES, delivery.sent(), "Each message must have a key of its own");
        Assertions.assertEquals(0, delivery.lost(), "Messages lost");
        Assertions.assertEquals(STATUS_CHANGES, FmucMetrics.delivery(statuses.at, seen.statuses).sent(), "Each status change must have a key of its own");
        Assertions.assertTrue(FmucMetrics.medianMillis(delivery.delays()) >= minimumDelayMillis,
                "The median delay " + FmucMetrics.medianMillis(delivery.delays()) + " ms is below what " + conditions + " allows.");
        Assertions.assertTrue(FmucMetrics.bytesPerOperation(outcome.units(), messages.keys()) >= 200
                        && FmucMetrics.bytesPerOperation(outcome.units(), messages.keys()) < 2000,
                "A message of 200 characters must take at least that many bytes on the link, and not a multiple of its size; the capture attributed "
                        + FmucMetrics.bytesPerOperation(outcome.units(), messages.keys()));
        Assertions.assertTrue(FmucMetrics.bytesPerOperation(outcome.units(), statuses.keys()) > 0, "No bytes were attributed to the status changes");
    }
}

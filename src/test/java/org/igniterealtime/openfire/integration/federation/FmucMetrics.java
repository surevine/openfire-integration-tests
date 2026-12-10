package org.igniterealtime.openfire.integration.federation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What a test of FMUC over an impaired link measures, how each measure is calculated, and the file it is written to.
 *
 * The calculations are plain functions of what a test observed (the units of a capture, the times at which marked
 * messages were sent and seen, the presences that an occupant received), so that they are tested without containers
 * (FmucMetricsTest). {@link BaseFmucNetworkIT} gathers the observations and calls them.
 *
 * A run writes one CSV row per scenario, configuration and metric to {@value #FILE_NAME} in the run's log directory
 * ({@value FederatedTestEnvironment#LOG_DIRECTORY_PROPERTY}), next to the captures. Every row repeats the run header
 * (the Openfire image tag and the commit it names, Stream Management on or off, hold and repeat (always off, a column kept so that runs made when the layer existed can be read beside later ones), whether the
 * link is encrypted), so that rows of different runs can be put in one table. The columns are those of {@link #COLUMNS}.
 * A metric that could not be measured in a scenario (nothing arrived to time, for example) has an empty value.
 *
 * Two kinds of count are never mixed. The metrics measured per stanza (bytes, delay, loss, duplicates, what occupants
 * see) come from what the clients and the capture saw of whole stanzas. The link-level metrics ({@link Metric#LINK_PACKETS_DROPPED},
 * {@link Metric#LINK_RETRANSMITTED_BYTES}, {@link Metric#LINK_OUT_OF_ORDER_SEGMENTS}) count what happened to TCP packets
 * and bytes on the impaired link, in a period, whatever stanzas they carried; their basis column says so.
 */
public final class FmucMetrics {
    /** The name of the results file, in the run's log directory. */
    public static final String FILE_NAME = "fmuc-metrics.csv";

    /** The columns of the results file, in order. */
    public static final List<String> COLUMNS = List.of("run_id", "openfire_image_tag", "openfire_sha", "stream_management",
            "hold_and_repeat", "s2s_tls", "scenario", "configuration", "link_conditions", "metric", "value", "unit", "basis");

    private FmucMetrics() {
    }

    /**
     * A measure, with the unit of its value and what it counts.
     */
    public enum Metric {
        /** The bytes that the link carried for each marked message (the stanzas that contain it, both directions). */
        BYTES_PER_MESSAGE("bytes", Basis.STANZA),
        /** The bytes that the link carried for each marked status change. */
        BYTES_PER_STATUS_CHANGE("bytes", Basis.STANZA),
        /** The bytes that the link carried for each join, from the start of the join until the room answers it. */
        BYTES_PER_JOIN("bytes", Basis.STANZA),
        /** The bytes that the link carried for each catch-up (history or state sent to an occupant or a node that was cut off). */
        BYTES_PER_CATCH_UP("bytes", Basis.STANZA),
        /** How many marked messages were sent in the scenario. */
        MESSAGES_SENT("messages", Basis.CLIENT),
        /** The median time from a message being sent to its first receipt at the client on the other side. */
        DELIVERY_DELAY_MEDIAN("ms", Basis.CLIENT),
        /** The 95th percentile (nearest rank) of the same times. */
        DELIVERY_DELAY_P95("ms", Basis.CLIENT),
        /** The longest of the same times. */
        DELIVERY_DELAY_MAX("ms", Basis.CLIENT),
        /** Messages sent that the other side's client never saw. */
        MESSAGES_LOST("messages", Basis.CLIENT),
        /** Messages that the other side's client saw more than once. */
        MESSAGES_SHOWN_TWICE("messages", Basis.CLIENT),
        /** The time from the link being restored to the first message sent after that being seen on the other side. */
        RECOVERY_TIME("ms", Basis.CLIENT),
        /** The time from the link being restored to the last of the messages sent during the outage being seen on the other side (all of them). */
        REPAIR_TIME("ms", Basis.CLIENT),
        /** The bytes of the stanzas that the link carried from its restoration until the repair was complete, every federation over it together, live messages left out. */
        REPAIR_BYTES("bytes", Basis.STANZA),
        /** The time from the start of an outage to a server logging that the link to the other room failed. */
        DETECTION_TIME("ms", Basis.SERVER_LOG),
        /** The time from the first occupant of the joining room joining to the joining room showing the federation as formed (its Federation page). */
        JOIN_TIME("ms", Basis.CLIENT),
        /** The join requests that the link carried in a period: one per attempt to join, so more than one where a join was tried again. */
        JOIN_REQUESTS("requests", Basis.STANZA),
        /** Times a server logged that federation was interrupted while the link was up (beyond those that outages justify). */
        FALSE_FAILURES("failures", Basis.SERVER_LOG),
        /** Times an occupant saw another occupant leave. */
        OCCUPANT_LEAVES("leaves", Basis.CLIENT),
        /** Times an occupant saw an occupant that had left join again. */
        OCCUPANT_REJOINS("rejoins", Basis.CLIENT),
        /** Bytes of the TCP stream that the link carried in a period, both directions, each counted once, whatever they held; with or without encryption. */
        LINK_BYTES("bytes", Basis.LINK),
        /** TCP packets that the link dropped (netem's drops: loss, down periods and queue overflow on a narrow link), not stanzas. */
        LINK_PACKETS_DROPPED("packets", Basis.LINK),
        /** Bytes of the TCP stream that were captured more than once on the link (retransmissions), not stanzas. */
        LINK_RETRANSMITTED_BYTES("bytes", Basis.LINK),
        /** TCP segments that arrived out of order on the link (reordered or retransmitted), not stanzas. */
        LINK_OUT_OF_ORDER_SEGMENTS("segments", Basis.LINK);

        private final String unit;
        private final Basis basis;

        Metric(final String unit, final Basis basis) {
            this.unit = unit;
            this.basis = basis;
        }

        /** The name in the file: lower case, with underscores. */
        public String metricName() {
            return name().toLowerCase(Locale.ROOT);
        }

        public String unit() {
            return unit;
        }

        public Basis basis() {
            return basis;
        }
    }

    /**
     * What a metric counts.
     */
    public enum Basis {
        /** Whole stanzas, attributed from the capture of the link (server-to-server TLS off). */
        STANZA("stanza"),
        /** What the clients saw, timed in the test's own process. */
        CLIENT("client"),
        /** Lines in a server's log. */
        SERVER_LOG("server-log"),
        /** TCP packets and bytes on the impaired link, whatever they carried. */
        LINK("link-level");

        private final String label;

        Basis(final String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    /**
     * What identifies the run: the same on every row that the run writes.
     *
     * @param runId             an identifier of the run
     * @param openfireImageTag  the tag of the Openfire image under test ({@code OPENFIRE_TAG})
     * @param openfireSha       the commit that the tag names, or the tag itself where it names none
     * @param streamManagement  whether servers use Stream Management (XEP-0198) between them
     * @param holdAndRepeat     whether the hold-and-repeat layer of FMUC is on: always false, the layer no longer exists
     * @param tls               whether server-to-server connections are encrypted (stanzas are attributed only where they are not)
     */
    public record RunHeader(String runId, String openfireImageTag, String openfireSha, boolean streamManagement,
                            boolean holdAndRepeat, boolean tls) {
        /**
         * The header of the running environment: the tag from {@code OPENFIRE_TAG}, and the settings of the run.
         */
        public static RunHeader ofEnvironment() {
            final String tag = System.getenv("OPENFIRE_TAG");
            return new RunHeader(UUID.randomUUID().toString(), tag == null || tag.isBlank() ? "latest" : tag.trim(),
                    shaOfTag(tag), FederatedTestEnvironment.isStreamManagement(), false,
                    FederatedTestEnvironment.isS2sTls());
        }
    }

    // The commit that an image tag names: its last dash-separated part, when that is a hexadecimal commit (7 to 40 digits),
    // as in openfire:fmuc-rework-e126c08f8.
    private static final Pattern SHA_AT_END = Pattern.compile("(?:^|.*-)([0-9a-f]{7,40})$");

    /**
     * The commit that an Openfire image tag names.
     *
     * @param tag the tag, such as {@code fmuc-rework-e126c08f8}; may be null
     * @return the commit, or the tag itself where it ends in no commit (such as {@code latest}), or "unknown" without a tag
     */
    public static String shaOfTag(final String tag) {
        if (tag == null || tag.isBlank()) {
            return "unknown";
        }
        final Matcher matcher = SHA_AT_END.matcher(tag.trim());
        return matcher.matches() ? matcher.group(1) : tag.trim();
    }

    /**
     * One measured value of a scenario.
     *
     * @param scenario       the scenario (a test), such as {@code FmucMetricsSmokeIT.messagesCrossTheLink}
     * @param configuration  what the scenario varies, such as {@code 2 rooms} or {@code 20 occupants}; may be empty
     * @param linkConditions the link conditions that the scenario ran with ({@link LinkConditions#toString()})
     * @param metric         the metric
     * @param value          the value; {@code NaN} where it could not be measured
     */
    public record Row(String scenario, String configuration, String linkConditions, Metric metric, double value) {
    }

    // ---- The file ----

    /**
     * Formats a row as a line of the file (without the line break).
     */
    public static String csvLine(final RunHeader header, final Row row) {
        final List<String> fields = List.of(header.runId(), header.openfireImageTag(), header.openfireSha(),
                onOff(header.streamManagement()), onOff(header.holdAndRepeat()), onOff(header.tls()), row.scenario(),
                row.configuration(), row.linkConditions(), row.metric().metricName(), formatValue(row.value()),
                row.metric().unit(), row.metric().basis().label());
        return csv(fields);
    }

    /**
     * The first line of the file: the names of the columns.
     */
    public static String csvHeaderLine() {
        return csv(COLUMNS);
    }

    private static String onOff(final boolean on) {
        return on ? "on" : "off";
    }

    /**
     * Formats a value: whole numbers without a decimal point, others to three decimal places, and nothing for a value
     * that could not be measured.
     */
    public static String formatValue(final double value) {
        if (Double.isNaN(value) || Double.isInfinite(value)) {
            return "";
        }
        if (value == Math.rint(value) && Math.abs(value) < 1e15) {
            return Long.toString((long) value);
        }
        return String.format(Locale.ROOT, "%.3f", value);
    }

    static String csv(final List<String> fields) {
        return fields.stream().map(FmucMetrics::quote).collect(Collectors.joining(","));
    }

    private static String quote(final String field) {
        if (field.contains(",") || field.contains("\"") || field.contains("\n") || field.contains("\r")) {
            return '"' + field.replace("\"", "\"\"") + '"';
        }
        return field;
    }

    /**
     * Appends rows to the results file, writing the column names first if the file is new. Safe to call from several
     * tests of one run.
     *
     * @param file   the file ({@value #FILE_NAME} in the run's log directory)
     * @param header the run header
     * @param rows   the rows
     * @throws IOException if the file cannot be written
     */
    public static synchronized void append(final Path file, final RunHeader header, final List<Row> rows) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        final List<String> lines = new ArrayList<>();
        if (!Files.exists(file) || Files.size(file) == 0) {
            lines.add(csvHeaderLine());
        }
        rows.forEach(row -> lines.add(csvLine(header, row)));
        Files.write(file, (String.join("\n", lines) + "\n").getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    /**
     * The value to record for a metric: what was measured, except that a value attributed to stanzas is not measured
     * where the link is encrypted (the capture cannot read the stanzas), so it is {@code NaN}.
     */
    public static double valueFor(final RunHeader header, final Metric metric, final double value) {
        return header.tls() && metric.basis() == Basis.STANZA ? Double.NaN : value;
    }

    // ---- Bytes, from the capture ----

    /**
     * The bytes of the units that match a predicate.
     */
    public static long bytesOf(final List<LinkCapture.Unit> units, final Predicate<LinkCapture.Unit> matching) {
        return units.stream().filter(matching).mapToLong(LinkCapture.Unit::bytes).sum();
    }

    /**
     * Matches the units (stanzas) whose text contains a key, such as the marker in a message body or a status text.
     */
    public static Predicate<LinkCapture.Unit> containing(final String key) {
        return unit -> unit.text().contains(key);
    }

    /**
     * Matches what carries stanzas, as opposed to the stream's framing and keepalives: top-level elements, and the
     * fragments that a capture could not read as whole ones.
     */
    public static Predicate<LinkCapture.Unit> anyStanza() {
        return unit -> unit.kind() == LinkCapture.Kind.ELEMENT || unit.kind() == LinkCapture.Kind.FRAGMENT;
    }

    /**
     * The bytes that the link carried for each of a number of operations (messages, status changes, joins): bytes of the
     * units that contain a key of an operation, over the number of operations (not those of the other operations, nor
     * the stream's framing).
     *
     * @param units the units of the capture, from both directions
     * @param keys  one key per operation, each appearing in every unit that carries that operation
     * @return the mean number of bytes per operation, or {@code NaN} without operations
     */
    public static double bytesPerOperation(final List<LinkCapture.Unit> units, final List<String> keys) {
        if (keys.isEmpty()) {
            return Double.NaN;
        }
        long total = 0;
        for (final LinkCapture.Unit unit : units) {
            if (keys.stream().anyMatch(unit.text()::contains)) {
                total += unit.bytes();
            }
        }
        return (double) total / keys.size();
    }

    /**
     * The bytes of every stanza in a period, over the number of operations that the period holds: for a join or a
     * catch-up, whose stanzas carry nothing to mark them by, the capture is taken around it alone.
     *
     * @param units      the units of the capture, from both directions
     * @param operations how many operations the period held
     * @return the mean number of bytes per operation, or {@code NaN} without operations
     */
    public static double bytesPerOperationInPeriod(final List<LinkCapture.Unit> units, final int operations) {
        return operations <= 0 ? Double.NaN : (double) bytesOf(units, anyStanza()) / operations;
    }

    // ---- Delivery ----

    /**
     * What happened to the marked messages that a scenario sent.
     *
     * @param sent        how many were sent
     * @param lost        how many were never seen on the other side
     * @param shownTwice  how many were seen more than once
     * @param delays      for each that was seen, the time from sending to its first sight
     */
    public record Delivery(int sent, int lost, int shownTwice, List<Duration> delays) {
    }

    /**
     * Works out what happened to messages from when they were sent and when they were seen.
     *
     * @param sentAt   when each key was sent
     * @param seenAt   when each key was seen on the other side, every time (a key that is absent was never seen)
     * @return the outcome
     */
    public static Delivery delivery(final Map<String, Instant> sentAt, final Map<String, List<Instant>> seenAt) {
        int lost = 0;
        int twice = 0;
        final List<Duration> delays = new ArrayList<>();
        for (final Map.Entry<String, Instant> sent : sentAt.entrySet()) {
            final List<Instant> seen = seenAt.getOrDefault(sent.getKey(), List.of());
            if (seen.isEmpty()) {
                lost++;
                continue;
            }
            if (seen.size() > 1) {
                twice++;
            }
            final Instant first = seen.stream().min(Instant::compareTo).orElseThrow();
            delays.add(Duration.between(sent.getValue(), first));
        }
        return new Delivery(sentAt.size(), lost, twice, List.copyOf(delays));
    }

    /**
     * The median of durations, in milliseconds (the mean of the middle two for an even number), or {@code NaN} for none.
     */
    public static double medianMillis(final List<Duration> durations) {
        if (durations.isEmpty()) {
            return Double.NaN;
        }
        final List<Long> sorted = durations.stream().map(Duration::toMillis).sorted().toList();
        final int middle = sorted.size() / 2;
        return sorted.size() % 2 == 1 ? sorted.get(middle) : (sorted.get(middle - 1) + sorted.get(middle)) / 2.0;
    }

    /**
     * A percentile of durations by the nearest-rank method, in milliseconds, or {@code NaN} for none.
     *
     * @param percent from 0 (exclusive) to 100
     */
    public static double percentileMillis(final List<Duration> durations, final double percent) {
        if (durations.isEmpty()) {
            return Double.NaN;
        }
        if (percent <= 0 || percent > 100) {
            throw new IllegalArgumentException("A percentile is above 0 and at most 100: " + percent);
        }
        final List<Long> sorted = durations.stream().map(Duration::toMillis).sorted().toList();
        final int rank = (int) Math.ceil(percent / 100.0 * sorted.size());
        return sorted.get(Math.max(1, rank) - 1);
    }

    /**
     * The longest of durations, in milliseconds, or {@code NaN} for none.
     */
    public static double maxMillis(final List<Duration> durations) {
        final java.util.OptionalLong longest = durations.stream().mapToLong(Duration::toMillis).max();
        return longest.isPresent() ? longest.getAsLong() : Double.NaN;
    }

    // ---- Recovery ----

    /**
     * The time from the link being restored to the first message sent after that being seen on the other side.
     *
     * @param restoredAt when the link was restored
     * @param sentAt     when each message was sent
     * @param seenAt     when each message was seen on the other side
     * @return the time, or empty if no message sent at or after the restoration was seen
     */
    public static Optional<Duration> recoveryTime(final Instant restoredAt, final Map<String, Instant> sentAt, final Map<String, List<Instant>> seenAt) {
        Instant earliest = null;
        for (final Map.Entry<String, Instant> sent : sentAt.entrySet()) {
            if (sent.getValue().isBefore(restoredAt)) {
                continue;
            }
            for (final Instant seen : seenAt.getOrDefault(sent.getKey(), List.of())) {
                if (earliest == null || seen.isBefore(earliest)) {
                    earliest = seen;
                }
            }
        }
        return earliest == null ? Optional.empty() : Optional.of(Duration.between(restoredAt, earliest));
    }

    // ---- What occupants see ----

    /**
     * What an occupant's client received about one occupant: that it is available, or that it left.
     *
     * @param nickname  the occupant
     * @param available {@code true} for an available presence, {@code false} for an unavailable one (a leave)
     */
    public record PresenceEvent(String nickname, boolean available) {
    }

    /**
     * What an occupant saw of the others coming and going.
     *
     * @param leaves  presences telling that an occupant left
     * @param rejoins available presences from an occupant that had left and not been seen since
     */
    public record OccupantChanges(int leaves, int rejoins) {
    }

    /**
     * Counts leaves and rejoins in the presences that an occupant received, in order. An available presence from an
     * occupant that is already present (a status change, a repeat) is neither; one from an occupant first seen is not a
     * rejoin; one from an occupant that left is.
     */
    public static OccupantChanges occupantChanges(final List<PresenceEvent> events) {
        int leaves = 0;
        int rejoins = 0;
        final Set<String> gone = new HashSet<>();
        for (final PresenceEvent event : events) {
            if (event.available()) {
                if (gone.remove(event.nickname())) {
                    rejoins++;
                }
            } else {
                leaves++;
                gone.add(event.nickname());
            }
        }
        return new OccupantChanges(leaves, rejoins);
    }

    // ---- False failures ----

    /**
     * The federation interruptions that a scenario's own outages do not explain.
     *
     * @param observed how many times the servers logged that federation was interrupted
     * @param justified how many interruptions the scenario's deliberate outages account for (zero where the link stays up)
     * @return the difference, not below zero
     */
    public static int falseFailures(final int observed, final int justified) {
        return Math.max(0, observed - justified);
    }
}

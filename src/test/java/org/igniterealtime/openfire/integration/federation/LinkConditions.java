package org.igniterealtime.openfire.integration.federation;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * The conditions of one direction of the link between the servers: what the relay does to everything that it passes
 * on towards one server ({@link FederatedTestEnvironment#setLinkConditions(LinkConditions, LinkConditions)}).
 *
 * Two mechanisms apply them. The one-way latency is a latency toxic of the relay (Toxiproxy), which delays the data
 * of each connection without touching TCP. Jitter, bandwidth, loss, reordering and flapping are applied by netem
 * (tc-netem(8)) to the packets that leave the relay's network interface towards that server, from a sidecar container
 * that shares the relay's network namespace: they act on real packets, so TCP sees them and retransmits, and only the
 * server-to-server path is affected, not the clients' connections to the servers.
 *
 * Bandwidth is applied by netem rather than by Toxiproxy's bandwidth toxic, whose rate is a whole number of kilobytes
 * per second and so cannot express a link of 2.4 kbit/s. netem's rate counts each packet with its headers, as a real
 * link does.
 *
 * netem needs a delay of its own to vary (jitter) or to reorder against. It delays each packet by between zero and
 * twice the jitter (uniformly, a mean of the jitter), or by {@link #REORDER_DELAY} when only reordering is asked for,
 * and the relay's latency toxic is shortened by that mean, so that the mean one-way latency is the latency asked for.
 * The latency must therefore be at least that mean.
 *
 * A flapping link is up for one period and down for another, in turn, from the moment the conditions are applied;
 * while it is down, netem drops every packet in that direction (a silent failure: no connection is closed, and TCP
 * retransmits until the link is up again).
 *
 * The presets are representative figures for tests, not measurements of any particular system.
 *
 * @param latency                the one-way latency added to what is passed on in this direction
 * @param jitter                 the variation of the latency (netem); zero for none
 * @param bandwidthBitsPerSecond the bandwidth of this direction, in bits per second, headers included (netem); zero for
 *                               no limit
 * @param lossPercent            the percentage of packets dropped (netem), from 0 to 100
 * @param reorderPercent         the percentage of packets sent at once, ahead of the packets that netem is delaying
 *                               (netem), from 0 to 100
 * @param flapping               the periods for which the link is up and down in turn, or null for a link that stays up
 */
public record LinkConditions(Duration latency, Duration jitter, long bandwidthBitsPerSecond, double lossPercent,
                             double reorderPercent, Flapping flapping) {

    /**
     * The delay that netem gives packets that are not reordered, when reordering is asked for without jitter.
     */
    public static final Duration REORDER_DELAY = Duration.ofMillis(10);

    /**
     * No conditions: the relay passes everything on at once.
     */
    public static final LinkConditions NONE = new LinkConditions(Duration.ZERO, Duration.ZERO, 0, 0, 0, null);

    /**
     * A link with a long delay and a fair bandwidth: 300 ms one way, 20 ms of jitter, 1 Mbit/s, 0.5% loss.
     */
    public static final LinkConditions HIGH_LATENCY_1M = NONE.withLatency(Duration.ofMillis(300)).withJitter(Duration.ofMillis(20))
            .withBandwidth(1_000_000).withLoss(0.5);

    /**
     * A 64 kbit/s link: 150 ms one way, 20 ms of jitter, 0.5% loss.
     */
    public static final LinkConditions NARROWBAND_64K = NONE.withLatency(Duration.ofMillis(150)).withJitter(Duration.ofMillis(20))
            .withBandwidth(64_000).withLoss(0.5);

    /**
     * A 2.4 kbit/s link: 500 ms one way, 100 ms of jitter, 1% loss.
     */
    public static final LinkConditions NARROWBAND_2_4K = NONE.withLatency(Duration.ofMillis(500)).withJitter(Duration.ofMillis(100))
            .withBandwidth(2_400).withLoss(1);

    /**
     * The 64 kbit/s link of {@link #NARROWBAND_64K} without its random loss, up for 20 seconds and down for 10, in turn.
     *
     * Random loss is left out so that what a test over this link sees follows from the down periods alone. After a down
     * period of 10 seconds, TCP's retransmission timer has backed off to several seconds, so only one retransmission
     * falls in the next up period; when random loss takes that one or its acknowledgement, the next comes tens of
     * seconds later, and the connection can stall for a minute or more, longer than the probe timeout. Random loss is
     * covered by the other presets.
     */
    public static final LinkConditions FLAPPING = NARROWBAND_64K.withLoss(0).withFlapping(Duration.ofSeconds(20), Duration.ofSeconds(10));

    /**
     * The periods for which a flapping link is up and down, in turn, starting up.
     *
     * @param up   how long the link is up each time
     * @param down how long the link is down each time
     */
    public record Flapping(Duration up, Duration down) {
        public Flapping {
            Objects.requireNonNull(up, "up");
            Objects.requireNonNull(down, "down");
            if (up.isNegative() || up.isZero() || down.isNegative() || down.isZero()) {
                throw new IllegalArgumentException("A flapping link must be up and down for some time each: " + up + ", " + down);
            }
        }
    }

    public LinkConditions {
        Objects.requireNonNull(latency, "latency");
        Objects.requireNonNull(jitter, "jitter");
        if (latency.isNegative() || jitter.isNegative()) {
            throw new IllegalArgumentException("Latency and jitter cannot be negative: " + latency + ", " + jitter);
        }
        if (bandwidthBitsPerSecond < 0) {
            throw new IllegalArgumentException("The bandwidth cannot be negative: " + bandwidthBitsPerSecond);
        }
        if (lossPercent < 0 || lossPercent > 100 || reorderPercent < 0 || reorderPercent > 100) {
            throw new IllegalArgumentException("Loss and reordering are percentages from 0 to 100: " + lossPercent + ", " + reorderPercent);
        }
        final Duration netemDelay = netemDelay(jitter, reorderPercent);
        if (latency.compareTo(netemDelay) < 0) {
            throw new IllegalArgumentException("The latency (" + latency.toMillis() + " ms) must be at least the mean delay that netem "
                    + "adds for jitter or reordering (" + netemDelay.toMillis() + " ms), which is taken from it.");
        }
    }

    public LinkConditions withLatency(final Duration latency) {
        return new LinkConditions(latency, jitter, bandwidthBitsPerSecond, lossPercent, reorderPercent, flapping);
    }

    public LinkConditions withJitter(final Duration jitter) {
        return new LinkConditions(latency, jitter, bandwidthBitsPerSecond, lossPercent, reorderPercent, flapping);
    }

    public LinkConditions withBandwidth(final long bitsPerSecond) {
        return new LinkConditions(latency, jitter, bitsPerSecond, lossPercent, reorderPercent, flapping);
    }

    public LinkConditions withLoss(final double percent) {
        return new LinkConditions(latency, jitter, bandwidthBitsPerSecond, percent, reorderPercent, flapping);
    }

    public LinkConditions withReordering(final double percent) {
        return new LinkConditions(latency, jitter, bandwidthBitsPerSecond, lossPercent, percent, flapping);
    }

    public LinkConditions withFlapping(final Duration up, final Duration down) {
        return new LinkConditions(latency, jitter, bandwidthBitsPerSecond, lossPercent, reorderPercent, new Flapping(up, down));
    }

    /**
     * Whether these conditions need netem (anything but a latency).
     */
    public boolean needsNetem() {
        return !jitter.isZero() || bandwidthBitsPerSecond > 0 || lossPercent > 0 || reorderPercent > 0 || flapping != null;
    }

    /**
     * The mean delay that netem adds: the jitter, or {@link #REORDER_DELAY} for reordering without jitter, or none.
     */
    public Duration netemDelay() {
        return netemDelay(jitter, reorderPercent);
    }

    private static Duration netemDelay(final Duration jitter, final double reorderPercent) {
        if (!jitter.isZero()) {
            return jitter;
        }
        return reorderPercent > 0 ? REORDER_DELAY : Duration.ZERO;
    }

    /**
     * The latency that the relay's latency toxic adds: the latency less what netem adds on average.
     */
    public Duration relayLatency() {
        return latency.minus(netemDelay());
    }

    /**
     * The shortest one-way latency that these conditions give a packet: the relay's latency toxic, which is fixed, and
     * nothing from netem, whose delay with jitter is the jitter plus or minus the jitter (from zero to twice the
     * jitter), and which sends a reordered packet at once. The latency asked for ({@link #latency()}) is the mean, so
     * about half of the packets take less than it; none takes less than this.
     */
    public Duration minimumLatency() {
        return relayLatency();
    }

    /**
     * The parameters of a netem qdisc for these conditions (what follows "netem" in a tc command), with the link up or,
     * for a flapping link, down (every packet dropped).
     *
     * @param down whether the link is down
     * @return the parameters, for example [delay, 20ms, 20ms, loss, 0.5%, rate, 64000bit]
     */
    public List<String> netemParameters(final boolean down) {
        final List<String> parameters = new ArrayList<>();
        final Duration delay = netemDelay();
        parameters.add("delay");
        parameters.add(delay.toMillis() + "ms");
        if (!jitter.isZero()) {
            parameters.add(jitter.toMillis() + "ms");
        }
        final double loss = down ? 100 : lossPercent;
        if (loss > 0) {
            parameters.add("loss");
            parameters.add(percent(loss));
        }
        if (reorderPercent > 0) {
            parameters.add("reorder");
            parameters.add(percent(reorderPercent));
        }
        if (bandwidthBitsPerSecond > 0) {
            parameters.add("rate");
            parameters.add(bandwidthBitsPerSecond + "bit");
        }
        return parameters;
    }

    private static String percent(final double value) {
        return String.format(Locale.ROOT, "%s%%", value == Math.rint(value) ? String.valueOf((long) value) : String.valueOf(value));
    }

    @Override
    public String toString() {
        final List<String> parts = new ArrayList<>();
        parts.add("latency " + latency.toMillis() + " ms");
        if (!jitter.isZero()) {
            parts.add("jitter " + jitter.toMillis() + " ms");
        }
        if (bandwidthBitsPerSecond > 0) {
            parts.add(bandwidthBitsPerSecond + " bit/s");
        }
        if (lossPercent > 0) {
            parts.add("loss " + percent(lossPercent));
        }
        if (reorderPercent > 0) {
            parts.add("reordering " + percent(reorderPercent));
        }
        if (flapping != null) {
            parts.add("up " + flapping.up().toSeconds() + " s, down " + flapping.down().toSeconds() + " s");
        }
        return String.join(", ", parts);
    }
}

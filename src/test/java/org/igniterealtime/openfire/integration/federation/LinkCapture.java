package org.igniterealtime.openfire.integration.federation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * A capture of the traffic between the servers, as the relay passes it on: tcpdump, run in the sidecar that shares the
 * relay's network namespace ({@link FederatedTestEnvironment#setLinkConditions(LinkConditions, LinkConditions)}), records
 * the server-to-server ports of the relay's interface to a file, which {@link #stop()} copies to
 * {@code captures/<name>.pcap} in the run's log directory ({@value FederatedTestEnvironment#LOG_DIRECTORY_PROPERTY}) and
 * reads.
 *
 * Each TCP connection appears twice, once on each side of the relay, and each side as two flows, one per direction. A
 * flow is reassembled by sequence number, so a retransmitted byte counts once in its payload, and is told apart as
 * retransmitted. What the relay passes on towards a server is the flows from the relay to that server
 * ({@link Result#towards(String)}); they are captured as they leave the relay, after netem, so a packet that netem drops
 * is not among them, and its retransmission is.
 *
 * When the stream is not encrypted (server-to-server TLS disabled, as with dialback in these tests,
 * {@code disable-starttls.sql}), each flow's bytes are split into the units of the XML stream, so that bytes can be
 * attributed to stanzas: the XML declaration, the stream header, each top-level element (a stanza, or a dialback or
 * stream element), the whitespace between them (such as keepalives) and the end of the stream. A flow that the capture
 * joined after its connection was opened is read as if it starts between two top-level elements; when the capture
 * started part-way through one, or a gap in the sequence numbers leaves bytes out, the bytes up to the next point at
 * which the stream can be read again are a fragment. With TLS (sasl-external) a capture does not split them: the flows have no units, and the byte counts hold.
 */
public final class LinkCapture {
    private static final Logger logger = LoggerFactory.getLogger(LinkCapture.class);

    // Where the sidecar writes captures.
    private static final String SIDECAR_DIRECTORY = "/tmp/link-captures/";

    // The directory, within the run's log directory, to which captures are copied.
    private static final String CAPTURE_DIRECTORY = "captures";

    // Time for tcpdump to start listening, and to stop.
    private static final Duration TCPDUMP_TIMEOUT = Duration.ofSeconds(10);

    // The link-layer types of pcap that are read: Ethernet, and Linux cooked captures (v1 and v2).
    private static final int LINKTYPE_ETHERNET = 1;
    private static final int LINKTYPE_LINUX_SLL = 113;
    private static final int LINKTYPE_LINUX_SLL2 = 276;
    private static final int ETHERTYPE_IPV4 = 0x0800;
    private static final int ETHERTYPE_VLAN = 0x8100;
    private static final int PROTOCOL_TCP = 6;
    private static final int TCP_SYN = 0x02;

    private final String name;
    private final String sidecarFile;
    // What tcpdump reports: that it listens, and when it stops, how many packets it captured and the kernel dropped.
    private final String sidecarLog;

    private LinkCapture(final String name) {
        this.name = name;
        this.sidecarFile = SIDECAR_DIRECTORY + name + ".pcap";
        this.sidecarLog = SIDECAR_DIRECTORY + name + ".log";
    }

    /**
     * Starts capturing what passes through the relay on the server-to-server ports, and returns once tcpdump listens.
     *
     * @param name the name of the capture, such as the test's class and method; characters other than letters, digits,
     *             '.', '_' and '-' are replaced
     * @return the capture, to stop
     * @throws IOException if a docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws IllegalStateException if the servers do not reach each other through the relay, or tcpdump does not start
     */
    public static LinkCapture start(final String name) throws IOException, InterruptedException {
        final LinkCapture capture = new LinkCapture(name.replaceAll("[^A-Za-z0-9._-]", "_"));
        FederatedTestEnvironment.linkSidecarExec(true, "mkdir", "-p", SIDECAR_DIRECTORY);
        FederatedTestEnvironment.linkSidecarExec(true, "rm", "-f", capture.sidecarFile, capture.sidecarLog);
        final String filter = "tcp and (" + FederatedTestEnvironment.serverToServerPorts().stream()
                .map(port -> "port " + port).collect(Collectors.joining(" or ")) + ")";
        // In immediate mode, tcpdump writes each packet as it arrives; otherwise the kernel hands packets over in blocks,
        // up to a second late, and those not yet handed over when tcpdump is stopped are lost.
        FederatedTestEnvironment.linkSidecarExecDetached("sh", "-c", "exec tcpdump --immediate-mode -i " + FederatedTestEnvironment.RELAY_INTERFACE
                + " -s 0 -U -w " + capture.sidecarFile + " '" + filter + "' 2> " + capture.sidecarLog);
        // tcpdump opens its file once it listens, and writes the file's header at once.
        final Instant deadline = Instant.now().plus(TCPDUMP_TIMEOUT);
        while (FederatedTestEnvironment.linkSidecarExec(false, "sh", "-c", "test -s " + capture.sidecarFile + " && echo listening").isEmpty()) {
            if (Instant.now().isAfter(deadline)) {
                throw new IllegalStateException("tcpdump did not start listening in the relay's network namespace for capture " + capture.name);
            }
            Thread.sleep(100);
        }
        logger.info("Capturing the link between the servers to {}.", capture.name);
        return capture;
    }

    /**
     * Stops the capture, copies its file to the run's log directory, and reads it.
     *
     * @return what was captured
     * @throws IOException if a docker command cannot be run, or the file cannot be read
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public Result stop() throws IOException, InterruptedException {
        if (FederatedTestEnvironment.linkSidecarExec(false, "pgrep", "-f", sidecarFile).isEmpty()) {
            logger.warn("tcpdump had ended before capture {} was stopped.", name);
        }
        FederatedTestEnvironment.linkSidecarExec(false, "pkill", "-INT", "-f", sidecarFile);
        final Instant deadline = Instant.now().plus(TCPDUMP_TIMEOUT);
        while (!FederatedTestEnvironment.linkSidecarExec(false, "pgrep", "-f", sidecarFile).isEmpty()) {
            if (Instant.now().isAfter(deadline)) {
                throw new IllegalStateException("tcpdump did not stop for capture " + name);
            }
            Thread.sleep(100);
        }
        final Path directory = Path.of(System.getProperty(FederatedTestEnvironment.LOG_DIRECTORY_PROPERTY, ".")).toAbsolutePath().resolve(CAPTURE_DIRECTORY);
        final Path file = directory.resolve(name + ".pcap");
        FederatedTestEnvironment.copyFromLinkSidecar(sidecarFile, file);
        final String report = FederatedTestEnvironment.linkSidecarExec(false, "cat", sidecarLog);
        final Result result = read(file, FederatedTestEnvironment.linkAddresses(), !FederatedTestEnvironment.isS2sTls());
        logger.info("Captured the link between the servers to {} (tcpdump: {}):\n{}", file, report.replace('\n', ' '), result.summary());
        return result;
    }

    /**
     * Reads a capture file (pcap, as tcpdump writes it).
     *
     * @param file  the file
     * @param names a name for each IPv4 address, for the endpoints of the flows; an address without one is named by itself
     * @return the flows that the file holds
     * @throws IOException if the file cannot be read, or is not a pcap file of a link type that this reads
     */
    public static Result read(final Path file, final Map<String, String> names) throws IOException {
        return read(file, names, true);
    }

    /**
     * Reads a capture file (pcap, as tcpdump writes it).
     *
     * @param file          the file
     * @param names         a name for each IPv4 address, for the endpoints of the flows; an address without one is named by itself
     * @param splitIntoUnits whether to split each flow's bytes into the units of an XML stream; false where the stream is
     *                      encrypted, when the flows have no units and only the byte counts hold
     * @return the flows that the file holds
     * @throws IOException if the file cannot be read, or is not a pcap file of a link type that this reads
     */
    public static Result read(final Path file, final Map<String, String> names, final boolean splitIntoUnits) throws IOException {
        final ByteBuffer buffer = ByteBuffer.wrap(Files.readAllBytes(file));
        if (buffer.remaining() < 24) {
            throw new IOException(file + " is not a pcap file: it is shorter than the file header");
        }
        buffer.order(ByteOrder.LITTLE_ENDIAN);
        final int magic = buffer.getInt(0);
        if (magic == 0xd4c3b2a1 || magic == 0x4d3cb2a1) {
            buffer.order(ByteOrder.BIG_ENDIAN);
        } else if (magic != 0xa1b2c3d4 && magic != 0xa1b23c4d) {
            throw new IOException(file + " is not a pcap file (magic number " + Integer.toHexString(magic) + ")");
        }
        final int linkType = buffer.getInt(20) & 0xffff;
        if (linkType != LINKTYPE_ETHERNET && linkType != LINKTYPE_LINUX_SLL && linkType != LINKTYPE_LINUX_SLL2) {
            throw new IOException(file + " has the link type " + linkType + ", which is not read");
        }
        final Map<String, FlowBuilder> flows = new LinkedHashMap<>();
        int position = 24;
        while (position + 16 <= buffer.limit()) {
            final int capturedLength = buffer.getInt(position + 8);
            final int originalLength = buffer.getInt(position + 12);
            final int packet = position + 16;
            if (capturedLength < 0 || packet + capturedLength > buffer.limit()) {
                break; // a record cut short, as when tcpdump was stopped while writing it
            }
            readPacket(buffer, packet, capturedLength, originalLength, linkType, names, flows);
            position = packet + capturedLength;
        }
        return new Result(file, flows.values().stream().map(flow -> flow.build(splitIntoUnits)).toList());
    }

    private static void readPacket(final ByteBuffer buffer, final int start, final int length, final int originalLength, final int linkType,
                                   final Map<String, String> names, final Map<String, FlowBuilder> flows) {
        final ByteBuffer packet = buffer.duplicate().order(ByteOrder.BIG_ENDIAN);
        int offset;
        int etherType;
        switch (linkType) {
            case LINKTYPE_ETHERNET -> {
                if (length < 14) {
                    return;
                }
                etherType = packet.getShort(start + 12) & 0xffff;
                offset = start + 14;
                if (etherType == ETHERTYPE_VLAN && length >= 18) {
                    etherType = packet.getShort(start + 16) & 0xffff;
                    offset += 4;
                }
            }
            case LINKTYPE_LINUX_SLL -> {
                if (length < 16) {
                    return;
                }
                etherType = packet.getShort(start + 14) & 0xffff;
                offset = start + 16;
            }
            default -> {
                if (length < 20) {
                    return;
                }
                etherType = packet.getShort(start) & 0xffff;
                offset = start + 20;
            }
        }
        final int end = start + length;
        if (etherType != ETHERTYPE_IPV4 || offset + 20 > end || (packet.get(offset) >> 4) != 4) {
            return;
        }
        final int ipHeader = (packet.get(offset) & 0x0f) * 4;
        final int ipLength = packet.getShort(offset + 2) & 0xffff;
        if ((packet.get(offset + 9) & 0xff) != PROTOCOL_TCP || offset + ipHeader + 20 > end) {
            return;
        }
        final String source = address(packet, offset + 12);
        final String destination = address(packet, offset + 16);
        final int tcp = offset + ipHeader;
        final int sourcePort = packet.getShort(tcp) & 0xffff;
        final int destinationPort = packet.getShort(tcp + 2) & 0xffff;
        final long sequence = packet.getInt(tcp + 4) & 0xffffffffL;
        final int tcpHeader = ((packet.get(tcp + 12) >> 4) & 0x0f) * 4;
        final boolean syn = (packet.get(tcp + 13) & TCP_SYN) != 0;
        final int payloadStart = tcp + tcpHeader;
        final int payloadLength = Math.max(0, Math.min(ipLength - ipHeader - tcpHeader, end - payloadStart));
        final byte[] payload = new byte[payloadLength];
        packet.get(payloadStart, payload);

        final Endpoint from = new Endpoint(source, sourcePort, names.getOrDefault(source, source));
        final Endpoint to = new Endpoint(destination, destinationPort, names.getOrDefault(destination, destination));
        flows.computeIfAbsent(from + ">" + to, key -> new FlowBuilder(from, to)).add(sequence, syn, payload, originalLength);
    }

    private static String address(final ByteBuffer packet, final int offset) {
        return (packet.get(offset) & 0xff) + "." + (packet.get(offset + 1) & 0xff) + "." + (packet.get(offset + 2) & 0xff) + "." + (packet.get(offset + 3) & 0xff);
    }

    /**
     * One end of a TCP connection.
     *
     * @param address the IPv4 address
     * @param port    the port
     * @param name    the name of the address: "relay", the domain of a server, or the address itself
     */
    public record Endpoint(String address, int port, String name) {
        @Override
        public String toString() {
            return name + ":" + port;
        }
    }

    /**
     * What a flow's bytes were, as the units of an XML stream.
     */
    public enum Kind {
        /** The XML declaration. */
        DECLARATION,
        /** The stream header (the opening stream:stream tag). */
        STREAM_HEADER,
        /** A top-level element of the stream: a stanza, or a dialback or stream element. */
        ELEMENT,
        /** Whitespace between top-level elements, such as a keepalive. */
        WHITESPACE,
        /** The end of the stream (the closing stream:stream tag). */
        STREAM_END,
        /** Bytes that could not be read as any of the above, such as the rest of an element that a capture joined part-way. */
        FRAGMENT
    }

    /**
     * A unit of the XML stream of a flow, and how many bytes it took.
     *
     * @param kind  what it is
     * @param name  for an element, its qualified name (such as "message" or "db:result"); otherwise empty
     * @param bytes how many bytes it took on the stream
     * @param text  its bytes, as UTF-8
     */
    public record Unit(Kind kind, String name, int bytes, String text) {
    }

    /**
     * One direction of one TCP connection, as captured.
     *
     * @param source             the sender
     * @param destination        the receiver
     * @param packets            the packets captured
     * @param frameBytes         the bytes of those packets on the wire, with every header
     * @param payloadBytes       the bytes of the TCP stream, each counted once
     * @param retransmittedBytes the bytes of the TCP stream captured more than once
     * @param outOfOrderSegments the segments with data that arrived below the highest sequence number already seen
     *                           (reordered, or retransmitted)
     * @param missingBytes       the bytes of gaps in the sequence numbers, which the capture never saw
     * @param units              the bytes of the stream, as the units of an XML stream
     */
    public record Flow(Endpoint source, Endpoint destination, long packets, long frameBytes, long payloadBytes,
                       long retransmittedBytes, long outOfOrderSegments, long missingBytes, List<Unit> units) {
        @Override
        public String toString() {
            final Map<String, Long> byKind = units.stream().collect(Collectors.groupingBy(
                    unit -> unit.kind() == Kind.ELEMENT ? unit.name() : unit.kind().name().toLowerCase(), LinkedHashMap::new,
                    Collectors.summingLong(Unit::bytes)));
            return source + " -> " + destination + ": " + packets + " packets, " + frameBytes + " bytes on the wire, " + payloadBytes
                    + " bytes of stream, " + retransmittedBytes + " retransmitted, " + outOfOrderSegments + " segments out of order, "
                    + missingBytes + " missing; bytes by unit " + byKind;
        }
    }

    /**
     * The flows of a capture.
     *
     * @param file  the capture file
     * @param flows the flows, in the order in which their first packet was captured
     */
    public record Result(Path file, List<Flow> flows) {
        /**
         * The flows from the relay to a server: what the relay passed on towards it, on every connection.
         *
         * @param domain the domain of the server
         * @return those flows
         */
        public List<Flow> towards(final String domain) {
            return flows.stream().filter(flow -> FederatedTestEnvironment.RELAY_NAME.equals(flow.source().name())
                    && domain.equals(flow.destination().name())).toList();
        }

        /**
         * The bytes of TCP stream that the relay passed on towards a server, each counted once.
         *
         * @param domain the domain of the server
         * @return the number of bytes
         */
        public long payloadBytesTowards(final String domain) {
            return towards(domain).stream().mapToLong(Flow::payloadBytes).sum();
        }

        /**
         * The units of the XML streams that the relay passed on towards a server.
         *
         * @param domain the domain of the server
         * @return the units, flow by flow
         */
        public List<Unit> unitsTowards(final String domain) {
            return towards(domain).stream().flatMap(flow -> flow.units().stream()).toList();
        }

        /**
         * A line per flow.
         */
        public String summary() {
            return flows.stream().map(Flow::toString).collect(Collectors.joining("\n"));
        }
    }

    // A TCP segment with data: its sequence number relative to the start of the flow's data, its data, and its position
    // in the capture.
    private record Segment(long sequence, byte[] data, int order) {
    }

    private static final class FlowBuilder {
        private final Endpoint source;
        private final Endpoint destination;
        private final List<Long> rawSequences = new ArrayList<>();
        private final List<byte[]> rawData = new ArrayList<>();
        private Long base;
        private boolean startSeen;
        private long packets;
        private long frameBytes;

        FlowBuilder(final Endpoint source, final Endpoint destination) {
            this.source = source;
            this.destination = destination;
        }

        void add(final long sequence, final boolean syn, final byte[] payload, final int frameLength) {
            packets++;
            frameBytes += frameLength;
            if (syn) {
                // The data of the flow starts after the SYN, which takes one sequence number.
                base = (sequence + 1) & 0xffffffffL;
                startSeen = true;
            }
            if (payload.length > 0) {
                if (base == null) {
                    base = sequence;
                }
                rawSequences.add(sequence);
                rawData.add(payload);
            }
        }

        Flow build(final boolean splitIntoUnits) {
            final List<Segment> segments = new ArrayList<>();
            long highest = Long.MIN_VALUE;
            long outOfOrder = 0;
            long total = 0;
            for (int i = 0; i < rawData.size(); i++) {
                // The difference from the base, as a signed 32-bit number, so that a segment captured before the first one
                // in sequence, or after the sequence number wrapped, still lands in place.
                final long relative = (int) (rawSequences.get(i) - base);
                final byte[] data = rawData.get(i);
                if (relative < highest) {
                    outOfOrder++;
                }
                highest = Math.max(highest, relative + data.length);
                total += data.length;
                segments.add(new Segment(relative, data, i));
            }
            segments.sort(Comparator.comparingLong(Segment::sequence).thenComparingInt(Segment::order));

            // Reassembled into runs of contiguous bytes; a gap starts a new run.
            final List<byte[]> runs = new ArrayList<>();
            final List<Boolean> runStartsAtStreamStart = new ArrayList<>();
            java.io.ByteArrayOutputStream run = null;
            long end = 0;
            long unique = 0;
            long missing = 0;
            for (final Segment segment : segments) {
                final long segmentEnd = segment.sequence() + segment.data().length;
                if (run == null || segment.sequence() > end) {
                    if (run != null) {
                        runs.add(run.toByteArray());
                        missing += segment.sequence() - end;
                    }
                    run = new java.io.ByteArrayOutputStream();
                    runStartsAtStreamStart.add(startSeen && segment.sequence() == 0);
                    end = segment.sequence();
                }
                if (segmentEnd > end) {
                    final int skip = (int) (end - segment.sequence());
                    run.write(segment.data(), skip, segment.data().length - skip);
                    unique += segmentEnd - end;
                    end = segmentEnd;
                }
            }
            if (run != null) {
                runs.add(run.toByteArray());
            }
            final List<Unit> units = new ArrayList<>();
            for (int i = 0; splitIntoUnits && i < runs.size(); i++) {
                units.addAll(XmlStreamUnits.split(runs.get(i), runStartsAtStreamStart.get(i)));
            }
            return new Flow(source, destination, packets, frameBytes, unique, total - unique, outOfOrder, missing, List.copyOf(units));
        }
    }

    /**
     * Splits the bytes of an XML stream into its units. Not a validating parser: it follows the depth of the elements by
     * their tags, skipping quoted attribute values, comments and CDATA sections, which is enough to find where each
     * top-level element starts and ends.
     */
    static final class XmlStreamUnits {
        private XmlStreamUnits() {
        }

        /**
         * @param data            the bytes
         * @param atStreamStart   whether they start at the start of the stream (before the stream header); otherwise they
         *                        are read as starting within the stream, between two top-level elements
         * @return the units, in order, whose bytes add up to the bytes given
         */
        static List<Unit> split(final byte[] data, final boolean atStreamStart) {
            final List<Unit> units = new ArrayList<>();
            int depth = atStreamStart ? 0 : 1;
            int unitStart = -1;
            String unitName = "";
            int position = 0;
            while (position < data.length) {
                if (unitStart < 0 && data[position] != '<') {
                    final int start = position;
                    while (position < data.length && data[position] != '<') {
                        position++;
                    }
                    final boolean blank = new String(data, start, position - start, StandardCharsets.UTF_8).isBlank();
                    add(units, blank ? Kind.WHITESPACE : Kind.FRAGMENT, "", data, start, position);
                    continue;
                }
                if (data[position] != '<') {
                    position++; // text within an element
                    continue;
                }
                final int tagEnd = tagEnd(data, position);
                if (tagEnd < 0) {
                    break; // a tag cut short at the end of the bytes
                }
                final String tag = new String(data, position, tagEnd - position, StandardCharsets.UTF_8);
                if (tag.startsWith("<?")) {
                    if (unitStart < 0) {
                        add(units, Kind.DECLARATION, "", data, position, tagEnd);
                    }
                } else if (tag.startsWith("<!")) {
                    // A comment or CDATA section: part of whatever it is in.
                    if (unitStart < 0) {
                        add(units, Kind.FRAGMENT, "", data, position, tagEnd);
                    }
                } else if (tag.startsWith("</")) {
                    final String name = name(tag.substring(2));
                    if (isStream(name)) {
                        if (unitStart >= 0) {
                            add(units, Kind.FRAGMENT, "", data, unitStart, position);
                            unitStart = -1;
                        }
                        add(units, Kind.STREAM_END, "", data, position, tagEnd);
                        depth = 0;
                    } else if (unitStart < 0 || depth <= 1) {
                        // The end of an element whose start was not captured.
                        add(units, Kind.FRAGMENT, "", data, unitStart < 0 ? position : unitStart, tagEnd);
                        unitStart = -1;
                        depth = 1;
                    } else {
                        depth--;
                        if (depth == 1) {
                            add(units, Kind.ELEMENT, unitName, data, unitStart, tagEnd);
                            unitStart = -1;
                        }
                    }
                } else {
                    final String name = name(tag.substring(1));
                    final boolean empty = tag.endsWith("/>");
                    if (isStream(name) && !empty) {
                        if (unitStart >= 0) {
                            add(units, Kind.FRAGMENT, "", data, unitStart, position);
                            unitStart = -1;
                        }
                        add(units, Kind.STREAM_HEADER, "", data, position, tagEnd);
                        depth = 1;
                    } else if (unitStart < 0) {
                        if (empty) {
                            add(units, Kind.ELEMENT, name, data, position, tagEnd);
                        } else {
                            unitStart = position;
                            unitName = name;
                            depth = 2;
                        }
                    } else if (!empty) {
                        depth++;
                    }
                }
                position = tagEnd;
            }
            final int consumed = units.stream().mapToInt(Unit::bytes).sum();
            if (consumed < data.length) {
                add(units, Kind.FRAGMENT, "", data, consumed, data.length);
            }
            return units;
        }

        private static boolean isStream(final String name) {
            return "stream:stream".equals(name) || "stream".equals(name);
        }

        // The qualified name at the start of a tag's text (after '<' or '</').
        private static String name(final String rest) {
            int end = 0;
            while (end < rest.length() && !Character.isWhitespace(rest.charAt(end)) && rest.charAt(end) != '>' && rest.charAt(end) != '/') {
                end++;
            }
            return rest.substring(0, end);
        }

        // The position after the '>' that ends the tag (or comment, CDATA section or processing instruction) that starts
        // at a position, or -1 if the bytes end first.
        private static int tagEnd(final byte[] data, final int start) {
            if (startsWith(data, start, "<!--")) {
                return after(data, start + 4, "-->");
            }
            if (startsWith(data, start, "<![CDATA[")) {
                return after(data, start + 9, "]]>");
            }
            byte quote = 0;
            for (int i = start + 1; i < data.length; i++) {
                final byte b = data[i];
                if (quote != 0) {
                    if (b == quote) {
                        quote = 0;
                    }
                } else if (b == '"' || b == '\'') {
                    quote = b;
                } else if (b == '>') {
                    return i + 1;
                }
            }
            return -1;
        }

        private static boolean startsWith(final byte[] data, final int start, final String prefix) {
            if (start + prefix.length() > data.length) {
                return false;
            }
            for (int i = 0; i < prefix.length(); i++) {
                if (data[start + i] != prefix.charAt(i)) {
                    return false;
                }
            }
            return true;
        }

        private static int after(final byte[] data, final int from, final String terminator) {
            for (int i = from; i + terminator.length() <= data.length; i++) {
                if (startsWith(data, i, terminator)) {
                    return i + terminator.length();
                }
            }
            return -1;
        }

        private static void add(final List<Unit> units, final Kind kind, final String name, final byte[] data, final int start, final int end) {
            units.add(new Unit(kind, name, end - start, new String(data, start, end - start, StandardCharsets.UTF_8)));
        }
    }
}

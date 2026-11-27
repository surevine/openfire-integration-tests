package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.SmackConfiguration;
import org.jivesoftware.smack.packet.ExtensionElement;
import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smack.packet.StandardExtensionElement;
import org.jivesoftware.smack.packet.XmlEnvironment;
import org.jivesoftware.smack.util.PacketParserUtils;
import org.jivesoftware.smack.xml.SmackXmlParser;
import org.jivesoftware.smack.xml.XmlPullParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * A fake FMUC (XEP-0289) node: rooms on a domain of their own that take part in FMUC with real rooms on Openfire, by
 * sending and receiving raw FMUC stanzas, so that a test can make such a room do what a real node would not.
 *
 * It is an external component (XEP-0114) connected to one Openfire server under a subdomain of that server (in the
 * test environment, {@link FederatedTestEnvironment#FMUC_PEER_COMPONENT_DOMAIN} on the second server). A room on the
 * other server therefore exchanges stanzas with it over the ordinary server-to-server connection, exactly as it does
 * with a room on the second server's conference service: to Openfire, it is a room on a remote FMUC node.
 *
 * The node acts as the joining node of the join handshake, following what Openfire's FMUCHandler does in that role
 * (FMUCHandler.initiateFederationOutbound, doPropagateOutbound, generateJoinStanza; OutboundJoinProgress):
 *
 * - every stanza carries {@code <fmuc xmlns="http://isode.com/protocol/fmuc" from="..."/>}, whose {@code from} is the
 *   real address of the user that the stanza is about or from;
 * - a stanza from one of its occupants is sent from the occupant's address in the node's room (room@domain/nickname)
 *   to the occupant address of the same nickname in the joined room (joined-room@service/nickname);
 * - a join, the first of which asks to join the federation, is a presence with {@code <x xmlns="http://jabber.org/protocol/muc"/>}
 *   and an {@code <x xmlns="http://jabber.org/protocol/muc#user">} item that carries the occupant's role and
 *   affiliation;
 * - the joined room answers with its occupants (presences), its history (messages with a body) and its subject (a
 *   message with a subject, which completes the join), or with a presence that carries {@code <reject/>};
 * - a leave is an unavailable presence with role "none"; the joined room confirms that the node's last occupant left
 *   with a presence that carries {@code <left/>}.
 *
 * Nothing that the node sends is checked against what a real node would send: that is the point of it. It keeps every
 * stanza it receives, and answers each IQ request it receives (service discovery with an identity of a text conference,
 * anything else with service-unavailable). It does not yet act as a joined node, or relay between rooms.
 */
public class FakeFmucNode implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(FakeFmucNode.class);

    public static final String FMUC_NAMESPACE = "http://isode.com/protocol/fmuc";
    private static final String MUC_NAMESPACE = "http://jabber.org/protocol/muc";
    private static final String MUC_USER_NAMESPACE = "http://jabber.org/protocol/muc#user";
    private static final String DISCO_INFO_NAMESPACE = "http://jabber.org/protocol/disco#info";
    private static final String COMPONENT_NAMESPACE = "jabber:component:accept";
    private static final String STREAM_NAMESPACE = "http://etherx.jabber.org/streams";

    // Time for the server to open its stream, and to accept the handshake.
    private static final Duration HANDSHAKE_TIMEOUT = Duration.ofSeconds(20);

    // How long nothing more must arrive from the joined room after a subject message, for the answer to a request to
    // join to be complete. The room sends the whole answer at once, within milliseconds.
    private static final Duration JOIN_RESPONSE_QUIET = Duration.ofSeconds(1);

    private final String domain;
    private final Socket socket;
    private final Writer writer;
    private final List<Stanza> received = Collections.synchronizedList(new ArrayList<>());
    private final CompletableFuture<String> streamId = new CompletableFuture<>();
    private final CompletableFuture<Void> handshakeAccepted = new CompletableFuture<>();

    /**
     * What the joined room sent in answer to the node's request to join: its occupants, its history and its subject (or
     * a rejection), in the order received.
     */
    public record JoinResponse(List<Presence> occupants, List<Message> history, Message subject, Presence rejection) {
        public boolean isRejected() {
            return rejection != null;
        }
    }

    private FakeFmucNode(final String domain, final Socket socket) throws IOException {
        this.domain = domain;
        this.socket = socket;
        this.writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
    }

    /**
     * Connects to a server as an external component (XEP-0114) and authenticates with the handshake.
     *
     * @param address where the server accepts external components
     * @param domain  the domain of the component, a subdomain of the server's domain
     * @param secret  the component's shared secret
     * @return the node, ready to send and receive
     * @throws IOException if the connection fails, or the server does not accept the handshake in time
     */
    public static FakeFmucNode connect(final InetSocketAddress address, final String domain, final String secret) throws IOException {
        // Smack's providers (for MUC presences, among others) are registered when Smack is initialised.
        SmackConfiguration.getVersion();
        final Socket socket = new Socket();
        socket.connect(address, (int) HANDSHAKE_TIMEOUT.toMillis());
        final FakeFmucNode node = new FakeFmucNode(domain, socket);
        final Thread reader = new Thread(node::read, "fake-fmuc-node-" + domain);
        reader.setDaemon(true);
        reader.start();
        try {
            node.write("<?xml version='1.0'?><stream:stream xmlns='" + COMPONENT_NAMESPACE + "' xmlns:stream='" + STREAM_NAMESPACE
                    + "' to='" + escape(domain) + "'>");
            final String id = node.streamId.get(HANDSHAKE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            node.write("<handshake>" + handshake(id, secret) + "</handshake>");
            node.handshakeAccepted.get(HANDSHAKE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            node.close();
            throw new IOException("Could not connect " + domain + " as an external component to " + address + ".", e);
        }
        logger.info("Fake FMUC node {} connected to {}.", domain, address);
        return node;
    }

    /**
     * The domain of the node.
     */
    public String domain() {
        return domain;
    }

    /**
     * The address of a room on the node.
     */
    public String room(final String name) {
        return name + "@" + domain;
    }

    /**
     * Sends the presence of an occupant joining through the node, as Openfire's FMUCHandler.generateJoinStanza does:
     * the first one that the node sends to a room asks to join the federation, and later ones add an occupant.
     *
     * @param room        the name of the node's room
     * @param joinedRoom  the address of the joined room
     * @param nickname    the occupant's nickname
     * @param userAddress the occupant's real address, which the stanza claims
     * @param role        the role that the stanza claims for the occupant (such as "participant" or "moderator")
     * @param affiliation the affiliation that the stanza claims for the occupant (such as "none" or "owner")
     */
    public void sendJoin(final String room, final String joinedRoom, final String nickname, final String userAddress,
                         final String role, final String affiliation) throws IOException {
        write("<presence from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(joinedRoom + "/" + nickname) + "'>"
                + "<x xmlns='" + MUC_NAMESPACE + "'/>"
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='" + escape(affiliation) + "' role='" + escape(role) + "'/></x>"
                + fmuc(userAddress)
                + "</presence>");
    }

    /**
     * Sends the presence of an occupant leaving through the node, as Openfire's FMUCHandler.doStopOutbound does.
     */
    public void sendLeave(final String room, final String joinedRoom, final String nickname, final String userAddress) throws IOException {
        write("<presence type='unavailable' from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(joinedRoom + "/" + nickname) + "'>"
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item role='none'/></x>"
                + fmuc(userAddress)
                + "</presence>");
    }

    /**
     * Sends a group chat message into the joined room, as Openfire's FMUCHandler.doPropagateOutbound does for a message
     * from an occupant.
     *
     * @param room        the name of the node's room
     * @param joinedRoom  the address of the joined room
     * @param nickname    the nickname that the message is sent from (the resource of its 'from' address)
     * @param userAddress the real address of the author, which the stanza claims in its fmuc element
     * @param body        the text of the message
     * @return the id of the message
     */
    public String sendGroupchat(final String room, final String joinedRoom, final String nickname, final String userAddress,
                                final String body) throws IOException {
        final String id = UUID.randomUUID().toString();
        write("<message type='groupchat' id='" + id + "' from='" + escape(room(room) + "/" + nickname) + "' to='"
                + escape(joinedRoom + "/" + nickname) + "'><body>" + escape(body) + "</body>" + fmuc(userAddress) + "</message>");
        return id;
    }

    /**
     * Sends a group chat message that changes the subject of the joined room, as Openfire's
     * FMUCHandler.doPropagateOutbound does for a subject change by an occupant.
     *
     * @param room        the name of the node's room
     * @param joinedRoom  the address of the joined room
     * @param nickname    the nickname that the change is sent from
     * @param userAddress the real address of the occupant, which the stanza claims in its fmuc element
     * @param subject     the new subject
     */
    public void sendSubject(final String room, final String joinedRoom, final String nickname, final String userAddress,
                            final String subject) throws IOException {
        write("<message type='groupchat' id='" + UUID.randomUUID() + "' from='" + escape(room(room) + "/" + nickname) + "' to='"
                + escape(joinedRoom + "/" + nickname) + "'><subject>" + escape(subject) + "</subject>" + fmuc(userAddress) + "</message>");
    }

    /**
     * Sends a stanza exactly as given: nothing is added to it and nothing in it is checked.
     *
     * @param xml the stanza, as XML
     */
    public void sendRaw(final String xml) throws IOException {
        write(xml);
    }

    /**
     * Waits until the joined room has answered the request to join it, with a rejection, or with its occupants, its
     * history and its subject, and returns what it sent.
     *
     * The joined room sends its subject last. Its history can hold earlier subject changes too, so a subject message
     * ends the answer only once nothing more has arrived from the room for {@link #JOIN_RESPONSE_QUIET}; the subject is
     * the last subject message, and the history is every message before it.
     *
     * @param room       the name of the node's room
     * @param joinedRoom the address of the joined room
     * @return the answer, or empty if it did not complete in time
     */
    public Optional<JoinResponse> awaitJoinResponse(final String room, final String joinedRoom, final Duration timeout) throws InterruptedException {
        final Instant deadline = Instant.now().plus(timeout);
        int seen = -1;
        Instant lastChange = Instant.now();
        while (Instant.now().isBefore(deadline)) {
            final List<Stanza> fromRoom = receivedFrom(joinedRoom, room);
            if (fromRoom.size() != seen) {
                seen = fromRoom.size();
                lastChange = Instant.now();
            }
            final List<Presence> occupants = new ArrayList<>();
            final List<Message> messages = new ArrayList<>();
            int lastSubject = -1;
            for (final Stanza stanza : fromRoom) {
                if (stanza instanceof Presence presence) {
                    if (hasFmucChild(presence, "reject")) {
                        return Optional.of(new JoinResponse(occupants, messages, null, presence));
                    }
                    occupants.add(presence);
                } else if (stanza instanceof Message message) {
                    if (message.toXML().toString().contains("<subject")) {
                        lastSubject = messages.size();
                    }
                    messages.add(message);
                }
            }
            if (lastSubject >= 0 && Duration.between(lastChange, Instant.now()).compareTo(JOIN_RESPONSE_QUIET) >= 0) {
                return Optional.of(new JoinResponse(occupants, List.copyOf(messages.subList(0, lastSubject)), messages.get(lastSubject), null));
            }
            // Fine enough not to add noticeably to the wait, coarse enough not to load the test machine.
            Thread.sleep(100);
        }
        return Optional.empty();
    }

    /**
     * Waits until the node has received a stanza that matches a condition.
     *
     * @return the first such stanza, or empty if none arrived in time
     */
    public Optional<Stanza> await(final Predicate<Stanza> condition, final Duration timeout) throws InterruptedException {
        final Instant deadline = Instant.now().plus(timeout);
        while (true) {
            synchronized (received) {
                final Optional<Stanza> found = received.stream().filter(condition).findFirst();
                if (found.isPresent()) {
                    return found;
                }
            }
            if (!Instant.now().isBefore(deadline)) {
                return Optional.empty();
            }
            // Fine enough not to add noticeably to the wait, coarse enough not to load the test machine.
            Thread.sleep(100);
        }
    }

    /**
     * Every stanza that the node has received, in order.
     */
    public List<Stanza> received() {
        synchronized (received) {
            return List.copyOf(received);
        }
    }

    /**
     * The stanzas that the node received from a room (its bare address, or an occupant address in it) addressed to one
     * of the node's rooms, in order.
     */
    public List<Stanza> receivedFrom(final String joinedRoom, final String room) {
        synchronized (received) {
            return received.stream()
                    .filter(stanza -> stanza.getFrom() != null && stanza.getFrom().asBareJid().toString().equals(joinedRoom))
                    .filter(stanza -> stanza.getTo() != null && stanza.getTo().asBareJid().toString().equals(room(room)))
                    .toList();
        }
    }

    /**
     * The 'from' attribute of a stanza's fmuc element: the real address of the user that the stanza is about or from.
     *
     * @return the value, or null if the stanza has no fmuc element or the element has no such attribute
     */
    public static String fmucFrom(final Stanza stanza) {
        final ExtensionElement fmuc = stanza.getExtensionElement("fmuc", FMUC_NAMESPACE);
        return fmuc instanceof StandardExtensionElement standard ? standard.getAttributeValue("from") : null;
    }

    /**
     * Whether a stanza that the node received is a message with the given body. Smack parses the body of a stanza
     * received on a component stream into the stream's namespace, so Message.getBody does not find it; the stanza's XML
     * is searched instead.
     */
    public static boolean hasBody(final Stanza stanza, final String body) {
        return stanza instanceof Message && stanza.toXML().toString().matches("(?s).*<body[^>]*>" + java.util.regex.Pattern.quote(escape(body)) + "</body>.*");
    }

    /**
     * Whether a stanza that the node received is a joined room's rejection of a request to join it (a presence whose
     * fmuc element holds a reject element).
     */
    public static boolean isRejection(final Stanza stanza) {
        return stanza instanceof Presence && hasFmucChild(stanza, "reject");
    }

    private static boolean hasFmucChild(final Stanza stanza, final String child) {
        final ExtensionElement fmuc = stanza.getExtensionElement("fmuc", FMUC_NAMESPACE);
        return fmuc instanceof StandardExtensionElement standard && standard.getFirstElement(child) != null;
    }

    /**
     * Closes the stream and the connection. The server then removes the component.
     */
    @Override
    public void close() {
        try {
            write("</stream:stream>");
        } catch (IOException e) {
            logger.debug("Could not close the stream of {}.", domain, e);
        }
        try {
            socket.close();
        } catch (IOException e) {
            logger.debug("Could not close the connection of {}.", domain, e);
        }
    }

    private synchronized void write(final String xml) throws IOException {
        logger.info("Fake FMUC node {} sends: {}", domain, xml);
        writer.write(xml);
        writer.flush();
    }

    /**
     * Reads the server's stream until it ends: the stream header (for its id), the handshake confirmation, and stanzas.
     */
    private void read() {
        try {
            final XmlPullParser parser = SmackXmlParser.newXmlParser(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            while (true) {
                final XmlPullParser.Event event = parser.next();
                if (event == XmlPullParser.Event.END_DOCUMENT) {
                    break;
                }
                if (event == XmlPullParser.Event.START_ELEMENT && parser.getDepth() == 1) {
                    streamId.complete(parser.getAttributeValue("id"));
                } else if (event == XmlPullParser.Event.START_ELEMENT && parser.getDepth() == 2) {
                    switch (parser.getName()) {
                        case "handshake" -> {
                            skipElement(parser);
                            handshakeAccepted.complete(null);
                        }
                        case "error" -> {
                            final String error = PacketParserUtils.parseStreamError(parser).toXML().toString();
                            logger.warn("Fake FMUC node {} received a stream error: {}", domain, error);
                            handshakeAccepted.completeExceptionally(new IOException("Stream error: " + error));
                        }
                        case "message", "presence", "iq" -> receive(PacketParserUtils.parseStanza(parser, XmlEnvironment.EMPTY));
                        default -> {
                            logger.info("Fake FMUC node {} ignores an element of the stream: {}", domain, parser.getName());
                            skipElement(parser);
                        }
                    }
                } else if (event == XmlPullParser.Event.END_ELEMENT && parser.getDepth() == 1) {
                    break;
                }
            }
            logger.info("Fake FMUC node {}: the server closed the stream.", domain);
        } catch (Exception e) {
            if (!socket.isClosed()) {
                logger.warn("Fake FMUC node {} stopped reading.", domain, e);
            }
        }
        streamId.completeExceptionally(new IOException("The stream ended."));
        handshakeAccepted.completeExceptionally(new IOException("The stream ended."));
    }

    private void receive(final Stanza stanza) throws IOException {
        logger.info("Fake FMUC node {} received: {}", domain, stanza.toXML());
        received.add(stanza);
        if (stanza instanceof IQ iq && (iq.getType() == IQ.Type.get || iq.getType() == IQ.Type.set)) {
            final String id = escape(iq.getStanzaId());
            final String to = escape(iq.getFrom().toString());
            final String from = escape(iq.getTo().toString());
            if (iq.getType() == IQ.Type.get && iq.toXML().toString().contains(DISCO_INFO_NAMESPACE)) {
                write("<iq type='result' id='" + id + "' from='" + from + "' to='" + to + "'><query xmlns='" + DISCO_INFO_NAMESPACE + "'>"
                        + "<identity category='conference' type='text' name='Fake FMUC node'/>"
                        + "<feature var='" + DISCO_INFO_NAMESPACE + "'/><feature var='" + MUC_NAMESPACE + "'/></query></iq>");
            } else {
                write("<iq type='error' id='" + id + "' from='" + from + "' to='" + to + "'><error type='cancel'>"
                        + "<service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>");
            }
        }
    }

    private static void skipElement(final XmlPullParser parser) throws Exception {
        final int depth = parser.getDepth();
        while (!(parser.next() == XmlPullParser.Event.END_ELEMENT && parser.getDepth() == depth)) {
            // Skip the element's content.
        }
    }

    private static String fmuc(final String userAddress) {
        return "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(userAddress) + "'/>";
    }

    /**
     * The handshake of XEP-0114: the hexadecimal SHA-1 hash of the stream id followed by the secret.
     */
    private static String handshake(final String streamId, final String secret) throws NoSuchAlgorithmException {
        final MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        return HexFormat.of().formatHex(sha1.digest((streamId + secret).getBytes(StandardCharsets.UTF_8)));
    }

    private static String escape(final String text) {
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("'", "&apos;").replace("\"", "&quot;");
    }
}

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
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * A fake FMUC (XEP-0289) node: rooms on a domain of their own that take part in FMUC with real rooms on Openfire, by
 * sending and receiving raw FMUC stanzas, so that a test can make such a room do what a real node would not.
 *
 * It is an external component (XEP-0114) connected to one Openfire server under a subdomain of that server (in the
 * test environment, {@link FederatedTestEnvironment#FMUC_PEER_COMPONENT_DOMAIN} on the second server). A room on the
 * other server therefore exchanges stanzas with it over the ordinary server-to-server connection, exactly as it does
 * with a room on the second server's conference service: to Openfire, it is a room on a remote FMUC node.
 *
 * The node can play either side of a federation, in the wire format of the FMUC profile of Openfire
 * (doc/plans/2026-11-28-fmuc-federated-muc-rework.md, "Wire format"): as a joining node it sends a join request and
 * then the stanzas of its occupants; as a joined node ({@link #playJoinedRoom(String)}) it answers a join request with
 * the occupants, history and subject that a test gave it, or with a refusal, or not at all. It answers pings as a test
 * tells it to ({@link #answerPings(PingAnswer)}). In the dialect {@link Dialect#PUBLISHED_XEP_ONLY} it sends only what
 * XEP-0289 0.2.1 shows: no first-join marker, no timestamps, no message identity, no 'stop' in an end notice, the
 * legacy delay element, and the joiner echoed in a join answer.
 *
 * The forms it sends:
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
 * stanza it receives, with the time it arrived ({@link #arrivals()}), passes each to the listeners that a caller added
 * ({@link #addListener(Consumer)}), and answers each IQ request it receives (service discovery with an identity of a
 * text conference, a ping as the test asked, anything else with service-unavailable). It does not relay between rooms.
 * {@link PublishedXepNode} builds a room on it that behaves as the published XEP describes.
 */
public class FakeFmucNode implements AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(FakeFmucNode.class);

    public static final String FMUC_NAMESPACE = "http://isode.com/protocol/fmuc";

    /**
     * The domain of the real addresses of the users that a test has the node announce: a domain that neither server of
     * the test environment hosts (RFC 6761 reserves "example"). A server drops the announcement of an occupant whose
     * real address is on a domain it hosts, its external components included (R44), so a user on the node's own domain
     * would not be passed on to a room on the second server. Nothing is delivered to these addresses.
     */
    public static final String REMOTE_USER_DOMAIN = "remote.example";

    private static final String MUC_NAMESPACE = "http://jabber.org/protocol/muc";
    private static final String MUC_USER_NAMESPACE = "http://jabber.org/protocol/muc#user";
    private static final String DISCO_INFO_NAMESPACE = "http://jabber.org/protocol/disco#info";
    private static final String PING_NAMESPACE = "urn:xmpp:ping";
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final String COMPONENT_NAMESPACE = "jabber:component:accept";
    private static final String STREAM_NAMESPACE = "http://etherx.jabber.org/streams";

    // Time for the server to open its stream, and to accept the handshake.
    private static final Duration HANDSHAKE_TIMEOUT = Duration.ofSeconds(20);

    // How long nothing more must arrive from the joined room after a subject message, for the answer to a request to
    // join to be complete. The room sends the whole answer at once, within milliseconds.
    private static final Duration JOIN_RESPONSE_QUIET = Duration.ofSeconds(1);

    // How long the node waits for the answer to one request of awaitReachableFrom before it sends another. An answer
    // that the server held while it was failing to connect to the node's domain is dropped, not returned, so the node
    // asks again rather than waiting for it.
    private static final Duration REACHABILITY_ATTEMPT = Duration.ofSeconds(2);

    private final String domain;
    private final Socket socket;
    private final Writer writer;
    private final List<Stanza> received = Collections.synchronizedList(new ArrayList<>());
    private final List<Arrival> arrivals = Collections.synchronizedList(new ArrayList<>());
    private final List<Consumer<Stanza>> listeners = new CopyOnWriteArrayList<>();
    private final CompletableFuture<String> streamId = new CompletableFuture<>();
    private final CompletableFuture<Void> handshakeAccepted = new CompletableFuture<>();
    private final Map<String, JoinedRoom> joinedRooms = new ConcurrentHashMap<>();
    private volatile Dialect dialect = Dialect.PROFILE;
    private volatile PingAnswer pingAnswer = PingAnswer.RESULT;
    private volatile boolean messagesToBareAddress = false;

    /**
     * What the node sends beyond the forms of the published XEP.
     */
    public enum Dialect {
        /**
         * The wire format of Openfire's FMUC profile: the first-join marker on a join request, 'sync_stamp' on every
         * stanza, 'origin_id' on every message with a body, and 'stop' in every end notice.
         */
        PROFILE,
        /**
         * Only what XEP-0289 0.2.1 shows: none of the above, the legacy delay element on history, and the joiner
         * echoed in a join answer.
         */
        PUBLISHED_XEP_ONLY
    }

    /**
     * What the node does with a ping (XEP-0199) that it receives.
     */
    public enum PingAnswer {
        /** Answers with a result. */
        RESULT,
        /** Does not answer. */
        NONE,
        /** Answers with the error item-not-found, as a server does for a room that does not exist. */
        ITEM_NOT_FOUND,
        /** Answers with the error service-unavailable, as an entity that does not support ping does. */
        SERVICE_UNAVAILABLE
    }

    /**
     * What the joined room sent in answer to the node's request to join: its occupants, its history and its subject (or
     * a rejection), in the order received.
     */
    public record JoinResponse(List<Presence> occupants, List<Message> history, Message subject, Presence rejection) {
        public boolean isRejected() {
            return rejection != null;
        }
    }

    /**
     * A stanza that the node received, and when it arrived.
     */
    public record Arrival(Instant at, Stanza stanza) {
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
        sendJoin(room, joinedRoom, nickname, userAddress, role, affiliation, "", dialect == Dialect.PROFILE);
    }

    /**
     * Sends a join request, or the presence of a further occupant joining as older servers send it (with the 'muc'
     * element).
     *
     * @param payload child elements of the presence, as XML (such as a 'show' element); a form that this method does
     *                not build, such as a request with a 'history' element, is sent with {@link #sendRaw(String)}
     * @param marker  whether the presence carries the first-join marker (initial='true')
     */
    public void sendJoin(final String room, final String joinedRoom, final String nickname, final String userAddress,
                         final String role, final String affiliation, final String payload, final boolean marker) throws IOException {
        sendJoin(room, joinedRoom, nickname, userAddress, role, affiliation, payload, marker, null);
    }

    /**
     * Sends a join request, as {@link #sendJoin(String, String, String, String, String, String, String, boolean)} does,
     * with a stanza id.
     *
     * @param id the 'id' attribute of the presence, or {@code null} for none
     */
    public void sendJoin(final String room, final String joinedRoom, final String nickname, final String userAddress,
                         final String role, final String affiliation, final String payload, final boolean marker, final String id) throws IOException {
        write("<presence from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(joinedRoom + "/" + nickname) + "'"
                + (id == null ? "" : " id='" + escape(id) + "'") + ">" + payload
                + "<x xmlns='" + MUC_NAMESPACE + "'/>"
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='" + escape(affiliation) + "' role='" + escape(role) + "'/></x>"
                + fmuc(userAddress, marker ? " initial='true'" : "")
                + "</presence>");
    }

    /**
     * Sends an available presence of an occupant of the node's room, without the 'muc' element: a later join, or an
     * update of an occupant that the node announced before.
     *
     * @param toAddress where the presence is sent: the occupant's nickname in the joined room when the node is the
     *                  joining node, the bare address of the joining room when the node is the joined node
     * @param payload   child elements of the presence, as XML (such as a 'show' and a 'status' element)
     * @param realJid   the address to put in the 'jid' attribute of the item, or {@code null} for none
     */
    public void sendPresence(final String room, final String toAddress, final String nickname, final String userAddress,
                             final String role, final String affiliation, final String payload, final String realJid) throws IOException {
        write("<presence from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(toAddress) + "'>" + payload
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='" + escape(affiliation) + "' role='" + escape(role) + "'"
                + (realJid == null ? "" : " jid='" + escape(realJid) + "'") + "/></x>"
                + fmuc(userAddress)
                + "</presence>");
    }

    /**
     * Sends the presence of an occupant leaving through the node, as Openfire's FMUCHandler.doStopOutbound does.
     */
    public void sendLeave(final String room, final String joinedRoom, final String nickname, final String userAddress) throws IOException {
        sendLeaveTo(room, joinedRoom + "/" + nickname, nickname, userAddress);
    }

    /**
     * Sends the presence of an occupant leaving, to an address of the test's choice (the bare address of the joining
     * room when the node is the joined node).
     */
    public void sendLeaveTo(final String room, final String toAddress, final String nickname, final String userAddress) throws IOException {
        write("<presence type='unavailable' from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(toAddress) + "'>"
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='none' role='none'/></x>"
                + fmuc(userAddress)
                + "</presence>");
    }

    /**
     * Sends an end notice: a presence between the bare addresses of the two rooms whose 'fmuc' element holds 'left'
     * (when the node is the joined node) and, in the profile's dialect, 'stop'.
     *
     * @param room         the name of the node's room
     * @param peerRoom     the address of the other room
     * @param asJoinedNode whether the node's room is the joined node of the federation
     */
    public void sendEndNotice(final String room, final String peerRoom, final boolean asJoinedNode) throws IOException {
        final String children = (asJoinedNode ? "<left/>" : "") + (dialect == Dialect.PROFILE || !asJoinedNode ? "<stop/>" : "");
        write("<presence from='" + escape(room(room)) + "' to='" + escape(peerRoom) + "'><fmuc xmlns='" + FMUC_NAMESPACE + "'>" + children + "</fmuc></presence>");
    }

    /**
     * Sends a refusal of a join request: a presence between the bare addresses whose 'fmuc' element holds 'reject'.
     */
    public void sendRefusal(final String room, final String joiningRoom, final String reason) throws IOException {
        write("<presence from='" + escape(room(room)) + "' to='" + escape(joiningRoom) + "'><fmuc xmlns='" + FMUC_NAMESPACE + "'><reject>"
                + escape(reason) + "</reject></fmuc></presence>");
    }

    /**
     * Sends a ping (XEP-0199) from the bare address of one of the node's rooms to another room: a probe.
     *
     * @return the id of the ping
     */
    public String sendPing(final String room, final String peerRoom) throws IOException {
        final String id = "fake-probe-" + UUID.randomUUID();
        write("<iq type='get' id='" + id + "' from='" + escape(room(room)) + "' to='" + escape(peerRoom) + "'><ping xmlns='" + PING_NAMESPACE + "'/></iq>");
        return id;
    }

    /**
     * Waits until a service of the other server delivers to the node: sends a service discovery request from the node's
     * domain to the service, and another each time no answer arrives within a short attempt, until an answer (a result
     * or an error) to any of them arrives.
     *
     * The answer travels over the other server's server-to-server connection to the node's domain, as everything that
     * the service's rooms send the node does. When nothing served that domain a moment ago (between two tests, each of
     * which connects a node of its own), the other server may still be trying to connect to it, for example to answer a
     * stanza of an earlier node that reached it late. Such an attempt is given up only after the server's connection
     * timeout, and whatever the server sends the domain in the meantime is returned with an error, which a room reads as
     * a failed link to the node. A test that waits for this answer starts only once the other server delivers to the
     * node.
     *
     * @param service the address of the service, such as the conference service of the other server
     * @param timeout how long to wait in all
     * @return whether an answer arrived in time
     * @throws IOException if a request cannot be sent
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public boolean awaitReachableFrom(final String service, final Duration timeout) throws IOException, InterruptedException {
        final Set<String> requests = ConcurrentHashMap.newKeySet();
        final Instant deadline = Instant.now().plus(timeout);
        int attempts = 0;
        while (Instant.now().isBefore(deadline)) {
            final String id = "fake-reachable-" + UUID.randomUUID();
            requests.add(id);
            attempts++;
            write("<iq type='get' id='" + id + "' from='" + escape(domain) + "' to='" + escape(service) + "'><query xmlns='" + DISCO_INFO_NAMESPACE + "'/></iq>");
            final Duration left = Duration.between(Instant.now(), deadline);
            final Optional<Stanza> answer = await(stanza -> stanza instanceof IQ iq && (iq.getType() == IQ.Type.result || iq.getType() == IQ.Type.error)
                    && requests.contains(iq.getStanzaId()), left.compareTo(REACHABILITY_ATTEMPT) < 0 ? left : REACHABILITY_ATTEMPT);
            if (answer.isPresent()) {
                logger.info("Fake FMUC node {}: {} delivers to it (answered request {} of {}).", domain, service, answer.get().getStanzaId(), attempts);
                return true;
            }
        }
        logger.warn("Fake FMUC node {}: {} answered none of {} requests within {}.", domain, service, attempts, timeout);
        return false;
    }

    /**
     * Sends a private message from an occupant of the node's room to a nickname in the other room.
     *
     * @return the id of the message
     */
    public String sendPrivate(final String room, final String peerRoom, final String nickname, final String userAddress,
                              final String toNickname, final String body) throws IOException {
        final String id = UUID.randomUUID().toString();
        write("<message type='chat' id='" + id + "' from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(peerRoom + "/" + toNickname)
                + "'><body>" + escape(body) + "</body>" + fmuc(userAddress) + "</message>");
        return id;
    }

    /**
     * Sends a groupchat message with its original time as a delayed-delivery element: a history message, or a message
     * that is sent again.
     *
     * @param id       the 'id' attribute of the message
     * @param originId the identity of the message ('origin_id'), or {@code null} for none
     * @param original the original time of the message
     */
    public void sendDelayed(final String room, final String peerRoom, final String nickname, final String userAddress, final String id,
                            final String body, final String originId, final Instant original) throws IOException {
        write("<message type='groupchat' id='" + escape(id) + "' from='" + escape(room(room) + "/" + nickname) + "' to='" + escape(peerRoom) + "'>"
                + "<body>" + escape(body) + "</body>" + delay(room(room), original)
                + fmuc(userAddress, originId == null || dialect != Dialect.PROFILE ? "" : " origin_id='" + escape(originId) + "'", original)
                + "</message>");
    }

    /**
     * Sends a groupchat message with an 'id' and an identity of the test's choice, so that a test can send the same
     * message twice.
     *
     * @param originId the identity of the message ('origin_id'), or {@code null} for none
     */
    public void sendGroupchat(final String room, final String joinedRoom, final String nickname, final String userAddress,
                              final String id, final String body, final String originId) throws IOException {
        write("<message type='groupchat' id='" + escape(id) + "' from='" + escape(room(room) + "/" + nickname) + "' to='"
                + escape(messageAddress(joinedRoom, nickname)) + "'><body>" + escape(body) + "</body>"
                + fmuc(userAddress, originId == null ? "" : " origin_id='" + escape(originId) + "'") + "</message>");
    }

    /**
     * Sends a subject change with a time of the test's choice.
     *
     * @param setAt the time that the stanza states as the time the subject was set, or {@code null} for none
     */
    public void sendSubject(final String room, final String joinedRoom, final String nickname, final String userAddress,
                            final String subject, final Instant setAt) throws IOException {
        write("<message type='groupchat' id='" + UUID.randomUUID() + "' from='" + escape(room(room) + "/" + nickname) + "' to='"
                + escape(messageAddress(joinedRoom, nickname)) + "'><subject>" + escape(subject) + "</subject>"
                + "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(userAddress) + "'" + (setAt == null ? "" : " sync_stamp='" + stamp(setAt) + "'") + "/></message>");
    }

    /**
     * Chooses the dialect in which the node sends from now on.
     */
    public void setDialect(final Dialect dialect) {
        this.dialect = dialect;
    }

    /**
     * Chooses what the node does with the pings that it receives from now on.
     */
    public void answerPings(final PingAnswer pingAnswer) {
        this.pingAnswer = pingAnswer;
    }

    /**
     * Chooses where the node sends groupchat messages and subject changes from now on: to the bare address of the
     * other room, as the profile has it, or (the default) to the occupant's nickname in the other room, as Openfire
     * 5.1 and earlier send them to a joined room. Openfire accepts both.
     */
    public void sendMessagesToBareAddress(final boolean messagesToBareAddress) {
        this.messagesToBareAddress = messagesToBareAddress;
    }

    private String messageAddress(final String peerRoom, final String nickname) {
        return messagesToBareAddress ? peerRoom : peerRoom + "/" + nickname;
    }

    /**
     * Makes one of the node's rooms a joined node: from now on the node answers each join request addressed to that
     * room as the returned script says (by default: it accepts, with no occupants, no history and an empty subject).
     *
     * @param room the name of the node's room
     * @return the script, for the test to fill in
     */
    public JoinedRoom playJoinedRoom(final String room) {
        return joinedRooms.computeIfAbsent(room, JoinedRoom::new);
    }

    /**
     * What one of the node's rooms answers to a join request, as a joined node. A test fills it in before a room joins.
     */
    public final class JoinedRoom {
        private record Occupant(String nickname, String userAddress, String role, String affiliation, String payload) {
        }

        private record HistoryMessage(String nickname, String userAddress, String id, String body, String originId, Instant original) {
        }

        private final String name;
        private final List<Occupant> occupants = Collections.synchronizedList(new ArrayList<>());
        private final List<HistoryMessage> history = Collections.synchronizedList(new ArrayList<>());
        private final List<Presence> joinRequests = Collections.synchronizedList(new ArrayList<>());
        private volatile String refusal;
        private volatile boolean silent;
        private volatile boolean withoutSubject;
        private volatile String subject = "";
        private volatile Instant subjectSetAt = Instant.parse("2026-01-01T00:00:00Z");

        private JoinedRoom(final String name) {
            this.name = name;
        }

        /**
         * From now on the room refuses every join request, with this reason.
         */
        public JoinedRoom refuse(final String reason) {
            this.refusal = reason;
            this.silent = false;
            return this;
        }

        /**
         * From now on the room accepts every join request.
         */
        public JoinedRoom accept() {
            this.refusal = null;
            this.silent = false;
            this.withoutSubject = false;
            return this;
        }

        /**
         * From now on the room does not answer join requests at all.
         */
        public JoinedRoom silent() {
            this.silent = true;
            return this;
        }

        /**
         * From now on the room sends its occupants and history in answer to a join request, and never the subject
         * that completes the answer.
         */
        public JoinedRoom neverCompleting() {
            this.withoutSubject = true;
            return this;
        }

        /**
         * Adds an occupant that the room sends in its answers.
         *
         * @param payload child elements of the occupant's presence, as XML
         */
        public JoinedRoom occupant(final String nickname, final String userAddress, final String role, final String affiliation, final String payload) {
            occupants.add(new Occupant(nickname, userAddress, role, affiliation, payload));
            return this;
        }

        /**
         * Removes an occupant from what the room sends in its answers.
         */
        public JoinedRoom withoutOccupant(final String nickname) {
            occupants.removeIf(occupant -> occupant.nickname().equals(nickname));
            return this;
        }

        /**
         * Adds a history message that the room sends in its answers.
         */
        public JoinedRoom history(final String nickname, final String userAddress, final String id, final String body, final String originId, final Instant original) {
            history.add(new HistoryMessage(nickname, userAddress, id, body, originId, original));
            return this;
        }

        /**
         * Sets the subject that completes the room's answers, and the time that it states for it.
         */
        public JoinedRoom subject(final String subject, final Instant setAt) {
            this.subject = subject;
            this.subjectSetAt = setAt;
            return this;
        }

        /**
         * The join requests that the room has received, in order.
         */
        public List<Presence> joinRequests() {
            synchronized (joinRequests) {
                return List.copyOf(joinRequests);
            }
        }

        /**
         * Waits until the room has received a number of join requests.
         *
         * @return whether it had in time
         */
        public boolean awaitJoinRequests(final int count, final Duration timeout) throws InterruptedException {
            final Instant deadline = Instant.now().plus(timeout);
            while (joinRequests().size() < count) {
                if (!Instant.now().isBefore(deadline)) {
                    return false;
                }
                Thread.sleep(100);
            }
            return true;
        }

        /**
         * From now on the room accepts every join request, and it answers now the latest one that it received, which it
         * may have left unanswered while it was silent.
         */
        public JoinedRoom acceptAndAnswerLatest() throws IOException {
            accept();
            final Presence latest;
            synchronized (joinRequests) {
                latest = joinRequests.isEmpty() ? null : joinRequests.get(joinRequests.size() - 1);
            }
            if (latest != null) {
                respond(latest);
            }
            return this;
        }

        private void answer(final Presence request) throws IOException {
            joinRequests.add(request);
            if (silent) {
                return;
            }
            respond(request);
        }

        private void respond(final Presence request) throws IOException {
            final String joiningRoom = request.getFrom().asBareJid().toString();
            if (refusal != null) {
                sendRefusal(name, joiningRoom, refusal);
                return;
            }
            final List<Occupant> present;
            synchronized (occupants) {
                present = new ArrayList<>(occupants);
            }
            for (final Occupant occupant : present) {
                sendPresence(name, joiningRoom, occupant.nickname(), occupant.userAddress(), occupant.role(), occupant.affiliation(), occupant.payload(), occupant.userAddress());
            }
            if (dialect == Dialect.PUBLISHED_XEP_ONLY) {
                // The published XEP's example lists the joiner among the occupants of the answer.
                sendPresence(name, joiningRoom, request.getFrom().getResourceOrEmpty().toString(), fmucFrom(request), "participant", "none", "", null);
            }
            final List<HistoryMessage> messages;
            synchronized (history) {
                messages = new ArrayList<>(history);
            }
            for (final HistoryMessage message : messages) {
                sendDelayed(name, joiningRoom, message.nickname(), message.userAddress(), message.id(), message.body(), message.originId(), message.original());
            }
            if (withoutSubject) {
                return;
            }
            if (dialect == Dialect.PROFILE) {
                write("<message type='groupchat' from='" + escape(room(name)) + "' to='" + escape(joiningRoom) + "'><subject>" + escape(subject) + "</subject>"
                        + delay(room(name), subjectSetAt)
                        + "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(room(name)) + "' sync_stamp='" + stamp(subjectSetAt) + "'/></message>");
            } else {
                // The published XEP's example sends the subject as the occupant who set it, without a delay.
                final String setter = present.isEmpty() ? room(name) : room(name) + "/" + present.get(0).nickname();
                final String setterAddress = present.isEmpty() ? room(name) : present.get(0).userAddress();
                write("<message type='groupchat' from='" + escape(setter) + "' to='" + escape(joiningRoom) + "'><subject>" + escape(subject) + "</subject>"
                        + "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(setterAddress) + "'/></message>");
            }
        }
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
        sendGroupchat(room, joinedRoom, nickname, userAddress, id, body, dialect == Dialect.PROFILE ? UUID.randomUUID().toString() : null);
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
        sendSubject(room, joinedRoom, nickname, userAddress, subject, dialect == Dialect.PROFILE ? Instant.now() : null);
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

    /**
     * An attribute of a stanza's fmuc element.
     *
     * @return the value, or null if the stanza has no fmuc element or the element has no such attribute
     */
    public static String fmucAttribute(final Stanza stanza, final String name) {
        final ExtensionElement fmuc = stanza.getExtensionElement("fmuc", FMUC_NAMESPACE);
        return fmuc instanceof StandardExtensionElement standard ? standard.getAttributeValue(name) : null;
    }

    /**
     * Whether a stanza that the node received is an end notice: a presence whose fmuc element holds 'left' or 'stop'.
     */
    public static boolean isEndNotice(final Stanza stanza) {
        return stanza instanceof Presence && (hasFmucChild(stanza, "left") || hasFmucChild(stanza, "stop"));
    }

    /**
     * Whether the fmuc element of a stanza that the node received holds a child element with the given name.
     */
    public static boolean hasFmucElement(final Stanza stanza, final String child) {
        return hasFmucChild(stanza, child);
    }

    /**
     * Whether a stanza that the node received is a join request: an available presence with the 'muc' element.
     */
    public static boolean isJoinRequest(final Stanza stanza) {
        return stanza instanceof Presence presence && presence.getType() == Presence.Type.available && xml(stanza).contains("xmlns='" + MUC_NAMESPACE + "'");
    }

    /**
     * Whether a stanza that the node received is a ping request (XEP-0199).
     */
    public static boolean isPing(final Stanza stanza) {
        return stanza instanceof IQ iq && iq.getType() == IQ.Type.get && xml(stanza).contains(PING_NAMESPACE);
    }

    /**
     * Whether a stanza that the node received is a groupchat message that carries a subject and no body.
     */
    public static boolean isSubject(final Stanza stanza) {
        return stanza instanceof Message && xml(stanza).contains("<subject") && !xml(stanza).contains("<body");
    }

    /**
     * The subject of a message that the node received, or null if it has none.
     */
    public static String subjectOf(final Stanza stanza) {
        if (xml(stanza).matches("(?s).*<subject[^>]*/>.*")) {
            return "";
        }
        final Matcher matcher = Pattern.compile("(?s)<subject[^>]*>(.*?)</subject>").matcher(xml(stanza));
        return matcher.find() ? unescape(matcher.group(1)) : null;
    }

    /**
     * The body of a message that the node received, or null if it has none.
     */
    public static String bodyOf(final Stanza stanza) {
        final Matcher matcher = Pattern.compile("(?s)<body[^>]*>(.*?)</body>").matcher(xml(stanza));
        return stanza instanceof Message && matcher.find() ? unescape(matcher.group(1)) : null;
    }

    /**
     * The value of an attribute of the first element with the given name in a stanza that the node received (such as
     * the 'stamp' of 'delay', the 'role' of 'item' or the 'since' of 'history'), or null if there is none.
     */
    public static String attributeOf(final Stanza stanza, final String element, final String attribute) {
        final Matcher matcher = Pattern.compile("<" + Pattern.quote(element) + "\\b[^>]*?\\s" + Pattern.quote(attribute) + "=(['\"])(.*?)\\1").matcher(xml(stanza));
        return matcher.find() ? unescape(matcher.group(2)) : null;
    }

    /**
     * Whether a stanza that the node received has an element with the given name (in any namespace).
     */
    public static boolean hasElement(final Stanza stanza, final String element) {
        return Pattern.compile("<" + Pattern.quote(element) + "[\\s/>]").matcher(xml(stanza)).find();
    }

    /**
     * A stanza that the node received, as XML.
     */
    public static String xml(final Stanza stanza) {
        return stanza.toXML().toString();
    }

    /**
     * The stanzas as XML, for failure messages.
     */
    public static String describe(final List<? extends Stanza> stanzas) {
        return stanzas.stream().map(FakeFmucNode::xml).collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * The stanzas that the node received from a room, addressed to one of the node's rooms, after it received a given
     * stanza (all of them when that stanza is null), in order.
     */
    public List<Stanza> receivedFromAfter(final String peerRoom, final String room, final Stanza after) {
        final List<Stanza> all = receivedFrom(peerRoom, room);
        final int index = after == null ? -1 : all.indexOf(after);
        return List.copyOf(all.subList(index + 1, all.size()));
    }

    /**
     * Every stanza that the node has received since it connected, with the time it arrived, in order. Unlike
     * {@link #received()}, {@link #forgetReceived()} does not clear it.
     */
    public List<Arrival> arrivals() {
        synchronized (arrivals) {
            return List.copyOf(arrivals);
        }
    }

    /**
     * Adds a listener that is given each stanza that the node receives from now on, on the thread that reads the
     * server's stream, after the node has recorded it and answered it if it is an IQ request or a join request to a
     * scripted joined room. A listener that throws is logged and does not stop the node reading.
     */
    public void addListener(final Consumer<Stanza> listener) {
        listeners.add(listener);
    }

    /**
     * Forgets the stanzas that the node has received so far.
     */
    public void forgetReceived() {
        received.clear();
    }

    static String unescape(final String text) {
        return text.replace("&lt;", "<").replace("&gt;", ">").replace("&apos;", "'").replace("&quot;", "\"").replace("&amp;", "&");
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
        arrivals.add(new Arrival(Instant.now(), stanza));
        received.add(stanza);
        try {
            answer(stanza);
        } finally {
            for (final Consumer<Stanza> listener : listeners) {
                try {
                    listener.accept(stanza);
                } catch (Exception e) {
                    logger.warn("A listener of fake FMUC node {} failed on: {}", domain, stanza.toXML(), e);
                }
            }
        }
    }

    private void answer(final Stanza stanza) throws IOException {
        if (isJoinRequest(stanza) && stanza.getTo() != null && stanza.getTo().getLocalpartOrNull() != null) {
            final JoinedRoom joined = joinedRooms.get(stanza.getTo().getLocalpartOrNull().toString());
            if (joined != null) {
                joined.answer((Presence) stanza);
            }
        }
        if (stanza instanceof IQ iq && (iq.getType() == IQ.Type.get || iq.getType() == IQ.Type.set)) {
            final String id = escape(iq.getStanzaId());
            final String to = escape(iq.getFrom().toString());
            final String from = escape(iq.getTo().toString());
            if (isPing(stanza)) {
                switch (pingAnswer) {
                    case RESULT -> write("<iq type='result' id='" + id + "' from='" + from + "' to='" + to + "'/>");
                    case ITEM_NOT_FOUND -> write("<iq type='error' id='" + id + "' from='" + from + "' to='" + to + "'><error type='cancel'>"
                            + "<item-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>");
                    case SERVICE_UNAVAILABLE -> write("<iq type='error' id='" + id + "' from='" + from + "' to='" + to + "'><error type='cancel'>"
                            + "<service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>");
                    case NONE -> logger.info("Fake FMUC node {} does not answer the ping {}.", domain, id);
                }
            } else if (iq.getType() == IQ.Type.get && iq.toXML().toString().contains(DISCO_INFO_NAMESPACE)) {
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

    private String fmuc(final String userAddress) {
        return fmuc(userAddress, "");
    }

    private String fmuc(final String userAddress, final String attributes) {
        return fmuc(userAddress, attributes, Instant.now());
    }

    private String fmuc(final String userAddress, final String attributes, final Instant stamp) {
        return "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(userAddress) + "'" + attributes
                + (dialect == Dialect.PROFILE ? " sync_stamp='" + stamp(stamp) + "'" : "") + "/>";
    }

    private String delay(final String fromRoom, final Instant original) {
        // The published XEP's examples carry an 'x' element in the delay namespace; XEP-0203 defines 'delay'.
        final String element = dialect == Dialect.PROFILE ? "delay" : "x";
        return "<" + element + " xmlns='urn:xmpp:delay' from='" + escape(fromRoom) + "' stamp='" + stamp(original) + "'/>";
    }

    /**
     * A time in the form that the profile sends: XEP-0082, UTC, with milliseconds.
     */
    public static String stamp(final Instant instant) {
        return STAMP.format(instant);
    }

    /**
     * The handshake of XEP-0114: the hexadecimal SHA-1 hash of the stream id followed by the secret.
     */
    private static String handshake(final String streamId, final String secret) throws NoSuchAlgorithmException {
        final MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
        return HexFormat.of().formatHex(sha1.digest((streamId + secret).getBytes(StandardCharsets.UTF_8)));
    }

    static String escape(final String text) {
        return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("'", "&apos;").replace("\"", "&quot;");
    }
}

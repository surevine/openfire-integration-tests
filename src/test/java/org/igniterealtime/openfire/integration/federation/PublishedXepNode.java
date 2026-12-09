package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FakeFmucNode.FMUC_NAMESPACE;
import static org.igniterealtime.openfire.integration.federation.FakeFmucNode.escape;

/**
 * One room of an FMUC node that does what XEP-0289 version 0.2.1 (Federated MUC for Constrained Environments) says, and
 * nothing more: a reference peer, so that what goes wrong between it and Openfire can be attributed to the published
 * XEP rather than to either implementation's additions. It plays a joining node ({@link #joining}) or a joined node
 * ({@link #joined}), and its occupants are driven by the test ({@link #join}, {@link #say}, {@link #setStatus},
 * {@link #setSubject}, {@link #sendPrivate}, {@link #leave}). It runs on a {@link FakeFmucNode} (an external component
 * of the second server), which carries its stanzas, records everything it receives with the time of arrival, and
 * answers IQ requests; several rooms may share one {@link FakeFmucNode}, each seeing only the stanzas addressed to it.
 *
 * What it does, each from the XEP section named ("Initial Federation", "Sending messages", "Subsequent activity",
 * "Leaving a room", "Administration", "Private Messages"):
 *
 * - As a joining node, the first local occupant's join sends one join request, in the form of the example "FMUC Node
 *   begins initiates federation" (Initial Federation). It then reads the joined node's answer: each presence as a join,
 *   each message with a body as history, and the subject, which replaces its own (the XEP's SHOULD). A presence with
 *   'reject' means it is not in the FMUC set; so does a presence with 'left', which the joined room sends once the
 *   joining node's last occupant has left (Leaving a room). When its last local occupant leaves, it considers itself
 *   out of the set, and sends nothing more until a local occupant joins again, which starts a new join (Leaving a room).
 * - As a joined node, a join request from a room that is not in its FMUC set is accepted from any room, as the XEP
 *   requires no setup in advance (Introduction; Initial Federation), and answered as the example "Second FMUC Node
 *   accepts federation and sends occupants and history" shows: the local occupants, then the joiner echoed back, then
 *   the history (honouring the request's XEP-0045 history limits 'maxstanzas', 'seconds' and 'since', as Initial
 *   Federation allows), then the subject, sent as the occupant who set it, with the legacy delay element of the
 *   examples. When the last occupant known through a joining room leaves, it confirms with 'left' from its bare address
 *   to the joining room's bare address, and sends nothing more to that room (Leaving a room).
 * - In both roles, local activity is fanned out to the other room (Sending messages; Subsequent activity), and nothing
 *   received is sent back where it came from (primary-primary mode, Sending messages). A local message is delivered
 *   locally at once, without waiting for the other room (Sending messages). A received presence is a join, an update
 *   or a leave of the other room's occupant; a received unavailable presence with status 307 for one of this room's
 *   own occupants is a kick, and that occupant is removed (Administration). A private message goes to the recipient's
 *   nickname in the other room (Private Messages).
 *
 * Addressing. The XEP's examples address the stanzas between nodes inconsistently (claim C39 of the requirements and
 * claims review). This node sends one form per kind of stanza and accepts any form addressed to its room (its bare
 * address or any occupant address in it):
 *
 * - join request: to the same nickname in the joined room, from the occupant's address in this room (example "FMUC
 *   Node begins initiates federation");
 * - the answer to a join (occupants, history, subject) and 'reject' and 'left': to the joining room's bare address
 *   (examples "Second FMUC Node accepts federation ...", "Second FMUC Node rejects federation", "Joined FMUC node alerts
 *   the joining node ...");
 * - groupchat messages and subject changes: to the other room's bare address (examples "User on FMUC Node sends a
 *   message" and "User on other FMUC Node replies to message"); the XEP has no example of a subject change after the
 *   join, so it is sent as a message is;
 * - an occupant's later presence (a join after the federation formed, a status change, a leave): to the same nickname
 *   in the other room, as the example "Additional user joins FMUC room" sends Hatter's presence to
 *   'elsinore@talk.denmark.lit/Hatter'. The example "User leaves FMUC node" sends Hatter's leave to
 *   'elsinore@talk.denmark.lit/Hamlet', another occupant's nickname; that form is not used, because it names no rule
 *   that a joining node could follow towards a joined node. A test can send it, and the bare form, with
 *   {@link #wire()}.
 * - private messages: to the recipient's nickname in the other room (example "User sends private message to occupant
 *   of other node").
 *
 * Where the XEP is silent, the node does nothing, so that faults that follow from the silence show:
 *
 * - no failure detection: it sends no probes and keeps no timers, and does not notice that the link has gone;
 * - no retry: a refused or unanswered join is not tried again, and 'left' received while local occupants remain is
 *   not followed by a new join until another local occupant joins;
 * - no resynchronisation: a join request from a room that is already in its FMUC set (a rejoin after a break) is read
 *   as one more occupant joining, and is not answered; nothing said on either side while the link was down is sent
 *   later;
 * - no de-duplication: history received again, and a stanza that arrives twice, are kept and delivered again;
 * - no subject ordering: a subject change replaces the subject in the order it arrives;
 * - no 'stop', 'initial', 'sync_stamp' or 'origin_id' (they are not in the XEP; what it receives of them is recorded
 *   and otherwise ignored), and no XEP-0203 'delay' (it sends the examples' 'x' element in that namespace);
 * - no permitted list, no handling of nickname collisions (TBD in the XEP), no primary-replica mode (TBD), and no
 *   'maxchars' history limit;
 * - a joined node does not pass stanzas between two rooms that joined it (the XEP's chains, Terminology), as one
 *   federation is all a test of a link needs.
 *
 * IQ requests are answered by the {@link FakeFmucNode}, as XMPP requires of any entity that receives an IQ 'get' or
 * 'set' (RFC 6120, 8.2.3: a result or an error). XEP-0289 does not include XMPP Ping (XEP-0199), so a ping to the
 * room is answered as a request of a namespace that the entity does not understand (RFC 6120, 8.4): the error
 * service-unavailable. {@link #joining} and {@link #joined} set that answer on the FakeFmucNode;
 * {@link FakeFmucNode#answerPings} changes it, for a peer that implements XEP-0199 as well.
 *
 * For a scenario that measures (BaseFmucNetworkIT), everything that reaches the room's occupants is recorded with its
 * time: the messages ({@link #deliveries()}) and the presences of the other room's occupants
 * ({@link #presenceChanges()}), and is given to the listeners ({@link #addListener}); every stanza that arrived is in
 * {@link FakeFmucNode#arrivals()}.
 */
public final class PublishedXepNode {

    private static final String MUC_NAMESPACE = "http://jabber.org/protocol/muc";
    private static final String MUC_USER_NAMESPACE = "http://jabber.org/protocol/muc#user";
    private static final String DELAY_NAMESPACE = "urn:xmpp:delay";
    private static final int KICKED = 307;
    private static final Duration POLL = Duration.ofMillis(100);

    /**
     * The side of the federation that the room plays.
     */
    public enum Role {
        /** The room joins another room (the "joining FMUC node"). */
        JOINING,
        /** Other rooms join this room (the "joined FMUC node"). */
        JOINED
    }

    /**
     * An occupant of a room: a local occupant that the test drives, or an occupant of the other room that this room has
     * been told of.
     *
     * @param nickname    the nickname
     * @param userAddress the user's real address (the 'from' of the fmuc element)
     * @param role        the XEP-0045 role
     * @param affiliation the XEP-0045 affiliation
     * @param show        the 'show' of the occupant's presence, or null
     * @param status      the 'status' of the occupant's presence, or null
     * @param via         for an occupant of another room, the bare address of the room it is known through; null for a
     *                    local occupant
     */
    public record Occupant(String nickname, String userAddress, String role, String affiliation, String show, String status, String via) {
    }

    /**
     * A message that reached the room's occupants from the other room.
     *
     * @param at        when it arrived
     * @param nickname  the author's nickname (the resource of its 'from')
     * @param body      its body
     * @param delayed   whether it carried a delay element (history)
     * @param privateTo for a private message, the nickname of the local occupant it was for; null for a groupchat message
     */
    public record Delivery(Instant at, String nickname, String body, boolean delayed, String privateTo) {
    }

    /**
     * A presence of an occupant of the other room that reached this room.
     *
     * @param at        when it arrived
     * @param nickname  the occupant's nickname
     * @param available whether the occupant is present (false for a leave)
     * @param status    the status text, or null
     */
    public record PresenceChange(Instant at, String nickname, boolean available, String status) {
    }

    /**
     * What the room's occupants are given, as it arrives (on the thread that reads the stream).
     */
    public interface Listener {
        default void message(Delivery delivery) {
        }

        default void presence(PresenceChange change) {
        }
    }

    private record HistoryEntry(Instant at, String nickname, String userAddress, String body) {
    }

    private final FakeFmucNode wire;
    private final String name;
    private final Role role;
    private final String joinedRoom;

    // Guarded by this.
    private final Map<String, Occupant> local = new LinkedHashMap<>();
    private final Map<String, Occupant> remote = new LinkedHashMap<>();
    private final List<HistoryEntry> history = new ArrayList<>();
    private String subject = "";
    private String subjectSetter;
    private String subjectSetterAddress;
    private Instant subjectSetAt = Instant.now();
    // As a joining node: whether it has sent a join and is not out of the set since, and whether the answer has ended.
    private boolean inSet;
    private boolean answered;
    private int joinsSent;
    private final List<String> rejections = new ArrayList<>();
    private int leftReceived;
    // As a joined node: the rooms in its FMUC set, the join requests and the 'left' notices it sent.
    private final Set<String> joiningRooms = new LinkedHashSet<>();
    private final List<Presence> joinRequests = new ArrayList<>();
    private final List<String> answeredRooms = new ArrayList<>();
    private final List<String> leftSent = new ArrayList<>();

    private final List<Delivery> deliveries = Collections.synchronizedList(new ArrayList<>());
    private final List<PresenceChange> presenceChanges = Collections.synchronizedList(new ArrayList<>());
    private final List<Listener> listeners = new CopyOnWriteArrayList<>();

    private PublishedXepNode(final FakeFmucNode wire, final String name, final Role role, final String joinedRoom) {
        this.wire = wire;
        this.name = name;
        this.role = role;
        this.joinedRoom = joinedRoom;
        wire.answerPings(FakeFmucNode.PingAnswer.SERVICE_UNAVAILABLE);
        wire.addListener(this::receive);
    }

    /**
     * A room of the node that joins another room when its first occupant joins.
     *
     * @param wire       the fake node that carries the room's stanzas
     * @param name       the room's name (its address is name@ the node's domain)
     * @param joinedRoom the bare address of the room it joins
     */
    public static PublishedXepNode joining(final FakeFmucNode wire, final String name, final String joinedRoom) {
        return new PublishedXepNode(wire, name, Role.JOINING, joinedRoom);
    }

    /**
     * A room of the node that other rooms join.
     *
     * @param wire the fake node that carries the room's stanzas
     * @param name the room's name (its address is name@ the node's domain)
     */
    public static PublishedXepNode joined(final FakeFmucNode wire, final String name) {
        return new PublishedXepNode(wire, name, Role.JOINED, null);
    }

    /** The bare address of the room. */
    public String address() {
        return wire.room(name);
    }

    /** The role that the room plays. */
    public Role role() {
        return role;
    }

    /** The fake node that carries the room's stanzas, for a test that sends a form that the room does not. */
    public FakeFmucNode wire() {
        return wire;
    }

    /** Adds a listener for what reaches the room's occupants from now on. */
    public void addListener(final Listener listener) {
        listeners.add(listener);
    }

    // --- What the test's occupants do ---------------------------------------------------------------------------

    /**
     * A local occupant joins the room. As a joining node that is not in the FMUC set, this sends the join request
     * (Initial Federation); otherwise the occupant's presence is fanned out to the other room (Subsequent activity).
     */
    public synchronized void join(final String nickname, final String userAddress, final String role, final String affiliation) throws IOException {
        final Occupant occupant = new Occupant(nickname, userAddress, role, affiliation, null, null, null);
        local.put(nickname, occupant);
        if (this.role == Role.JOINING && !inSet) {
            // Initial Federation, example "FMUC Node begins initiates federation". A new join starts from what the
            // answer will tell: the other room's occupants as they are now.
            inSet = true;
            answered = false;
            joinsSent++;
            remote.clear();
            wire.sendRaw("<presence from='" + escape(occupantAddress(nickname)) + "' to='" + escape(joinedRoom + "/" + nickname) + "'>"
                    + fmuc(userAddress) + "<x xmlns='" + MUC_NAMESPACE + "'/>" + item(occupant) + "</presence>");
            return;
        }
        for (final String peer : peers()) {
            // Subsequent activity, example "Additional user joins FMUC room".
            wire.sendRaw(presence(occupant, null, peer + "/" + nickname));
        }
    }

    /**
     * As a joined node in a federation, a local occupant joins and their presence is sent to an address of the test's
     * choice in the joining room, rather than to the same nickname there: one of the other forms of the XEP's examples
     * (claim C39), such as the joining room's bare address, as the answer to a join is addressed, or the nickname of
     * another occupant, as the example "User leaves FMUC node" addresses a leave.
     */
    public synchronized void joinAddressedTo(final String to, final String nickname, final String userAddress, final String role,
                                             final String affiliation) throws IOException {
        requireJoinedWithPeers();
        final Occupant occupant = new Occupant(nickname, userAddress, role, affiliation, null, null, null);
        local.put(nickname, occupant);
        wire.sendRaw(presence(occupant, null, to));
    }

    /**
     * As {@link #joinAddressedTo}, for a local occupant's leave.
     */
    public synchronized void leaveAddressedTo(final String to, final String nickname) throws IOException {
        requireJoinedWithPeers();
        final Occupant occupant = local.remove(nickname);
        if (occupant != null) {
            wire.sendRaw(presence(occupant, "unavailable", to));
        }
    }

    private void requireJoinedWithPeers() {
        if (role != Role.JOINED || joiningRooms.isEmpty()) {
            throw new IllegalStateException(address() + " is not a joined node with a room in its FMUC set.");
        }
    }

    /**
     * A local occupant changes their presence; it is fanned out to the other room as an occupant's presence is
     * (Subsequent activity; the XEP has no example of a status change, which follows from its premise that a room
     * receives what an occupant would).
     *
     * @param show   the 'show', or null
     * @param status the status text, or null
     */
    public synchronized void setStatus(final String nickname, final String show, final String status) throws IOException {
        final Occupant was = requireLocal(nickname);
        final Occupant occupant = new Occupant(nickname, was.userAddress(), was.role(), was.affiliation(), show, status, null);
        local.put(nickname, occupant);
        for (final String peer : peers()) {
            wire.sendRaw(presence(occupant, null, peer + "/" + nickname));
        }
    }

    /**
     * A local occupant sends a groupchat message: delivered locally at once and sent to the other room's bare address
     * (Sending messages), without an 'id', as the examples show.
     *
     * @return when it was sent
     */
    public Instant say(final String nickname, final String body) throws IOException {
        return say(nickname, body, null);
    }

    /**
     * As {@link #say(String, String)}, with the 'id' that the occupant's client gave the message.
     *
     * @param id the 'id', or null for none
     */
    public synchronized Instant say(final String nickname, final String body, final String id) throws IOException {
        final Occupant occupant = requireLocal(nickname);
        final Instant now = Instant.now();
        history.add(new HistoryEntry(now, nickname, occupant.userAddress(), body));
        for (final String peer : peers()) {
            wire.sendRaw("<message from='" + escape(occupantAddress(nickname)) + "' to='" + escape(peer) + "' type='groupchat'"
                    + (id == null ? "" : " id='" + escape(id) + "'") + "><body>" + escape(body) + "</body>" + fmuc(occupant.userAddress()) + "</message>");
        }
        return now;
    }

    /**
     * A local occupant changes the subject: it is the room's subject from now on, and is sent to the other room as a
     * message is.
     */
    public synchronized void setSubject(final String nickname, final String text) throws IOException {
        final Occupant occupant = requireLocal(nickname);
        subject = text;
        subjectSetter = nickname;
        subjectSetterAddress = occupant.userAddress();
        subjectSetAt = Instant.now();
        for (final String peer : peers()) {
            wire.sendRaw("<message from='" + escape(occupantAddress(nickname)) + "' to='" + escape(peer) + "' type='groupchat'>"
                    + fmuc(occupant.userAddress()) + "<subject>" + escape(text) + "</subject></message>");
        }
    }

    /**
     * A local occupant sends a private message to an occupant of the other room (Private Messages).
     */
    public synchronized void sendPrivate(final String nickname, final String toNickname, final String body) throws IOException {
        final Occupant occupant = requireLocal(nickname);
        final Occupant recipient = remote.get(toNickname);
        if (recipient == null) {
            throw new IllegalStateException(toNickname + " is not an occupant of the other room that " + address() + " knows of.");
        }
        wire.sendRaw("<message to='" + escape(recipient.via() + "/" + toNickname) + "' from='" + escape(occupantAddress(nickname)) + "' type='chat'>"
                + fmuc(occupant.userAddress()) + "<body>" + escape(body) + "</body></message>");
    }

    /**
     * A local occupant leaves: the leave is fanned out to the other room (Leaving a room). As a joining node, the last
     * one leaving takes the room out of the FMUC set (Leaving a room).
     */
    public synchronized void leave(final String nickname) throws IOException {
        final Occupant occupant = local.remove(nickname);
        if (occupant == null) {
            return;
        }
        for (final String peer : peers()) {
            wire.sendRaw(presence(occupant, "unavailable", peer + "/" + nickname));
        }
        if (role == Role.JOINING && local.isEmpty()) {
            inSet = false;
        }
    }

    // --- What the room holds and has received ------------------------------------------------------------------

    /** The local occupants, in the order they joined. */
    public synchronized List<Occupant> localOccupants() {
        return List.copyOf(local.values());
    }

    /** The occupants of the other room that this room knows of. */
    public synchronized List<Occupant> remoteOccupants() {
        return List.copyOf(remote.values());
    }

    /** Whether this room knows of an occupant of the other room with the nickname. */
    public synchronized boolean hasRemoteOccupant(final String nickname) {
        return remote.containsKey(nickname);
    }

    /** The room's subject. */
    public synchronized String subject() {
        return subject;
    }

    /** As a joining node, whether it has joined and is not out of the FMUC set since (by a 'reject', a 'left' or its last occupant leaving). */
    public synchronized boolean isInSet() {
        return inSet;
    }

    /** As a joining node, whether the answer to its latest join request has ended, with the subject. */
    public synchronized boolean isAnswered() {
        return answered;
    }

    /** As a joining node, how many join requests it has sent. */
    public synchronized int joinsSent() {
        return joinsSent;
    }

    /** As a joining node, the text of each 'reject' received, in order. */
    public synchronized List<String> rejections() {
        return List.copyOf(rejections);
    }

    /** As a joining node, how many presences with 'left' it has received. */
    public synchronized int leftReceived() {
        return leftReceived;
    }

    /** As a joined node, the rooms in its FMUC set. */
    public synchronized Set<String> joiningRooms() {
        return Set.copyOf(joiningRooms);
    }

    /** As a joined node, every presence with the 'muc' element that it received, answered or not, in order. */
    public synchronized List<Presence> joinRequests() {
        return List.copyOf(joinRequests);
    }

    /** As a joined node, the rooms whose join it answered, once per answer, in order. */
    public synchronized List<String> answeredRooms() {
        return List.copyOf(answeredRooms);
    }

    /** As a joined node, the rooms to which it sent 'left', in order. */
    public synchronized List<String> leftSent() {
        return List.copyOf(leftSent);
    }

    /** Every message that reached the room's occupants from the other room, in order. */
    public List<Delivery> deliveries() {
        synchronized (deliveries) {
            return List.copyOf(deliveries);
        }
    }

    /** Every presence of an occupant of the other room that reached this room, in order. */
    public List<PresenceChange> presenceChanges() {
        synchronized (presenceChanges) {
            return List.copyOf(presenceChanges);
        }
    }

    /** The pings (XEP-0199) that the room received, with when they arrived. */
    public List<FakeFmucNode.Arrival> pingsReceived() {
        return wire.arrivals().stream()
                .filter(arrival -> FakeFmucNode.isPing(arrival.stanza()) && isToThisRoom(arrival.stanza()))
                .toList();
    }

    /** How many messages with the body reached the room's occupants. */
    public long timesDelivered(final String body) {
        return deliveries().stream().filter(delivery -> body.equals(delivery.body())).count();
    }

    /**
     * Waits until a condition on the room holds.
     *
     * @return whether it held in time
     */
    public static boolean await(final BooleanSupplier condition, final Duration timeout) throws InterruptedException {
        final Instant deadline = Instant.now().plus(timeout);
        while (!condition.getAsBoolean()) {
            if (!Instant.now().isBefore(deadline)) {
                return false;
            }
            Thread.sleep(POLL.toMillis());
        }
        return true;
    }

    // --- Receiving ----------------------------------------------------------------------------------------------

    private void receive(final Stanza stanza) {
        if (!isToThisRoom(stanza) || stanza instanceof IQ || stanza.getFrom() == null) {
            return;
        }
        try {
            if (stanza instanceof Presence presence) {
                receivePresence(presence);
            } else if (stanza instanceof Message message) {
                receiveMessage(message);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private boolean isToThisRoom(final Stanza stanza) {
        return stanza.getTo() != null && stanza.getTo().asBareJid().toString().equals(address());
    }

    private synchronized void receivePresence(final Presence presence) throws IOException {
        final String from = presence.getFrom().asBareJid().toString();
        final String nickname = presence.getFrom().getResourceOrEmpty().toString();
        if (role == Role.JOINING) {
            if (FakeFmucNode.hasFmucElement(presence, "reject")) {
                // Initial Federation: the joined room refuses; nothing follows (no retry).
                rejections.add(textOf(presence, "reject"));
                inSet = false;
                return;
            }
            if (FakeFmucNode.hasFmucElement(presence, "left")) {
                // Leaving a room: the joined room confirms that this room is no longer in the FMUC set.
                leftReceived++;
                inSet = false;
                return;
            }
        } else if (FakeFmucNode.isJoinRequest(presence)) {
            joinRequests.add(presence);
            if (!joiningRooms.contains(from)) {
                answerJoin(presence, from, nickname);
                return;
            }
            // A join request from a room in the set is one more occupant joining (the XEP has no rejoin).
        }
        if (nickname.isEmpty()) {
            // A presence between bare addresses that holds nothing the XEP defines (such as 'stop'): ignored.
            return;
        }
        if (role == Role.JOINED && !joiningRooms.contains(from)) {
            // Not from a room in the FMUC set: the XEP says nothing of it.
            return;
        }
        if (role == Role.JOINING && !from.equals(joinedRoom)) {
            return;
        }
        final Instant now = Instant.now();
        if (presence.getType() == Presence.Type.unavailable) {
            final Occupant mine = local.get(nickname);
            if (mine != null && !remote.containsKey(nickname) && hasStatusCode(presence, KICKED)) {
                // Administration: a local occupant kicked on another node is kicked here, and the kick is fanned out
                // to the other rooms, of which there are none but the one it came from.
                local.remove(nickname);
                return;
            }
            final Occupant gone = remote.remove(nickname);
            notify(new PresenceChange(now, nickname, false, null));
            if (gone != null && role == Role.JOINED && remote.values().stream().noneMatch(occupant -> from.equals(occupant.via()))) {
                // Leaving a room: the joining room's last occupant has left, so it has left the FMUC set; the joined
                // room confirms with 'left', from its bare address to the joining room's.
                joiningRooms.remove(from);
                leftSent.add(from);
                wire.sendRaw("<presence from='" + escape(address()) + "' to='" + escape(from) + "'><fmuc xmlns='" + FMUC_NAMESPACE + "'><left/></fmuc></presence>");
            }
            return;
        }
        if (presence.getType() != Presence.Type.available) {
            return;
        }
        final String status = textOf(presence, "status");
        remote.put(nickname, new Occupant(nickname, FakeFmucNode.fmucFrom(presence), FakeFmucNode.attributeOf(presence, "item", "role"),
                FakeFmucNode.attributeOf(presence, "item", "affiliation"), textOf(presence, "show"), status, from));
        notify(new PresenceChange(now, nickname, true, status));
    }

    /**
     * Initial Federation: accepts the join and answers with the occupants, the joiner echoed, the history and the
     * subject, each to the joining room's bare address, in the order and form of the example "Second FMUC Node accepts
     * federation and sends occupants and history".
     */
    private void answerJoin(final Presence request, final String joiningRoom, final String joinerNickname) throws IOException {
        joiningRooms.add(joiningRoom);
        answeredRooms.add(joiningRoom);
        final String joinerAddress = FakeFmucNode.fmucFrom(request);
        final Occupant joiner = new Occupant(joinerNickname, joinerAddress, attributeOr(request, "role", "participant"),
                attributeOr(request, "affiliation", "none"), textOf(request, "show"), textOf(request, "status"), joiningRoom);
        for (final Occupant occupant : local.values()) {
            wire.sendRaw(presence(occupant, null, joiningRoom));
        }
        // The example's answer lists Hamlet, the user whose join started the federation, among the occupants.
        wire.sendRaw(presence(joiner, null, joiningRoom));
        remote.put(joinerNickname, joiner);
        notify(new PresenceChange(Instant.now(), joinerNickname, true, joiner.status()));
        for (final HistoryEntry entry : historyFor(request)) {
            wire.sendRaw("<message from='" + escape(occupantAddress(entry.nickname())) + "' to='" + escape(joiningRoom) + "' type='groupchat'>"
                    + fmuc(entry.userAddress()) + "<body>" + escape(entry.body()) + "</body>" + delay(entry.at()) + "</message>");
        }
        // As the example's subject: from the occupant who set it, with a delay; from the room when no occupant set it.
        final String subjectFrom = subjectSetter == null ? address() : occupantAddress(subjectSetter);
        final String subjectUser = subjectSetterAddress == null ? address() : subjectSetterAddress;
        wire.sendRaw("<message from='" + escape(subjectFrom) + "' to='" + escape(joiningRoom) + "' type='groupchat'>" + fmuc(subjectUser)
                + "<subject>" + escape(subject) + "</subject>" + delay(subjectSetAt) + "</message>");
    }

    /**
     * The history to send in answer to a join request, limited as its XEP-0045 'history' element asks (Initial
     * Federation: "limiting the amount of history to be sent in the normal manner, as in XEP-0045").
     */
    private List<HistoryEntry> historyFor(final Presence request) {
        List<HistoryEntry> entries = new ArrayList<>(history);
        final String since = FakeFmucNode.attributeOf(request, "history", "since");
        final String seconds = FakeFmucNode.attributeOf(request, "history", "seconds");
        final String maxStanzas = FakeFmucNode.attributeOf(request, "history", "maxstanzas");
        if (since != null) {
            try {
                final Instant from = Instant.parse(since);
                entries = entries.stream().filter(entry -> entry.at().isAfter(from)).toList();
            } catch (java.time.format.DateTimeParseException e) {
                // XEP-0045 defines 'since' as a XEP-0082 time; one that is not is no limit.
            }
        }
        if (seconds != null && seconds.matches("\\d{1,12}")) {
            final Instant from = Instant.now().minusSeconds(Long.parseLong(seconds));
            entries = entries.stream().filter(entry -> !entry.at().isBefore(from)).toList();
        }
        if (maxStanzas != null && maxStanzas.matches("\\d{1,9}")) {
            final int max = Integer.parseInt(maxStanzas);
            entries = entries.subList(Math.max(0, entries.size() - max), entries.size());
        }
        return entries;
    }

    private synchronized void receiveMessage(final Message message) {
        final String from = message.getFrom().asBareJid().toString();
        if (role == Role.JOINING ? !from.equals(joinedRoom) : !joiningRooms.contains(from)) {
            // Not from a room in the FMUC set: the XEP says nothing of it.
            return;
        }
        final Instant now = Instant.now();
        final String nickname = message.getFrom().getResourceOrEmpty().toString();
        final String body = FakeFmucNode.bodyOf(message);
        final String newSubject = FakeFmucNode.subjectOf(message);
        if (message.getType() == Message.Type.chat && body != null) {
            // Private Messages: for the local occupant of the nickname it was sent to.
            notify(new Delivery(now, nickname, body, false, message.getTo().getResourceOrEmpty().toString()));
            return;
        }
        if (message.getType() != Message.Type.groupchat) {
            return;
        }
        if (body == null && newSubject != null) {
            // Initial Federation: the joining node SHOULD replace its subject with the one received; the subject ends
            // the answer. Later changes replace it in the order they arrive.
            subject = newSubject;
            subjectSetter = null;
            subjectSetterAddress = null;
            subjectSetAt = now;
            if (role == Role.JOINING) {
                answered = true;
            }
            return;
        }
        if (body != null) {
            history.add(new HistoryEntry(now, nickname, FakeFmucNode.fmucFrom(message), body));
            notify(new Delivery(now, nickname, body, xmlOf(message).contains(DELAY_NAMESPACE), null));
        }
    }

    private void notify(final Delivery delivery) {
        deliveries.add(delivery);
        for (final Listener listener : listeners) {
            listener.message(delivery);
        }
    }

    private void notify(final PresenceChange change) {
        presenceChanges.add(change);
        for (final Listener listener : listeners) {
            listener.presence(change);
        }
    }

    // --- Forms -------------------------------------------------------------------------------------------------

    private List<String> peers() {
        if (role == Role.JOINING) {
            return inSet ? List.of(joinedRoom) : List.of();
        }
        return List.copyOf(joiningRooms);
    }

    private Occupant requireLocal(final String nickname) {
        final Occupant occupant = local.get(nickname);
        if (occupant == null) {
            throw new IllegalStateException(nickname + " is not an occupant of " + address() + ".");
        }
        return occupant;
    }

    private String occupantAddress(final String nickname) {
        return address() + "/" + nickname;
    }

    /**
     * An occupant's presence as the examples send it between nodes: the fmuc element with the user's real address, and
     * the muc#user item with the affiliation, the role (none for a leave) and the real address.
     */
    private String presence(final Occupant occupant, final String type, final String to) {
        final boolean leaving = "unavailable".equals(type);
        final String payload = leaving ? "" : (occupant.show() == null ? "" : "<show>" + escape(occupant.show()) + "</show>")
                + (occupant.status() == null ? "" : "<status>" + escape(occupant.status()) + "</status>");
        final String from = occupantAddress(occupant.nickname());
        return "<presence from='" + escape(from) + "' to='" + escape(to) + "'" + (type == null ? "" : " type='" + type + "'") + ">" + payload
                + fmuc(occupant.userAddress())
                + "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='" + escape(occupant.affiliation()) + "' role='"
                + (leaving ? "none" : escape(occupant.role())) + "' jid='" + escape(occupant.userAddress()) + "'/></x></presence>";
    }

    private static String item(final Occupant occupant) {
        return "<x xmlns='" + MUC_USER_NAMESPACE + "'><item affiliation='" + escape(occupant.affiliation()) + "' role='" + escape(occupant.role())
                + "' jid='" + escape(occupant.userAddress()) + "'/></x>";
    }

    private static String fmuc(final String userAddress) {
        return "<fmuc xmlns='" + FMUC_NAMESPACE + "' from='" + escape(userAddress) + "'/>";
    }

    // The examples' legacy delay element; the stamp is in the form of XEP-0082, which XEP-0203 uses.
    private String delay(final Instant at) {
        return "<x xmlns='" + DELAY_NAMESPACE + "' from='" + escape(address()) + "' stamp='" + FakeFmucNode.stamp(at) + "'/>";
    }

    // --- Reading what Smack parsed in the component stream's namespace ------------------------------------------

    private static String xmlOf(final Stanza stanza) {
        return FakeFmucNode.xml(stanza);
    }

    /** The text of the first element with the given name and no attributes but a namespace, or null. */
    private static String textOf(final Stanza stanza, final String element) {
        final Matcher matcher = Pattern.compile("(?s)<" + Pattern.quote(element) + "(?:\\s+xmlns=(['\"])[^'\"]*\\1)?\\s*>(.*?)</" + Pattern.quote(element) + ">")
                .matcher(xmlOf(stanza));
        return matcher.find() ? FakeFmucNode.unescape(matcher.group(2)) : null;
    }

    private static boolean hasStatusCode(final Stanza stanza, final int code) {
        return Pattern.compile("<status\\b[^>]*\\scode=(['\"])" + code + "\\1").matcher(xmlOf(stanza)).find();
    }

    private static String attributeOr(final Stanza stanza, final String attribute, final String otherwise) {
        final String value = FakeFmucNode.attributeOf(stanza, "item", attribute);
        return value == null ? otherwise : value;
    }

    @Override
    public synchronized String toString() {
        return "PublishedXepNode{" + address() + ", " + role + ", local=" + local.keySet() + ", remote=" + remote.keySet()
                + (role == Role.JOINING ? ", inSet=" + inSet + ", answered=" + answered : ", joiningRooms=" + joiningRooms) + "}";
    }
}

package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Wire-level tests of each side of Openfire against a peer that implements only the published XEP-0289 (0.2.1): the
 * fake FMUC node ({@link FakeFmucNode}) in the dialect {@link FakeFmucNode.Dialect#PUBLISHED_XEP_ONLY}, which sends no
 * first-join marker, no timestamps and no message identity, ends a federation with the XEP's own signals (the leaves of
 * its occupants as a joining node, 'left' alone as a joined node), uses the legacy delay element of the XEP's examples,
 * and echoes the joiner in its answer to a join.
 *
 * The tests check what the table "A peer that implements only the published XEP" of the FMUC profile of Openfire
 * (doc/plans/2026-11-28-fmuc-federated-muc-rework.md, "Wire format") promises, in both directions: that what Openfire
 * sends such a peer is in the forms the XEP defines, with nothing it needs left out (the additions are attributes and
 * elements that such a peer does not know, which XML lets it ignore); and that what such a peer sends, or omits, is
 * handled as the table says.
 *
 * As the joined node: room "permitted" of the node, which muc2 on the first server lists, joins muc2, where a user of
 * the first server is (the member). As the joining node: muc1 on the first server is given a room of the node to join,
 * in the admin console, for the length of the test, and a user of the first server who joins muc1 starts the
 * federation. The node's users are on {@value FakeFmucNode#REMOTE_USER_DOMAIN}, which no server of the test
 * environment hosts (R44).
 *
 * These tests are quick, and run in the FMUC run (-Pfmuc). After each test the node's occupants leave, the node
 * disconnects, the users leave, muc1 is set back to not federated, and federation of muc2 and muc4 is switched off and
 * on again.
 */
@Tag("fmuc")
public class FmucPublishedXepPeerIT extends BaseFmucWireIT {

    // The node's room that muc2 lists as a room that may join it, by name and by address.
    private static final String NODE_ROOM = FMUC_PERMITTED_PEER_ROOM.substring(0, FMUC_PERMITTED_PEER_ROOM.indexOf('@'));
    private static final String NODE_ROOM_ADDRESS = FMUC_PERMITTED_PEER_ROOM;

    // The room that joins a room of the node in the tests of Openfire as the joining node.
    private static final String JOINING_ROOM = UNFEDERATED_ROOM_1;

    // The occupant of the node's joined room.
    private static final String BEN = "ben";

    private static final Duration JOIN_RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    private String nodeNickname;
    private String nodeUser;
    private String benUser;
    private final List<String[]> announced = new ArrayList<>();
    private final List<Step> undo = new ArrayList<>();

    @BeforeEach
    void connectThePublishedXepPeer() throws Exception {
        if (!isFmuc()) {
            return;
        }
        connectNode();
        node.setDialect(FakeFmucNode.Dialect.PUBLISHED_XEP_ONLY);
        nodeNickname = "xep-" + shortId();
        nodeUser = "xep-user-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";
        benUser = "ben-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk";
    }

    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        for (final Step step : undo) {
            attempt(problems, step);
        }
        undo.clear();
        attempt(problems, () -> {
            if (node != null) {
                for (final String[] occupant : announced) {
                    node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, occupant[0], occupant[1]);
                }
            }
        });
        announced.clear();
        attempt(problems, this::closeNode);
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }

    // --- Helpers ----------------------------------------------------------------------------------------------------

    private String received() {
        return FakeFmucNode.describe(node.received());
    }

    private Occupant memberJoinsMuc2() throws Exception {
        return join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * user4 joins muc4, then user1 joins muc2, which asks muc4 to join it; returns once user1 sees user4, that is once
     * muc2's join of muc4 has completed (R10).
     *
     * muc4's answer can hold a history message that muc2 no longer keeps (one that dropped out of its history as later
     * messages arrived). muc2 merges such a message into its history and passes it on to every other federated room
     * (R36). A test that reads everything muc2 sends a joining room waits for this first, so that nothing that muc2 passes
     * on from muc4's answer arrives among it.
     */
    private Occupant memberJoinsMuc2JoinedToMuc4() throws Exception {
        final Occupant peer = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_2, USER_4 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        final Occupant member = memberJoinsMuc2();
        Assertions.assertTrue(member.awaitOccupant(peer.nickname, true, FEDERATION_TIMEOUT), member.nickname + " in muc2 did not see "
                + peer.nickname + " of muc4, so muc2 did not complete its join of muc4 and the test could not show anything.");
        return member;
    }

    /**
     * The node's room asks to join muc2 as a peer of the published XEP does (no marker, no timestamp), with an occupant
     * of the given role, and the answer is awaited.
     */
    private FakeFmucNode.JoinResponse nodeJoinsMuc2(Occupant member, String role) throws Exception {
        announced.add(new String[]{nodeNickname, nodeUser});
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, role, "none");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "muc2 did not answer the join request of " + NODE_ROOM_ADDRESS
                + " in the published XEP's form, so the test could not show anything. The node received: " + received());
        Assertions.assertTrue(member.awaitOccupant(nodeNickname, true, DELIVERY_TIMEOUT), member.nickname + " in muc2 did not see " + nodeNickname
                + ", the occupant of the room that joined, so the test could not show anything.");
        return response.get();
    }

    /**
     * Gives muc1 a room of the node to join, which answers as a peer of the published XEP does, with Ben as its
     * occupant; returns that room's script.
     */
    private FakeFmucNode.JoinedRoom muc1WillJoinANodeRoom(String nodeRoom) throws Exception {
        final FakeFmucNode.JoinedRoom joined = node.playJoinedRoom(nodeRoom);
        joined.occupant(BEN, benUser, "moderator", "owner", "<status>In a meeting</status>");
        undo.add(() -> CONSOLE_1.setRoomFederation(JOINING_ROOM, false, null));
        CONSOLE_1.setRoomFederation(JOINING_ROOM, true, node.room(nodeRoom));
        return joined;
    }

    /**
     * user1 joins muc1, which asks the node's room to join it; returns once user1 sees Ben.
     */
    private Occupant adaJoinsMuc1(FakeFmucNode.JoinedRoom joined) throws Exception {
        final Occupant ada = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, JOINING_ROOM, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not ask the node's room to join it when " + ada.nickname
                + " joined, so the test could not show anything. The node received: " + received());
        Assertions.assertTrue(ada.awaitOccupant(BEN, true, DELIVERY_TIMEOUT), ada.nickname + " did not see the occupant of the node's room after it "
                + "answered in the published XEP's form, so the test could not show anything. The node received: " + received());
        return ada;
    }

    private static boolean isEndNoticeTo(Stanza stanza, String room) {
        return FakeFmucNode.isEndNotice(stanza) && stanza.getTo() != null && room.equals(stanza.getTo().toString());
    }

    // --- Openfire as the joined node --------------------------------------------------------------------------------

    /**
     * The answer that muc2 sends a joining peer of the published XEP has everything such a peer reads: each stanza goes
     * to the joining room's bare address and names its user in the fmuc element; each occupant carries a role and an
     * affiliation; the subject comes last. The joiner is not echoed (the XEP's example echoes it; R9 does not).
     */
    @Test
    @Tag("fmuc-R9")
    @Tag("fmuc-R16")
    void answerToAPeerOfThePublishedXepHasEverythingSuchAPeerReads() throws Exception {
        final Occupant member = memberJoinsMuc2JoinedToMuc4();

        final FakeFmucNode.JoinResponse response = nodeJoinsMuc2(member, "participant");

        // The presences and messages of the answer; a probe (an IQ, R54) may follow the subject within the wait.
        final List<Stanza> answer = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM).stream().filter(stanza -> !(stanza instanceof IQ)).toList();
        final Optional<Presence> memberPresence = response.occupants().stream().filter(presence -> member.nickname.equals(nicknameOf(presence))).findFirst();
        Assertions.assertAll(
                () -> Assertions.assertTrue(answer.stream().allMatch(stanza -> NODE_ROOM_ADDRESS.equals(stanza.getTo().toString())),
                        "Every stanza of the answer goes to the joining room's bare address: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(answer.stream().allMatch(stanza -> FakeFmucNode.fmucFrom(stanza) != null),
                        "Every stanza of the answer carries an fmuc element naming the user it is about, as the XEP requires: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(memberPresence.isPresent(), "The answer lists the occupant of muc2: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertEquals(member.connection.getUser().toString(), memberPresence.map(FakeFmucNode::fmucFrom).orElse(null),
                        "An occupant's presence names the user's real address in its fmuc element."),
                () -> Assertions.assertNotNull(memberPresence.map(presence -> FakeFmucNode.attributeOf(presence, "item", "role")).orElse(null),
                        "An occupant's presence carries a role in its muc#user item."),
                () -> Assertions.assertNotNull(memberPresence.map(presence -> FakeFmucNode.attributeOf(presence, "item", "affiliation")).orElse(null),
                        "An occupant's presence carries an affiliation in its muc#user item."),
                () -> Assertions.assertTrue(response.occupants().stream().noneMatch(presence -> nodeNickname.equals(nicknameOf(presence))),
                        "The occupant named in the request is not sent back to the joining node: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertEquals(answer.size() - 1, answer.indexOf(response.subject()), "The subject is the last stanza of the answer: " + FakeFmucNode.describe(answer)));
    }

    /**
     * A message from a peer that sends no identity is de-duplicated by its author's nickname, its 'id' and its body; one
     * that has no 'id' either is always new, so it is shown each time it arrives.
     */
    @Test
    @Tag("fmuc-R27")
    @Tag("fmuc-R28")
    void messageWithoutIdentityIsRecognisedByItsIdAndOneWithoutAnIdIsAlwaysNew() throws Exception {
        final Occupant member = memberJoinsMuc2();
        nodeJoinsMuc2(member, "participant");
        final String withId = prefix + "with-an-id";
        final String withoutId = prefix + "without-an-id";
        final String raw = "<message type='groupchat' from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "/" + nodeNickname + "'>"
                + "<body>" + withoutId + "</body><fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "'/></message>";

        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "id-" + shortId(), withId, null);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "id-" + shortId(), withId, null);
        node.sendRaw(raw);
        node.sendRaw(raw);
        final Optional<Message> delivered = member.awaitBody(withId, DELIVERY_TIMEOUT);
        member.awaitBody(withoutId, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(delivered.isPresent(), "A message without origin_id and without sync_stamp, sent to an occupant address, is delivered."),
                () -> Assertions.assertEquals(nodeNickname, delivered.map(BaseFmucWireIT::nicknameOf).orElse(null), "It is delivered as coming from its author's occupant address."),
                () -> Assertions.assertEquals(1, timesReceived(member, withId), "Without origin_id, a message whose nickname, 'id' and body match one the room holds is delivered once."),
                () -> Assertions.assertEquals(2, timesReceived(member, withoutId), "A message with no origin_id and no 'id' is always new, so one that arrives twice is shown twice."));
    }

    /**
     * Subject changes from a peer that sends no timestamps are given the time they arrive, so the later one is kept, and
     * stored for users who join later.
     */
    @Test
    @Tag("fmuc-R32")
    @Tag("fmuc-R33")
    void subjectChangesWithoutTimestampsAreOrderedByArrival() throws Exception {
        final Occupant member = memberJoinsMuc2();
        nodeJoinsMuc2(member, "moderator");
        final String first = prefix + "subject-1";
        final String second = prefix + "subject-2";

        node.sendSubject(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, first);
        Assertions.assertTrue(member.awaitSubject(first, DELIVERY_TIMEOUT), "The first subject change of the peer was not shown, so the test could not show anything. Subjects seen: " + member.describeSubjects());
        node.sendSubject(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, second);
        final boolean secondShown = member.awaitSubject(second, DELIVERY_TIMEOUT);
        final Occupant later = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, FEDERATED_ROOM_1, USER_2 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);

        Assertions.assertAll(
                () -> Assertions.assertTrue(secondShown, "A subject change without a timestamp is given the time of receipt, so the one that arrives later replaces the first. Subjects seen: " + member.describeSubjects()),
                () -> Assertions.assertTrue(later.awaitSubject(second, DELIVERY_TIMEOUT), "It is stored as the room's subject and sent to later joiners. Subjects seen: " + later.describeSubjects()));
    }

    /**
     * A probe is a standard ping, which a peer that does not implement ping answers with an error; such an answer
     * confirms the link as a result does, so the federation stands and what the peer sends goes on being delivered.
     */
    @Test
    @Tag("fmuc-R54")
    void pingAnsweredWithAnErrorConfirmsTheLink() throws Exception {
        final Occupant member = memberJoinsMuc2();
        nodeJoinsMuc2(member, "participant");
        node.answerPings(FakeFmucNode.PingAnswer.SERVICE_UNAVAILABLE);

        member.room.sendMessage(prefix + "followed-by-a-probe");
        final Optional<Stanza> probe = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT));
        Assertions.assertTrue(probe.isPresent(), "No probe followed the message, so the test could not show anything: " + received());
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(4).toMillis());
        node.forgetReceived();
        final String after = prefix + "after-the-probe";
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, after);
        final Optional<Message> delivered = member.awaitBody(after, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertFalse(FakeFmucNode.xml(probe.get()).contains(FakeFmucNode.FMUC_NAMESPACE), "The probe is a standard ping, with no fmuc element: " + FakeFmucNode.xml(probe.get())),
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, probe.get().getTo().toString(), "The probe goes to the peer room's bare address."),
                () -> Assertions.assertTrue(delivered.isPresent(), "After a probe answered with an error, the federation stands: what the peer sends is delivered."),
                () -> Assertions.assertTrue(node.received().stream().noneMatch(FakeFmucNode::isEndNotice), "A probe answered with an error is not a failure: no end notice follows: " + received()),
                () -> Assertions.assertTrue(member.seesOccupant(nodeNickname), "The peer's occupant stays in the room."));
    }

    /**
     * A peer of the published XEP ends its part by sending the leave of its last occupant; muc2 then removes the
     * federation and confirms with an end notice that carries 'left', the element the XEP defines.
     */
    @Test
    @Tag("fmuc-R50")
    void leaveOfThePeersLastOccupantIsConfirmedWithLeft() throws Exception {
        final Occupant member = memberJoinsMuc2();
        nodeJoinsMuc2(member, "participant");
        node.forgetReceived();

        node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser);
        announced.clear();
        final boolean removed = member.awaitOccupant(nodeNickname, false, DELIVERY_TIMEOUT);
        final Optional<Stanza> notice = awaitFrom(FEDERATED_ROOM_1, stanza -> isEndNoticeTo(stanza, NODE_ROOM_ADDRESS), WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(removed, "The leave of the peer's occupant is shown."),
                () -> Assertions.assertTrue(notice.isPresent(), "When the last occupant known through a joining node leaves, the joined node sends an end notice: " + received()),
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, notice.map(stanza -> stanza.getFrom().toString()).orElse(null), "The end notice comes from the room's bare address, as the XEP's 'left' does."),
                () -> Assertions.assertTrue(notice.map(stanza -> FakeFmucNode.hasFmucElement(stanza, "left")).orElse(false), "The end notice carries 'left', which a peer of the published XEP reads."));
    }

    /**
     * A peer of the published XEP that lost its state sends no end notice, and joins again without the marker. A join
     * request whose author is already an occupant known through that node, from the same full address, is read as the
     * node joining again, and answered.
     */
    @Test
    @Tag("fmuc-R16")
    @Tag("fmuc-needs-R15")
    void peerThatJoinsAgainWithoutTheMarkerFromTheSameAddressIsAnsweredAgain() throws Exception {
        final Occupant member = memberJoinsMuc2();
        nodeJoinsMuc2(member, "participant");
        final int presencesBefore = member.presences.size();
        node.forgetReceived();

        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");
        final Optional<FakeFmucNode.JoinResponse> second = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(second.isPresent() && !second.get().isRejected(), "A join request without the marker whose author's full address is an occupant known through that node is answered as a new join: " + received()),
                () -> Assertions.assertTrue(member.seesOccupant(nodeNickname), "The occupant announced again stays in the room."),
                () -> Assertions.assertFalse(sawLeaveSince(member, nodeNickname, presencesBefore), "The member is not shown the occupant announced again leaving."));
    }

    // --- Openfire as the joining node -------------------------------------------------------------------------------

    /**
     * The join request that muc1 sends a peer of the published XEP has what such a peer reads: the user's own presence,
     * from the user's occupant address in muc1 to the same nickname in the peer's room, with the 'muc' element, and the
     * user's real address in the fmuc element.
     */
    @Test
    @Tag("fmuc-R7")
    void joinRequestToAPeerOfThePublishedXepHasEverythingSuchAPeerReads() throws Exception {
        final String nodeRoom = "xep-joined-" + shortId();
        final FakeFmucNode.JoinedRoom joined = muc1WillJoinANodeRoom(nodeRoom);

        final Occupant ada = adaJoinsMuc1(joined);

        final Presence request = joined.joinRequests().get(0);
        Assertions.assertAll(
                () -> Assertions.assertEquals(JOINING_ROOM + "/" + ada.nickname, request.getFrom().toString(), "The request comes from the user's occupant address in the joining room."),
                () -> Assertions.assertEquals(node.room(nodeRoom) + "/" + ada.nickname, request.getTo().toString(), "The request goes to the same nickname in the peer's room."),
                () -> Assertions.assertTrue(FakeFmucNode.isJoinRequest(request), "The request carries the 'muc' element of a join: " + FakeFmucNode.xml(request)),
                () -> Assertions.assertEquals(ada.connection.getUser().toString(), FakeFmucNode.fmucFrom(request), "The request names the user's real address in its fmuc element."),
                () -> Assertions.assertEquals(Presence.Type.available, request.getType(), "The request is an available presence."));
    }

    /**
     * The answer of a peer of the published XEP (no timestamps, the joiner echoed, the subject from an occupant and
     * without a delay) completes the join on its first subject: the echoed joiner is not taken for an occupant of the
     * peer, and muc1 does not ask again.
     */
    @Test
    @Tag("fmuc-R10")
    void answerOfAPeerOfThePublishedXepCompletesTheJoin() throws Exception {
        final String nodeRoom = "xep-joined-" + shortId();
        final FakeFmucNode.JoinedRoom joined = muc1WillJoinANodeRoom(nodeRoom);

        final Occupant ada = adaJoinsMuc1(joined);
        Thread.sleep(JOIN_TIMEOUT.plus(RETRY_INITIAL).plusSeconds(3).toMillis());
        final String said = prefix + "after-the-join";
        ada.room.sendMessage(said);
        final Optional<Stanza> crossed = awaitFrom(JOINING_ROOM, stanza -> isGroupchatWithBody(stanza, said), WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertEquals(1, joined.joinRequests().size(), "The join completed on the peer's subject, so it did not time out and was not tried again: " + received()),
                () -> Assertions.assertEquals(1, CONSOLE_1.occupantsWithNickname(JOINING_ROOM, ada.nickname), "The joiner echoed in the answer is ignored: muc1 holds one occupant named " + ada.nickname + "."),
                () -> Assertions.assertTrue(crossed.isPresent(), "Once the join is complete, the user's messages are sent to the peer: " + received()));
    }

    /**
     * The subject and history of a peer of the published XEP reach the user whose join started the federation: the
     * subject is adopted whatever its address, and history marked with the legacy delay element is delivered once, as a
     * delayed message.
     */
    @Test
    @Tag("fmuc-R34")
    @Tag("fmuc-R36")
    void subjectAndLegacyDelayedHistoryOfAPeerOfThePublishedXepReachTheUser() throws Exception {
        final String nodeRoom = "xep-joined-" + shortId();
        final FakeFmucNode.JoinedRoom joined = muc1WillJoinANodeRoom(nodeRoom);
        final String subject = prefix + "subject-of-the-peer";
        final String said = prefix + "said-before-the-join";
        joined.subject(subject, Instant.now().minusSeconds(3600));
        joined.history(BEN, benUser, "h-" + shortId(), said, null, Instant.now().minusSeconds(120));

        final Occupant ada = adaJoinsMuc1(joined);
        final Optional<Message> history = ada.awaitBody(said, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(ada.awaitSubject(subject, DELIVERY_TIMEOUT), "The joining node adopts the peer's subject, sent from an occupant's address. Subjects seen: " + ada.describeSubjects()),
                () -> Assertions.assertTrue(history.isPresent(), "A history message marked with the legacy delay element is delivered to the user."),
                () -> Assertions.assertNotNull(history.map(message -> message.getExtensionElement("delay", "urn:xmpp:delay")).orElse(null), "It is delivered as a delayed message."),
                () -> Assertions.assertEquals(1, timesReceived(ada, said), "It is delivered once."));
    }

    /**
     * Live traffic of a peer of the published XEP, without timestamps: a presence update is shown, and a message sent to
     * an occupant address is delivered once.
     */
    @Test
    @Tag("fmuc-R18")
    @Tag("fmuc-R27")
    void liveTrafficOfAPeerWithoutTimestampsIsShown() throws Exception {
        final String nodeRoom = "xep-joined-" + shortId();
        final FakeFmucNode.JoinedRoom joined = muc1WillJoinANodeRoom(nodeRoom);
        final Occupant ada = adaJoinsMuc1(joined);
        final String said = prefix + "said-live";

        node.sendPresence(nodeRoom, JOINING_ROOM, BEN, benUser, "moderator", "owner", "<show>dnd</show><status>" + prefix + "busy</status>", benUser);
        node.sendGroupchat(nodeRoom, JOINING_ROOM, BEN, benUser, said);
        final boolean updated = ada.awaitOccupantPresence(BEN, presence -> (prefix + "busy").equals(presence.getStatus()) && presence.getMode() == Presence.Mode.dnd, DELIVERY_TIMEOUT);
        final Optional<Message> delivered = ada.awaitBody(said, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(updated, "A presence update without sync_stamp is shown. Presences seen: " + ada.describePresencesOf(BEN)),
                () -> Assertions.assertTrue(delivered.isPresent(), "A message without sync_stamp or origin_id, sent to an occupant address, is delivered."),
                () -> Assertions.assertEquals(JOINING_ROOM + "/" + BEN, delivered.map(message -> message.getFrom().toString()).orElse(null), "It comes from the author's occupant address in the local room."),
                () -> Assertions.assertEquals(1, timesReceived(ada, said), "It is delivered once."));
    }

    /**
     * A joined peer of the published XEP ends the federation with 'left' alone. muc1, which still has a user, keeps the
     * peer's occupants listed and joins again; as the peer sent no timestamps, the new request asks for history without
     * 'since'.
     */
    @Test
    @Tag("fmuc-R52")
    @Tag("fmuc-R62")
    @Tag("fmuc-needs-R57")
    void leftAloneEndsTheFederationAndTheRoomJoinsAgainWithoutSince() throws Exception {
        final String nodeRoom = "xep-joined-" + shortId();
        final FakeFmucNode.JoinedRoom joined = muc1WillJoinANodeRoom(nodeRoom);
        final Occupant ada = adaJoinsMuc1(joined);
        node.sendGroupchat(nodeRoom, JOINING_ROOM, BEN, benUser, prefix + "before-the-end");
        Assertions.assertTrue(ada.awaitBody(prefix + "before-the-end", DELIVERY_TIMEOUT).isPresent(), "A message of the peer was not delivered, so the test could not show anything.");
        final int presencesBefore = ada.presences.size();

        node.sendEndNotice(nodeRoom, JOINING_ROOM, true);
        final boolean joinedAgain = joined.awaitJoinRequests(2, RETRY_INITIAL.plus(WIRE_TIMEOUT));
        Thread.sleep(QUIET.toMillis());

        Assertions.assertTrue(joinedAgain, "After an end notice with 'left' alone, a joining node that still has a user joins again: " + received());
        final Presence again = joined.joinRequests().get(1);
        Assertions.assertAll(
                () -> Assertions.assertNull(FakeFmucNode.attributeOf(again, "history", "since"), "The peer sent no sync_stamp, so the new request has no 'since': " + FakeFmucNode.xml(again)),
                () -> Assertions.assertTrue(ada.seesOccupant(BEN), "The peer's occupant stays listed."),
                () -> Assertions.assertFalse(sawLeaveSince(ada, BEN, presencesBefore), "The user is not shown the peer's occupant leaving and returning."));
    }
}

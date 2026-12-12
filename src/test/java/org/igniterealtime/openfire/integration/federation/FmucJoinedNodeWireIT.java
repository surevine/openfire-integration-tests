package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.XMPPException;
import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smack.packet.StanzaError;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.packet.MUCUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Wire-level tests of an Openfire room as the joined node of FMUC (XEP-0289, federated MUC): room "permitted" of the
 * fake FMUC node ({@link FakeFmucNode}), which muc2 on the first server lists as a room that may join it, joins muc2
 * and exchanges exact stanzas with it, as the FMUC profile of Openfire
 * (doc/plans/2026-11-28-fmuc-federated-muc-rework.md) defines them.
 *
 * Each test puts one user of the first server in muc2 (the member). The node's room contributes occupants whose real
 * addresses are on the node's own domain, so a stanza that Openfire sent straight to such a user, rather than to the
 * node's room, would also arrive at the node, where a test can see it.
 *
 * Each test is tagged with the rules that it proves ("fmuc-R9") and with rules that it cannot pass without
 * ("fmuc-needs-R56"). After each test the node's occupants leave, the node disconnects, the users leave, and
 * federation of muc2 and muc4 is switched off and on again.
 */
@Tag("fmuc")
public class FmucJoinedNodeWireIT extends BaseFmucWireIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucJoinedNodeWireIT.class);

    // The node's room that muc2 lists as a room that may join it, by name and by address.
    private static final String NODE_ROOM = FMUC_PERMITTED_PEER_ROOM.substring(0, FMUC_PERMITTED_PEER_ROOM.indexOf('@'));
    private static final String NODE_ROOM_ADDRESS = FMUC_PERMITTED_PEER_ROOM;

    // The node's room that muc2 does not list.
    private static final String UNLISTED_NODE_ROOM = FMUC_UNLISTED_PEER_ROOM.substring(0, FMUC_UNLISTED_PEER_ROOM.indexOf('@'));

    private static final Duration JOIN_RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    private Occupant member;
    private String nodeNickname;
    private String nodeUser;
    private final List<String[]> announced = new ArrayList<>();
    private final List<Step> undo = new ArrayList<>();

    @BeforeEach
    void memberJoinsAndNodeConnects() throws Exception {
        if (!isFmuc()) {
            return;
        }
        member = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        connectNode();
        nodeNickname = "wire-" + shortId();
        nodeUser = "wire-user-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";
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
                node.sendEndNotice(NODE_ROOM, FEDERATED_ROOM_1, false);
            }
        });
        announced.clear();
        attempt(problems, this::closeNode);
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }

    // --- Helpers ----------------------------------------------------------------------------------------------------

    /**
     * The node's room asks to join muc2 with its first occupant, in the profile's dialect, and the answer is awaited.
     */
    private FakeFmucNode.JoinResponse joinAsNode() throws Exception {
        announced.add(new String[]{nodeNickname, nodeUser});
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        Assertions.assertTrue(response.isPresent(), "muc2 did not answer the request of " + NODE_ROOM_ADDRESS + ", which it permits to join it, within "
                + JOIN_RESPONSE_TIMEOUT.toSeconds() + " seconds, so the test could not show anything. The node received: " + FakeFmucNode.describe(node.received()));
        Assertions.assertFalse(response.get().isRejected(), "muc2 refused the request of " + NODE_ROOM_ADDRESS + ", which it permits to join it, so the "
                + "test could not show anything. The node received: " + FakeFmucNode.describe(node.received()));
        Assertions.assertTrue(member.awaitOccupant(nodeNickname, true, DELIVERY_TIMEOUT), member.nickname + " in muc2 did not see " + nodeNickname
                + ", the occupant of the room that joined, so the test could not show anything.");
        return response.get();
    }

    /**
     * The node announces a further occupant of its room, as the profile has it: a presence without the 'muc' element.
     */
    private String[] announce(String nickname, String role, String affiliation, String payload, boolean withJid) throws Exception {
        final String user = nickname + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";
        announced.add(new String[]{nickname, user});
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + nickname, nickname, user, role, affiliation, payload, withJid ? user : null);
        return new String[]{nickname, user};
    }

    private String received() {
        return FakeFmucNode.describe(node.received());
    }

    // --- R3, R4: who may join, and the refusal ----------------------------------------------------------------------

    @Test
    @Tag("fmuc-R4")
    @Tag("fmuc-R3")
    void refusalIsOnePresenceBetweenBareAddressesWithAReason() throws Exception {
        node.sendJoin(UNLISTED_NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");

        final Optional<Stanza> refusal = node.await(FakeFmucNode::isRejection, JOIN_RESPONSE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertTrue(refusal.isPresent(), "muc2 did not refuse the request of a room that it does not list. The node received: " + received());
        final List<Stanza> all = node.receivedFrom(FEDERATED_ROOM_1, UNLISTED_NODE_ROOM);
        Assertions.assertAll(
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, refusal.get().getFrom().toString(), "A refusal comes from the room's bare address."),
                () -> Assertions.assertEquals(FMUC_UNLISTED_PEER_ROOM, refusal.get().getTo().toString(), "A refusal goes to the joining room's bare address, not to the full address the request came from."),
                () -> Assertions.assertNotNull(FakeFmucNode.attributeOf(refusal.get(), "fmuc", "xmlns"), "A refusal carries an fmuc element."),
                () -> Assertions.assertTrue(FakeFmucNode.xml(refusal.get()).matches("(?s).*<reject[^>]*>[^<]+</reject>.*"), "A refusal carries a reason: " + FakeFmucNode.xml(refusal.get())),
                () -> Assertions.assertEquals(1, all.size(), "A join request that may not be accepted is answered with one presence and nothing else: " + FakeFmucNode.describe(all)));
    }

    // --- R9, R34, R35: the answer -------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R9")
    void answerIsTheOccupantsThenTheSubjectToTheJoiningRoomsBareAddress() throws Exception {
        final FakeFmucNode.JoinResponse response = joinAsNode();

        final List<Stanza> answer = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM);
        final Optional<Presence> memberPresence = response.occupants().stream().filter(presence -> member.nickname.equals(nicknameOf(presence))).findFirst();
        Assertions.assertAll(
                () -> Assertions.assertTrue(answer.stream().allMatch(stanza -> NODE_ROOM_ADDRESS.equals(stanza.getTo().toString())),
                        "Every stanza of the answer goes to the joining room's bare address: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(memberPresence.isPresent(), "The answer lists the occupant of muc2: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertEquals(member.connection.getUser().toString(), FakeFmucNode.fmucFrom(memberPresence.get()), "An occupant's presence names the user's real address in its fmuc element."),
                () -> Assertions.assertTrue(response.occupants().stream().noneMatch(presence -> nodeNickname.equals(nicknameOf(presence))),
                        "The occupant named in the request is not sent back to the joining node: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, response.subject().getFrom().toString(), "The subject of the answer comes from the room's bare address."),
                () -> Assertions.assertTrue(answer.indexOf(response.subject()) > answer.indexOf(memberPresence.get()), "The occupants come before the subject."));
    }

    @Test
    @Tag("fmuc-R34")
    void subjectOfTheAnswerCarriesTheTimeItWasSet() throws Exception {
        final FakeFmucNode.JoinResponse response = joinAsNode();

        final String delay = FakeFmucNode.attributeOf(response.subject(), "delay", "stamp");
        final String stamp = FakeFmucNode.fmucAttribute(response.subject(), "sync_stamp");
        Assertions.assertAll(
                () -> Assertions.assertNotNull(delay, "The subject at a join carries a delayed-delivery element: " + FakeFmucNode.xml(response.subject())),
                () -> Assertions.assertNotNull(stamp, "The subject at a join carries sync_stamp: " + FakeFmucNode.xml(response.subject())),
                () -> Assertions.assertTrue(parseStamp(delay) != null && parseStamp(delay).equals(parseStamp(stamp)), "Both state the time the subject was set: delay " + delay + ", sync_stamp " + stamp));
    }

    @Test
    @Tag("fmuc-R84")
    void answerSubjectCarriesTheIdOfTheJoinRequest() throws Exception {
        announced.add(new String[]{nodeNickname, nodeUser});
        final String firstId = "fmuc-join-" + UUID.randomUUID();
        final String secondId = "fmuc-join-" + UUID.randomUUID();

        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none", "", true, firstId);
        final Optional<FakeFmucNode.JoinResponse> first = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        Assertions.assertTrue(first.isPresent() && !first.get().isRejected(), "muc2 did not answer the request of " + NODE_ROOM_ADDRESS
                + ", which it permits to join it, so the test could not show anything. The node received: " + received());
        node.forgetReceived();

        // The node asks again, as a room does after its link failed, with a request of a new id.
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none", "", true, secondId);
        final Optional<FakeFmucNode.JoinResponse> second = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertEquals(firstId, first.get().subject().getStanzaId(), "The subject that completes an answer carries the id of the join request it answers: " + FakeFmucNode.xml(first.get().subject())),
                () -> Assertions.assertTrue(second.isPresent() && !second.get().isRejected(), "A repeated join request is answered: " + received()),
                () -> Assertions.assertEquals(secondId, second.get().subject().getStanzaId(), "The subject that completes the answer to a repeated request carries that request's id, so the joining room can tell it from the earlier answer: " + FakeFmucNode.xml(second.get().subject())));
    }

    @Test
    @Tag("fmuc-R35")
    @Tag("fmuc-R28")
    void historyIsSentWithItsOriginalTimeAndIdentity() throws Exception {
        final String body = prefix + "said-before-the-node-joined";
        final Instant before = Instant.now().minusSeconds(2);
        member.room.sendMessage(body);
        Assertions.assertTrue(member.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The member did not see their own message, so the test could not show anything.");

        final FakeFmucNode.JoinResponse response = joinAsNode();

        final Optional<Message> history = response.history().stream().filter(message -> FakeFmucNode.hasBody(message, body)).findFirst();
        Assertions.assertTrue(history.isPresent(), "The joined node sends the messages in the room's history: " + received());
        final String delay = FakeFmucNode.attributeOf(history.get(), "delay", "stamp");
        Assertions.assertAll(
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, history.get().getTo().toString(), "History goes to the joining room's bare address."),
                () -> Assertions.assertEquals(member.nickname, nicknameOf(history.get()), "A history message comes from its author's occupant address."),
                () -> Assertions.assertNotNull(delay, "Each history message carries its original time as a delayed-delivery element: " + FakeFmucNode.xml(history.get())),
                () -> Assertions.assertTrue(isBetween(delay, before, Instant.now()), "The delayed-delivery element states the time the message was sent: " + delay),
                () -> Assertions.assertTrue(isUuid(FakeFmucNode.fmucAttribute(history.get(), "origin_id")), "A history message carries its identity as origin_id: " + FakeFmucNode.xml(history.get())));
    }

    @Test
    @Tag("fmuc-R35")
    void historyRequestOfTheJoinRequestIsHonoured() throws Exception {
        final String body = prefix + "not-asked-for";
        member.room.sendMessage(body);
        Assertions.assertTrue(member.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The member did not see their own message, so the test could not show anything.");
        announced.add(new String[]{nodeNickname, nodeUser});

        node.sendRaw("<presence from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "/" + nodeNickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc'><history maxstanzas='0'/></x>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "' initial='true' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);

        Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "muc2 did not answer the join request: " + received());
        Assertions.assertTrue(response.get().history().isEmpty(), "A joining node that asks for no history (maxstanzas='0') is sent none: " + FakeFmucNode.describe(response.get().history()));
    }

    // --- R15, R16: joining again ----------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R15")
    void joinRequestWithTheMarkerFromAFederatedNodeIsAnsweredAgainAndAppliedByDifference() throws Exception {
        joinAsNode();
        final String[] other = announce("gone-" + shortId(), "participant", "none", "", true);
        Assertions.assertTrue(member.awaitOccupant(other[0], true, DELIVERY_TIMEOUT), "The member did not see the node's second occupant, so the test could not show anything.");
        final int presencesBefore = member.presences.size();
        node.forgetReceived();

        // The node has "restarted": it joins again with its first occupant, and never announces the second again.
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");
        final Optional<FakeFmucNode.JoinResponse> second = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        final boolean firstSeenLeaving = sawLeaveSince(member, nodeNickname, presencesBefore);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, prefix + "first-message-after-joining-again");
        final boolean otherRemoved = member.awaitOccupant(other[0], false, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(second.isPresent() && !second.get().isRejected(), "A join request with the marker from a node that is federated is answered as a new join: " + received()),
                () -> Assertions.assertFalse(firstSeenLeaving, "The occupant that is announced again is kept: the member is not shown it leaving."),
                () -> Assertions.assertTrue(member.seesOccupant(nodeNickname), "The occupant that is announced again is still in the room."),
                () -> Assertions.assertTrue(otherRemoved, "The occupant that the node did not announce again by its first message is removed and shown as leaving."));
    }

    @Test
    @Tag("fmuc-R16")
    void joinRequestWithoutTheMarkerFromARoomThatIsNotFederatedIsANewJoin() throws Exception {
        node.setDialect(FakeFmucNode.Dialect.PUBLISHED_XEP_ONLY);
        announced.add(new String[]{nodeNickname, nodeUser});

        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "A join request without the marker, which is what a peer following the published XEP sends, is answered: " + received()),
                () -> Assertions.assertTrue(member.awaitOccupant(nodeNickname, true, DELIVERY_TIMEOUT), "Its occupant is admitted."));
    }

    // --- R17 to R23: presence ---------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R18")
    void presenceOfANodesOccupantIsShownAndUpdated() throws Exception {
        joinAsNode();
        final String status = prefix + "first";
        final String[] other = announce("other-" + shortId(), "participant", "none", "<show>away</show><status>" + status + "</status>", true);
        final boolean joinedAway = member.awaitOccupantPresence(other[0], presence -> presence.getMode() == Presence.Mode.away && status.equals(presence.getStatus()), DELIVERY_TIMEOUT);

        final String changed = prefix + "second";
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + other[0], other[0], other[1], "participant", "none", "<show>dnd</show><status>" + changed + "</status>", other[1]);
        final boolean updated = member.awaitOccupantPresence(other[0], presence -> presence.getMode() == Presence.Mode.dnd && changed.equals(presence.getStatus()), DELIVERY_TIMEOUT);
        node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, other[0], other[1]);
        final boolean left = member.awaitOccupant(other[0], false, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(joinedAway, "An available presence from an author who is not in the room is a join, shown with the presence it came with. Presences seen: " + member.describePresencesOf(other[0])),
                () -> Assertions.assertTrue(updated, "An available presence from a known author is an update, and is shown. Presences seen: " + member.describePresencesOf(other[0])),
                () -> Assertions.assertTrue(left, "An unavailable presence from a known author is a leave."));
    }

    @Test
    @Tag("fmuc-R17")
    @Tag("fmuc-R19")
    @Tag("fmuc-R21")
    void joinUpdateAndLeaveOfALocalUserAreEachSentOnce() throws Exception {
        joinAsNode();
        node.forgetReceived();
        final String status = prefix + "set-before-joining";

        final Occupant second = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, FEDERATED_ROOM_1, USER_2 + "-" + shortId(),
                enter -> enter.requestNoHistory().withPresence(presence -> presence.setMode(Presence.Mode.away).setStatus(status)));
        final Optional<Stanza> joined = awaitFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, second.nickname), WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());
        final List<Stanza> joinPresences = receivedFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, second.nickname));
        node.forgetReceived();
        final String changed = prefix + "changed";
        second.room.changeAvailabilityStatus(changed, Presence.Mode.dnd);
        final Optional<Stanza> update = awaitFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, second.nickname) && FakeFmucNode.xml(stanza).contains(changed), WIRE_TIMEOUT);
        node.forgetReceived();
        second.room.leave();
        final Optional<Stanza> leave = awaitFrom(FEDERATED_ROOM_1, stanza -> isUnavailablePresenceOf(stanza, second.nickname), WIRE_TIMEOUT);

        Assertions.assertTrue(joined.isPresent(), "A local user's join is sent to a federated node: " + received());
        Assertions.assertTrue(update.isPresent(), "A local user's change of presence is sent to a federated node: " + received());
        Assertions.assertTrue(leave.isPresent(), "A local user's leave is sent to a federated node: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(1, joinPresences.size(), "A join is sent once, as the user's own presence: " + FakeFmucNode.describe(joinPresences)),
                () -> Assertions.assertTrue(FakeFmucNode.xml(joined.get()).contains(status), "The one presence of a join is the user's own, with the status set before joining: " + FakeFmucNode.xml(joined.get())),
                () -> Assertions.assertFalse(FakeFmucNode.isJoinRequest(joined.get()), "Only a join request carries the 'muc' element: " + FakeFmucNode.xml(joined.get())),
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, joined.get().getTo().toString(), "A joined node sends to the joining room's bare address."),
                () -> Assertions.assertEquals(second.connection.getUser().toString(), FakeFmucNode.fmucFrom(joined.get()), "The fmuc element names the user's real address."),
                () -> Assertions.assertEquals("dnd", FakeFmucNode.xml(update.get()).replaceAll("(?s).*<show[^>]*>(.*?)</show>.*", "$1"), "The update carries the new 'show'."),
                () -> Assertions.assertEquals("none", FakeFmucNode.attributeOf(leave.get(), "item", "role"), "A leave is an unavailable presence with role 'none'."));
    }

    @Test
    @Tag("fmuc-R20")
    void nicknameChangeOfALocalUserIsSentAsTwoPresences() throws Exception {
        joinAsNode();
        final Occupant second = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, FEDERATED_ROOM_1, USER_2 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(awaitFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, second.nickname), WIRE_TIMEOUT).isPresent(),
                "The node was not sent the second user's join, so the test could not show anything.");
        node.forgetReceived();
        final String renamed = "renamed-" + shortId();

        second.room.changeNickname(Resourcepart.from(renamed));
        final Optional<Stanza> old = awaitFrom(FEDERATED_ROOM_1, stanza -> isUnavailablePresenceOf(stanza, second.nickname), WIRE_TIMEOUT);
        final Optional<Stanza> current = awaitFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, renamed), WIRE_TIMEOUT);

        Assertions.assertTrue(old.isPresent() && current.isPresent(), "A local user's change of nickname is sent as the two presences that XEP-0045 defines: " + received());
        Assertions.assertAll(
                () -> Assertions.assertTrue(FakeFmucNode.xml(old.get()).contains("code='303'"), "The first is unavailable, under the old nickname, with status 303: " + FakeFmucNode.xml(old.get())),
                () -> Assertions.assertEquals(renamed, FakeFmucNode.attributeOf(old.get(), "item", "nick"), "It names the new nickname."),
                () -> Assertions.assertEquals(second.connection.getUser().toString(), FakeFmucNode.fmucFrom(current.get()), "The second is available, under the new nickname, for the same user."));
    }

    @Test
    @Tag("fmuc-R20")
    void nicknameChangeOfANodesOccupantRenamesIt() throws Exception {
        joinAsNode();
        final String[] other = announce("before-" + shortId(), "participant", "none", "", true);
        Assertions.assertTrue(member.awaitOccupant(other[0], true, DELIVERY_TIMEOUT), "The member did not see the node's second occupant, so the test could not show anything.");
        final String renamed = "after-" + shortId();

        node.sendRaw("<presence type='unavailable' from='" + NODE_ROOM_ADDRESS + "/" + other[0] + "' to='" + FEDERATED_ROOM_1 + "/" + other[0] + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant' nick='" + renamed + "'/><status code='303'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + other[1] + "' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + renamed, renamed, other[1], "participant", "none", "", other[1]);
        announced.add(new String[]{renamed, other[1]});

        Assertions.assertAll(
                () -> Assertions.assertTrue(await(() -> sawLeaveWithStatus(member, other[0], 303), DELIVERY_TIMEOUT), "The change is shown as a change of nickname (an unavailable presence with status 303 under the old nickname), "
                        + "not as one occupant leaving and another joining. Presences seen: " + member.describePresencesOf(other[0])),
                () -> Assertions.assertTrue(member.awaitOccupant(renamed, true, DELIVERY_TIMEOUT), "The occupant is shown under its new nickname. Occupants seen: " + member.describeOccupants()),
                () -> Assertions.assertTrue(member.awaitOccupant(other[0], false, DELIVERY_TIMEOUT), "The occupant is no longer shown under its old nickname. Occupants seen: " + member.describeOccupants()));
    }

    @Test
    @Tag("fmuc-R22")
    void trafficOfAJoiningNodeIsPassedOnToTheRoomThatThisRoomJoined() throws Exception {
        final Occupant peer = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_2, USER_4 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        awaitFederation(member, peer);
        joinAsNode();
        node.forgetReceived();

        final boolean peerSeesNodeOccupant = peer.awaitOccupant(nodeNickname, true, DELIVERY_TIMEOUT);
        final String body = prefix + "from-the-node";
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, body);
        final Optional<Message> seenByPeer = peer.awaitBody(body, DELIVERY_TIMEOUT);
        final String fromPeer = prefix + "from-muc4";
        peer.room.sendMessage(fromPeer);
        final Optional<Stanza> passedToNode = awaitFrom(FEDERATED_ROOM_1, stanza -> isGroupchatWithBody(stanza, fromPeer), WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(peerSeesNodeOccupant, "A presence accepted from one node is sent to every other federated node: a user in muc4 sees the node's occupant."),
                () -> Assertions.assertTrue(seenByPeer.isPresent(), "A message accepted from one node is sent to every other federated node: a user in muc4 sees the node's message."),
                () -> Assertions.assertEquals(nodeNickname, seenByPeer.map(BaseFmucWireIT::nicknameOf).orElse(null), "Its author is unchanged."),
                () -> Assertions.assertTrue(passedToNode.isPresent(), "A message from the joined room is passed on to the joining node: " + received()),
                () -> Assertions.assertEquals(peer.nickname, passedToNode.map(BaseFmucWireIT::nicknameOf).orElse(null), "It is sent from its author's occupant address in muc2."),
                () -> Assertions.assertEquals(peer.connection.getUser().toString(), passedToNode.map(FakeFmucNode::fmucFrom).orElse(null), "Its author is unchanged."),
                () -> Assertions.assertTrue(receivedFrom(FEDERATED_ROOM_1, stanza -> isGroupchatWithBody(stanza, body)).isEmpty(), "A message is never sent back to the node it came from: " + received()));
    }

    @Test
    @Tag("fmuc-R23")
    void nothingIsSentStraightToTheRealAddressOfANodesOccupant() throws Exception {
        // A real address on the node's own domain, so that anything sent to it reaches the node and is seen. The second
        // server hosts that domain and so drops the occupant when muc2 passes it on (R44); this test watches muc2 only.
        nodeUser = "wire-user-" + shortId() + "@" + node.domain() + "/fake";
        joinAsNode();
        final Occupant admin = join(XMPP1_PORT, XMPP1_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_1, ADMIN + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);

        member.room.sendMessage(prefix + "to-everyone");
        member.connection.sendStanza(member.connection.getStanzaFactory().buildMessageStanza().to(member.occupantAddress(nodeNickname))
                .ofType(Message.Type.chat).setBody(prefix + "private").build());
        // The request is answered only once the node reports its occupant gone (R88), which this node never does.
        kickInTheBackground(admin, nodeNickname);
        Thread.sleep(QUIET.toMillis());

        final List<Stanza> toRealAddress = node.received().stream().filter(stanza -> stanza.getTo() != null && stanza.getTo().toString().startsWith("wire-user-")).toList();
        Assertions.assertTrue(toRealAddress.isEmpty(), "Openfire never sends a stanza from a room to the real address of an occupant known through a node, but the node "
                + "received, addressed to its user: " + FakeFmucNode.describe(toRealAddress));
    }

    // --- R24, R80: nickname collisions ---------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R24")
    void occupantWhoseNicknameIsTakenIsReturnedWithAConflict() throws Exception {
        joinAsNode();
        node.forgetReceived();
        final String impostor = "impostor-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";

        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + member.nickname, member.nickname, impostor, "participant", "none", "", impostor);
        final Optional<Stanza> returned = awaitFrom(FEDERATED_ROOM_1, stanza -> stanza instanceof Presence presence && presence.getType() == Presence.Type.error, WIRE_TIMEOUT);

        Assertions.assertTrue(returned.isPresent(), "A presence that announces an occupant whose nickname is held by a different user is returned to the announcing node: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(StanzaError.Condition.conflict, returned.get().getError().getCondition(), "It is returned as a presence error with 'conflict'."),
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, returned.get().getTo().toString(), "It goes to the announcing room's bare address."),
                () -> Assertions.assertEquals(member.nickname, nicknameOf(returned.get()), "It comes from the refused nickname in the room."),
                () -> Assertions.assertEquals(impostor, FakeFmucNode.fmucFrom(returned.get()), "It keeps its fmuc element."),
                () -> Assertions.assertTrue(member.room.isJoined(), "The user who holds the nickname stays in the room."),
                () -> Assertions.assertTrue(member.errors.isEmpty(), "The user who holds the nickname is sent no error: " + member.describeErrors()));
    }

    @Test
    @Tag("fmuc-R80")
    void joinRequestWhoseOccupantCollidesIsAnsweredAndThenReturned() throws Exception {
        final String impostor = "impostor-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";

        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, member.nickname, impostor, "participant", "none");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        final Optional<Stanza> collision = awaitFrom(FEDERATED_ROOM_1, stanza -> stanza instanceof Presence presence && presence.getType() == Presence.Type.error, WIRE_TIMEOUT);

        Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "The joined node still answers a join whose occupant collides: " + received());
        Assertions.assertTrue(collision.isPresent(), "The collision is returned for the occupant of the request: " + received());
        final List<Stanza> all = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM);
        Assertions.assertAll(
                () -> Assertions.assertEquals(StanzaError.Condition.conflict, collision.get().getError().getCondition(), "The collision carries 'conflict'."),
                () -> Assertions.assertTrue(all.indexOf(collision.get()) > all.indexOf(response.get().subject()), "The collision is returned after the answer's subject: " + FakeFmucNode.describe(all)),
                () -> Assertions.assertTrue(member.room.isJoined(), "The user who holds the nickname stays in the room."));
    }

    // --- R26 to R31: messages ---------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R26")
    @Tag("fmuc-R28")
    void messageOfALocalUserIsSentToTheBareAddressWithItsAuthorTimeAndIdentity() throws Exception {
        joinAsNode();
        final String body = prefix + "from-muc2";
        final Instant before = Instant.now().minusSeconds(2);

        member.room.sendMessage(body);
        final Optional<Stanza> sent = awaitFrom(FEDERATED_ROOM_1, stanza -> isGroupchatWithBody(stanza, body), WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertTrue(sent.isPresent(), "A message of a local occupant is sent to a federated node: " + received());
        final String stamp = FakeFmucNode.fmucAttribute(sent.get(), "sync_stamp");
        Assertions.assertAll(
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, sent.get().getTo().toString(), "A message goes to the peer room's bare address."),
                () -> Assertions.assertEquals(member.nickname, nicknameOf(sent.get()), "A message comes from its author's occupant address."),
                () -> Assertions.assertEquals(member.connection.getUser().toString(), FakeFmucNode.fmucFrom(sent.get()), "The fmuc element names the author's real address."),
                () -> Assertions.assertNotNull(stamp, "A message carries sync_stamp: " + FakeFmucNode.xml(sent.get())),
                () -> Assertions.assertTrue(isBetween(stamp, before, Instant.now().plusSeconds(2)), "sync_stamp is the time the room accepted the message: " + stamp),
                () -> Assertions.assertTrue(isUuid(FakeFmucNode.fmucAttribute(sent.get(), "origin_id")), "A message carries its identity, a UUID, as origin_id: " + FakeFmucNode.xml(sent.get())),
                () -> Assertions.assertEquals(1, receivedFrom(FEDERATED_ROOM_1, stanza -> isGroupchatWithBody(stanza, body)).size(), "A message is sent once."));
    }

    @Test
    @Tag("fmuc-R27")
    @Tag("fmuc-R28")
    void messageOfANodesOccupantIsDeliveredOnceInBothAddressForms() throws Exception {
        joinAsNode();
        final String toOccupantAddress = prefix + "sent-to-the-occupant-address";
        final String toBareAddress = prefix + "sent-to-the-bare-address";
        final String twice = prefix + "sent-twice";
        final String originId = UUID.randomUUID().toString();

        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, toOccupantAddress);
        node.sendMessagesToBareAddress(true);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, toBareAddress);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "id-" + originId, twice, originId);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "id-" + originId, twice, originId);
        final Optional<Message> first = member.awaitBody(toOccupantAddress, DELIVERY_TIMEOUT);
        final Optional<Message> second = member.awaitBody(toBareAddress, DELIVERY_TIMEOUT);
        final Optional<Message> third = member.awaitBody(twice, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(first.isPresent(), "A message addressed to an occupant address, as older servers send it, is accepted."),
                () -> Assertions.assertTrue(second.isPresent(), "A message addressed to the room's bare address, as the profile has it, is accepted."),
                () -> Assertions.assertEquals(nodeNickname, second.map(BaseFmucWireIT::nicknameOf).orElse(null), "A message is delivered as coming from the author's occupant address in the local room."),
                () -> Assertions.assertFalse(second.map(message -> message.toXML().toString().contains(FakeFmucNode.FMUC_NAMESPACE)).orElse(true), "A message is delivered to local occupants without the fmuc element."),
                () -> Assertions.assertTrue(third.isPresent(), "The message that is sent twice is delivered."),
                () -> Assertions.assertEquals(1, timesReceived(member, twice), "A message that arrives twice with the same identity is delivered once."));
    }

    @Test
    @Tag("fmuc-R30")
    void privateMessageOfANodesOccupantIsDeliveredFromItsOccupantAddress() throws Exception {
        joinAsNode();
        final String body = prefix + "private-from-the-node";
        final List<Message> privates = new ArrayList<>();
        member.connection.addSyncStanzaListener(stanza -> privates.add((Message) stanza),
                stanza -> stanza instanceof Message message && message.getType() == Message.Type.chat && body.equals(message.getBody()));

        node.sendPrivate(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, member.nickname, body);
        final boolean delivered = await(() -> !privates.isEmpty(), DELIVERY_TIMEOUT);

        Assertions.assertTrue(delivered, "A private message for a local occupant is delivered to them.");
        Assertions.assertAll(
                () -> Assertions.assertEquals(FEDERATED_ROOM_1 + "/" + nodeNickname, privates.get(0).getFrom().toString(), "It is delivered from the sender's occupant address in the local room."),
                () -> Assertions.assertFalse(privates.get(0).toXML().toString().contains(FakeFmucNode.FMUC_NAMESPACE), "It is delivered without the fmuc element."));
    }

    @Test
    @Tag("fmuc-R30")
    void privateMessageToANodesOccupantIsSentThroughItsRoom() throws Exception {
        joinAsNode();
        node.forgetReceived();
        final String body = prefix + "private-to-the-node";

        member.connection.sendStanza(member.connection.getStanzaFactory().buildMessageStanza().to(member.occupantAddress(nodeNickname))
                .ofType(Message.Type.chat).setBody(body).build());
        final Optional<Stanza> sent = node.await(stanza -> stanza instanceof Message && FakeFmucNode.hasBody(stanza, body), WIRE_TIMEOUT);

        Assertions.assertTrue(sent.isPresent(), "A private message to a remote occupant is sent to the node it is known through: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS + "/" + nodeNickname, sent.get().getTo().toString(), "It goes to the occupant's nickname in the node's room, not to the occupant's real address."),
                () -> Assertions.assertEquals(FEDERATED_ROOM_1 + "/" + member.nickname, sent.get().getFrom().toString(), "It comes from the sender's occupant address."),
                () -> Assertions.assertEquals(member.connection.getUser().toString(), FakeFmucNode.fmucFrom(sent.get()), "Its fmuc element names the sender's real address."));
    }

    @Test
    @Tag("fmuc-R31")
    void privateMessageForANicknameThatIsNotInTheRoomIsReturned() throws Exception {
        joinAsNode();
        node.forgetReceived();

        final String id = node.sendPrivate(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "nobody-" + shortId(), prefix + "private-to-nobody");
        final Optional<Stanza> returned = node.await(stanza -> stanza instanceof Message message && message.getType() == Message.Type.error && id.equals(stanza.getStanzaId()), WIRE_TIMEOUT);

        Assertions.assertTrue(returned.isPresent(), "A private message for a nickname that is not in the room is returned to the sending node: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(StanzaError.Condition.item_not_found, returned.get().getError().getCondition(), "It is returned with 'item-not-found'."),
                () -> Assertions.assertEquals(nodeUser, FakeFmucNode.fmucFrom(returned.get()), "It keeps its fmuc element."));
    }

    // --- R38, R87, R88: standing and kicks ----------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R38")
    void realAddressOfANodesOccupantIsShownOnlyWhenTheNodeIncludedIt() throws Exception {
        final Occupant admin = join(XMPP1_PORT, XMPP1_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_1, ADMIN + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        joinAsNode();

        final String[] withheld = announce("withheld-" + shortId(), "moderator", "admin", "", false);
        final String[] shown = announce("shown-" + shortId(), "participant", "none", "", true);
        Assertions.assertTrue(admin.awaitOccupant(withheld[0], true, DELIVERY_TIMEOUT) && admin.awaitOccupant(shown[0], true, DELIVERY_TIMEOUT),
                "The moderator of muc2 did not see the node's occupants, so the test could not show anything.");
        final org.jivesoftware.smackx.muc.Occupant withheldSeen = admin.room.getOccupant(admin.occupantAddress(withheld[0]));
        final org.jivesoftware.smackx.muc.Occupant shownSeen = admin.room.getOccupant(admin.occupantAddress(shown[0]));

        Assertions.assertAll(
                () -> Assertions.assertEquals("moderator", String.valueOf(withheldSeen.getRole()), "A remote occupant is shown with the role its node announced."),
                () -> Assertions.assertEquals("admin", String.valueOf(withheldSeen.getAffiliation()), "A remote occupant is shown with the affiliation its node announced."),
                () -> Assertions.assertNull(withheldSeen.getJid(), "A room that withheld its occupant's address does not have it revealed here, even to a moderator."),
                () -> Assertions.assertEquals(shown[1], String.valueOf(shownSeen.getJid()), "The real address is shown, to those who may see addresses, when the announcing node included it."));
    }

    /**
     * The kick of the member that the node announces, by the occupant of the node that the actor names.
     */
    private void nodeKicksMember(String actorNickname) throws Exception {
        node.sendRaw("<presence type='unavailable' from='" + NODE_ROOM_ADDRESS + "/" + member.nickname + "' to='" + FEDERATED_ROOM_1 + "/" + member.nickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='none'><actor nick='" + actorNickname + "'/><reason>testing</reason></item><status code='307'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + member.connection.getUser() + "' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
    }

    /**
     * Whether a stanza is the kick of an occupant: an unavailable presence from its nickname with status code 307.
     */
    private static boolean isKickOf(Stanza stanza, String nickname) {
        if (!(stanza instanceof Presence presence) || presence.getType() != Presence.Type.unavailable || presence.getFrom() == null
                || !nickname.equals(presence.getFrom().getResourceOrEmpty().toString())) {
            return false;
        }
        final MUCUser user = MUCUser.from(presence);
        return user != null && user.getStatus().contains(MUCUser.Status.KICKED_307);
    }

    /**
     * Whether a kick names an actor by nickname. Read from the parsed extension: Smack does not write an actor that
     * has only a nickname when it serialises the item again.
     */
    private static boolean namesActor(Stanza stanza, String nickname) {
        final MUCUser user = MUCUser.from(stanza);
        return user != null && user.getItem() != null && user.getItem().getActorNick() != null
                && nickname.equals(user.getItem().getActorNick().toString());
    }

    @Test
    @Tag("fmuc-R87")
    void kickOfALocalOccupantByAnOccupantOfTheNodeThatIsNotAModeratorIsNotCarriedOut() throws Exception {
        // Arrange: the node's first occupant joined as a participant.
        joinAsNode();

        // Act
        nodeKicksMember(nodeNickname);
        Thread.sleep(QUIET.toMillis());
        final String body = prefix + "still-here";
        member.room.sendMessage(body);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(member.room.isJoined(), "A local occupant is not removed by a kick whose actor is not a moderator of the node."),
                () -> Assertions.assertTrue(member.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The local occupant can still take part in the room."));
    }

    @Test
    @Tag("fmuc-R87")
    void kickOfALocalOccupantByAModeratorOfTheNodeIsCarriedOut() throws Exception {
        // Arrange
        joinAsNode();
        final String[] moderator = announce("mod-" + shortId(), "moderator", "owner", "", false);
        Assertions.assertTrue(member.awaitOccupant(moderator[0], true, DELIVERY_TIMEOUT),
                member.nickname + " in muc2 did not see " + moderator[0] + ", the moderator of the node, so the test could not show anything.");
        node.forgetReceived();

        // Act
        nodeKicksMember(moderator[0]);
        final Optional<Stanza> kickToNode = node.await(stanza -> isKickOf(stanza, member.nickname), DELIVERY_TIMEOUT);
        final Instant until = Instant.now().plus(DELIVERY_TIMEOUT);
        while (member.room.isJoined() && Instant.now().isBefore(until)) {
            Thread.sleep(100);
        }

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(member.room.isJoined(), "A local occupant kicked by a moderator of an admitted node is removed from the room."),
                () -> Assertions.assertTrue(kickToNode.isPresent(), "The node is sent the occupant's leave, as a kick: " + received()),
                () -> Assertions.assertTrue(kickToNode.isPresent() && namesActor(kickToNode.get(), moderator[0]), "The kick names the moderator who kicked: " + received()));
    }

    @Test
    @Tag("fmuc-R24")
    void nodeCannotShareTheNicknameOfAUserOfAnotherServerWhoJoinedDirectly() throws Exception {
        // Arrange: a user of the second server joins muc2 directly; the node then announces another session of the same
        // bare address under the same nickname.
        final String nickname = "direct-" + shortId();
        final Occupant direct = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_1, nickname, MucEnterConfiguration.Builder::requestNoHistory);
        joinAsNode();
        Assertions.assertTrue(member.awaitOccupant(nickname, true, DELIVERY_TIMEOUT), member.nickname + " in muc2 did not see " + nickname + ", so the test could not show anything.");
        node.forgetReceived();
        final String otherSession = direct.connection.getUser().asBareJid() + "/node-session";

        // Act
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + nickname, nickname, otherSession, "participant", "none", "", null);
        final Optional<Stanza> collision = node.await(stanza -> stanza instanceof Presence presence && presence.getType() == Presence.Type.error
                && presence.getError() != null && presence.getError().getCondition() == StanzaError.Condition.conflict, DELIVERY_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(collision.isPresent(), "A node that announces the nickname of a user who joined directly, under that user's bare address, is returned a collision: " + received()),
                () -> Assertions.assertEquals(otherSession, collision.map(FakeFmucNode::fmucFrom).orElse(null), "The collision names the refused session: " + received()),
                () -> Assertions.assertTrue(direct.room.isJoined(), "The user who joined directly keeps the nickname."));
    }

    @Test
    @Tag("fmuc-R87")
    void kickOfALocalOwnerByAModeratorOfTheNodeIsNeverCarriedOut() throws Exception {
        // Arrange: the first server's administrator, an owner of muc2, is in the room; the node announces an occupant
        // as a moderator and owner, which muc2 cannot check.
        final Occupant owner = join(XMPP1_PORT, XMPP1_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_1, ADMIN + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        joinAsNode();
        final String[] moderator = announce("mod-" + shortId(), "moderator", "owner", "", false);
        Assertions.assertTrue(owner.awaitOccupant(moderator[0], true, DELIVERY_TIMEOUT),
                owner.nickname + " in muc2 did not see " + moderator[0] + ", the moderator of the node, so the test could not show anything.");
        node.forgetReceived();
        final String id = "fmuc-kick-" + shortId();

        // Act: the node relays a kick of the owner, as an Openfire room relays its moderator's kick.
        node.sendRaw("<presence type='unavailable' id='" + id + "' from='" + NODE_ROOM_ADDRESS + "/" + owner.nickname + "' to='" + FEDERATED_ROOM_1 + "/" + owner.nickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='none'><actor nick='" + moderator[0] + "'/><reason>testing</reason></item><status code='307'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + owner.connection.getUser() + "' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
        final Optional<Stanza> refusal = node.await(stanza -> stanza instanceof Presence presence && presence.getType() == Presence.Type.error && id.equals(presence.getStanzaId()), DELIVERY_TIMEOUT);
        final String body = prefix + "owner-still-here";
        owner.room.sendMessage(body);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(owner.room.isJoined(), "A local owner is never removed by a kick that another room announces, whatever affiliation that room claims for the kicker."),
                () -> Assertions.assertTrue(owner.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The owner can still take part in the room."),
                () -> Assertions.assertTrue(refusal.isPresent(), "The node is refused the kick: " + received()),
                () -> Assertions.assertEquals(StanzaError.Condition.not_allowed, refusal.map(Stanza::getError).map(StanzaError::getCondition).orElse(null), "with not-allowed: " + received()),
                () -> Assertions.assertTrue(node.received().stream().noneMatch(stanza -> isKickOf(stanza, owner.nickname)), "No kick of the owner is passed on: " + received()));
    }

    /**
     * The node's announcement that its first occupant left as kicked, by the actor named.
     */
    private void nodeAnnouncesKickOfItsOccupant(String actorNickname) throws Exception {
        node.sendRaw("<presence type='unavailable' from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "/" + nodeNickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='none'><actor nick='" + actorNickname + "'/><reason>testing</reason></item><status code='307'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
    }

    /**
     * A moderator's request to kick an occupant, sent from another thread, because muc2 answers it only once the
     * occupant has left (R88). Completes with "result" on success, with the error condition (for example
     * "not-allowed") on an error, and with the exception's text otherwise.
     */
    private static CompletableFuture<String> kickInTheBackground(Occupant moderator, String nickname) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                moderator.room.kickParticipant(Resourcepart.from(nickname), "testing");
                return "result";
            } catch (XMPPException.XMPPErrorException e) {
                return e.getStanzaError().getCondition().toString();
            } catch (Exception e) {
                return e.toString();
            }
        });
    }

    /**
     * The answer to a moderator's request, or null when it is not answered within the given time.
     */
    private static String answerWithin(CompletableFuture<String> answer, Duration timeout) throws Exception {
        try {
            return answer.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            return null;
        }
    }

    /**
     * A moderator's kick of the node's occupant: the moderator, the kick as the node received it, and the answer to the
     * moderator's request.
     */
    private record RelayedKick(Occupant admin, Stanza kick, CompletableFuture<String> answer) {}

    /**
     * A moderator of muc2 joins, the node joins with its occupant, and the moderator kicks that occupant.
     */
    private RelayedKick moderatorKicksTheNodesOccupant() throws Exception {
        final Occupant admin = join(XMPP1_PORT, XMPP1_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_1, ADMIN + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        joinAsNode();
        Assertions.assertTrue(admin.awaitOccupant(nodeNickname, true, DELIVERY_TIMEOUT),
                admin.nickname + " in muc2 did not see " + nodeNickname + ", the occupant of the node, so the test could not show anything.");
        node.forgetReceived();
        final CompletableFuture<String> answer = kickInTheBackground(admin, nodeNickname);
        final Optional<Stanza> kickToNode = node.await(stanza -> isKickOf(stanza, nodeNickname), DELIVERY_TIMEOUT);
        Assertions.assertTrue(kickToNode.isPresent(), "A local moderator's kick of the node's occupant is sent to the node, so the test could not show anything: " + received());
        return new RelayedKick(admin, kickToNode.get(), answer);
    }

    /**
     * The groupchat messages from muc2 itself (not from an occupant) that a user received whose body names a nickname.
     */
    private static List<Message> roomMessagesNaming(Occupant occupant, String nickname) {
        synchronized (occupant.received) {
            return occupant.received.stream()
                    .filter(message -> message.getFrom() != null && message.getFrom().getResourceOrNull() == null)
                    .filter(message -> message.getBody() != null && message.getBody().contains(nickname))
                    .toList();
        }
    }

    @Test
    @Tag("fmuc-R88")
    void localModeratorsKickOfTheNodesOccupantIsSentToTheNode() throws Exception {
        // Act
        final RelayedKick kicked = moderatorKicksTheNodesOccupant();
        final Occupant admin = kicked.admin();
        final Stanza kickToNode = kicked.kick();
        final boolean seenLeaving = member.awaitOccupant(nodeNickname, false, QUIET);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(kicked.answer().isDone(), "The moderator's request is not answered before the node reports its occupant gone (XEP-0045 section 8.2): " + kicked.answer().getNow(null)),
                () -> Assertions.assertEquals(nodeUser, FakeFmucNode.fmucFrom(kickToNode), "It names the kicked user as its author: " + received()),
                () -> Assertions.assertTrue(namesActor(kickToNode, admin.nickname), "It names the moderator who kicked: " + received()),
                () -> Assertions.assertNotNull(kickToNode.getStanzaId(), "It carries an id, by which a refusal can be matched to it: " + received()),
                () -> Assertions.assertFalse(seenLeaving, "The occupant of the node is not shown leaving muc2 before the node reports it gone."));
    }

    @Test
    @Tag("fmuc-R88")
    void relayedKickRemovesTheNodesOccupantWhenTheNodeReportsTheKick() throws Exception {
        // Arrange
        final RelayedKick kicked = moderatorKicksTheNodesOccupant();
        final Occupant admin = kicked.admin();

        // Act: the node carries out the kick and announces its occupant's leave as a kick.
        nodeAnnouncesKickOfItsOccupant(admin.nickname);
        final boolean seenLeaving = member.awaitOccupant(nodeNickname, false, DELIVERY_TIMEOUT);
        final String answer = answerWithin(kicked.answer(), DELIVERY_TIMEOUT);
        Thread.sleep(LINK_TIMEOUT.plus(Duration.ofSeconds(2)).toMillis());

        // Assert
        final boolean leaveShownAsKick;
        synchronized (member.presences) {
            leaveShownAsKick = member.presences.stream().anyMatch(presence -> isKickOf(presence, nodeNickname));
        }
        Assertions.assertAll(
                () -> Assertions.assertTrue(seenLeaving, "The occupant of the node is shown leaving muc2 once the node reports it gone."),
                () -> Assertions.assertEquals("result", answer, "The moderator's request is answered with success once the occupant has left."),
                () -> Assertions.assertTrue(leaveShownAsKick, "Its leave is shown as a kick (status code 307): " + member.presences),
                () -> Assertions.assertTrue(roomMessagesNaming(admin, nodeNickname).isEmpty(), "The moderator is not told that a kick that was carried out was not: " + admin.received));
    }

    @Test
    @Tag("fmuc-R88")
    void relayedKickThatTheNodeIgnoresLeavesTheOccupantAndTheModeratorIsTold() throws Exception {
        // Arrange
        final RelayedKick kicked = moderatorKicksTheNodesOccupant();
        final Occupant admin = kicked.admin();

        // Act: the node does nothing with the kick.
        final boolean told = await(() -> !roomMessagesNaming(admin, nodeNickname).isEmpty(), LINK_TIMEOUT.plus(DELIVERY_TIMEOUT));
        final String answer = answerWithin(kicked.answer(), DELIVERY_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(told, "Once the link timeout has passed without the node reporting its occupant gone, the moderator is told, in a message from muc2: " + admin.received),
                () -> Assertions.assertEquals("not-allowed", answer, "and the moderator's request is answered with 'not-allowed'."),
                () -> Assertions.assertTrue(roomMessagesNaming(admin, nodeNickname).stream().allMatch(message -> message.getBody().contains(NODE_ROOM_ADDRESS)),
                        "The message names the room through which the occupant joined: " + admin.received),
                () -> Assertions.assertTrue(member.seesOccupant(nodeNickname), "The occupant of the node is still listed in muc2, as it is in the node's room."),
                () -> Assertions.assertTrue(admin.seesOccupant(nodeNickname), "The moderator still sees the occupant of the node."));
    }

    @Test
    @Tag("fmuc-R88")
    void relayedKickThatTheNodeRefusesLeavesTheOccupantAndTheModeratorIsToldAtOnce() throws Exception {
        // Arrange
        final RelayedKick kicked = moderatorKicksTheNodesOccupant();
        final Occupant admin = kicked.admin();
        final Stanza kick = kicked.kick();

        // Act: the node refuses the kick, as a room does whose settings do not carry out kicks from other rooms.
        node.sendRaw("<presence type='error' id='" + kick.getStanzaId() + "' from='" + kick.getTo() + "' to='" + kick.getFrom() + "'>"
                + "<error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
        final Instant refused = Instant.now();
        final boolean told = await(() -> !roomMessagesNaming(admin, nodeNickname).isEmpty(), DELIVERY_TIMEOUT);
        final Duration after = Duration.between(refused, Instant.now());
        final String answer = answerWithin(kicked.answer(), DELIVERY_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(told, "The moderator is told, in a message from muc2, that the node refused the kick: " + admin.received),
                () -> Assertions.assertTrue(after.compareTo(LINK_TIMEOUT) < 0, "The moderator is told on the refusal, before the link timeout would have passed, but was told after " + after.toMillis() + " ms."),
                () -> Assertions.assertEquals("not-allowed", answer, "The moderator's request is answered with 'not-allowed'."),
                () -> Assertions.assertTrue(member.seesOccupant(nodeNickname), "The occupant of the node is still listed in muc2."));
    }

    // --- R42 to R49: validation -------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R43")
    @Tag("fmuc-R45")
    @Tag("fmuc-R46")
    void whatANodeMayNotSendIsDroppedAndTheRoomGoesOnWorking() throws Exception {
        joinAsNode();
        node.sendMessagesToBareAddress(true);
        node.forgetReceived();
        final String forgedHistory = prefix + "history-under-the-members-nickname";
        final String memberAddress = member.connection.getUser().toString();

        // Malformed: two fmuc elements; no author; an author that is not an address.
        node.sendRaw("<message type='groupchat' id='x1' from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "'><body>" + prefix + "malformed</body>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "'/><fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "'/></message>");
        node.sendRaw("<message type='groupchat' id='x2' from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "'><body>" + prefix + "malformed</body>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "'/></message>");
        node.sendRaw("<presence from='" + NODE_ROOM_ADDRESS + "/odd' to='" + FEDERATED_ROOM_1 + "/odd'><fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='not an address@'/></presence>");
        // An occupant whose full address is already in the room (R45).
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/copy-" + shortId(), "copy-" + shortId(), memberAddress, "moderator", "owner", "", memberAddress);
        // History that speaks for a local occupant (R46).
        node.sendDelayed(NODE_ROOM, FEDERATED_ROOM_1, member.nickname, "someone@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake", "h1", forgedHistory, UUID.randomUUID().toString(), Instant.now().minusSeconds(60));
        final String body = prefix + "well-formed";
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, body);
        final boolean wellFormedDelivered = member.awaitBody(body, DELIVERY_TIMEOUT).isPresent();
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(wellFormedDelivered, "After malformed and forbidden stanzas the node's well-formed message is still delivered."),
                () -> Assertions.assertEquals(0, timesReceived(member, prefix + "malformed"), "A malformed stanza is dropped."),
                () -> Assertions.assertFalse(member.seesOccupant("copy-" + shortId()), "An announced occupant whose full address is already in the room is dropped."),
                () -> Assertions.assertTrue(receivedFrom(FEDERATED_ROOM_1, stanza -> stanza instanceof Presence presence && presence.getType() == Presence.Type.error).isEmpty(), "Nothing is returned for it: " + received()),
                () -> Assertions.assertEquals(0, timesReceived(member, forgedHistory), "A delayed message under the nickname of a local occupant is refused."),
                () -> Assertions.assertTrue(member.room.isJoined(), "The local occupant stays in the room."));
    }

    @Test
    @Tag("fmuc-R44")
    void nodeCannotSpeakForAnOccupantThatIsNotItsOwn() throws Exception {
        joinAsNode();
        final Occupant second = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, FEDERATED_ROOM_1, USER_2 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        final String forged = prefix + "forged-as-the-member";
        final String status = prefix + "forged-status";

        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, member.nickname, member.connection.getUser().toString(), forged);
        node.sendPresence(NODE_ROOM, FEDERATED_ROOM_1 + "/" + member.nickname, member.nickname, member.connection.getUser().toString(), "moderator", "owner", "<status>" + status + "</status>", null);
        node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, member.nickname, member.connection.getUser().toString());
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertEquals(0, timesReceived(second, forged), "A node cannot post a message under the name of a local user."),
                () -> Assertions.assertTrue(second.seesOccupant(member.nickname), "A node cannot make a local user leave."),
                () -> Assertions.assertFalse(second.awaitOccupantPresence(member.nickname, presence -> status.equals(presence.getStatus()), Duration.ZERO), "A node cannot change the presence of a local user."));
    }

    @Test
    @Tag("fmuc-R49")
    @Tag("fmuc-R32")
    void subjectChangeDatedInTheFutureIsRefused() throws Exception {
        joinAsNode();
        final String[] moderator = announce("moderator-" + shortId(), "moderator", "admin", "", true);
        Assertions.assertTrue(member.awaitOccupant(moderator[0], true, DELIVERY_TIMEOUT), "The member did not see the node's moderator, so the test could not show anything.");
        final String future = prefix + "dated-an-hour-ahead";
        final String now = prefix + "dated-now";

        node.sendSubject(NODE_ROOM, FEDERATED_ROOM_1, moderator[0], moderator[1], future, Instant.now().plusSeconds(3600));
        final boolean futureShown = member.awaitSubject(future, QUIET);
        node.sendSubject(NODE_ROOM, FEDERATED_ROOM_1, moderator[0], moderator[1], now, Instant.now());
        final boolean nowShown = member.awaitSubject(now, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertFalse(futureShown, "A live subject change whose time is more than one minute ahead of the local clock is refused."),
                () -> Assertions.assertTrue(nowShown, "A subject change by an occupant whom its node announced as a moderator is applied. Subjects seen: " + member.describeSubjects()));
    }

    // --- R48, R50 to R53: ending --------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R50")
    void joinedNodeSendsAnEndNoticeWhenTheLastOccupantOfTheJoiningNodeLeaves() throws Exception {
        joinAsNode();
        node.forgetReceived();

        node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser);
        announced.clear();
        final Optional<Stanza> notice = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);

        Assertions.assertTrue(notice.isPresent(), "When the last occupant known through a joining node leaves, the joined node sends an end notice: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, notice.get().getFrom().toString(), "An end notice comes from the room's bare address."),
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, notice.get().getTo().toString(), "An end notice goes to the joining room's bare address."),
                () -> Assertions.assertTrue(FakeFmucNode.hasFmucElement(notice.get(), "left"), "The end notice of a joined node carries 'left', which the published XEP defines."),
                () -> Assertions.assertTrue(FakeFmucNode.hasFmucElement(notice.get(), "stop"), "Every end notice carries 'stop'."));
    }

    @Test
    @Tag("fmuc-R52")
    @Tag("fmuc-R53")
    @Tag("fmuc-R48")
    void endNoticeFromAJoiningNodeRemovesItsOccupantsAndIsNotAnswered() throws Exception {
        joinAsNode();
        node.forgetReceived();

        node.sendEndNotice(NODE_ROOM, FEDERATED_ROOM_1, false);
        announced.clear();
        final boolean removed = member.awaitOccupant(nodeNickname, false, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());
        final List<Stanza> inReply = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, prefix + "after-the-end");
        final Optional<Stanza> notice = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(removed, "A joined node removes the occupants it knows through the sender of an end notice."),
                () -> Assertions.assertTrue(inReply.isEmpty(), "No stanza is sent in reply to an end notice: " + FakeFmucNode.describe(inReply)),
                () -> Assertions.assertTrue(notice.isPresent(), "A stanza from a permitted room that is no longer federated is answered with an end notice, so that the room joins again: " + received()),
                () -> Assertions.assertEquals(0, timesReceived(member, prefix + "after-the-end"), "The stanza itself is not processed."));
    }

    // --- R54 to R61: the link ---------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R54")
    void probeFollowsWhatWasSent() throws Exception {
        joinAsNode();
        node.forgetReceived();

        member.room.sendMessage(prefix + "followed-by-a-probe");
        final Optional<Stanza> probe = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT));

        Assertions.assertTrue(probe.isPresent(), "A probe is sent once the confirmation delay has passed since a stanza was sent: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, probe.get().getFrom().toString(), "A probe comes from the room's bare address."),
                () -> Assertions.assertEquals(NODE_ROOM_ADDRESS, probe.get().getTo().toString(), "A probe goes to the peer room's bare address."),
                () -> Assertions.assertFalse(FakeFmucNode.xml(probe.get()).contains(FakeFmucNode.FMUC_NAMESPACE), "A probe carries no fmuc element."));
    }

    @Test
    @Tag("fmuc-R58")
    void idleLinkIsProbed() throws Exception {
        joinAsNode();
        // Whatever the join caused to be sent is confirmed first.
        Thread.sleep(CONFIRM_DELAY.plusSeconds(4).toMillis());
        node.forgetReceived();

        final Optional<Stanza> probe = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, PROBE_INTERVAL_SETTING.plusSeconds(10));

        Assertions.assertTrue(probe.isPresent(), "When nothing has been received from the peer for the probe interval (" + PROBE_INTERVAL_SETTING.toSeconds()
                + " seconds in this environment), the node sends a probe: " + received());
    }

    @Test
    @Tag("fmuc-R55")
    @Tag("fmuc-R56")
    @Tag("fmuc-R57")
    @Tag("fmuc-R48")
    void unansweredProbeInterruptsTheFederationWithoutVisibleChange() throws Exception {
        joinAsNode();
        final int presencesBefore = member.presences.size();
        node.answerPings(FakeFmucNode.PingAnswer.NONE);
        member.room.sendMessage(prefix + "before-the-failure");
        Assertions.assertTrue(awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT)).isPresent(), "No probe followed the message, so the test could not show anything: " + received());

        // The probe times out about the probe timeout after it was seen; what follows is watched within the link timeout
        // of that failure, while the node's occupants must stay listed.
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(2).toMillis());
        node.forgetReceived();
        final String during = prefix + "said-while-interrupted";
        member.room.sendMessage(during);
        Assertions.assertTrue(member.awaitBody(during, DELIVERY_TIMEOUT).isPresent(), "The member did not see their own message, so the test could not show anything.");
        Thread.sleep(WITHIN_THE_GRACE.toMillis());
        final List<Stanza> sentWhileInterrupted = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM);
        final boolean stillListed = member.seesOccupant(nodeNickname);
        final boolean sawLeave = sawLeaveSince(member, nodeNickname, presencesBefore);
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, prefix + "from-the-interrupted-node");
        final Optional<Stanza> notice = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(sentWhileInterrupted.isEmpty(), "After a probe went unanswered for the probe timeout, the node sends the peer nothing more: " + FakeFmucNode.describe(sentWhileInterrupted)),
                () -> Assertions.assertTrue(stillListed && !sawLeave, "Within the link timeout of the failure, the occupants known through the peer stay in the room: the member sees no change."),
                () -> Assertions.assertTrue(member.errors.isEmpty(), "Occupants receive no error while a federation is interrupted: " + member.describeErrors()),
                () -> Assertions.assertTrue(notice.isPresent(), "A joined node answers what an interrupted node sends with an end notice, so that it joins again: " + received()),
                () -> Assertions.assertEquals(0, timesReceived(member, prefix + "from-the-interrupted-node"), "The stanza of the interrupted node is not processed."));
    }

    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R35")
    @Tag("fmuc-R36")
    @Tag("fmuc-needs-R56")
    void interruptedNodeThatJoinsAgainIsSentWhatItAsksForAndSeenWithoutChange() throws Exception {
        joinAsNode();
        final int presencesBefore = member.presences.size();
        node.answerPings(FakeFmucNode.PingAnswer.NONE);
        member.room.sendMessage(prefix + "before-the-failure");
        Assertions.assertTrue(awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT)).isPresent(), "No probe followed the message, so the test could not show anything: " + received());
        // The node joins again soon after the failure, within its link timeout.
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(2).toMillis());
        final Instant interrupted = Instant.now();
        final String during = prefix + "said-while-interrupted";
        member.room.sendMessage(during);
        Assertions.assertTrue(member.awaitBody(during, DELIVERY_TIMEOUT).isPresent(), "The member did not see their own message, so the test could not show anything.");
        node.answerPings(FakeFmucNode.PingAnswer.RESULT);
        node.forgetReceived();

        // The node joins again, asking for the history since the failure, and sends what the room missed.
        node.sendRaw("<presence from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + FEDERATED_ROOM_1 + "/" + nodeNickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc'><history since='" + FakeFmucNode.stamp(interrupted.minusSeconds(1)) + "'/></x>"
                + "<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "' initial='true' sync_stamp='" + FakeFmucNode.stamp(Instant.now()) + "'/></presence>");
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        final String missed = prefix + "said-on-the-node-while-interrupted";
        node.sendMessagesToBareAddress(true);
        node.sendDelayed(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "missed-1", missed, UUID.randomUUID().toString(), interrupted.plusSeconds(1));
        final Optional<Message> delivered = member.awaitBody(missed, DELIVERY_TIMEOUT);
        // By now the link timeout has passed since the failure: an occupant kept by mistake only for the grace would
        // have been shown leaving.
        Thread.sleep(LINK_TIMEOUT.toMillis());

        Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "A join request with the marker from an interrupted node is answered: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(List.of(during), response.get().history().stream().map(FakeFmucNode::bodyOf).toList(), "The answer carries the history since the time asked for, and no more."),
                () -> Assertions.assertFalse(sawLeaveSince(member, nodeNickname, presencesBefore), "The node's occupant, announced again, was never shown leaving."),
                () -> Assertions.assertTrue(delivered.isPresent(), "A message that the node sends again with a delay is delivered to the occupants present."),
                () -> Assertions.assertNotNull(delivered.map(message -> message.getExtensionElement("delay", "urn:xmpp:delay")).orElse(null), "It is delivered as a delayed message."));
    }

    @Test
    @Tag("fmuc-R59")
    @Tag("fmuc-R61")
    void occupantsOfANodeThatStaysAwayAreRemovedWithStatus333WhenTheLinkTimeoutHasPassed() throws Exception {
        joinAsNode();
        node.answerPings(FakeFmucNode.PingAnswer.NONE);
        member.room.sendMessage(prefix + "before-the-failure");
        Assertions.assertTrue(awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT)).isPresent(), "No probe followed the message, so the test could not show anything: " + received());
        node.forgetReceived();

        final boolean removed = member.awaitOccupant(nodeNickname, false, PROBE_TIMEOUT.plus(LINK_TIMEOUT).plus(WIRE_TIMEOUT));
        announced.clear();

        Assertions.assertAll(
                () -> Assertions.assertTrue(removed, "When the link timeout (" + LINK_TIMEOUT.toSeconds() + " seconds, its default) has passed since the failure without a join, the occupants known through the peer are removed."),
                () -> Assertions.assertTrue(sawLeaveWithStatus(member, nodeNickname, 333), "They are shown as leaving with status code 333. Presences seen: " + member.describePresencesOf(nodeNickname)),
                () -> Assertions.assertTrue(receivedFrom(FEDERATED_ROOM_1, FakeFmucNode::isEndNotice).isEmpty(), "No end notice is sent because of a failure: " + received()));
    }

    @Test
    @Tag("fmuc-R60")
    void probeFromAPermittedRoomThatIsNotFederatedIsAnsweredAndFollowedByAnEndNotice() throws Exception {
        final String id = node.sendPing(NODE_ROOM, FEDERATED_ROOM_1);

        final Optional<Stanza> answer = node.await(stanza -> stanza instanceof IQ && id.equals(stanza.getStanzaId()), WIRE_TIMEOUT);
        final Optional<Stanza> notice = awaitFrom(FEDERATED_ROOM_1, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(answer.isPresent() && ((IQ) answer.get()).getType() == IQ.Type.result, "A ping from a permitted room is answered: " + received()),
                () -> Assertions.assertTrue(notice.isPresent(), "A room that is pinged by a permitted room with which it is not federated also sends it an end notice, so that a node whose peer restarted learns of it: " + received()));
    }

    // --- R78: a room that does not exist --------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R78")
    void roomThatDoesNotExistAnswersAsSuch() throws Exception {
        final String missing = "no-such-room-" + shortId() + "@conference." + XMPP1_DOMAIN;

        final String pingId = node.sendPing(NODE_ROOM, missing);
        final Optional<Stanza> pong = node.await(stanza -> stanza instanceof IQ && pingId.equals(stanza.getStanzaId()), WIRE_TIMEOUT);
        node.sendRaw("<presence from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + missing + "/" + nodeNickname + "'>"
                + "<x xmlns='http://jabber.org/protocol/muc'/><x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/></x>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "' initial='true'/></presence>");
        final Optional<Stanza> refusal = node.await(from(missing, FakeFmucNode::isRejection), WIRE_TIMEOUT);
        node.sendRaw("<message type='groupchat' id='m1' from='" + NODE_ROOM_ADDRESS + "/" + nodeNickname + "' to='" + missing + "'><body>" + prefix + "anyone</body>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeUser + "'/></message>");
        final Optional<Stanza> notice = node.await(from(missing, FakeFmucNode::isEndNotice), WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(pong.isPresent() && pong.get().getError() != null && pong.get().getError().getCondition() == StanzaError.Condition.item_not_found,
                        "A ping from a bare address to a room that does not exist is answered with 'item-not-found': " + received()),
                () -> Assertions.assertTrue(refusal.isPresent(), "A join request addressed to a room that does not exist is answered with a refusal from that room's address: " + received()),
                () -> Assertions.assertTrue(notice.isPresent(), "Any other FMUC stanza for a room that does not exist is answered with an end notice from it: " + received()));
    }
}

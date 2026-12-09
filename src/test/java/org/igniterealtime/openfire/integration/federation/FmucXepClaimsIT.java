package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smackx.muc.MUCRole;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.parts.Resourcepart;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Tests of what XEP-0289 (federated MUC) says about three behaviours of a federation that no other class asserts:
 * where the history falls within the answer to a join (C20), a join answer that is passed down a chain of three nodes
 * (C30), and a change of role that crosses the federation (C44). Each test names the claim in its display name.
 *
 * The first two use the fake FMUC node ({@link FakeFmucNode}), which joins muc2 as the third node of a chain (the fake
 * node, muc2 on the first server, muc4 on the second). The third uses the two Openfire servers only.
 */
@Tag("fmuc")
public class FmucXepClaimsIT extends BaseFmucWireIT {
    private static final String NODE_ROOM = FMUC_PERMITTED_PEER_ROOM.substring(0, FMUC_PERMITTED_PEER_ROOM.indexOf('@'));

    private static final Duration JOIN_RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    private String nodeNickname;
    private String nodeUser;
    private final List<String[]> announced = new ArrayList<>();

    @BeforeEach
    void prepare() {
        nodeNickname = "claims-" + shortId();
        nodeUser = "claims-user-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";
    }

    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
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

    /**
     * The fake node's room asks to join muc2 with one occupant, and the answer is awaited. Does not wait for any user
     * of muc2 to see the occupant.
     */
    private Optional<FakeFmucNode.JoinResponse> nodeJoinsMuc2() throws Exception {
        announced.add(new String[]{nodeNickname, nodeUser});
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, nodeNickname, nodeUser, "participant", "none");
        return node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
    }

    /**
     * C20: the answer to a join lists the occupants, then the history, then the subject, in that order.
     */
    @Test
    @Tag("fmuc-xep-C20")
    @DisplayName("C20: the answer to a join is the occupants, then the history, then the subject")
    void answerToAJoinHasTheHistoryBetweenTheOccupantsAndTheSubject() throws Exception {
        // Arrange: a user in muc2, and a message in its history from before the node joins
        final Occupant member = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        final String body = prefix + "said-before-the-node-joined";
        member.room.sendMessage(body);
        Assertions.assertTrue(member.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The member did not see their own message, so the test could not show anything.");
        connectNode();

        // Act
        final Optional<FakeFmucNode.JoinResponse> response = nodeJoinsMuc2();

        // Assert
        Assertions.assertTrue(response.isPresent() && !response.get().isRejected(), "muc2 did not answer the request of the node's room: " + FakeFmucNode.describe(node.received()));
        final List<Stanza> answer = node.receivedFrom(FEDERATED_ROOM_1, NODE_ROOM);
        final Optional<Presence> memberPresence = response.get().occupants().stream().filter(presence -> member.nickname.equals(nicknameOf(presence))).findFirst();
        final Optional<Message> history = response.get().history().stream().filter(message -> FakeFmucNode.hasBody(message, body)).findFirst();
        Assertions.assertAll(
                () -> Assertions.assertTrue(memberPresence.isPresent(), "The answer lists the occupant of muc2: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(history.isPresent(), "The answer holds the message in the room's history: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(memberPresence.isPresent() && history.isPresent() && answer.indexOf(history.get()) > answer.indexOf(memberPresence.get()),
                        "The history comes after the occupants: " + FakeFmucNode.describe(answer)),
                () -> Assertions.assertTrue(history.isPresent() && answer.indexOf(response.get().subject()) > answer.indexOf(history.get()),
                        "The subject comes after the history: " + FakeFmucNode.describe(answer)));
    }

    /**
     * C30: what muc2 is told in the answer to its own join of muc4 reaches a node that has joined muc2, which is the
     * third node of a chain (the fake node, muc2, muc4).
     */
    @Test
    @Tag("fmuc-xep-C30")
    @DisplayName("C30: the answer to a join is passed down to a node joined to the joining room")
    void answerToAJoinIsPassedDownAChainOfThreeNodes() throws Exception {
        // Arrange: a user and a message in muc4; the node joins muc2 while no user of muc2 has yet made muc2 join muc4
        final Occupant peer = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, PASSWORD, FEDERATED_ROOM_2, USER_4 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        final String body = prefix + "said-in-muc4-before-muc2-joined";
        peer.room.sendMessage(body);
        Assertions.assertTrue(peer.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The user of muc4 did not see their own message, so the test could not show anything.");
        connectNode();
        final Optional<FakeFmucNode.JoinResponse> first = nodeJoinsMuc2();
        Assertions.assertTrue(first.isPresent() && !first.get().isRejected(), "muc2 did not answer the node's room, so the test could not show anything: " + FakeFmucNode.describe(node.received()));
        node.forgetReceived();

        // Act: the first user of muc2 joins, asking for history, which makes muc2 join muc4
        final Occupant member = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId(), builder -> builder.requestMaxStanzasHistory(20));
        final Optional<Stanza> peerPresence = awaitFrom(FEDERATED_ROOM_1, stanza -> isAvailablePresenceOf(stanza, peer.nickname), WIRE_TIMEOUT);
        final Optional<Stanza> history = awaitFrom(FEDERATED_ROOM_1, stanza -> isGroupchatWithBody(stanza, body), WIRE_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(member.awaitOccupant(peer.nickname, true, DELIVERY_TIMEOUT), "The user of muc2 sees the occupant of muc4 from the answer."),
                () -> Assertions.assertTrue(peerPresence.isPresent(), "The occupant of muc4 in the answer is passed to the node that joined muc2: " + FakeFmucNode.describe(node.received())),
                () -> Assertions.assertTrue(history.isPresent(), "The history of muc4 in the answer is passed to the node that joined muc2: " + FakeFmucNode.describe(node.received())),
                () -> Assertions.assertEquals(peer.connection.getUser().toString(), peerPresence.map(FakeFmucNode::fmucFrom).orElse(null), "The occupant's author is unchanged when passed on."));
    }

    /**
     * C44: a change of a remote occupant's role is shown to local users of the other room, cosmetically.
     */
    @Test
    @Tag("fmuc-xep-C44")
    @DisplayName("C44: a change of a remote occupant's role crosses the federation and is shown to local users")
    void roleChangeCrossesTheFederation() throws Exception {
        // Arrange: a user in each room, and the second server's administrator, who may change roles in muc4
        final Federated federated = federate();
        final Occupant member = federated.first();
        final Occupant peer = federated.second();
        final Occupant admin = join(XMPP2_PORT, XMPP2_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_2, ADMIN + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(member.awaitOccupant(peer.nickname, true, DELIVERY_TIMEOUT), "The user of muc2 did not see the user of muc4, so the test could not show anything.");
        Assertions.assertTrue(await(() -> roleSeen(member, peer.nickname) == MUCRole.participant, DELIVERY_TIMEOUT),
                "The user of muc4 is not shown to the user of muc2 as a participant, so the test could not show anything: " + roleSeen(member, peer.nickname));

        // Act
        admin.room.revokeVoice(Resourcepart.from(peer.nickname));
        final boolean revoked = await(() -> roleSeen(member, peer.nickname) == MUCRole.visitor, DELIVERY_TIMEOUT);
        admin.room.grantVoice(Resourcepart.from(peer.nickname));
        final boolean granted = await(() -> roleSeen(member, peer.nickname) == MUCRole.participant, DELIVERY_TIMEOUT);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(revoked, "The change of role in muc4 is shown to the user of muc2, who sees " + roleSeen(member, peer.nickname)),
                () -> Assertions.assertTrue(granted, "The later change of the role back is shown too, and the user sees " + roleSeen(member, peer.nickname)));
    }

    /**
     * The role with which a user's client shows an occupant of the room, or null if it does not show the occupant.
     */
    private static MUCRole roleSeen(final Occupant viewer, final String nickname) {
        try {
            final org.jivesoftware.smackx.muc.Occupant occupant = viewer.room.getOccupant(viewer.occupantAddress(nickname));
            return occupant == null ? null : occupant.getRole();
        } catch (Exception e) {
            return null;
        }
    }
}

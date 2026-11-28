package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MUCAffiliation;
import org.jivesoftware.smackx.muc.MUCRole;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of which rooms may join a room in FMUC (XEP-0289, federated MUC). An administrator federates muc2
 * on the first server with muc4 on the second, by naming muc4 as the room that muc2 joins, and each of the two rooms
 * lists the rooms that may join it (fmuc.sql): muc4 lists muc2, and muc2 lists one room of the tests' fake FMUC node
 * only. Openfire documents a list as "allow only the rooms on the list" (MUCRoom.setFmucInboundNodes). A room that is
 * not on muc2's list should therefore not be able to join muc2 and so see and take part in its conversation. XEP-0289
 * leaves to the implementation which rooms may join ("rabbithole may reject the join, if elsinor is not permitted to
 * federate"), and defines the rejection that the joined room then sends.
 *
 * Each test puts one user in muc2 and one in muc4 and waits until messages cross between them. Two kinds of unlisted
 * room then ask to join muc2:
 *
 * - muc3 on the second server, an ordinary Openfire room. Before each test, federation of muc3 is enabled in the admin
 *   console of the second server, with muc2 as the room that it joins, as an administrator of the second server alone
 *   could do. A user of the second server joins muc3, which makes muc3 ask muc2 to join it; the test waits until the
 *   second server's log shows that muc3 asked, and a moment longer for the answer, so that a muc3 that never asked
 *   cannot pass for a muc2 that refused. The tests then assert what users see: that nothing crosses between muc3 and muc2 (or muc4, through
 *   muc2). What muc3 discards on its own side is invisible to them: an Openfire room that joins discards the history in
 *   the answer it is sent (see FmucOccupantsIT), so no test here relies on what muc3's users receive as history.
 * - a room named "unlisted" on the fake FMUC node ({@link FakeFmucNode}), which sees for itself what muc2 sends it: a
 *   rejection, or occupants, history and later messages.
 *
 * After each test, whether it passed or not, the fake node's occupant leaves and the node disconnects, muc3 is set back
 * to not federated, and federation of muc2 and muc4 is switched off and on again with no occupants, which clears what
 * each server remembers of the test. On Openfire 5.2.0 and earlier the joined room never reads its list, so a room with
 * federation enabled accepts a join from any room, and these tests fail.
 */
@Tag("fmuc")
public class FmucAccessIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucAccessIT.class);

    // The room that no administrator federated with muc2, but whose own federation settings name muc2.
    private static final String UNLISTED_ROOM = UNFEDERATED_ROOM_2;

    // The room on the fake FMUC node that is on no list, by name and address.
    private static final String UNLISTED_NODE_ROOM = FMUC_UNLISTED_PEER_ROOM.substring(0, FMUC_UNLISTED_PEER_ROOM.indexOf('@'));

    // Time for muc2 to answer a request to join it, over the server-to-server connection.
    private static final Duration JOIN_RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    // Time for a joined room's answer to a request to join it to reach the room that asked and take effect there.
    private static final Duration ANSWER_SETTLE = Duration.ofSeconds(3);

    /**
     * A user in muc2 and a user in muc4, federated with each other, and a user who joined the unlisted room afterwards.
     */
    private record Rooms(Occupant member, Occupant peer, Occupant outsider) {
    }

    private FakeFmucNode node;

    @BeforeEach
    void federateUnlistedRoomWithMuc2() throws Exception {
        if (isFmuc()) {
            CONSOLE_2.setRoomFederation(UNLISTED_ROOM, true, FEDERATED_ROOM_1);
        }
    }

    // --- muc3, an Openfire room on the second server, asks to join muc2 ---------------------------------------------

    /**
     * muc2 refuses muc3's request to join it: its Federation page in the admin console does not list muc3 as a room
     * that joined it, and a user in muc2 does not see the user who joined muc3 as an occupant.
     */
    @Test
    @Tag("fmuc-R3")
    void roomThatIsNotAConfiguredPeerCannotJoinFederatedRoom() throws Exception {
        // Arrange, Act
        final Rooms rooms = joinAll(MucEnterConfiguration.Builder::requestNoHistory);
        final Instant joined = Instant.now();
        final boolean memberSeesOutsider = rooms.member().awaitOccupant(rooms.outsider().nickname, true, absenceWindowFrom(joined));
        final String federationPage = CONSOLE_1.roomFederationText(FEDERATED_ROOM_1);
        final boolean listed = federationPage.contains(UNLISTED_ROOM);
        logger.info("Observed: the Federation page of {} {} {}.", FEDERATED_ROOM_1, listed ? "lists" : "does not list", UNLISTED_ROOM);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(listed, "The Federation page of " + FEDERATED_ROOM_1 + " on the first server lists "
                        + UNLISTED_ROOM + " as a room federated with it, although muc2's list of the rooms that may join it does not "
                        + "name it: muc2 accepted muc3's request to join it."),
                () -> Assertions.assertFalse(memberSeesOutsider, "A user in muc2 on the first server saw " + rooms.outsider().nickname
                        + ", who joined muc3 on the second server, among the occupants of muc2, although muc2's list of the rooms that "
                        + "may join it does not name muc3."));
    }

    /**
     * A user who joins muc3 does not see the occupants of muc2, nor those of muc4 that muc2 knows of.
     */
    @Test
    @Tag("fmuc-R3")
    void userInUnlistedRoomDoesNotSeeOccupantsOfFederatedRoom() throws Exception {
        // Arrange, Act
        final Rooms rooms = joinAll(MucEnterConfiguration.Builder::requestNoHistory);
        final Instant joined = Instant.now();
        final boolean seesMember = rooms.outsider().awaitOccupant(rooms.member().nickname, true, absenceWindowFrom(joined));
        final boolean seesPeer = rooms.outsider().awaitOccupant(rooms.peer().nickname, true, absenceWindowFrom(joined));

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(seesMember, "A user in muc3 on the second server, a room that muc2 does not list as one "
                        + "that may join it, saw " + rooms.member().nickname + ", an occupant of muc2 on the first server, among its "
                        + "occupants. The occupants they saw: " + rooms.outsider().describeOccupants() + "."),
                () -> Assertions.assertFalse(seesPeer, "A user in muc3 on the second server, a room that muc2 does not list as one "
                        + "that may join it, saw " + rooms.peer().nickname + ", an occupant of muc4 (federated with muc2), among its "
                        + "occupants. The occupants they saw: " + rooms.outsider().describeOccupants() + "."));
    }

    /**
     * A message sent in muc2 is not seen by a user in muc3.
     */
    @Test
    @Tag("fmuc-R3")
    void userInUnlistedRoomDoesNotReceiveMessagesSentInFederatedRoom() throws Exception {
        // Arrange
        final Rooms rooms = joinAll(MucEnterConfiguration.Builder::requestNoHistory);

        // Act
        final String body = prefix + "sent-in-muc2";
        final Instant sent = Instant.now();
        rooms.member().room.sendMessage(body);

        // Assert
        Assertions.assertTrue(rooms.peer().awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The message sent in muc2 was not seen in muc4, which is federated with it, so the test could not show anything.");
        Assertions.assertTrue(rooms.outsider().awaitBody(body, absenceWindowFrom(sent)).isEmpty(),
                "A user in muc3 on the second server, a room that muc2 does not list as one that may join it, saw the message that "
                + rooms.member().nickname + " sent in muc2 on the first server.");
    }

    /**
     * A message sent in muc4, which muc2 joined, is not passed on by muc2 to a user in muc3.
     */
    @Test
    @Tag("fmuc-R3")
    void userInUnlistedRoomDoesNotReceiveMessagesSentInPeerRoom() throws Exception {
        // Arrange
        final Rooms rooms = joinAll(MucEnterConfiguration.Builder::requestNoHistory);

        // Act
        final String body = prefix + "sent-in-muc4";
        final Instant sent = Instant.now();
        rooms.peer().room.sendMessage(body);

        // Assert
        Assertions.assertTrue(rooms.member().awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The message sent in muc4 was not seen in muc2, which is federated with it, so the test could not show anything.");
        Assertions.assertTrue(rooms.outsider().awaitBody(body, absenceWindowFrom(sent)).isEmpty(),
                "A user in muc3 on the second server, a room that muc2 does not list as one that may join it, saw the message that "
                + rooms.peer().nickname + " sent in muc4, through muc2 on the first server.");
    }

    /**
     * A message sent in muc3 is not seen by the users in muc2 and muc4.
     */
    @Test
    @Tag("fmuc-R3")
    void messagesSentInUnlistedRoomAreNotSeenInFederatedRooms() throws Exception {
        // Arrange
        final Rooms rooms = joinAll(MucEnterConfiguration.Builder::requestNoHistory);

        // Act
        final String body = prefix + "sent-in-muc3";
        final Instant sent = Instant.now();
        rooms.outsider().room.sendMessage(body);

        // Assert
        Assertions.assertTrue(rooms.outsider().awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in muc3, so the test could not show anything.");
        final boolean memberSaw = rooms.member().awaitBody(body, absenceWindowFrom(sent)).isPresent();
        final boolean peerSaw = rooms.peer().awaitBody(body, absenceWindowFrom(sent)).isPresent();
        Assertions.assertAll(
                () -> Assertions.assertFalse(memberSaw, "A user in muc2 on the first server saw the message that "
                        + rooms.outsider().nickname + " sent in muc3 on the second server, a room that muc2 does not list as one that may join it."),
                () -> Assertions.assertFalse(peerSaw, "A user in muc4 on the second server saw the message that "
                        + rooms.outsider().nickname + " sent in muc3, a room that neither muc2 nor muc4 lists as one that may join it."));
    }

    // --- A room on the fake FMUC node that is on no list asks to join muc2 ------------------------------------------

    /**
     * muc2 answers the request of a room that its list does not name with a rejection (XEP-0289's reject element),
     * rather than with its occupants, history and subject.
     */
    @Test
    @Tag("fmuc-R3")
    @Tag("fmuc-R4")
    void unlistedRoomOfAnotherNodeIsRejected() throws Exception {
        // Arrange
        federate();

        // Act
        askToJoinAsUnlistedRoom();
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(UNLISTED_NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        logger.info("Observed: muc2 answered the request of {} to join it with {}.", FMUC_UNLISTED_PEER_ROOM, describe(response));

        // Assert
        Assertions.assertTrue(response.isPresent() && response.get().isRejected(), "A room of another FMUC node, "
                + FMUC_UNLISTED_PEER_ROOM + ", which muc2's list of the rooms that may join it does not name, asked to join muc2 on "
                + "the first server, and expected to be rejected, but muc2 answered with " + describe(response) + " within "
                + JOIN_RESPONSE_TIMEOUT.toSeconds() + " seconds.");
    }

    /**
     * muc2 does not send a room that its list does not name the presences of its occupants (those of muc2, and those of
     * muc4 that muc2 knows of).
     */
    @Test
    @Tag("fmuc-R3")
    void unlistedRoomOfAnotherNodeIsNotSentTheOccupantsOfFederatedRoom() throws Exception {
        // Arrange
        final Federated federated = federate();

        // Act
        final Instant asked = askToJoinAsUnlistedRoom();
        Thread.sleep(absenceWindowFrom(asked).toMillis());
        final List<Presence> occupantPresences = node.receivedFrom(FEDERATED_ROOM_1, UNLISTED_NODE_ROOM).stream()
                .filter(stanza -> stanza instanceof Presence && ((Presence) stanza).getType() == Presence.Type.available)
                .filter(stanza -> !FakeFmucNode.isRejection(stanza))
                .map(Presence.class::cast)
                .toList();
        logger.info("Observed: muc2 sent {} the presences of {}.", FMUC_UNLISTED_PEER_ROOM, occupantPresences.stream()
                .map(presence -> presence.getFrom().getResourceOrEmpty().toString()).toList());

        // Assert
        Assertions.assertTrue(occupantPresences.isEmpty(), "A room of another FMUC node, " + FMUC_UNLISTED_PEER_ROOM + ", which "
                + "muc2's list of the rooms that may join it does not name, asked to join muc2 on the first server, and was sent the "
                + "presences of " + occupantPresences.size() + " occupant(s), among them " + federated.first().nickname + " (muc2) and "
                + federated.second().nickname + " (muc4): " + occupantPresences.stream()
                .map(presence -> presence.getFrom().getResourceOrEmpty().toString()).toList() + ".");
    }

    /**
     * muc2 does not send a room that its list does not name its history: a message sent in muc2 before the room asked
     * to join is not sent to it.
     */
    @Test
    @Tag("fmuc-R3")
    void unlistedRoomOfAnotherNodeIsNotSentTheHistoryOfFederatedRoom() throws Exception {
        // Arrange: a message in muc2 before the room asks to join it.
        final Federated federated = federate();
        final String earlier = prefix + "sent-in-muc2-before-the-unlisted-room-asked";
        federated.first().room.sendMessage(earlier);
        Assertions.assertTrue(federated.second().awaitBody(earlier, DELIVERY_TIMEOUT).isPresent(),
                "The message sent in muc2 was not seen in muc4, so the test could not show anything.");

        // Act
        final Instant asked = askToJoinAsUnlistedRoom();
        final boolean sentHistory = node.await(stanza -> FakeFmucNode.hasBody(stanza, earlier), absenceWindowFrom(asked)).isPresent();

        // Assert
        Assertions.assertFalse(sentHistory, "A room of another FMUC node, " + FMUC_UNLISTED_PEER_ROOM + ", which muc2's list of "
                + "the rooms that may join it does not name, asked to join muc2 on the first server, and was sent, as muc2's history, "
                + "the message that " + federated.first().nickname + " had sent in muc2 before.");
    }

    /**
     * muc2 does not send a room that its list does not name the messages sent in muc2 after the room asked to join.
     */
    @Test
    @Tag("fmuc-R3")
    void unlistedRoomOfAnotherNodeIsNotSentLaterMessagesOfFederatedRoom() throws Exception {
        // Arrange
        final Federated federated = federate();
        askToJoinAsUnlistedRoom();
        node.awaitJoinResponse(UNLISTED_NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);

        // Act
        final String later = prefix + "sent-in-muc2-after-the-unlisted-room-asked";
        final Instant sent = Instant.now();
        federated.first().room.sendMessage(later);
        Assertions.assertTrue(federated.second().awaitBody(later, DELIVERY_TIMEOUT).isPresent(),
                "The message sent in muc2 was not seen in muc4, so the test could not show anything.");
        final boolean sentLater = node.await(stanza -> FakeFmucNode.hasBody(stanza, later), absenceWindowFrom(sent)).isPresent();

        // Assert
        Assertions.assertFalse(sentLater, "A room of another FMUC node, " + FMUC_UNLISTED_PEER_ROOM + ", which muc2's list of "
                + "the rooms that may join it does not name, asked to join muc2 on the first server, and was then sent the message "
                + "that " + federated.first().nickname + " sent in muc2 afterwards.");
    }

    // --- Helpers ------------------------------------------------------------------------------------------------

    /**
     * Puts a user in muc2 and a user in muc4, waits until messages cross between them in both directions, and then has a
     * user join muc3, which makes muc3 ask muc2 to join it.
     */
    private Rooms joinAll(Consumer<MucEnterConfiguration.Builder> outsiderEnter) throws Exception {
        final Federated federated = federate();
        return new Rooms(federated.first(), federated.second(), joinOutsider(outsiderEnter));
    }

    /**
     * Has a user of the second server join muc3, waits until the second server's log shows that muc3 asked muc2 to
     * join it, and then gives muc2's answer a moment to arrive.
     */
    private Occupant joinOutsider(Consumer<MucEnterConfiguration.Builder> enter) throws Exception {
        final List<String> namedBefore = serverLogLinesContaining(XMPP2_DOMAIN, FEDERATED_ROOM_1);
        final Occupant outsider = join(XMPP2_PORT, XMPP2_DOMAIN, USER_3, PASSWORD, UNLISTED_ROOM, USER_3 + "-" + shortId(), enter);
        // Whatever the wording, a server that makes muc3 ask muc2 to join it logs the change of muc3's federation with a
        // line that names both rooms (as Openfire 5.2 and earlier do, and as the FMUC rework logs every change of state).
        Assertions.assertTrue(awaitNewServerLogLine(XMPP2_DOMAIN, namedBefore, SERVER_LOG_TIMEOUT, FEDERATED_ROOM_1, UNLISTED_ROOM).isPresent(),
                "The second server did not log, with a line that names both muc3 and muc2, that muc3 asked muc2 to join it when "
                + outsider.nickname + " joined muc3, so the test could not show anything.");
        // Time for muc2's answer, whatever it is, to reach muc3 and take effect there.
        Thread.sleep(ANSWER_SETTLE.toMillis());
        logger.info("Observed: muc3 asked muc2 to join it; the second server logged: {}; {} in {} sees the occupants {}.",
                newServerLogLines(XMPP2_DOMAIN, FEDERATED_ROOM_1, namedBefore), outsider.nickname, UNLISTED_ROOM,
                outsider.describeOccupants());
        return outsider;
    }

    /**
     * Connects the fake FMUC node and has its room "unlisted" ask to join muc2, with one occupant.
     *
     * @return when it asked
     */
    private Instant askToJoinAsUnlistedRoom() throws Exception {
        node = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
        final Instant asked = Instant.now();
        node.sendJoin(UNLISTED_NODE_ROOM, FEDERATED_ROOM_1, nodeOccupantNickname(), nodeOccupantAddress(),
                MUCRole.participant.name(), MUCAffiliation.none.name());
        return asked;
    }

    private String nodeOccupantNickname() {
        return "outsider-" + shortId();
    }

    private String nodeOccupantAddress() {
        return "outsider@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake";
    }

    private static String describe(Optional<FakeFmucNode.JoinResponse> response) {
        if (response.isEmpty()) {
            return "nothing (no rejection, and no subject to complete the join)";
        }
        if (response.get().isRejected()) {
            return "a rejection: " + response.get().rejection().toXML();
        }
        return "an acceptance: " + response.get().occupants().size() + " occupant presence(s), " + response.get().history().size()
                + " history message(s) and its subject";
    }

    /**
     * Undoes what the test changed, whether it passed or not: the fake node's occupant leaves and the node disconnects,
     * the users leave, muc3 is set back to not federated, as the other FMUC tests expect it, and federation of muc2 and
     * muc4 is switched off and on again, which clears what each server remembers of the test (such as an unlisted room
     * having joined muc2).
     */
    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, () -> {
            if (node != null) {
                node.sendLeave(UNLISTED_NODE_ROOM, FEDERATED_ROOM_1, nodeOccupantNickname(), nodeOccupantAddress());
                node.close();
            }
        });
        node = null;
        attempt(problems, this::leaveAll);
        attempt(problems, () -> CONSOLE_2.setRoomFederation(UNLISTED_ROOM, false, null));
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }
}

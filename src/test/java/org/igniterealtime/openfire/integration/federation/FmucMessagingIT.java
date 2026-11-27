package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Message;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of messaging in FMUC (XEP-0289, federated MUC): a message that an occupant sends in a room on one
 * server is seen by the occupants of the room that it is federated with on the other server, and a message sent in a
 * room that is not federated stays on its own server.
 *
 * Before a message is asserted on, each test waits until a message crosses between the rooms, as federation between
 * them starts only when the first occupant joins ({@link BaseFmucIT} describes the rooms and how tests keep apart).
 *
 * The tests assert what an occupant sees, not the FMUC elements that the servers exchange.
 */
@Tag("fmuc")
public class FmucMessagingIT extends BaseFmucIT {
    /**
     * A message that a user of the first server sends in muc2 is seen by a user of the second server in muc4.
     */
    @Test
    @Tag("fmuc-baseline-R26")
    @Tag("fmuc-baseline-R27")
    void messageFromFirstServerIsSeenOnSecondServer() throws Exception {
        final Occupant sender = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, FEDERATED_ROOM_1);
        final Occupant recipient = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, FEDERATED_ROOM_2);
        assertMessageSeen(sender, recipient);
    }

    /**
     * A message that a user of the second server sends in muc4 is seen by a user of the first server in muc2, so that
     * each room is tested as the room in which a message is sent and as the room in which it is seen.
     */
    @Test
    @Tag("fmuc-baseline-R26")
    @Tag("fmuc-baseline-R27")
    void messageFromSecondServerIsSeenOnFirstServer() throws Exception {
        final Occupant recipient = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, FEDERATED_ROOM_1);
        final Occupant sender = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, FEDERATED_ROOM_2);
        assertMessageSeen(sender, recipient);
    }

    /**
     * A message that a user of the first server sends in muc1, which is not federated, is not seen by a user of the
     * second server in muc3, which is not federated either.
     */
    @Test
    @Tag("fmuc-baseline-R1")
    void messageInUnfederatedRoomIsNotSeenOnOtherServer() throws Exception {
        final Occupant sender = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, UNFEDERATED_ROOM_1);
        final Occupant recipient = join(XMPP2_PORT, XMPP2_DOMAIN, USER_4, UNFEDERATED_ROOM_2);

        final String body = prefix + "unfederated";
        sender.room.sendMessage(body);

        // The sender sees its own message, so the message was sent and accepted by its room.
        Assertions.assertTrue(sender.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see its own message in " + UNFEDERATED_ROOM_1 + ", so the test could not show anything.");
        Assertions.assertTrue(recipient.awaitBody(body, ABSENCE_WINDOW).isEmpty(),
                "A message sent in " + UNFEDERATED_ROOM_1 + ", which is not federated, was seen in " + UNFEDERATED_ROOM_2 + ".");
    }

    /**
     * Waits until federation between the rooms of the two occupants carries messages from the sender to the recipient,
     * then asserts that a further message from the sender is seen by the recipient, from the sender's nickname.
     */
    private void assertMessageSeen(Occupant sender, Occupant recipient) throws Exception {
        awaitFederation(sender, recipient);

        final String body = prefix + "message";
        sender.room.sendMessage(body);
        final Optional<Message> received = recipient.awaitBody(body, DELIVERY_TIMEOUT);
        Assertions.assertTrue(received.isPresent(),
                "A message sent in " + sender.room.getRoom() + " by " + sender.nickname + " was not seen in "
                + recipient.room.getRoom() + " within " + DELIVERY_TIMEOUT.toSeconds() + " seconds.");
        Assertions.assertEquals(recipient.room.getRoom(), received.get().getFrom().asBareJid(),
                "The message was not seen as a message of the recipient's room.");
        Assertions.assertEquals(sender.nickname, received.get().getFrom().getResourceOrEmpty().toString(),
                "The message was not seen as sent by the sender's nickname.");
    }
}

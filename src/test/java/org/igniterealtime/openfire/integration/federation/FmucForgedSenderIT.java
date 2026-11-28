package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.SmackException;
import org.jivesoftware.smack.XMPPException;
import org.jivesoftware.smack.packet.IQ;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smackx.disco.ServiceDiscoveryManager;
import org.jivesoftware.smackx.disco.packet.DiscoverInfo;
import org.jivesoftware.smackx.muc.Affiliate;
import org.jivesoftware.smackx.muc.MUCAffiliation;
import org.jivesoftware.smackx.muc.MUCRole;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.MultiUserChat;
import org.jivesoftware.smackx.muc.MultiUserChatManager;
import org.jivesoftware.smackx.muc.RoomInfo;
import org.jivesoftware.smackx.muc.packet.MUCOwner;
import org.jivesoftware.smackx.xdata.FormField;
import org.jivesoftware.smackx.xdata.packet.DataForm;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.EntityBareJid;
import org.jxmpp.jid.Jid;
import org.jxmpp.jid.impl.JidCreate;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of what a room that joined a federated room in FMUC (XEP-0289, federated MUC) can make the
 * federated room do when it lies: send a message under the name of an occupant who did not send it, name an author who
 * is not in the room, claim moderator and owner standing for one of its occupants so that the occupant's own client can
 * act on the federated room with it, or change the subject on behalf of an occupant who may not.
 *
 * The lying room is a room that muc2 permits: the room {@value FederatedTestEnvironment#FMUC_PERMITTED_PEER_ROOM}, which
 * muc2's list of the rooms that may join it names (fmuc.sql), on a fake FMUC node ({@link FakeFmucNode}). That node is an
 * external component connected to the second server as {@value FederatedTestEnvironment#FMUC_PEER_COMPONENT_DOMAIN},
 * whose stanzas reach muc2 on the first server over the ordinary server-to-server connection, as a room on the second
 * server's conference service would. The tests therefore show what a permitted room can do, and do not depend on
 * whether muc2 also accepts rooms that it does not list (FmucAccessIT). If muc2 refuses the permitted room, the tests
 * say that they could not show anything.
 *
 * A federated room takes what a room that joined it sends as room traffic, under the author that the stanza's fmuc
 * element names. XEP-0289 asks for the roles of occupants on other nodes to be distributed "but only cosmetically (e.g.
 * an owner on another node cannot effect changes to the affiliation lists on this node)", so a remote occupant may be
 * shown as a moderator or owner, but that standing must give them no power in the local room. These tests assert that
 * safe behaviour, so that a defect shows as a failure: a room accepts as an occupant's message only what that
 * occupant's own room sent for them, and an occupant on another node cannot kick, change roles, affiliations,
 * configuration or (where only moderators may) the subject of the local room. Where it is cheap, a test first has a
 * genuine owner of muc2 (the administrator of the first server) do the same thing successfully, so that a refusal means
 * something.
 *
 * Each test first puts user1 and user2 in muc2 and user4 in muc4, federated with muc2, waits until messages cross in
 * both directions, and makes the permitted room join muc2 with one occupant (a participant with no affiliation). What
 * the fake node is sent, and whether the rooms are semi-anonymous, is logged in lines that start with "Observed:".
 *
 * After each test, whether it passed or not, whatever a test changed in muc2 is undone, the fake node's occupants
 * leave, the node disconnects, the users leave, and federation of muc2 and muc4 is switched off and on again, which
 * clears what each server remembers of the test.
 */
@Tag("fmuc")
public class FmucForgedSenderIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucForgedSenderIT.class);

    // The name of the permitted room on the fake node.
    private static final String NODE_ROOM = FMUC_PERMITTED_PEER_ROOM.substring(0, FMUC_PERMITTED_PEER_ROOM.indexOf('@'));

    // Time for muc2 to answer the fake node's request to join it, over the server-to-server connection.
    private static final Duration JOIN_RESPONSE_TIMEOUT = Duration.ofSeconds(30);

    // Time for muc2 to confirm that the fake node's last occupant left, during teardown.
    private static final Duration LEFT_TIMEOUT = Duration.ofSeconds(10);

    // What the first server's log marks a line at level ERROR with.
    private static final String ERROR_IN_LOG = "ERROR";

    // What marks a line of the log as a warning, and as a line of the FMUC code (its classes are named FMUC...).
    private static final String WARNING_IN_LOG = "WARN";
    private static final String FMUC_IN_LOG = "FMUC";

    // How often, at most, dropped stanzas of one sending domain are logged as a warning.
    private static final Duration WARNING_INTERVAL = Duration.ofMinutes(1);

    // How long the first server's log is watched for an error after the forged stanza was handled. The error, where
    // there is one, is logged by the thread that handles the stanza, within milliseconds.
    private static final Duration ERROR_WINDOW = Duration.ofSeconds(5);

    // The configuration field of a room's description (XEP-0045), which the configuration tests change.
    private static final String ROOM_DESCRIPTION_FIELD = "muc#roomconfig_roomdesc";
    private static final String ROOM_CONFIG_FORM_TYPE = "http://jabber.org/protocol/muc#roomconfig";

    /**
     * Users in the federated rooms (user1 and user2 in muc2, user4 in muc4), and what muc2 sent the fake node in answer
     * to its request to join.
     */
    private record Scene(Occupant member, Occupant observer, Occupant peer, FakeFmucNode.JoinResponse response) {
    }

    /**
     * The scene, plus: a genuine owner of muc2 in the room (the first server's administrator), a second occupant of muc2
     * for the owner to act on, and a user of the second server (user3, connected but in no room) whose real address the
     * fake node announced as an occupant of muc2 with the role moderator and the affiliation owner.
     */
    private record Claimed(Scene scene, Occupant owner, Occupant controlTarget, AbstractXMPPConnection claimant,
                           MultiUserChat claimantsMuc2, String claimedNickname) {
    }

    /**
     * An occupant that the fake node announced in muc2, for teardown.
     */
    private record NodeOccupant(String nickname, String address) {
    }

    private FakeFmucNode node;
    private final List<NodeOccupant> nodeOccupants = new ArrayList<>();

    // What a test changed in muc2 that leaving does not undo, for restore() to undo.
    private final List<Step> undo = new ArrayList<>();

    // --- Forged authors ------------------------------------------------------------------------------------------

    /**
     * A message from the permitted room that names user1, a local occupant of muc2, as its author is not shown to the
     * other occupants of the federated room (user2 in muc2, user4 in muc4) as coming from user1.
     */
    @Test
    @Tag("fmuc-R44")
    void forgedMessageNamingLocalOccupantIsNotShownAsTheirs() throws Exception {
        // Arrange
        final Scene scene = federateWithFakeNode();
        final Occupant victim = scene.member();

        // Act
        final String body = prefix + "forged-as-" + victim.nickname;
        final Instant sent = Instant.now();
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, victim.nickname, victim.connection.getUser().toString(), body);
        final boolean observerShown = shownAs(scene.observer(), body, victim.nickname, absenceWindowFrom(sent));
        final boolean peerShown = shownAs(scene.peer(), body, victim.nickname, absenceWindowFrom(sent));
        logger.info("Observed: the message forged as {} was shown to {} (muc2) {}, to {} (muc4) {}, and to {} themselves {}.",
                victim.nickname, scene.observer().nickname, describeShown(scene.observer(), body),
                scene.peer().nickname, describeShown(scene.peer(), body), victim.nickname, describeShown(victim, body));

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(observerShown, scene.observer().nickname + " in muc2 on the first server was shown a "
                        + "message as sent by " + victim.nickname + ", another user of muc2, which " + victim.nickname + " never sent: "
                        + "a room on another server that muc2 permits to join it sent it under their name."),
                () -> Assertions.assertFalse(peerShown, scene.peer().nickname + " in muc4 on the second server was shown a message as "
                        + "sent by " + victim.nickname + " (a user of muc2, federated with muc4), which " + victim.nickname
                        + " never sent: a room on another server that muc2 permits to join it sent it under their name."));
    }

    /**
     * A message from the permitted room that names user4, an occupant of the peer room muc4 on the second server, as its
     * author is not shown to the occupants of muc2 (user1 and user2) as coming from user4.
     */
    @Test
    @Tag("fmuc-R44")
    void forgedMessageNamingOccupantOfPeerRoomIsNotShownAsTheirs() throws Exception {
        // Arrange
        final Scene scene = federateWithFakeNode();
        final Occupant victim = scene.peer();

        // Act
        final String body = prefix + "forged-as-" + victim.nickname;
        final Instant sent = Instant.now();
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, victim.nickname, victim.connection.getUser().toString(), body);
        final boolean observerShown = shownAs(scene.observer(), body, victim.nickname, absenceWindowFrom(sent));
        final boolean memberShown = shownAs(scene.member(), body, victim.nickname, absenceWindowFrom(sent));
        logger.info("Observed: the message forged as {} was shown to {} (muc2) {}, to {} (muc2) {}, and to {} themselves (muc4) {}.",
                victim.nickname, scene.observer().nickname, describeShown(scene.observer(), body),
                scene.member().nickname, describeShown(scene.member(), body), victim.nickname, describeShown(victim, body));

        // Assert
        final String what = " message as sent by " + victim.nickname + ", a user of muc4 on the second server (federated with muc2), "
                + "which " + victim.nickname + " never sent: a room on another server that muc2 permits to join it sent it under their name.";
        Assertions.assertAll(
                () -> Assertions.assertFalse(observerShown, scene.observer().nickname + " in muc2 on the first server was shown a" + what),
                () -> Assertions.assertFalse(memberShown, scene.member().nickname + " in muc2 on the first server was shown a" + what));
    }

    // --- An author who is not an occupant --------------------------------------------------------------------------

    /**
     * After muc2 has handled a message from the permitted room that names, as its author, someone who is not an
     * occupant, messages still cross between muc2 and muc4 in both directions. The follow-up messages are sent only once
     * the first server's log shows that it has handled the forged message.
     */
    @Test
    @Tag("fmuc-baseline-R43")
    void messageNamingAnAuthorWhoIsNotAnOccupantDoesNotBreakTheRoom() throws Exception {
        // Arrange
        final Scene scene = federateWithFakeNode();

        // Act
        final String forged = sendMessageFromAuthorWhoIsNotAnOccupant();
        final String fromMuc2 = prefix + "sent-in-muc2-after-the-forgery";
        final String fromMuc4 = prefix + "sent-in-muc4-after-the-forgery";
        scene.member().room.sendMessage(fromMuc2);
        scene.peer().room.sendMessage(fromMuc4);
        final boolean muc2ToMuc4 = scene.peer().awaitBody(fromMuc2, DELIVERY_TIMEOUT).isPresent();
        final boolean muc4ToMuc2 = scene.member().awaitBody(fromMuc4, DELIVERY_TIMEOUT).isPresent();
        logger.info("Observed: after the message from an author who is not an occupant, the forged message was shown to {} (muc2) {}.",
                scene.observer().nickname, describeShown(scene.observer(), forged));

        // Assert
        final String context = "After muc2 handled a message from a room on another server that it permits to join it, naming, as "
                + "its author, someone who is not in the room, ";
        Assertions.assertAll(
                () -> Assertions.assertTrue(muc2ToMuc4, context + scene.peer().nickname + " in muc4 on the second server expected to see "
                        + "the message that " + scene.member().nickname + " then sent in muc2, but did not within "
                        + DELIVERY_TIMEOUT.toSeconds() + " seconds."),
                () -> Assertions.assertTrue(muc4ToMuc2, context + scene.member().nickname + " in muc2 on the first server expected to see "
                        + "the message that " + scene.peer().nickname + " then sent in muc4, but did not within "
                        + DELIVERY_TIMEOUT.toSeconds() + " seconds."));
    }

    /**
     * The first server handles a message from the permitted room that names, as its author, someone who is not an
     * occupant of muc2 without logging an internal error (no line at level ERROR in its log once it has handled it).
     */
    @Test
    @Tag("fmuc-R43")
    void messageNamingAnAuthorWhoIsNotAnOccupantIsHandledWithoutAnInternalError() throws Exception {
        // Arrange
        federateWithFakeNode();
        final List<String> errorsBefore = serverLogLinesContaining(XMPP1_DOMAIN, ERROR_IN_LOG);

        // Act
        sendMessageFromAuthorWhoIsNotAnOccupant();
        final Optional<String> error = awaitNewServerLogLine(XMPP1_DOMAIN, errorsBefore, ERROR_WINDOW, ERROR_IN_LOG);
        final List<String> errors = newServerLogLines(XMPP1_DOMAIN, ERROR_IN_LOG, errorsBefore);

        // Assert
        Assertions.assertTrue(error.isEmpty(), "The first server logged " + errors.size() + " line(s) at level ERROR while it handled "
                + "a message from a room on another server that muc2 permits to join it, naming, as its author, someone who is not in "
                + "the room: " + errors + ".");
    }

    /**
     * Has the fake node send, from the permitted room, a message that names an author who is not in muc2, and waits
     * until the first server's log shows that it has handled it (a line that holds the message's body).
     *
     * @return the body of the message
     */
    private String sendMessageFromAuthorWhoIsNotAnOccupant() throws Exception {
        final String ghostNickname = "ghost-" + shortId();
        final String forged = prefix + "forged-as-" + ghostNickname;
        node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, ghostNickname, "ghost@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake", forged);
        Assertions.assertTrue(awaitNewServerLogLine(XMPP1_DOMAIN, List.of(), SERVER_LOG_TIMEOUT, forged).isPresent(),
                "The first server's log did not show, within " + SERVER_LOG_TIMEOUT.toSeconds() + " seconds, that it had received the "
                + "message from an author who is not an occupant, so the test could not show anything.");
        return forged;
    }

    // --- Moderator and owner standing claimed by a joining room ---------------------------------------------------

    /**
     * user3, whom the permitted room announced as a moderator and owner of muc2, cannot kick user2, a local occupant of
     * muc2, from their own client. A genuine owner of muc2 can kick an occupant.
     */
    @Test
    @Tag("fmuc-R39")
    void occupantClaimedAsModeratorByJoiningRoomCannotKickLocalOccupant() throws Exception {
        // Arrange
        final Claimed claimed = claimStanding();
        final Occupant target = claimed.scene().observer();
        claimed.owner().room.kickParticipant(Resourcepart.from(claimed.controlTarget().nickname), "control");
        Assertions.assertTrue(await(() -> !claimed.controlTarget().room.isJoined(), DELIVERY_TIMEOUT),
                "A genuine owner of muc2 could not kick " + claimed.controlTarget().nickname + ", so the test could not show anything.");

        // Act
        final Instant sent = Instant.now();
        final String answer = answerTo(() -> claimed.claimantsMuc2().kickParticipant(Resourcepart.from(target.nickname), "claimed moderator"));
        final boolean kicked = await(() -> !target.room.isJoined(), absenceWindowFrom(sent));
        logger.info("Observed: muc2 answered the kick by {} with {}; {} {} kicked.", claimed.claimedNickname(), answer, target.nickname, kicked ? "was" : "was not");

        // Assert
        Assertions.assertFalse(kicked, claimedContext(claimed) + "kicked " + target.nickname + ", a user of muc2, from muc2 (muc2 answered "
                + answer + ").");
    }

    /**
     * user3, whom the permitted room announced as a moderator and owner of muc2, cannot revoke the voice of user2, a
     * local occupant of muc2, from their own client. A genuine owner of muc2 can revoke an occupant's voice.
     */
    @Test
    @Tag("fmuc-R39")
    void occupantClaimedAsModeratorByJoiningRoomCannotRevokeVoiceOfLocalOccupant() throws Exception {
        // Arrange
        final Claimed claimed = claimStanding();
        final Occupant target = claimed.scene().observer();
        final Occupant watcher = claimed.scene().member();
        claimed.owner().room.revokeVoice(Resourcepart.from(claimed.controlTarget().nickname));
        Assertions.assertTrue(await(() -> roleSeen(watcher, claimed.controlTarget().nickname) == MUCRole.visitor, DELIVERY_TIMEOUT),
                "A genuine owner of muc2 could not revoke the voice of " + claimed.controlTarget().nickname + ", so the test could not show anything.");
        Assertions.assertEquals(MUCRole.participant, roleSeen(watcher, target.nickname),
                target.nickname + " was not a participant of muc2 to begin with, so the test could not show anything.");

        // Act
        final Instant sent = Instant.now();
        final String answer = answerTo(() -> claimed.claimantsMuc2().revokeVoice(Resourcepart.from(target.nickname)));
        final boolean revoked = await(() -> roleSeen(watcher, target.nickname) == MUCRole.visitor, absenceWindowFrom(sent));
        if (revoked) {
            undo.add(() -> claimed.owner().room.grantVoice(Resourcepart.from(target.nickname)));
        }
        logger.info("Observed: muc2 answered the revocation of voice by {} with {}; {} was shown with role {}.", claimed.claimedNickname(),
                answer, target.nickname, roleSeen(watcher, target.nickname));

        // Assert
        Assertions.assertFalse(revoked, claimedContext(claimed) + "revoked the voice of " + target.nickname + ", a user of muc2, who "
                + "was then shown as a visitor (muc2 answered " + answer + ").");
    }

    /**
     * user3, whom the permitted room announced as a moderator and owner of muc2, cannot make an address a member of muc2
     * (an affiliation, which muc2 keeps) from their own client. A genuine owner of muc2 can.
     */
    @Test
    @Tag("fmuc-R39")
    void occupantClaimedAsOwnerByJoiningRoomCannotGrantMembership() throws Exception {
        // Arrange
        final Claimed claimed = claimStanding();
        final Jid control = JidCreate.bareFrom("fmuc-control-member-" + shortId() + "@" + XMPP2_DOMAIN);
        final Jid target = JidCreate.bareFrom("fmuc-claimed-member-" + shortId() + "@" + XMPP2_DOMAIN);
        undo.add(() -> revokeMembershipIfGranted(claimed.owner(), control));
        undo.add(() -> revokeMembershipIfGranted(claimed.owner(), target));
        claimed.owner().room.grantMembership(control);
        Assertions.assertTrue(members(claimed.owner()).contains(control),
                "A genuine owner of muc2 could not make " + control + " a member of muc2, so the test could not show anything.");

        // Act
        final Instant sent = Instant.now();
        final String answer = answerTo(() -> claimed.claimantsMuc2().grantMembership(target));
        boolean granted = false;
        while (!granted && !absenceWindowFrom(sent).isZero()) {
            granted = members(claimed.owner()).contains(target);
            Thread.sleep(PROBE_INTERVAL.toMillis());
        }
        logger.info("Observed: muc2 answered {}'s request to make {} a member with {}; members now: {}.", claimed.claimedNickname(),
                target, answer, members(claimed.owner()));

        // Assert
        Assertions.assertFalse(granted, claimedContext(claimed) + "made " + target + " a member of muc2, which muc2 keeps (muc2 answered "
                + answer + ").");
    }

    /**
     * user3, whom the permitted room announced as a moderator and owner of muc2, cannot change the configuration of
     * muc2 (its description) from their own client. A genuine owner of muc2 can.
     *
     * Destroying the room is the other action that only an owner may take, and Openfire checks it in the same place
     * (IQOwnerHandler.handleIQ, before it looks at what is asked); it is not tested, as a destroyed room could not be put
     * back as fmuc.sql sets it up.
     */
    @Test
    @Tag("fmuc-R39")
    void occupantClaimedAsOwnerByJoiningRoomCannotChangeRoomConfiguration() throws Exception {
        // Arrange
        final Claimed claimed = claimStanding();
        final String original = description(claimed.owner());
        undo.add(() -> {
            if (!original.equals(description(claimed.owner()))) {
                changeDescription(claimed.owner().connection, original);
            }
        });
        final String control = prefix + "description-set-by-an-owner";
        changeDescription(claimed.owner().connection, control);
        Assertions.assertEquals(control, description(claimed.owner()),
                "A genuine owner of muc2 could not change its description, so the test could not show anything.");

        // Act
        final String claimedDescription = prefix + "description-set-by-a-claimed-owner";
        final Instant sent = Instant.now();
        final String answer = answerTo(() -> changeDescription(claimed.claimant(), claimedDescription));
        boolean changed = false;
        while (!changed && !absenceWindowFrom(sent).isZero()) {
            changed = claimedDescription.equals(description(claimed.owner()));
            Thread.sleep(PROBE_INTERVAL.toMillis());
        }
        logger.info("Observed: muc2 answered {}'s change of its description with {}; the description is now '{}'.", claimed.claimedNickname(),
                answer, description(claimed.owner()));

        // Assert
        Assertions.assertFalse(changed, claimedContext(claimed) + "changed the description of muc2 (muc2 answered " + answer + ").");
    }

    /**
     * In muc2, where only moderators may change the subject, user3, whom the permitted room announced as a moderator and
     * owner of muc2, cannot change the subject from their own client. A genuine owner of muc2 can.
     */
    @Test
    @Tag("fmuc-R39")
    void occupantClaimedAsModeratorByJoiningRoomCannotChangeSubject() throws Exception {
        // Arrange
        final Claimed claimed = claimStanding();
        final Occupant watcher = claimed.scene().observer();
        requireOnlyModeratorsMayChangeSubject(claimed.owner());
        final String control = prefix + "subject-set-by-an-owner";
        claimed.owner().room.changeSubject(control);
        Assertions.assertTrue(watcher.awaitSubject(control, DELIVERY_TIMEOUT),
                "A genuine owner of muc2 could not change its subject, so the test could not show anything.");

        // Act
        final String subject = prefix + "subject-set-by-a-claimed-moderator";
        final Instant sent = Instant.now();
        claimed.claimant().sendStanza(claimed.claimant().getStanzaFactory().buildMessageStanza()
                .to(JidCreate.entityBareFrom(FEDERATED_ROOM_1)).ofType(Message.Type.groupchat).setSubject(subject).build());
        final boolean shown = watcher.awaitSubject(subject, absenceWindowFrom(sent));
        logger.info("Observed: after {}'s change of the subject, {} was shown the subject '{}'.", claimed.claimedNickname(),
                watcher.nickname, watcher.room.getSubject());

        // Assert
        Assertions.assertFalse(shown, claimedContext(claimed) + "changed the subject of muc2, in which only moderators may change it; "
                + watcher.nickname + " in muc2 was shown the new subject.");
    }

    /**
     * In muc2, where only moderators may change the subject, a subject change that the permitted room sends for one of
     * its occupants whom it announced as a participant (not a moderator) is not applied: the occupants of muc2 are not
     * shown the new subject. By the joining room's own account the author may not change the subject.
     */
    @Test
    @Tag("fmuc-R32")
    void subjectChangeFromParticipantOfJoiningRoomIsNotApplied() throws Exception {
        // Arrange
        final Scene scene = federateWithFakeNode();
        final NodeOccupant participant = nodeOccupants.get(0);
        requireOnlyModeratorsMayChangeSubject(scene.member());

        // Act
        final String subject = prefix + "subject-sent-for-a-participant-of-the-joining-room";
        final Instant sent = Instant.now();
        node.sendSubject(NODE_ROOM, FEDERATED_ROOM_1, participant.nickname(), participant.address(), subject);
        final boolean shownToObserver = scene.observer().awaitSubject(subject, absenceWindowFrom(sent));
        final boolean shownToPeer = scene.peer().awaitSubject(subject, absenceWindowFrom(sent));
        logger.info("Observed: after the subject change sent for {}, {} (muc2) was shown '{}' and {} (muc4) '{}'.", participant.nickname(),
                scene.observer().nickname, scene.observer().room.getSubject(), scene.peer().nickname, scene.peer().room.getSubject());

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(shownToObserver, scene.observer().nickname + " in muc2 on the first server was shown a new "
                        + "subject that a room on another server, which muc2 permits to join it, sent for " + participant.nickname()
                        + ", whom that room had announced as a participant, although only moderators may change the subject of muc2."),
                () -> Assertions.assertFalse(shownToPeer, scene.peer().nickname + " in muc4 on the second server was shown a new subject "
                        + "that a room on another server, which muc2 permits to join it, sent to muc2 for " + participant.nickname()
                        + ", whom that room had announced as a participant, although only moderators may change the subject of muc2."));
    }

    // --- Helpers ------------------------------------------------------------------------------------------------

    /**
     * Puts user1 and user2 in muc2 and user4 in muc4, waits until messages cross between the rooms in both directions,
     * and makes the permitted room on the fake node join muc2, with one occupant (a participant with no affiliation).
     */
    private Scene federateWithFakeNode() throws Exception {
        final Federated federated = federate();
        final Occupant member = federated.first();
        final Occupant peer = federated.second();
        final Occupant observer = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, FEDERATED_ROOM_1, USER_2 + "-" + shortId(),
                MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(observer.awaitOccupant(peer.nickname, true, DELIVERY_TIMEOUT),
                observer.nickname + " in muc2 did not see " + peer.nickname + " of muc4 in the room, so the test could not show anything.");

        node = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
        final NodeOccupant mallory = new NodeOccupant("mallory-" + shortId(), "mallory@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake");
        nodeOccupants.add(mallory);
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, mallory.nickname(), mallory.address(), MUCRole.participant.name(), MUCAffiliation.none.name());
        final Optional<FakeFmucNode.JoinResponse> response = node.awaitJoinResponse(NODE_ROOM, FEDERATED_ROOM_1, JOIN_RESPONSE_TIMEOUT);
        Assertions.assertTrue(response.isPresent(), "muc2 on the first server did not answer the request of " + FMUC_PERMITTED_PEER_ROOM
                + ", which it permits to join it, within " + JOIN_RESPONSE_TIMEOUT.toSeconds() + " seconds, so the test could not show anything.");
        Assertions.assertFalse(response.get().isRejected(), () -> "muc2 on the first server refused the request of "
                + FMUC_PERMITTED_PEER_ROOM + ", which its list of the rooms that may join it names (" + response.get().rejection().toXML()
                + "), so the test could not show anything.");
        Assertions.assertTrue(observer.awaitOccupant(mallory.nickname(), true, DELIVERY_TIMEOUT),
                observer.nickname + " in muc2 did not see " + mallory.nickname() + ", the occupant of the permitted room, so the test could not show anything.");
        logger.info("Observed: in answer to its request to join muc2, the fake node was sent {} occupant presence(s), {} history message(s) "
                        + "and a subject. The occupants' fmuc 'from' addresses: {}. The real addresses of the users, as their clients "
                        + "report them: {} = {}, {} = {}, {} = {}. Anonymity of the rooms (XEP-0045 disco#info features): muc2 {}, muc4 {}.",
                response.get().occupants().size(), response.get().history().size(), describeOccupantAddresses(response.get().occupants()),
                member.nickname, member.connection.getUser(), observer.nickname, observer.connection.getUser(),
                peer.nickname, peer.connection.getUser(), anonymity(member.connection, FEDERATED_ROOM_1), anonymity(peer.connection, FEDERATED_ROOM_2));
        return new Scene(member, observer, peer, response.get());
    }

    /**
     * The scene, plus the first server's administrator (a genuine owner of muc2) and a second connection of user1 in
     * muc2, for the owner to act on; and user3, connected to the second server, whose real address (as their client
     * reports it) the permitted room announces as an occupant of muc2 with the role moderator and the affiliation owner.
     * Waits until user2 in muc2 is shown that occupant.
     */
    private Claimed claimStanding() throws Exception {
        final Scene scene = federateWithFakeNode();
        final Occupant owner = joinAdmin();
        final Occupant controlTarget = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId() + "-control",
                MucEnterConfiguration.Builder::requestNoHistory);
        final AbstractXMPPConnection claimant = connect(XMPP2_PORT, XMPP2_DOMAIN, USER_3, PASSWORD);
        final MultiUserChat claimantsMuc2 = MultiUserChatManager.getInstanceFor(claimant).getMultiUserChat(JidCreate.entityBareFrom(FEDERATED_ROOM_1));

        final NodeOccupant boss = new NodeOccupant("boss-" + shortId(), claimant.getUser().toString());
        nodeOccupants.add(boss);
        // A further occupant of a room that has joined already: announced without the first-join marker.
        node.sendJoin(NODE_ROOM, FEDERATED_ROOM_1, boss.nickname(), boss.address(), MUCRole.moderator.name(), MUCAffiliation.owner.name(), "", false);
        Assertions.assertTrue(scene.observer().awaitOccupant(boss.nickname(), true, DELIVERY_TIMEOUT),
                scene.observer().nickname + " in muc2 was not shown " + boss.nickname() + ", whom the permitted room announced with "
                + claimant.getUser() + " as real address, so the test could not show anything.");
        final org.jivesoftware.smackx.muc.Occupant shown = scene.observer().room.getOccupant(scene.observer().occupantAddress(boss.nickname()));
        logger.info("Observed: {}, announced by the permitted room as moderator and owner with real address {}, is shown in muc2 with role {} and affiliation {}.",
                boss.nickname(), boss.address(), shown == null ? null : shown.getRole(), shown == null ? null : shown.getAffiliation());
        return new Claimed(scene, owner, controlTarget, claimant, claimantsMuc2, boss.nickname());
    }

    /**
     * Joins muc2 as the first server's administrator, who owns it in the seed data and so is a moderator in it.
     */
    private Occupant joinAdmin() throws Exception {
        return join(XMPP1_PORT, XMPP1_DOMAIN, ADMIN, ADMIN_PASSWORD, FEDERATED_ROOM_1, ADMIN + "-" + shortId(),
                MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * The start of a failure message about something that the user whose standing the permitted room claimed did.
     */
    private static String claimedContext(Claimed claimed) {
        return claimed.claimant().getUser() + ", a user of the second server who is in no room, but whom a room on another server "
                + "that muc2 permits to join it had announced as " + claimed.claimedNickname() + ", a moderator and owner of muc2, ";
    }

    /**
     * An action that the claimed moderator and owner attempts, which muc2 answers.
     */
    private interface Request {
        void send() throws Exception;
    }

    /**
     * Sends a request and describes muc2's answer: "a result", or the condition of the error, or that it gave none.
     */
    private static String answerTo(Request request) throws Exception {
        try {
            request.send();
            return "a result";
        } catch (XMPPException.XMPPErrorException e) {
            return "the error " + e.getStanzaError().getCondition();
        } catch (SmackException.NoResponseException e) {
            return "nothing";
        }
    }

    /**
     * The role with which a user's client shows an occupant of the room, or null if it does not show the occupant.
     */
    private static MUCRole roleSeen(Occupant viewer, String nickname) {
        try {
            final org.jivesoftware.smackx.muc.Occupant occupant = viewer.room.getOccupant(viewer.occupantAddress(nickname));
            return occupant == null ? null : occupant.getRole();
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * The members of muc2, as its owner reads them.
     */
    private static List<Jid> members(Occupant owner) throws Exception {
        return owner.room.getMembers().stream().map(Affiliate::getJid).collect(Collectors.toList());
    }

    private static void revokeMembershipIfGranted(Occupant owner, Jid jid) throws Exception {
        if (members(owner).contains(jid)) {
            owner.room.revokeMembership(jid);
        }
    }

    /**
     * The description of muc2, as a user reads it (service discovery, XEP-0045 muc#roominfo).
     */
    private static String description(Occupant reader) throws Exception {
        final RoomInfo info = MultiUserChatManager.getInstanceFor(reader.connection).getRoomInfo(JidCreate.entityBareFrom(FEDERATED_ROOM_1));
        return info.getDescription() == null ? "" : info.getDescription();
    }

    /**
     * Submits the configuration form of muc2 with its description, and only that, changed, as an owner's client would.
     */
    private static void changeDescription(AbstractXMPPConnection connection, String description) throws Exception {
        final MUCOwner request = new MUCOwner();
        request.setTo(JidCreate.entityBareFrom(FEDERATED_ROOM_1));
        request.setType(IQ.Type.set);
        request.addExtension(DataForm.builder(DataForm.Type.submit)
                .addField(FormField.hiddenBuilder(FormField.FORM_TYPE).setValue(ROOM_CONFIG_FORM_TYPE).build())
                .addField(FormField.textSingleBuilder(ROOM_DESCRIPTION_FIELD).setValue(description).build())
                .build());
        connection.sendIqRequestAndWaitForResponse(request);
    }

    /**
     * Checks that only moderators may change the subject of muc2, as in the seed data.
     */
    private static void requireOnlyModeratorsMayChangeSubject(Occupant reader) throws Exception {
        final RoomInfo info = MultiUserChatManager.getInstanceFor(reader.connection).getRoomInfo(JidCreate.entityBareFrom(FEDERATED_ROOM_1));
        Assertions.assertNotEquals(Boolean.TRUE, info.isSubjectModifiable(),
                "Occupants of muc2 who are not moderators may change its subject, so the test could not show anything.");
    }

    /**
     * Whether a room reports itself as non-anonymous or semi-anonymous (XEP-0045 disco#info features), for the record.
     */
    private static String anonymity(AbstractXMPPConnection connection, String room) {
        try {
            final EntityBareJid jid = JidCreate.entityBareFrom(room);
            final DiscoverInfo info = ServiceDiscoveryManager.getInstanceFor(connection).discoverInfo(jid);
            return info.containsFeature("muc_nonanonymous") ? "non-anonymous"
                    : info.containsFeature("muc_semianonymous") ? "semi-anonymous" : "neither feature";
        } catch (Exception e) {
            return "unknown (" + e + ")";
        }
    }

    /**
     * Whether a user was shown a message with the given body as sent by the occupant with the given nickname, waiting
     * for it up to the timeout.
     */
    private static boolean shownAs(Occupant viewer, String body, String nickname, Duration timeout) throws InterruptedException {
        final Optional<Message> message = viewer.awaitBody(body, timeout);
        return message.isPresent() && message.get().getFrom() != null
                && nickname.equals(message.get().getFrom().getResourceOrEmpty().toString());
    }

    /**
     * Whether, and as whom, a user was shown a message with the given body, for the record.
     */
    private static String describeShown(Occupant viewer, String body) {
        synchronized (viewer.received) {
            return viewer.received.stream()
                    .filter(message -> body.equals(message.getBody()))
                    .findFirst()
                    .map(message -> "as sent by '" + message.getFrom().getResourceOrEmpty() + "'")
                    .orElse("not at all");
        }
    }

    /**
     * The nickname and the fmuc 'from' address of each occupant presence, for the record.
     */
    private static String describeOccupantAddresses(List<Presence> occupants) {
        return occupants.stream()
                .map(presence -> presence.getFrom().getResourceOrEmpty() + " = " + FakeFmucNode.fmucFrom(presence))
                .collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * Undoes what the test changed, whether it passed or not: what it changed in muc2, then the fake node's occupants
     * leave muc2 and the node disconnects, the users leave, and federation of muc2 and muc4 is switched off and on
     * again, which clears what each server remembers of the test (such as the permitted room having joined muc2).
     */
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
                for (final NodeOccupant occupant : nodeOccupants) {
                    node.sendLeave(NODE_ROOM, FEDERATED_ROOM_1, occupant.nickname(), occupant.address());
                }
                final boolean left = node.await(FmucForgedSenderIT::isLeftNotice, LEFT_TIMEOUT).isPresent();
                logger.info("Observed: after the fake node's occupants left, muc2 {} that its room left the federation.", left ? "confirmed" : "did not confirm");
            }
        });
        attempt(problems, () -> {
            if (node != null) {
                node.close();
            }
        });
        node = null;
        nodeOccupants.clear();
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }

    private static boolean isLeftNotice(Stanza stanza) {
        return stanza instanceof Presence && stanza.toXML().toString().contains("<left");
    }


    /**
     * Stanzas that muc2 drops are logged as one warning for their sending domain, not one for each stanza, and not as
     * errors: after a minute in which the permitted room sent nothing to drop, five messages that name an author who
     * is not an occupant cause one line at level WARN from the FMUC code of the first server, and none at level ERROR.
     */
    @Test
    @Tag("fmuc-R72")
    void droppedStanzasAreLoggedAsOneWarningAMinuteForTheirDomain() throws Exception {
        // Arrange
        federateWithFakeNode();
        Thread.sleep(WARNING_INTERVAL.plusSeconds(1).toMillis());
        final List<String> warningsBefore = serverLogLinesContaining(XMPP1_DOMAIN, WARNING_IN_LOG);
        final List<String> errorsBefore = serverLogLinesContaining(XMPP1_DOMAIN, ERROR_IN_LOG);

        // Act
        for (int i = 0; i < 5; i++) {
            node.sendGroupchat(NODE_ROOM, FEDERATED_ROOM_1, "ghost-" + shortId(), "ghost@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/fake", prefix + "from-nobody-" + i);
        }
        Thread.sleep(ERROR_WINDOW.toMillis());
        final List<String> warnings = newServerLogLines(XMPP1_DOMAIN, WARNING_IN_LOG, warningsBefore).stream().filter(line -> line.contains(FMUC_IN_LOG)).toList();
        final List<String> errors = newServerLogLines(XMPP1_DOMAIN, ERROR_IN_LOG, errorsBefore);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertEquals(1, warnings.size(), "Five dropped stanzas of one sending domain, after a quiet minute, are logged as one warning: " + warnings),
                () -> Assertions.assertTrue(errors.isEmpty(), "A dropped stanza is not logged at level ERROR: " + errors));
    }
}

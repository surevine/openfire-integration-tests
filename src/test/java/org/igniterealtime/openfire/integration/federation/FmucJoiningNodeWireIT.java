package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smack.packet.StandardExtensionElement;
import org.jivesoftware.smack.packet.StanzaError;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.impl.JidCreate;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Wire-level tests of an Openfire room as the joining node of FMUC (XEP-0289, federated MUC): before each test, muc1
 * on the first server (which the other FMUC tests leave unfederated) is given a room of the fake FMUC node
 * ({@link FakeFmucNode}) as the room that it joins, in the admin console. A user who joins muc1 makes it ask that room
 * to join it, and the node answers as the test tells it to, and keeps exactly what muc1 sends, so that what muc1 sends
 * and does can be checked against the FMUC profile of Openfire (doc/plans/2026-11-28-fmuc-federated-muc-rework.md).
 *
 * The node's room is named after the run of the test, so that nothing an earlier test left behind can reach it.
 *
 * Each test is tagged with the rules that it proves ("fmuc-R7") and with rules that it cannot pass without. After each
 * test the users leave, muc1 is set back to not federated, and the node disconnects.
 */
@Tag("fmuc")
public class FmucJoiningNodeWireIT extends BaseFmucWireIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucJoiningNodeWireIT.class);

    private static final String ROOM = UNFEDERATED_ROOM_1;

    // The occupants that the node's room has, in its answers and afterwards.
    private static final String BEN = "ben";
    private static final String CY = "cy";

    private String nodeRoom;
    private String nodeRoomAddress;
    private String benUser;
    private String cyUser;
    private FakeFmucNode.JoinedRoom joined;
    private final List<Step> undo = new ArrayList<>();

    @BeforeEach
    void federateWithNode() throws Exception {
        if (!isFmuc()) {
            return;
        }
        connectNode();
        nodeRoom = "joined-" + shortId();
        nodeRoomAddress = node.room(nodeRoom);
        benUser = "ben@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk";
        cyUser = "cy@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/phone";
        joined = node.playJoinedRoom(nodeRoom);
        CONSOLE_1.setRoomFederation(ROOM, true, nodeRoomAddress);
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
        attempt(problems, this::leaveAll);
        attempt(problems, () -> CONSOLE_1.setRoomFederation(ROOM, false, null));
        attempt(problems, this::closeNode);
        throwIfAny(problems);
    }

    // --- Helpers ----------------------------------------------------------------------------------------------------

    private Occupant joinRoom(String user) throws Exception {
        return join(XMPP1_PORT, XMPP1_DOMAIN, user, PASSWORD, ROOM, user + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * user1 joins muc1, the node answers with Ben (and whatever else the test put in the script), and the join is
     * complete once user1 sees Ben.
     */
    private Occupant federateWithJoinedRoom() throws Exception {
        joined.occupant(BEN, benUser, "moderator", "owner", "<status>In a meeting</status>");
        final Occupant ada = joinRoom(USER_1);
        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not ask the node's room to join it when " + ada.nickname
                + " joined, so the test could not show anything. The node received: " + received());
        Assertions.assertTrue(ada.awaitOccupant(BEN, true, DELIVERY_TIMEOUT), ada.nickname + " did not see the occupant of the node's room after the "
                + "node answered the join request, so the test could not show anything. The node received: " + received());
        return ada;
    }

    private String received() {
        return FakeFmucNode.describe(node.received());
    }

    private List<Stanza> fromRoom() {
        return node.receivedFrom(ROOM, nodeRoom);
    }

    private Presence request(int index) {
        return joined.joinRequests().get(index);
    }

    /**
     * Sends, as the node's room, the subject that completes a join answer (for a script that left the answer open).
     */
    private void completeAnswer(String subject) throws Exception {
        node.sendRaw("<message type='groupchat' from='" + nodeRoomAddress + "' to='" + ROOM + "'><subject>" + subject + "</subject>"
                + "<delay xmlns='urn:xmpp:delay' from='" + nodeRoomAddress + "' stamp='" + FakeFmucNode.stamp(Instant.now().minusSeconds(600)) + "'/>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + nodeRoomAddress + "' sync_stamp='" + FakeFmucNode.stamp(Instant.now().minusSeconds(600)) + "'/></message>");
    }

    // --- R6 to R8: when a federation starts, and the join request ----------------------------------------------------

    @Test
    @Tag("fmuc-R6")
    void emptyRoomSendsNothingAndTheFirstUserStartsTheFederation() throws Exception {
        Thread.sleep(QUIET.toMillis());
        // Only what the room sends counts: the node's own server asks every component what it is.
        final int whileEmpty = fromRoom().size();

        final Occupant ada = joinRoom(USER_1);
        final boolean asked = joined.awaitJoinRequests(1, WIRE_TIMEOUT);
        joinRoom(USER_2);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertEquals(0, whileEmpty, "A room with an outbound peer and no occupant sends nothing: " + FakeFmucNode.describe(fromRoom())),
                () -> Assertions.assertTrue(asked, "The room starts a federation when its first user joins: " + received()),
                () -> Assertions.assertEquals(1, joined.joinRequests().size(), "One join request is sent: a second user who joins does not cause another: " + FakeFmucNode.describe(joined.joinRequests())),
                () -> Assertions.assertEquals(ada.nickname, nicknameOf(request(0)), "The request is for the first user."));
    }

    @Test
    @Tag("fmuc-R7")
    void joinRequestIsTheUsersOwnPresenceWithTheMarker() throws Exception {
        final String status = prefix + "set-before-joining";

        final Occupant ada = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, ROOM, USER_1 + "-" + shortId(),
                enter -> enter.requestNoHistory().withPresence(presence -> presence.setMode(Presence.Mode.away).setStatus(status)));

        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not send a join request: " + received());
        final Presence request = request(0);
        Assertions.assertAll(
                () -> Assertions.assertEquals(ROOM + "/" + ada.nickname, request.getFrom().toString(), "A join request comes from the occupant's address in the joining room."),
                () -> Assertions.assertEquals(nodeRoomAddress + "/" + ada.nickname, request.getTo().toString(), "A join request goes to the same nickname in the peer room."),
                () -> Assertions.assertTrue(FakeFmucNode.isJoinRequest(request), "A join request carries the 'muc' element: " + FakeFmucNode.xml(request)),
                () -> Assertions.assertEquals(ada.connection.getUser().toString(), FakeFmucNode.fmucFrom(request), "Its fmuc element names the user's real address."),
                () -> Assertions.assertEquals("true", FakeFmucNode.fmucAttribute(request, "initial"), "It carries the first-join marker."),
                () -> Assertions.assertTrue(FakeFmucNode.xml(request).contains(status), "It is the user's own presence, with the status they joined with: " + FakeFmucNode.xml(request)),
                () -> Assertions.assertNotNull(FakeFmucNode.attributeOf(request, "item", "role"), "It carries the 'muc#user' item with the user's role."),
                () -> Assertions.assertTrue(isHistoryLimit(FakeFmucNode.attributeOf(request, "history", "maxstanzas")), "It carries a 'history' element whose 'maxstanzas' is the number of messages the room's history keeps (0 to 1000): " + FakeFmucNode.xml(request)),
                () -> Assertions.assertNull(FakeFmucNode.attributeOf(request, "history", "since"), "A room that has not joined that node before sends no 'since'."));
    }

    /**
     * A presence extension that the conference service of the first server is set, on its FMUC settings page, to leave
     * out of what its rooms relay, is absent from the join request that muc1 sends; an extension that is not listed is
     * relayed as before (R85, set through the page of R86).
     */
    @Test
    @Tag("fmuc-R85")
    @Tag("fmuc-R86")
    void listedPresenceExtensionIsLeftOutOfWhatTheRoomRelays() throws Exception {
        final String stripped = "urn:example:fmuc:left-out";
        final String kept = "urn:example:fmuc:relayed";
        final AdminConsole.SaveResult saved = CONSOLE_1.saveServiceFederation("conference", Map.of(), stripped);
        undo.add(() -> CONSOLE_1.saveServiceFederation("conference", Map.of(), ""));
        Assertions.assertTrue(saved.saved(), "The FMUC settings page of the service did not save the list of presence extensions, so the test could not show anything: " + saved.pageText());

        join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, ROOM, USER_1 + "-" + shortId(),
                enter -> enter.requestNoHistory().withPresence(presence -> presence
                        .addExtension(StandardExtensionElement.builder("payload", stripped).build())
                        .addExtension(StandardExtensionElement.builder("payload", kept).build())));

        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not send a join request: " + received());
        final String request = FakeFmucNode.xml(request(0));
        Assertions.assertAll(
                () -> Assertions.assertFalse(request.contains(stripped), "The extension that the service's setting lists is left out of the presence relayed to the peer: " + request),
                () -> Assertions.assertTrue(request.contains(kept), "An extension that the setting does not list is relayed: " + request),
                () -> Assertions.assertTrue(FakeFmucNode.isJoinRequest(request(0)), "The room's own elements are relayed whatever the setting lists: " + request));
    }

    private static boolean isHistoryLimit(final String maxstanzas) {
        if (maxstanzas == null || !maxstanzas.matches("\\d{1,4}")) {
            return false;
        }
        return Integer.parseInt(maxstanzas) <= 1000;
    }

    @Test
    @Tag("fmuc-R7")
    @Tag("fmuc-needs-R26")
    void joinRequestCarriesTheTimeItWasAccepted() throws Exception {
        final Instant before = Instant.now().minusSeconds(2);

        joinRoom(USER_1);

        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not send a join request: " + received());
        final String stamp = FakeFmucNode.fmucAttribute(request(0), "sync_stamp");
        Assertions.assertNotNull(stamp, "A join request carries sync_stamp: " + FakeFmucNode.xml(request(0)));
        Assertions.assertTrue(isBetween(stamp, before, Instant.now().plusSeconds(2)), "sync_stamp is the time the room accepted the presence: " + stamp);
    }

    @Test
    @Tag("fmuc-R8")
    void localJoinDoesNotWaitForAPeerThatDoesNotAnswer() throws Exception {
        joined.silent();
        final Instant start = Instant.now();

        final Occupant ada = joinRoom(USER_1);
        final Duration took = Duration.between(start, Instant.now());
        final String body = prefix + "said-while-the-peer-is-silent";
        ada.room.sendMessage(body);

        Assertions.assertAll(
                () -> Assertions.assertTrue(took.compareTo(JOIN_TIMEOUT.minusSeconds(3)) < 0, "A user who joins is admitted at once, whatever the state of the federation, but the join took " + took.toMillis() + " ms."),
                () -> Assertions.assertTrue(ada.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The room works as an ordinary room while the peer does not answer."),
                () -> Assertions.assertTrue(ada.errors.isEmpty(), "The user is told nothing: " + ada.describeErrors()));
    }

    // --- R10 to R12, R34, R36: the answer ---------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R10")
    @Tag("fmuc-R11")
    void answerIsAppliedAndNothingOfItGoesBack() throws Exception {
        joined.occupant(CY, cyUser, "participant", "none", "");
        final Occupant ada = federateWithJoinedRoom();
        Thread.sleep(QUIET.toMillis());

        final List<Stanza> sentBack = fromRoom().stream().filter(stanza -> benUser.equals(FakeFmucNode.fmucFrom(stanza)) || cyUser.equals(FakeFmucNode.fmucFrom(stanza))).toList();
        Assertions.assertAll(
                () -> Assertions.assertTrue(ada.awaitOccupant(CY, true, DELIVERY_TIMEOUT), "Every occupant of the answer is admitted. Occupants seen: " + ada.describeOccupants()),
                () -> Assertions.assertTrue(ada.awaitOccupantPresence(BEN, presence -> "In a meeting".equals(presence.getStatus()), DELIVERY_TIMEOUT), "An occupant of the answer is shown with its current presence. Presences seen: " + ada.describePresencesOf(BEN)),
                () -> Assertions.assertTrue(sentBack.isEmpty(), "The joining node does not send the traffic generated by the answer back to the joined room: " + FakeFmucNode.describe(sentBack)),
                () -> Assertions.assertTrue(ada.presences.stream().noneMatch(presence -> presence.toXML().toString().contains(FakeFmucNode.FMUC_NAMESPACE)), "The fmuc payloads are not passed through to local clients."));
    }

    @Test
    @Tag("fmuc-R34")
    @Tag("fmuc-R36")
    void subjectAndHistoryOfTheAnswerReachTheUserWhoseJoinStartedTheFederation() throws Exception {
        final String subject = prefix + "subject-of-the-joined-room";
        final String said = prefix + "said-before-the-join";
        joined.subject(subject, Instant.now().minusSeconds(3600));
        joined.history(BEN, benUser, "h-" + shortId(), said, UUID.randomUUID().toString(), Instant.now().minusSeconds(120));

        final Occupant ada = federateWithJoinedRoom();
        final Optional<Message> history = ada.awaitBody(said, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(ada.awaitSubject(subject, DELIVERY_TIMEOUT), "The joining node adopts the subject of the joined node. Subjects seen: " + ada.describeSubjects()),
                () -> Assertions.assertTrue(history.isPresent(), "Each history message of the answer is delivered to every local occupant present."),
                () -> Assertions.assertEquals(BEN, history.map(BaseFmucWireIT::nicknameOf).orElse(null), "It is delivered as coming from its author's nickname."),
                () -> Assertions.assertNotNull(history.map(message -> message.getExtensionElement("delay", "urn:xmpp:delay")).orElse(null), "It is delivered as a delayed message."),
                () -> Assertions.assertEquals(1, timesReceived(ada, said), "It is delivered once."));
    }

    @Test
    @Tag("fmuc-R12")
    @Tag("fmuc-R76")
    void whatHappensDuringAJoinIsHeldAndThePeerIsCaughtUpAfterwards() throws Exception {
        joined.silent();
        final Occupant ada = joinRoom(USER_1);
        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not send a join request: " + received());
        final Occupant bea = joinRoom(USER_2);
        final String live = prefix + "said-in-the-joined-room-during-the-join";

        // The answer arrives piece by piece, with live traffic of the joined room in between.
        node.sendPresence(nodeRoom, ROOM, BEN, benUser, "participant", "none", "", benUser);
        node.sendMessagesToBareAddress(true);
        node.sendGroupchat(nodeRoom, ROOM, BEN, benUser, live);
        Thread.sleep(QUIET.toMillis());
        final boolean shownBeforeCompletion = ada.seesOccupant(BEN) || ada.hasBody(live);
        final List<Stanza> sentBeforeCompletion = fromRoom().stream().filter(stanza -> !FakeFmucNode.isJoinRequest(stanza)).toList();
        completeAnswer("");

        final Optional<Stanza> catchUp = awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT);
        Assertions.assertAll(
                () -> Assertions.assertFalse(shownBeforeCompletion, "Nothing of a pending answer, and no live traffic of the peer, is shown to occupants before the join completes."),
                () -> Assertions.assertTrue(sentBeforeCompletion.isEmpty(), "While a join is in progress nothing but the join request is sent to the peer: " + FakeFmucNode.describe(sentBeforeCompletion)),
                () -> Assertions.assertTrue(ada.awaitOccupant(BEN, true, DELIVERY_TIMEOUT), "The answer is applied once its subject has arrived."),
                () -> Assertions.assertTrue(ada.awaitBody(live, DELIVERY_TIMEOUT).isPresent(), "A live message that arrived during the join is handled once the answer is applied."),
                () -> Assertions.assertTrue(catchUp.isPresent(), "Straight after the join, the joining node sends the presence of its other occupant: " + received()),
                () -> Assertions.assertEquals(nodeRoomAddress + "/" + bea.nickname, catchUp.map(stanza -> stanza.getTo().toString()).orElse(null), "A joining node sends an occupant's presence to that nickname in the joined room."),
                () -> Assertions.assertTrue(receivedFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, ada.nickname) && !FakeFmucNode.isJoinRequest(stanza)).isEmpty(), "The occupant of the request, announced by the request, is not announced again: " + received()));
    }

    // --- R13, R14, R79: refusal, silence, retry, limits -------------------------------------------------------------

    @Test
    @Tag("fmuc-R13")
    @Tag("fmuc-R14")
    void refusedRoomTellsItsUsersNothingAndTriesAgain() throws Exception {
        joined.refuse("This room does not permit you to join it.");

        final Occupant ada = joinRoom(USER_1);
        final boolean first = joined.awaitJoinRequests(1, WIRE_TIMEOUT);
        final Instant refusedAt = Instant.now();
        final boolean second = joined.awaitJoinRequests(2, RETRY_INITIAL.plus(WIRE_TIMEOUT));
        final Duration firstInterval = Duration.between(refusedAt, Instant.now());
        final boolean third = joined.awaitJoinRequests(3, RETRY_INITIAL.multipliedBy(2).plus(WIRE_TIMEOUT));
        final String body = prefix + "said-in-a-refused-room";
        ada.room.sendMessage(body);

        Assertions.assertAll(
                () -> Assertions.assertTrue(first && second && third, "After a refusal the room tries again, and again: " + FakeFmucNode.describe(joined.joinRequests())),
                () -> Assertions.assertTrue(firstInterval.compareTo(RETRY_INITIAL.minusMillis(500)) >= 0, "It waits for the initial retry interval (" + RETRY_INITIAL.toSeconds() + " s) first, but tried again after " + firstInterval.toMillis() + " ms."),
                () -> Assertions.assertEquals("true", joined.joinRequests().size() < 2 ? null : FakeFmucNode.fmucAttribute(request(1), "initial"), "Every join request carries the first-join marker."),
                () -> Assertions.assertTrue(ada.room.isJoined() && ada.awaitBody(body, DELIVERY_TIMEOUT).isPresent(), "The room works as an ordinary room."),
                () -> Assertions.assertTrue(ada.errors.isEmpty(), "Its users are told nothing: " + ada.describeErrors()));
    }

    @Test
    @Tag("fmuc-R13")
    @Tag("fmuc-R10")
    void answerThatNeverCompletesIsDiscardedAndTheJoinIsTriedAgain() throws Exception {
        joined.neverCompleting().occupant(BEN, benUser, "participant", "none", "");

        final Occupant ada = joinRoom(USER_1);
        final boolean first = joined.awaitJoinRequests(1, WIRE_TIMEOUT);
        final boolean second = joined.awaitJoinRequests(2, JOIN_TIMEOUT.plus(RETRY_INITIAL).plus(WIRE_TIMEOUT));

        Assertions.assertAll(
                () -> Assertions.assertTrue(first && second, "Without a complete answer within the join timeout (" + JOIN_TIMEOUT.toSeconds() + " s) the join has failed and is tried again: " + FakeFmucNode.describe(joined.joinRequests())),
                () -> Assertions.assertFalse(ada.seesOccupant(BEN), "An answer that does not complete is discarded: its occupants are not shown."));
    }

    private static final String OCCUPANT_LIMIT_PROPERTY = "xmpp.muc.room.fmuc.max-occupants-per-node";
    private static final int OCCUPANT_LIMIT = 50;

    @Test
    @Tag("fmuc-R79")
    void answerWithMoreOccupantsThanTheLimitFailsTheJoin() throws Exception {
        // There is no limit by default; the test sets one, and restores the default (0, no limit) afterwards.
        CONSOLE_1.setSystemProperty(OCCUPANT_LIMIT_PROPERTY, Integer.toString(OCCUPANT_LIMIT));
        undo.add(() -> CONSOLE_1.setSystemProperty(OCCUPANT_LIMIT_PROPERTY, "0"));
        joined.silent();
        final Occupant ada = joinRoom(USER_1);
        Assertions.assertTrue(joined.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not send a join request: " + received());

        for (int i = 0; i < OCCUPANT_LIMIT + 1; i++) {
            node.sendPresence(nodeRoom, ROOM, "guest-" + i, "guest-" + i + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/x", "participant", "none", "", null);
        }
        completeAnswer("");
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertFalse(ada.seesOccupant("guest-0"), "A pending answer that grows beyond the configured limit of " + OCCUPANT_LIMIT + " presences is discarded: none of its occupants is shown. Occupants seen: " + ada.room.getOccupantsCount()),
                () -> Assertions.assertTrue(joined.awaitJoinRequests(2, JOIN_TIMEOUT.plus(WIRE_TIMEOUT)), "The join has failed, so it is tried again: " + joined.joinRequests().size() + " request(s)."));
    }

    // --- R17 to R21: presence -----------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R17")
    @Tag("fmuc-R19")
    @Tag("fmuc-R20")
    @Tag("fmuc-R21")
    void joinUpdateNicknameChangeAndLeaveOfALocalUserAreSentToTheJoinedRoom() throws Exception {
        federateWithJoinedRoom();
        node.forgetReceived();
        final String status = prefix + "set-before-joining";

        final Occupant bea = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, ROOM, USER_2 + "-" + shortId(),
                enter -> enter.requestNoHistory().withPresence(presence -> presence.setMode(Presence.Mode.away).setStatus(status)));
        final Optional<Stanza> joinPresence = awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());
        final List<Stanza> joinPresences = receivedFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname));
        node.forgetReceived();
        final String changed = prefix + "changed";
        bea.room.changeAvailabilityStatus(changed, Presence.Mode.dnd);
        final Optional<Stanza> update = awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname) && FakeFmucNode.xml(stanza).contains(changed), WIRE_TIMEOUT);
        node.forgetReceived();
        final String renamed = "renamed-" + shortId();
        bea.room.changeNickname(Resourcepart.from(renamed));
        final Optional<Stanza> oldNickname = awaitFrom(ROOM, stanza -> isUnavailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT);
        final Optional<Stanza> newNickname = awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, renamed), WIRE_TIMEOUT);
        node.forgetReceived();
        // The leave is sent as a stanza: Smack no longer regards its user as joined once the nickname has changed
        // (MultiUserChat.leave throws MucNotJoinedException), although the room does.
        bea.connection.sendStanza(bea.connection.getStanzaFactory().buildPresenceStanza().ofType(Presence.Type.unavailable)
                .to(JidCreate.entityFullFrom(ROOM + "/" + renamed)).build());
        final Optional<Stanza> leave = awaitFrom(ROOM, stanza -> isUnavailablePresenceOf(stanza, renamed), WIRE_TIMEOUT);

        Assertions.assertTrue(joinPresence.isPresent() && update.isPresent() && oldNickname.isPresent() && newNickname.isPresent() && leave.isPresent(),
                "The join, the update, the two presences of the nickname change and the leave of a local user are each sent to the joined room: join "
                + joinPresence.isPresent() + ", update " + update.isPresent() + ", old nickname " + oldNickname.isPresent() + ", new nickname " + newNickname.isPresent() + ", leave " + leave.isPresent());
        Assertions.assertAll(
                () -> Assertions.assertEquals(1, joinPresences.size(), "A join is sent once: " + FakeFmucNode.describe(joinPresences)),
                () -> Assertions.assertTrue(FakeFmucNode.xml(joinPresence.get()).contains(status), "The one presence of a join is the user's own, with the status set before joining: " + FakeFmucNode.xml(joinPresence.get())),
                () -> Assertions.assertFalse(FakeFmucNode.isJoinRequest(joinPresence.get()), "Only a join request carries the 'muc' element: " + FakeFmucNode.xml(joinPresence.get())),
                () -> Assertions.assertEquals(nodeRoomAddress + "/" + bea.nickname, joinPresence.get().getTo().toString(), "A joining node sends to the occupant's nickname in the joined room."),
                () -> Assertions.assertEquals(bea.connection.getUser().toString(), FakeFmucNode.fmucFrom(update.get()), "The fmuc element names the user's real address."),
                () -> Assertions.assertTrue(FakeFmucNode.xml(oldNickname.get()).contains("code='303'"), "The first presence of a nickname change carries status 303: " + FakeFmucNode.xml(oldNickname.get())),
                () -> Assertions.assertEquals(renamed, FakeFmucNode.attributeOf(oldNickname.get(), "item", "nick"), "It names the new nickname."),
                () -> Assertions.assertEquals("none", FakeFmucNode.attributeOf(leave.get(), "item", "role"), "A leave is an unavailable presence with role 'none'."));
    }

    @Test
    @Tag("fmuc-R18")
    void presenceOfTheJoinedRoomsOccupantsIsShownUpdatedAndRemoved() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        final String status = prefix + "joined-later";

        node.sendPresence(nodeRoom, ROOM, CY, cyUser, "participant", "none", "<show>away</show><status>" + status + "</status>", cyUser);
        final boolean joinedAway = ada.awaitOccupantPresence(CY, presence -> presence.getMode() == Presence.Mode.away && status.equals(presence.getStatus()), DELIVERY_TIMEOUT);
        final String changed = prefix + "changed";
        node.sendPresence(nodeRoom, ROOM, CY, cyUser, "participant", "none", "<show>dnd</show><status>" + changed + "</status>", cyUser);
        final boolean updated = ada.awaitOccupantPresence(CY, presence -> presence.getMode() == Presence.Mode.dnd && changed.equals(presence.getStatus()), DELIVERY_TIMEOUT);
        node.sendLeaveTo(nodeRoom, ROOM, CY, cyUser);
        final boolean left = ada.awaitOccupant(CY, false, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(joinedAway, "A later join in the joined room is shown with the presence it came with. Presences seen: " + ada.describePresencesOf(CY)),
                () -> Assertions.assertTrue(updated, "An update is shown. Presences seen: " + ada.describePresencesOf(CY)),
                () -> Assertions.assertTrue(left, "A leave is shown."));
    }

    // --- R25, R80: collisions -----------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R25")
    void localUserWhoseNicknameTheJoinedRoomRefusesIsRemovedWithAConflict() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        final Occupant bea = joinRoom(USER_2);
        Assertions.assertTrue(awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT).isPresent(), "The node was not sent the second user's join, so the test could not show anything: " + received());

        node.sendRaw("<presence type='error' from='" + nodeRoomAddress + "/" + bea.nickname + "' to='" + ROOM + "'>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + bea.connection.getUser() + "'/>"
                + "<error type='cancel'><conflict xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
        final boolean removed = ada.awaitOccupant(bea.nickname, false, DELIVERY_TIMEOUT);
        final boolean told = await(() -> bea.errors.stream().anyMatch(stanza -> stanza.getError() != null && stanza.getError().getCondition() == StanzaError.Condition.conflict), DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(removed, "A node that receives a collision for one of its own local occupants removes that occupant from the room."),
                () -> Assertions.assertTrue(told, "The occupant is told with the 'conflict' error that is used for a taken nickname. Errors received: " + bea.describeErrors()),
                () -> Assertions.assertTrue(ada.room.isJoined() && ada.seesOccupant(BEN), "The federation stands: the other user still sees the joined room's occupant."));
    }

    @Test
    @Tag("fmuc-R25")
    void collisionLongAfterTheLocalUserWasAnnouncedDoesNotRemoveThem() throws Exception {
        // Arrange: the second user was announced to the node more than the join timeout ago, and the link has worked
        // since (the node answers probes).
        final Occupant ada = federateWithJoinedRoom();
        final Occupant bea = joinRoom(USER_2);
        Assertions.assertTrue(awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT).isPresent(), "The node was not sent the second user's join, so the test could not show anything: " + received());
        Thread.sleep(JOIN_TIMEOUT.plusSeconds(2).toMillis());

        // Act: the node returns a collision that answers no open announcement.
        node.sendRaw("<presence type='error' from='" + nodeRoomAddress + "/" + bea.nickname + "' to='" + ROOM + "'>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + bea.connection.getUser() + "'/>"
                + "<error type='cancel'><conflict xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
        final boolean removed = ada.awaitOccupant(bea.nickname, false, QUIET);

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertFalse(removed, "A collision for a local user whose announcement the node had the join timeout to refuse does not remove them."),
                () -> Assertions.assertTrue(bea.room.isJoined(), "The user stays in the room."),
                () -> Assertions.assertTrue(ada.seesOccupant(BEN), "The federation stands: the other user still sees the joined room's occupant."));
    }

    @Test
    @Tag("fmuc-R80")
    void collisionForTheOnlyOccupantEndsTheFederationWithAnEndNotice() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.forgetReceived();

        node.sendRaw("<presence type='error' from='" + nodeRoomAddress + "/" + ada.nickname + "' to='" + ROOM + "'>"
                + "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='" + ada.connection.getUser() + "'/>"
                + "<error type='cancel'><conflict xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>");
        final Optional<Stanza> notice = awaitFrom(ROOM, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);
        final boolean told = await(() -> ada.errors.stream().anyMatch(stanza -> stanza.getError() != null && stanza.getError().getCondition() == StanzaError.Condition.conflict), DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(told, "The occupant of the join request, whose nickname the joined room refused, is removed with a 'conflict' error. Errors received: " + ada.describeErrors()),
                () -> Assertions.assertTrue(notice.isPresent(), "With no contributed occupant left, the joining node ends the federation with an end notice: " + received()),
                () -> Assertions.assertTrue(notice.map(stanza -> FakeFmucNode.hasFmucElement(stanza, "stop")).orElse(false), "The end notice carries 'stop'."));
    }

    // --- R26 to R28: messages -----------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R26")
    @Tag("fmuc-R28")
    void messageOfALocalUserIsSentToTheBareAddressOfTheJoinedRoom() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        final String body = prefix + "from-muc1";

        ada.room.sendMessage(body);
        final Optional<Stanza> sent = awaitFrom(ROOM, stanza -> isGroupchatWithBody(stanza, body), WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertTrue(sent.isPresent(), "A message of a local occupant is sent to the joined room: " + received());
        Assertions.assertAll(
                () -> Assertions.assertEquals(nodeRoomAddress, sent.get().getTo().toString(), "A message goes to the peer room's bare address, also from the joining node."),
                () -> Assertions.assertEquals(ROOM + "/" + ada.nickname, sent.get().getFrom().toString(), "A message comes from its author's occupant address."),
                () -> Assertions.assertEquals(ada.connection.getUser().toString(), FakeFmucNode.fmucFrom(sent.get()), "The fmuc element names the author's real address."),
                () -> Assertions.assertNotNull(FakeFmucNode.fmucAttribute(sent.get(), "sync_stamp"), "A message carries sync_stamp: " + FakeFmucNode.xml(sent.get())),
                () -> Assertions.assertTrue(isUuid(FakeFmucNode.fmucAttribute(sent.get(), "origin_id")), "A message carries its identity, a UUID, as origin_id: " + FakeFmucNode.xml(sent.get())),
                () -> Assertions.assertEquals(1, receivedFrom(ROOM, stanza -> isGroupchatWithBody(stanza, body)).size(), "A message is sent once."));
    }

    @Test
    @Tag("fmuc-R27")
    @Tag("fmuc-R28")
    void messageOfTheJoinedRoomIsDeliveredOnceHoweverOftenItArrives() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.sendMessagesToBareAddress(true);
        final String body = prefix + "from-the-joined-room";
        final String originId = UUID.randomUUID().toString();

        node.sendGroupchat(nodeRoom, ROOM, BEN, benUser, "id-" + originId, body, originId);
        node.sendGroupchat(nodeRoom, ROOM, BEN, benUser, "id-" + originId, body, originId);
        node.sendDelayed(nodeRoom, ROOM, BEN, benUser, "id-" + originId, body, originId, Instant.now().minusSeconds(1));
        final Optional<Message> delivered = ada.awaitBody(body, DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(delivered.isPresent(), "A message accepted from the joined room is delivered to local occupants."),
                () -> Assertions.assertEquals(ROOM + "/" + BEN, delivered.map(message -> message.getFrom().toString()).orElse(null), "It is delivered as coming from the author's occupant address in the local room."),
                () -> Assertions.assertEquals(1, timesReceived(ada, body), "The same message, arriving live, again and as history, is delivered once."),
                () -> Assertions.assertTrue(receivedFrom(ROOM, stanza -> isGroupchatWithBody(stanza, body)).isEmpty(), "It is not sent back to the room it came from: " + received()));
    }

    // --- R32, R33: subject ----------------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R32")
    @Tag("fmuc-R33")
    void subjectChangeOfAModeratorOfTheJoinedRoomIsAppliedUnlessAnOlderOneArrivesLater() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.sendMessagesToBareAddress(true);
        final String newer = prefix + "made-later";
        final String older = prefix + "made-earlier";
        final Instant now = Instant.now();

        node.sendSubject(nodeRoom, ROOM, BEN, benUser, newer, now);
        final boolean newerShown = ada.awaitSubject(newer, DELIVERY_TIMEOUT);
        node.sendSubject(nodeRoom, ROOM, BEN, benUser, older, now.minusSeconds(30));
        final boolean olderShown = ada.awaitSubject(older, QUIET);
        final Occupant later = joinRoom(USER_2);

        Assertions.assertAll(
                () -> Assertions.assertTrue(newerShown, "A subject change by an occupant whom the joined room announced as a moderator is shown. Subjects seen: " + ada.describeSubjects()),
                () -> Assertions.assertFalse(olderShown, "A live subject change is applied only if its time is later than that of the subject held."),
                () -> Assertions.assertTrue(later.awaitSubject(newer, DELIVERY_TIMEOUT), "A subject change accepted from a node is stored as the room's subject and sent to later joiners. Subjects seen: " + later.describeSubjects()));
    }

    // --- R50 to R53: ending ---------------------------------------------------------------------------------------------

    @Test
    @Tag("fmuc-R50")
    void lastUserLeavingSendsTheirLeaveAndEndsTheFederation() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.forgetReceived();

        ada.room.leave();
        final Optional<Stanza> leave = awaitFrom(ROOM, stanza -> isUnavailablePresenceOf(stanza, ada.nickname), WIRE_TIMEOUT);
        Thread.sleep(PROBE_INTERVAL_SETTING.plusSeconds(5).toMillis());
        final List<Stanza> afterwards = fromRoom().stream().filter(stanza -> leave.isEmpty() || stanza != leave.get()).toList();

        Assertions.assertAll(
                () -> Assertions.assertTrue(leave.isPresent(), "When its last occupant leaves, a joining node sends that leave: " + received()),
                () -> Assertions.assertEquals(nodeRoomAddress + "/" + ada.nickname, leave.map(stanza -> stanza.getTo().toString()).orElse(null), "The leave goes to the occupant's nickname in the joined room."),
                () -> Assertions.assertTrue(afterwards.isEmpty(), "It regards the federation as over: an empty room sends nothing more, no probe and no join request: " + FakeFmucNode.describe(afterwards)));
    }

    @Test
    @Tag("fmuc-R52")
    @Tag("fmuc-R53")
    @Tag("fmuc-R14")
    void endNoticeMakesTheJoiningRoomJoinAgainAndIsNotAnswered() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.forgetReceived();

        node.sendEndNotice(nodeRoom, ROOM, true);
        Thread.sleep(RETRY_INITIAL.minusMillis(700).toMillis());
        final List<Stanza> inReply = fromRoom();
        final boolean again = joined.awaitJoinRequests(2, RETRY_INITIAL.plus(WIRE_TIMEOUT));

        Assertions.assertAll(
                () -> Assertions.assertTrue(inReply.isEmpty(), "No stanza is sent in reply to an end notice: " + FakeFmucNode.describe(inReply)),
                () -> Assertions.assertTrue(again, "A joining node that still has an occupant joins again after the retry interval: " + received()),
                () -> Assertions.assertEquals("true", again ? FakeFmucNode.fmucAttribute(request(1), "initial") : null, "The new request carries the first-join marker."),
                () -> Assertions.assertTrue(ada.room.isJoined(), "Its own user stays in the room."));
    }

    @Test
    @Tag("fmuc-R51")
    void administratorsStopSendsTheLeavesAndThenAnEndNotice() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        final Occupant bea = joinRoom(USER_2);
        Assertions.assertTrue(awaitFrom(ROOM, stanza -> isAvailablePresenceOf(stanza, bea.nickname), WIRE_TIMEOUT).isPresent(), "The node was not sent the second user's join, so the test could not show anything: " + received());
        node.forgetReceived();

        CONSOLE_1.stopRoomFederation(ROOM, nodeRoomAddress);
        final Optional<Stanza> notice = awaitFrom(ROOM, FakeFmucNode::isEndNotice, WIRE_TIMEOUT);
        final boolean benRemoved = ada.awaitOccupant(BEN, false, DELIVERY_TIMEOUT);

        Assertions.assertTrue(notice.isPresent(), "A joining node that ends a federation sends an end notice: " + received());
        final List<Stanza> upToNotice = fromRoom().subList(0, fromRoom().indexOf(notice.get()));
        Assertions.assertAll(
                () -> Assertions.assertEquals(ROOM, notice.get().getFrom().toString(), "An end notice comes from the room's bare address."),
                () -> Assertions.assertEquals(nodeRoomAddress, notice.get().getTo().toString(), "An end notice goes to the peer room's bare address."),
                () -> Assertions.assertTrue(FakeFmucNode.hasFmucElement(notice.get(), "stop"), "Every end notice carries 'stop'."),
                () -> Assertions.assertFalse(FakeFmucNode.hasFmucElement(notice.get(), "left"), "'left' is what a joined node says."),
                () -> Assertions.assertTrue(upToNotice.stream().anyMatch(stanza -> isUnavailablePresenceOf(stanza, ada.nickname)) && upToNotice.stream().anyMatch(stanza -> isUnavailablePresenceOf(stanza, bea.nickname)),
                        "Before the end notice it sends an unavailable presence for each of its occupants: " + FakeFmucNode.describe(upToNotice)),
                () -> Assertions.assertTrue(benRemoved, "The other side's occupants are removed, which local occupants see as leaving."),
                () -> Assertions.assertTrue(ada.room.isJoined() && bea.room.isJoined(), "The room's own users stay."));
    }

    // --- R54 to R63, R78: the link, and joining again ---------------------------------------------------------------

    @Test
    @Tag("fmuc-R54")
    void probeFollowsWhatWasSentAndAnAnswerKeepsTheFederation() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.forgetReceived();

        ada.room.sendMessage(prefix + "followed-by-a-probe");
        final Optional<Stanza> probe = awaitFrom(ROOM, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT));
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(4).toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(probe.isPresent(), "A probe is sent once the confirmation delay has passed since a stanza was sent: " + received()),
                () -> Assertions.assertEquals(ROOM, probe.map(stanza -> stanza.getFrom().toString()).orElse(null), "A probe comes from the room's bare address."),
                () -> Assertions.assertEquals(nodeRoomAddress, probe.map(stanza -> stanza.getTo().toString()).orElse(null), "A probe goes to the peer room's bare address."),
                () -> Assertions.assertEquals(1, joined.joinRequests().size(), "A probe that is answered confirms the link: the room does not join again."));
    }

    @Test
    @Tag("fmuc-R55")
    @Tag("fmuc-R56")
    @Tag("fmuc-R57")
    @Tag("fmuc-R62")
    @Tag("fmuc-R63")
    @Tag("fmuc-R10")
    void unansweredProbeIsRepairedByAJoinThatOccupantsDoNotSee() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.sendMessagesToBareAddress(true);
        final String fromBen = prefix + "said-by-ben-before-the-failure";
        final Instant benSaidAt = Instant.now();
        node.sendGroupchat(nodeRoom, ROOM, BEN, benUser, fromBen);
        Assertions.assertTrue(ada.awaitBody(fromBen, DELIVERY_TIMEOUT).isPresent(), "The message of the joined room was not delivered, so the test could not show anything.");
        final int presencesBefore = ada.presences.size();

        // The failure: the node stops answering probes, and the room has something to confirm.
        node.answerPings(FakeFmucNode.PingAnswer.NONE);
        joined.silent();
        final String unconfirmed = prefix + "sent-but-never-confirmed";
        node.forgetReceived();
        ada.room.sendMessage(unconfirmed);
        Assertions.assertTrue(awaitFrom(ROOM, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT)).isPresent(), "No probe followed the message, so the test could not show anything: " + received());

        // The room finds out when the probe timeout passes. After the retry interval it probes the link that failed,
        // which the node now answers, and only then asks to join again; the node holds that request unanswered for now.
        node.forgetReceived();
        node.answerPings(FakeFmucNode.PingAnswer.RESULT);
        final boolean again = joined.awaitJoinRequests(2, PROBE_TIMEOUT.plus(RETRY_INITIAL).plus(WIRE_TIMEOUT));
        final boolean probedBeforeAsking = !receivedFrom(ROOM, FakeFmucNode::isPing).isEmpty();
        node.forgetReceived();
        final String during = prefix + "said-while-interrupted";
        ada.room.sendMessage(during);

        // The repair: the node answers that request, with the same occupant as before, within the link timeout of the
        // failure (which came about the retry interval before the request).
        joined.acceptAndAnswerLatest();
        final Optional<Stanza> resentUnconfirmed = awaitFrom(ROOM, stanza -> isGroupchatWithBody(stanza, unconfirmed), WIRE_TIMEOUT);
        final Optional<Stanza> resentDuring = awaitFrom(ROOM, stanza -> isGroupchatWithBody(stanza, during), WIRE_TIMEOUT);
        Thread.sleep(LINK_TIMEOUT.toMillis());

        Assertions.assertTrue(again, "A probe that is not answered within the probe timeout is a failure, after which a joining node joins again: " + received());
        final String since = FakeFmucNode.attributeOf(request(1), "history", "since");
        Assertions.assertAll(
                () -> Assertions.assertTrue(probedBeforeAsking, "A joining node probes a link that failed before it asks to join again, and asks once the probe is answered."),
                () -> Assertions.assertEquals("true", FakeFmucNode.fmucAttribute(request(1), "initial"), "The new join carries the first-join marker."),
                () -> Assertions.assertNotNull(since, "A join after an interrupted federation asks for the history since the latest timestamp received: " + FakeFmucNode.xml(request(1))),
                () -> Assertions.assertTrue(isBetween(since, benSaidAt.minusSeconds(65), benSaidAt.minusSeconds(55)), "'since' is the latest sync_stamp received from the node, less one minute, but was " + since + " for a latest stamp of about " + benSaidAt),
                () -> Assertions.assertTrue(ada.seesOccupant(BEN) && !sawLeaveSince(ada, BEN, presencesBefore), "The peer's occupant stayed listed throughout: the user saw no change."),
                () -> Assertions.assertTrue(ada.errors.isEmpty(), "The user received no error: " + ada.describeErrors()),
                () -> Assertions.assertTrue(resentUnconfirmed.isPresent() && resentDuring.isPresent(), "After the join completes, the joining node sends what the peer missed: what it had sent without confirmation, and what was said while interrupted: " + received()),
                () -> Assertions.assertNotNull(resentDuring.map(stanza -> FakeFmucNode.attributeOf(stanza, "delay", "stamp")).orElse(null), "They are sent with their original time as a delayed-delivery element."),
                () -> Assertions.assertTrue(resentDuring.map(stanza -> isUuid(FakeFmucNode.fmucAttribute(stanza, "origin_id"))).orElse(false), "They are sent with their identity."),
                () -> Assertions.assertTrue(receivedFrom(ROOM, stanza -> isGroupchatWithBody(stanza, fromBen)).isEmpty(), "A message that came from the peer is not sent back to it: " + received()));
    }

    @Test
    @Tag("fmuc-R59")
    @Tag("fmuc-R61")
    void occupantsOfAJoinedRoomThatStaysAwayAreRemovedWithStatus333WhenTheLinkTimeoutHasPassed() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.answerPings(FakeFmucNode.PingAnswer.NONE);
        joined.silent();
        ada.room.sendMessage(prefix + "before-the-failure");
        Assertions.assertTrue(awaitFrom(ROOM, FakeFmucNode::isPing, CONFIRM_DELAY.plus(WIRE_TIMEOUT)).isPresent(), "No probe followed the message, so the test could not show anything: " + received());

        final boolean removed = ada.awaitOccupant(BEN, false, PROBE_TIMEOUT.plus(LINK_TIMEOUT).plus(WIRE_TIMEOUT));
        final int requestsAtLoss = joined.joinRequests().size();
        // While nothing is heard from the peer, a retry is a probe of the link and no join request; once a probe is
        // answered, the room asks to join again.
        node.forgetReceived();
        final boolean goesOnProbing = awaitFrom(ROOM, FakeFmucNode::isPing, PROBE_TIMEOUT.plus(Duration.ofSeconds(10)).plus(WIRE_TIMEOUT)).isPresent();
        final int requestsIntoSilence = joined.joinRequests().size() - requestsAtLoss;
        node.answerPings(FakeFmucNode.PingAnswer.RESULT);
        final boolean goesOnRetrying = joined.awaitJoinRequests(requestsAtLoss + 1, JOIN_TIMEOUT.plus(Duration.ofSeconds(10)).plus(WIRE_TIMEOUT));

        Assertions.assertAll(
                () -> Assertions.assertTrue(removed, "When the link timeout (" + LINK_TIMEOUT.toSeconds() + " seconds, its default) has passed since the failure without a join completing, the occupants known through the peer are removed."),
                () -> Assertions.assertTrue(sawLeaveWithStatus(ada, BEN, 333), "They are shown as leaving with status code 333. Presences seen: " + ada.describePresencesOf(BEN)),
                () -> Assertions.assertTrue(goesOnProbing, "A joining node goes on retrying after the loss: it probes the link again."),
                () -> Assertions.assertEquals(0, requestsIntoSilence, "It repeats no join request into a link from which nothing is heard."),
                () -> Assertions.assertTrue(goesOnRetrying, "Once a probe is answered, it asks to join again."),
                () -> Assertions.assertTrue(ada.room.isJoined(), "Its own user stays in the room."));
    }

    @Test
    @Tag("fmuc-R78")
    void itemNotFoundInAnswerToAProbeMakesTheRoomJoinAgain() throws Exception {
        final Occupant ada = federateWithJoinedRoom();
        node.answerPings(FakeFmucNode.PingAnswer.ITEM_NOT_FOUND);

        ada.room.sendMessage(prefix + "followed-by-a-probe");
        final boolean again = joined.awaitJoinRequests(2, CONFIRM_DELAY.plus(RETRY_INITIAL).plus(WIRE_TIMEOUT));

        Assertions.assertTrue(again, "A node treats 'item-not-found' in answer to a probe as an end notice: the joined room no longer exists as it knew it, so it joins again: " + received());
    }
}

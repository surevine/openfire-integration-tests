package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.packet.MUCUser;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import org.jivesoftware.smack.XMPPException;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smack.packet.StanzaError;
import org.jxmpp.jid.parts.Resourcepart;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of what the occupants of a room in FMUC (XEP-0289, federated MUC) see of the room on the other
 * server: its occupants joining, leaving and changing their presence, its subject, and its history.
 *
 * Most tests first put one user in each federated room and wait until messages cross in both directions, so that
 * federation is in place ({@link #federate()}); the user who acts or joins afterwards is a third user. Tests whose
 * names start with "joinerWhoStartsFederation" (and the test of what a later joiner receives of the history from before
 * federation) instead have a user join the room on the first server while that room has no federation, so that the
 * join itself starts federation. They first switch federation of muc2 and muc4 off and on again, which clears a
 * federation left over from an earlier test, and check the first server's log after the join, so that such a
 * federation cannot pass for one that the join started.
 *
 * Each run of a test gives its users nicknames of their own, so that an occupant left behind by an earlier test cannot
 * satisfy, or upset, an assertion. The subject of a room can be changed only by a moderator ({@code canchangesubject}
 * is 0 in the seed data), so the subject tests change it as the administrator of a server, who owns that server's
 * rooms and is therefore a moderator in them.
 *
 * The tests assert what an occupant sees, not the FMUC elements that the servers exchange. Several of them fail on
 * Openfire 5.2.0 and earlier, as FMUC is an experimental feature with known defects.
 */
@Tag("fmuc")
public class FmucOccupantsIT extends BaseFmucIT {

    // How many messages of history a joining user asks for.
    private static final int HISTORY_STANZAS = 20;

    /**
     * One side of the federation: a server, its federated room, and the users that tests use on it.
     */
    private record Side(String description, int port, String domain, String room, String anchorUser, String otherUser) {
        String where() {
            return room.substring(0, room.indexOf('@')) + " on " + description;
        }
    }

    private static final Side FIRST = new Side("the first server", XMPP1_PORT, XMPP1_DOMAIN, FEDERATED_ROOM_1, USER_1, USER_2);
    private static final Side SECOND = new Side("the second server", XMPP2_PORT, XMPP2_DOMAIN, FEDERATED_ROOM_2, USER_4, USER_3);

    // The name of each server's conference service, as its Idle User Settings page takes it.
    private static final String CONFERENCE_SERVICE = "conference";

    // How long a user of the other server stays silent with the idle kick and idle ping set to one minute: long enough
    // for the service to have acted twice over.
    private static final Duration IDLE_OBSERVATION = Duration.ofSeconds(150);

    private static Occupant on(Federated federated, Side side) {
        return side == FIRST ? federated.first() : federated.second();
    }

    // --- Occupants joining ---------------------------------------------------------------------------------------

    /**
     * A user who joins muc2 on the first server is seen as an occupant by a user in muc4 on the second.
     */
    @Test
    @Tag("fmuc-baseline-R18")
    void occupantJoiningOnFirstServerIsSeenOnSecondServer() throws Exception {
        assertJoinSeen(FIRST, SECOND);
    }

    /**
     * A user who joins muc4 on the second server is seen as an occupant by a user in muc2 on the first.
     */
    @Test
    @Tag("fmuc-baseline-R18")
    void occupantJoiningOnSecondServerIsSeenOnFirstServer() throws Exception {
        assertJoinSeen(SECOND, FIRST);
    }

    /**
     * muc2 and muc4 hide the real addresses of their occupants from ordinary participants (they are semi-anonymous). A
     * user in muc4 on the second server, who is an ordinary participant, is not shown the real address of a user who
     * joined muc2 on the first.
     */
    @Test
    void realAddressOfOccupantOfFirstServerIsNotShownToParticipantOnSecondServer() throws Exception {
        assertRealAddressNotShown(FIRST, SECOND);
    }

    /**
     * As {@link #realAddressOfOccupantOfFirstServerIsNotShownToParticipantOnSecondServer()}, from the second server to
     * the first.
     */
    @Test
    void realAddressOfOccupantOfSecondServerIsNotShownToParticipantOnFirstServer() throws Exception {
        assertRealAddressNotShown(SECOND, FIRST);
    }

    private void assertRealAddressNotShown(Side joinSide, Side observerSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant observer = on(federated, observerSide);
        final Occupant ownSide = on(federated, joinSide);

        // Act
        final Occupant joiner = joinUser(joinSide, joinSide.otherUser());
        Assertions.assertTrue(observer.awaitOccupant(joiner.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " did not see " + joiner.nickname + ", who joined " + joinSide.where()
                + ", so the test could not show what they are told about that user.");
        Assertions.assertTrue(ownSide.awaitOccupant(joiner.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + joinSide.where() + " did not see " + joiner.nickname + " join their own room, so the test could not "
                + "show that the room hides addresses.");

        // Assert: the room that the user joined hides the address from an ordinary participant of its own, which is what
        // makes the question meaningful; and the other room does not show it to an ordinary participant either.
        final List<String> shownOnOwnSide = realAddressesShown(ownSide, joiner.nickname);
        final List<String> shownOnOtherSide = realAddressesShown(observer, joiner.nickname);
        Assertions.assertAll(
                () -> Assertions.assertTrue(shownOnOwnSide.isEmpty(), "A participant in " + joinSide.where() + " expected not to be shown the real "
                        + "address of " + joiner.nickname + " in their own room, which hides addresses, but was shown " + shownOnOwnSide
                        + ", so the test could not show what the other room discloses."),
                () -> Assertions.assertTrue(shownOnOtherSide.isEmpty(), "A participant in " + observerSide.where() + " expected not to be shown "
                        + "the real address of " + joiner.nickname + ", who is in " + joinSide.where() + ", a room that hides addresses, but was "
                        + "shown " + shownOnOtherSide + "."));
    }

    // The real addresses that the presences of a nickname, as a user received them, carry in their muc#user item.
    private static List<String> realAddressesShown(Occupant observer, String nickname) {
        synchronized (observer.presences) {
            return observer.presences.stream()
                    .filter(presence -> nickname.equals(presence.getFrom().getResourceOrEmpty().toString()))
                    .map(MUCUser::from)
                    .filter(user -> user != null && user.getItem() != null && user.getItem().getJid() != null)
                    .map(user -> user.getItem().getJid().toString())
                    .distinct()
                    .toList();
        }
    }

    private void assertJoinSeen(Side joinSide, Side observerSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant observer = on(federated, observerSide);

        // Act
        final Occupant joiner = joinUser(joinSide, joinSide.otherUser());

        // Assert
        Assertions.assertTrue(observer.awaitOccupant(joiner.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " expected to see " + joiner.nickname + ", who joined "
                + joinSide.where() + ", among the occupants of the room, but did not within "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds. The occupants they saw: " + observer.describeOccupants() + ".");
    }

    // --- Occupants leaving ---------------------------------------------------------------------------------------

    /**
     * A user who leaves muc2 on the first server is seen leaving by a user in muc4 on the second.
     */
    @Test
    @Tag("fmuc-baseline-R21")
    void occupantLeavingOnFirstServerIsSeenLeavingOnSecondServer() throws Exception {
        assertLeaveSeen(FIRST, SECOND);
    }

    /**
     * A user who leaves muc4 on the second server is seen leaving by a user in muc2 on the first.
     */
    @Test
    @Tag("fmuc-baseline-R21")
    void occupantLeavingOnSecondServerIsSeenLeavingOnFirstServer() throws Exception {
        assertLeaveSeen(SECOND, FIRST);
    }

    private void assertLeaveSeen(Side leaveSide, Side observerSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant observer = on(federated, observerSide);
        final Occupant leaver = joinUser(leaveSide, leaveSide.otherUser());
        Assertions.assertTrue(observer.awaitOccupant(leaver.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " never saw " + leaver.nickname + " join " + leaveSide.where()
                + ", so the test could not show whether they see them leave.");

        // Act
        leaver.room.leave();

        // Assert
        Assertions.assertTrue(observer.awaitOccupant(leaver.nickname, false, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " expected to see " + leaver.nickname + " leave after they left "
                + leaveSide.where() + ", but " + leaver.nickname + " was still listed as an occupant "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds later. Presences received from " + leaver.nickname + ": "
                + observer.describePresencesOf(leaver.nickname) + ".");
    }

    // --- Late joiners seeing the occupants of the other server ----------------------------------------------------

    /**
     * A user who joins muc4 on the second server while federation is in place sees the occupant already in muc2 on
     * the first.
     */
    @Test
    @Tag("fmuc-baseline-R18")
    void lateJoinerOnSecondServerSeesOccupantsOfFirstServer() throws Exception {
        assertLateJoinerSeesOccupant(SECOND, FIRST);
    }

    /**
     * A user who joins muc2 on the first server while federation is in place sees the occupant already in muc4 on the
     * second.
     */
    @Test
    @Tag("fmuc-baseline-R9")
    void lateJoinerOnFirstServerSeesOccupantsOfSecondServer() throws Exception {
        assertLateJoinerSeesOccupant(FIRST, SECOND);
    }

    private void assertLateJoinerSeesOccupant(Side joinSide, Side otherSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant present = on(federated, otherSide);

        // Act
        final Occupant joiner = joinUser(joinSide, joinSide.otherUser());

        // Assert
        Assertions.assertTrue(joiner.awaitOccupant(present.nickname, true, DELIVERY_TIMEOUT),
                "A user who joined " + joinSide.where() + " expected to see " + present.nickname + ", who was already in "
                + otherSide.where() + ", among the occupants of the room, but did not within "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds. The occupants they saw: " + joiner.describeOccupants() + ".");
    }

    /**
     * A user whose join of an empty muc2 on the first server starts federation sees the occupant already in muc4 on
     * the second.
     */
    @Test
    @Tag("fmuc-baseline-R10")
    void joinerWhoStartsFederationOnFirstServerSeesOccupantsOfSecondServer() throws Exception {
        // Arrange
        startWithoutFederation();
        final Occupant present = joinUser(SECOND, SECOND.anchorUser());

        // Act
        final Occupant joiner = joinStartingFederation(false);

        // Assert
        Assertions.assertTrue(joiner.awaitOccupant(present.nickname, true, FEDERATION_TIMEOUT),
                "A user who joined " + FIRST.where() + " (starting federation) expected to see " + present.nickname
                + ", who was already in " + SECOND.where() + ", among the occupants of the room, but did not within "
                + FEDERATION_TIMEOUT.toSeconds() + " seconds. The occupants they saw: " + joiner.describeOccupants() + ".");
    }

    /**
     * A user whose join of an empty muc2 on the first server starts federation is seen as an occupant by a user
     * already in muc4 on the second.
     */
    @Test
    @Tag("fmuc-baseline-R7")
    void joinerWhoStartsFederationOnFirstServerIsSeenOnSecondServer() throws Exception {
        // Arrange
        startWithoutFederation();
        final Occupant present = joinUser(SECOND, SECOND.anchorUser());

        // Act
        final Occupant joiner = joinStartingFederation(false);

        // Assert
        Assertions.assertTrue(present.awaitOccupant(joiner.nickname, true, FEDERATION_TIMEOUT),
                "A user in " + SECOND.where() + " expected to see " + joiner.nickname + ", whose join of "
                + FIRST.where() + " started federation, among the occupants of the room, but did not within "
                + FEDERATION_TIMEOUT.toSeconds() + " seconds. The occupants they saw: " + present.describeOccupants() + ".");
    }

    // --- Presence status -----------------------------------------------------------------------------------------

    /**
     * An occupant of muc2 on the first server who changes from available to away, with a status text, is seen as
     * away, with that text, by a user in muc4 on the second.
     */
    @Test
    @Tag("fmuc-R19")
    @Tag("fmuc-R18")
    void statusChangeOnFirstServerIsSeenOnSecondServer() throws Exception {
        assertStatusChangeSeen(FIRST, SECOND);
    }

    /**
     * An occupant of muc4 on the second server who changes from available to away, with a status text, is seen as
     * away, with that text, by a user in muc2 on the first.
     */
    @Test
    @Tag("fmuc-R19")
    @Tag("fmuc-R18")
    void statusChangeOnSecondServerIsSeenOnFirstServer() throws Exception {
        assertStatusChangeSeen(SECOND, FIRST);
    }

    private void assertStatusChangeSeen(Side changeSide, Side observerSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant changer = on(federated, changeSide);
        final Occupant observer = on(federated, observerSide);
        final String status = prefix + "away";

        // Act
        changer.room.changeAvailabilityStatus(status, Presence.Mode.away);

        // Assert
        Assertions.assertTrue(changer.awaitOccupantPresence(changer.nickname, isAway(status), DELIVERY_TIMEOUT),
                changer.nickname + " did not see their own change to away in " + changeSide.where()
                + ", so the test could not show anything. Their own presences: " + changer.describePresencesOf(changer.nickname) + ".");
        Assertions.assertTrue(observer.awaitOccupantPresence(changer.nickname, isAway(status), DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " expected to see " + changer.nickname + " as away, with the status '"
                + status + "', after " + changer.nickname + " changed to away in " + changeSide.where()
                + ", but did not within " + DELIVERY_TIMEOUT.toSeconds() + " seconds. Presences they received from "
                + changer.nickname + ": " + observer.describePresencesOf(changer.nickname) + ".");
    }

    /**
     * A user who joins muc2 on the first server while away, with a status text, is seen as away, with that text, by a
     * user in muc4 on the second.
     */
    @Test
    @Tag("fmuc-R17")
    void occupantJoiningAwayOnFirstServerIsSeenAwayOnSecondServer() throws Exception {
        assertJoinAwaySeen(FIRST, SECOND);
    }

    /**
     * A user who joins muc4 on the second server while away, with a status text, is seen as away, with that text, by a
     * user in muc2 on the first.
     */
    @Test
    @Tag("fmuc-R17")
    void occupantJoiningAwayOnSecondServerIsSeenAwayOnFirstServer() throws Exception {
        assertJoinAwaySeen(SECOND, FIRST);
    }

    private void assertJoinAwaySeen(Side joinSide, Side observerSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant observer = on(federated, observerSide);
        final String status = prefix + "away-on-joining";

        // Act
        final Occupant joiner = join(joinSide, joinSide.otherUser(), PASSWORD, builder -> builder.requestNoHistory()
                .withPresence(presence -> presence.setMode(Presence.Mode.away).setStatus(status)));

        // Assert
        Assertions.assertTrue(observer.awaitOccupant(joiner.nickname, true, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " never saw " + joiner.nickname + " join " + joinSide.where()
                + ", so the test could not show whether they see them as away.");
        Assertions.assertTrue(observer.awaitOccupantPresence(joiner.nickname, isAway(status), DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " expected to see " + joiner.nickname + ", who joined "
                + joinSide.where() + " while away, as away with the status '" + status + "', but did not within "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds. Presences they received from " + joiner.nickname + ": "
                + observer.describePresencesOf(joiner.nickname) + ".");
    }

    // --- Subject -------------------------------------------------------------------------------------------------

    /**
     * A subject that a moderator sets in muc2 on the first server is seen by a user in muc4 on the second.
     */
    @Test
    @Tag("fmuc-baseline-R32")
    void subjectChangedOnFirstServerIsSeenOnSecondServer() throws Exception {
        assertSubjectChangeSeen(FIRST, SECOND);
    }

    /**
     * A subject that a moderator sets in muc4 on the second server is seen by a user in muc2 on the first.
     */
    @Test
    @Tag("fmuc-baseline-R32")
    void subjectChangedOnSecondServerIsSeenOnFirstServer() throws Exception {
        assertSubjectChangeSeen(SECOND, FIRST);
    }

    private void assertSubjectChangeSeen(Side changeSide, Side observerSide) throws Exception {
        // Arrange
        final Occupant moderator = joinAdmin(changeSide);
        final Occupant observer = joinUser(observerSide, observerSide.anchorUser());
        awaitFederation(moderator, observer);
        awaitFederation(observer, moderator);
        final String subject = prefix + "subject";

        // Act
        changeSubject(moderator, changeSide, subject);

        // Assert
        Assertions.assertTrue(observer.awaitSubject(subject, DELIVERY_TIMEOUT),
                "A user in " + observerSide.where() + " expected to see the subject change to '" + subject
                + "', set by a moderator in " + changeSide.where() + ", but did not within "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds. Subjects they received: " + observer.describeSubjects() + ".");
    }

    /**
     * A user who joins muc4 on the second server is told the current subject, which a moderator set in muc2 on the
     * first server while federation was in place.
     */
    @Test
    @Tag("fmuc-R32")
    void lateJoinerOnSecondServerReceivesSubjectSetOnFirstServer() throws Exception {
        assertLateJoinerReceivesSubject(FIRST, SECOND);
    }

    /**
     * A user who joins muc2 on the first server is told the current subject, which a moderator set in muc4 on the
     * second server while federation was in place.
     */
    @Test
    @Tag("fmuc-R32")
    void lateJoinerOnFirstServerReceivesSubjectSetOnSecondServer() throws Exception {
        assertLateJoinerReceivesSubject(SECOND, FIRST);
    }

    private void assertLateJoinerReceivesSubject(Side changeSide, Side joinSide) throws Exception {
        // Arrange: federation stays in place throughout, as the observer stays in the room on the joining side.
        final Occupant moderator = joinAdmin(changeSide);
        final Occupant observer = joinUser(joinSide, joinSide.anchorUser());
        awaitFederation(moderator, observer);
        awaitFederation(observer, moderator);
        final String subject = prefix + "subject";
        changeSubject(moderator, changeSide, subject);
        Assertions.assertTrue(observer.awaitSubject(subject, DELIVERY_TIMEOUT),
                "A user in " + joinSide.where() + " did not see the subject change to '" + subject + "', set in "
                + changeSide.where() + ", so the test could not show what a later joiner is told. Subjects they received: "
                + observer.describeSubjects() + ".");

        // Act
        final Occupant joiner = joinUser(joinSide, joinSide.otherUser());

        // Assert
        Assertions.assertTrue(joiner.awaitSubject(subject, DELIVERY_TIMEOUT),
                "A user who joined " + joinSide.where() + " expected to be told the room's current subject, '" + subject
                + "', set by a moderator in " + changeSide.where() + " while federation was in place, but was told "
                + joiner.describeSubjects() + " instead (within " + DELIVERY_TIMEOUT.toSeconds() + " seconds).");
    }

    /**
     * A user whose join of an empty muc2 on the first server starts federation is told the subject that a moderator
     * set in muc4 on the second server before federation was in place.
     */
    @Test
    @Tag("fmuc-baseline-R34")
    void joinerWhoStartsFederationOnFirstServerReceivesSubjectSetOnSecondServer() throws Exception {
        // Arrange
        startWithoutFederation();
        final Occupant moderator = joinAdmin(SECOND);
        final String subject = prefix + "subject";
        changeSubject(moderator, SECOND, subject);

        // Act
        final Occupant joiner = joinStartingFederation(false);

        // Assert
        Assertions.assertTrue(joiner.awaitSubject(subject, FEDERATION_TIMEOUT),
                "A user whose join of " + FIRST.where() + " started federation expected to be told the room's current "
                + "subject, '" + subject + "', set by a moderator in " + SECOND.where() + ", but was told "
                + joiner.describeSubjects() + " instead (within " + FEDERATION_TIMEOUT.toSeconds() + " seconds).");
    }

    // --- History on joining --------------------------------------------------------------------------------------

    /**
     * A user who joins muc4 on the second server, asking for history, receives a message that was sent in muc2 on the
     * first server, while federation was in place, before they joined.
     */
    @Test
    @Tag("fmuc-baseline-R27")
    void lateJoinerOnSecondServerReceivesHistoryFromFirstServer() throws Exception {
        assertLateJoinerReceivesHistory(FIRST, SECOND);
    }

    /**
     * A user who joins muc2 on the first server, asking for history, receives a message that was sent in muc4 on the
     * second server, while federation was in place, before they joined.
     */
    @Test
    @Tag("fmuc-baseline-R27")
    void lateJoinerOnFirstServerReceivesHistoryFromSecondServer() throws Exception {
        assertLateJoinerReceivesHistory(SECOND, FIRST);
    }

    private void assertLateJoinerReceivesHistory(Side sendSide, Side joinSide) throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant sender = on(federated, sendSide);
        final Occupant receiver = on(federated, joinSide);
        final String body = prefix + "history";
        sender.room.sendMessage(body);
        Assertions.assertTrue(receiver.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "A user in " + joinSide.where() + " did not see the message sent in " + sendSide.where()
                + ", so the test could not show what a later joiner receives as history.");

        // Act
        final Occupant joiner = joinWithHistory(joinSide, joinSide.otherUser());

        // Assert
        Assertions.assertTrue(joiner.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "A user who joined " + joinSide.where() + " asking for the last " + HISTORY_STANZAS
                + " messages expected to receive, as history, a message sent in " + sendSide.where()
                + " just before they joined, while federation was in place, but did not within "
                + DELIVERY_TIMEOUT.toSeconds() + " seconds. They received " + joiner.received.size() + " messages.");
    }

    /**
     * A user whose join of an empty muc2 on the first server starts federation, asking for history, receives a message
     * that was sent in muc4 on the second server before federation was in place (as history, or live once federation is
     * in place).
     *
     * XEP-0289 shows the joined room's history reaching the joining user in its example, but leaves undefined whether a
     * joining room in master-master mode must hold back the user's join until that history has arrived. Expecting it
     * here is a choice of these tests, which the project has yet to confirm; the test that a later joiner receives that
     * history (laterJoinerOnFirstServerReceivesHistoryThatSecondServerHadBeforeFederation) does not depend on it.
     */
    @Test
    @Tag("fmuc-R36")
    @Tag("fmuc-R8")
    void joinerWhoStartsFederationOnFirstServerReceivesHistoryOfSecondServer() throws Exception {
        // Arrange
        startWithoutFederation();
        final Occupant sender = joinUser(SECOND, SECOND.anchorUser());
        final String body = prefix + "history";
        sender.room.sendMessage(body);
        Assertions.assertTrue(sender.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see their own message in " + SECOND.where() + ", so the test could not show anything.");

        // Act
        final Occupant joiner = joinStartingFederation(true);

        // Assert
        Assertions.assertTrue(joiner.awaitBody(body, FEDERATION_TIMEOUT).isPresent(),
                "A user whose join of " + FIRST.where() + " started federation, asking for the last " + HISTORY_STANZAS
                + " messages, expected to receive, as history, a message sent in " + SECOND.where()
                + " before they joined, but did not within " + FEDERATION_TIMEOUT.toSeconds() + " seconds. They received "
                + joiner.received.size() + " messages.");
    }

    /**
     * A message sent in muc4 on the second server before federation started reaches muc2 on the first server in the
     * answer that muc4 sends to muc2's request to join it (XEP-0289's join response carries the joined room's history),
     * so a user who joins muc2 later, asking for history, receives it. The user whose join started federation is the
     * first user; the user who asks for history is a second user, who joins once federation is in place, so the test
     * shows whether muc2 keeps the history it was sent, whatever it did for the first user.
     */
    @Test
    @Tag("fmuc-R36")
    @Tag("fmuc-R35")
    void laterJoinerOnFirstServerReceivesHistoryThatSecondServerHadBeforeFederation() throws Exception {
        // Arrange: a message in muc4 before federation, then a join of muc2 that starts federation.
        startWithoutFederation();
        final Occupant sender = joinUser(SECOND, SECOND.anchorUser());
        final String body = prefix + "sent-before-federation";
        sender.room.sendMessage(body);
        Assertions.assertTrue(sender.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "The sender did not see their own message in " + SECOND.where() + ", so the test could not show anything.");
        final Occupant first = joinStartingFederation(false);
        awaitFederation(sender, first);
        awaitFederation(first, sender);

        // Act
        final Occupant later = joinWithHistory(FIRST, FIRST.otherUser());

        // Assert
        Assertions.assertTrue(later.awaitBody(body, DELIVERY_TIMEOUT).isPresent(),
                "A user who joined " + FIRST.where() + " once federation was in place, asking for the last " + HISTORY_STANZAS
                + " messages, expected to receive, as history, a message sent in " + SECOND.where() + " before federation "
                + "started (which muc4 sends muc2 when muc2 joins it), but did not within " + DELIVERY_TIMEOUT.toSeconds()
                + " seconds. They received " + later.received.size() + " messages.");
    }

    // --- Helpers -------------------------------------------------------------------------------------------------

    /**
     * Clears what either server remembers of the federation of muc2 and muc4, so that a test that is to show what a join
     * that starts federation does starts with none: the previous test's users have left, but muc2 may not yet have been
     * told that its federation ended. Called first in such a test, while the federated rooms have no occupants.
     */
    private static void startWithoutFederation() throws Exception {
        resetFederation();
    }

    /**
     * Has the first server's user join muc2, which has no federation ({@link #startWithoutFederation()}), and checks that
     * the first server's log shows, after the join, that this user's join made muc2 ask muc4 to join it: a line that
     * names muc2, muc4 and the user's nickname, whatever its wording, so that the test does not depend on the exact text
     * of a log line.
     *
     * @param withHistory whether the user asks for the room's history
     */
    private Occupant joinStartingFederation(boolean withHistory) throws Exception {
        final List<String> before = serverLogLinesContaining(XMPP1_DOMAIN, FEDERATED_ROOM_2);
        final Occupant joiner = withHistory ? joinWithHistory(FIRST, FIRST.anchorUser()) : joinUser(FIRST, FIRST.anchorUser());
        Assertions.assertTrue(awaitNewServerLogStatement(XMPP1_DOMAIN, before, SERVER_LOG_TIMEOUT, FEDERATED_ROOM_2,
                        FEDERATED_ROOM_1, joiner.nickname).isPresent(),
                "The first server did not log, with a line that names muc2, muc4 and " + joiner.nickname + ", that the join of "
                + joiner.nickname + " made muc2 ask muc4 to join it, so the test could not show what a join that starts federation does.");
        return joiner;
    }

    private Occupant joinUser(Side side, String user) throws Exception {
        return join(side, user, PASSWORD, MucEnterConfiguration.Builder::requestNoHistory);
    }

    private Occupant joinWithHistory(Side side, String user) throws Exception {
        return join(side, user, PASSWORD, builder -> builder.requestMaxStanzasHistory(HISTORY_STANZAS));
    }

    /**
     * Joins the federated room of a server as that server's administrator, who owns the room and so is a moderator.
     */
    private Occupant joinAdmin(Side side) throws Exception {
        return join(side, ADMIN, ADMIN_PASSWORD, MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * Joins the federated room of a server with a nickname of this run of the test: the username, then a part of the
     * run's prefix.
     */
    private Occupant join(Side side, String user, String password, Consumer<MucEnterConfiguration.Builder> enter) throws Exception {
        final String nickname = user + "-" + prefix.substring("fmuc-".length(), "fmuc-".length() + 8);
        return join(side.port(), side.domain(), user, password, side.room(), nickname, enter);
    }

    private static void changeSubject(Occupant moderator, Side side, String subject) {
        Assertions.assertDoesNotThrow(() -> moderator.room.changeSubject(subject),
                moderator.nickname + ", a moderator of " + side.where() + ", could not change its subject, so the test could not show anything.");
    }

    private static Predicate<Presence> isAway(String status) {
        return presence -> presence.getMode() == Presence.Mode.away && status.equals(presence.getStatus());
    }


    // --- What a room does not do to, or for, the occupants of the other room --------------------------------------

    /**
     * An owner of muc2 kicks an occupant of muc4: muc2 sends the kick to muc4, and muc4, whose settings carry out kicks
     * from federated rooms by default, removes its user. The occupant is shown leaving muc2, as kicked, once muc4
     * reports it gone, and the request is then answered with success.
     */
    @Test
    @Tag("fmuc-R88")
    @Tag("fmuc-R87")
    void moderatorsKickOfOccupantOfOtherServerIsCarriedOutByItsRoom() throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant admin = joinAdmin(FIRST);
        final Occupant remote = federated.second();
        Assertions.assertTrue(admin.awaitOccupant(remote.nickname, true, DELIVERY_TIMEOUT),
                "The owner of muc2 did not see " + remote.nickname + " of muc4 among the occupants, so the test could not show anything.");

        // Act
        StanzaError error = null;
        try {
            admin.room.kickParticipant(Resourcepart.from(remote.nickname), "testing");
        } catch (XMPPException.XMPPErrorException e) {
            error = e.getStanzaError();
        }
        final boolean seenLeaving = federated.first().awaitOccupant(remote.nickname, false, DELIVERY_TIMEOUT);
        final Instant until = Instant.now().plus(DELIVERY_TIMEOUT);
        while (remote.room.isJoined() && Instant.now().isBefore(until)) {
            Thread.sleep(100);
        }
        final boolean shownAsKick;
        synchronized (federated.first().presences) {
            shownAsKick = federated.first().presences.stream().anyMatch(presence -> presence.getType() == Presence.Type.unavailable
                    && presence.getFrom() != null && remote.nickname.equals(presence.getFrom().getResourceOrEmpty().toString())
                    && MUCUser.from(presence) != null && MUCUser.from(presence).getStatus().contains(MUCUser.Status.KICKED_307));
        }

        // Assert
        final StanzaError answered = error;
        Assertions.assertAll(
                () -> Assertions.assertNull(answered, "A moderator's request to kick an occupant of the other room is accepted: " + answered),
                () -> Assertions.assertTrue(seenLeaving, "The occupant of muc4 is shown leaving muc2."),
                () -> Assertions.assertTrue(shownAsKick, "Its leave is shown as a kick (status code 307): " + federated.first().presences),
                () -> Assertions.assertFalse(remote.room.isJoined(), "muc4 carries out the kick that muc2 sent it, and its user leaves muc4."));
    }

    /**
     * An owner of muc2 kicks an occupant of muc4, whose server is set not to carry out kicks announced by rooms of the
     * first server: muc4 keeps its user and refuses the kick, muc2 keeps listing the occupant, so that the two rooms
     * still agree, the owner's request is answered with not-allowed, and the owner is told, in a message from muc2,
     * that the kick was not carried out.
     */
    @Test
    @Tag("fmuc-R88")
    @Tag("fmuc-R87")
    void moderatorsKickThatTheOtherServerDoesNotCarryOutLeavesTheRoomsAgreeing() throws Exception {
        // Arrange
        final AdminConsole.SaveResult off = CONSOLE_2.savePeerRemoteKicks(CONFERENCE_SERVICE, XMPP1_DOMAIN, false);
        try {
            Assertions.assertTrue(off.saved(), "The second server did not save the setting not to carry out kicks from the first, so the test could not show anything: " + off.pageText());
            final Federated federated = federate();
            final Occupant admin = joinAdmin(FIRST);
            final Occupant remote = federated.second();
            Assertions.assertTrue(admin.awaitOccupant(remote.nickname, true, DELIVERY_TIMEOUT),
                    "The owner of muc2 did not see " + remote.nickname + " of muc4 among the occupants, so the test could not show anything.");

            // Act
            StanzaError error = null;
            try {
                admin.room.kickParticipant(Resourcepart.from(remote.nickname), "testing");
            } catch (XMPPException.XMPPErrorException e) {
                error = e.getStanzaError();
            }
            final boolean told = await(() -> {
                synchronized (admin.received) {
                    return admin.received.stream().anyMatch(message -> message.getFrom() != null && message.getFrom().getResourceOrNull() == null
                            && message.getBody() != null && message.getBody().contains(remote.nickname));
                }
            }, DELIVERY_TIMEOUT);

            // Assert
            final StanzaError answered = error;
            Assertions.assertAll(
                    () -> Assertions.assertEquals(StanzaError.Condition.not_allowed, answered == null ? null : answered.getCondition(),
                            "A moderator's request to kick an occupant of the other room that the other room refuses is answered with not-allowed (XEP-0045 section 8.2): " + answered),
                    () -> Assertions.assertTrue(told, "The owner of muc2 is told, in a message from the room, that muc4 did not carry out the kick: " + admin.received),
                    () -> Assertions.assertTrue(remote.room.isJoined(), "muc4 keeps its user, as its server does not carry out kicks from the first server."),
                    () -> Assertions.assertTrue(admin.seesOccupant(remote.nickname), "muc2 still lists the occupant of muc4, so that the two rooms agree."),
                    () -> Assertions.assertTrue(federated.first().seesOccupant(remote.nickname), "Another user of muc2 still sees the occupant of muc4."));
        } finally {
            CONSOLE_2.removePeerFederation(CONFERENCE_SERVICE, XMPP1_DOMAIN);
        }
    }

    /**
     * With the conference service of the first server set to remove and to ping users who are idle for a minute, a
     * user of muc4 who says nothing for two and a half minutes stays an occupant of muc2 and receives nothing from the
     * first server: the activity of a remote occupant is not seen there, and a ping would go straight to their real
     * address. The user of muc2 keeps talking, so that only the remote occupant is idle.
     */
    @Test
    @Tag("fmuc-R77")
    void occupantOfOtherServerIsNeitherRemovedNorPingedForBeingIdle() throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant local = federated.first();
        final Occupant remote = federated.second();
        final List<Stanza> sentToRemoteFromFirstServer = Collections.synchronizedList(new ArrayList<>());
        remote.connection.addSyncStanzaListener(sentToRemoteFromFirstServer::add,
                stanza -> stanza.getFrom() != null && stanza.getFrom().asDomainBareJid().toString().endsWith(XMPP1_DOMAIN));

        // Act
        final boolean stillListed;
        final int entries;
        try {
            CONSOLE_1.setIdleUserSettings(CONFERENCE_SERVICE, 1);
            final Instant end = Instant.now().plus(IDLE_OBSERVATION);
            int sent = 0;
            while (Instant.now().isBefore(end)) {
                local.room.sendMessage(prefix + "keeping-active-" + (++sent));
                Thread.sleep(10_000);
            }
            stillListed = local.seesOccupant(remote.nickname);
            entries = CONSOLE_1.occupantsWithNickname(FEDERATED_ROOM_1, remote.nickname);
        } finally {
            CONSOLE_1.setIdleUserSettings(CONFERENCE_SERVICE, null);
        }

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(stillListed, "A user in muc2 no longer saw " + remote.nickname + ", who was in muc4 throughout and said nothing for "
                        + IDLE_OBSERVATION.toSeconds() + " seconds, with the idle kick of the first server set to one minute. The occupants they saw: " + local.describeOccupants() + "."),
                () -> Assertions.assertEquals(1, entries, "The Occupants page of muc2 does not list the occupant of muc4 once."),
                () -> Assertions.assertTrue(remote.room.isJoined(), "The user is still in muc4."),
                () -> Assertions.assertTrue(sentToRemoteFromFirstServer.isEmpty(), "The first server sent stanzas straight to the user of muc4 (an idle ping, or a kick notice): "
                        + sentToRemoteFromFirstServer.stream().map(stanza -> stanza.toXML().toString()).toList()));
    }

    /**
     * Two users who took the same nickname, one in each room, while the link between the servers was down, cannot both
     * keep it once the rooms are federated again: at least one of them is removed from their room with the conflict
     * error that is used for a taken nickname, and what is left is the same on both sides.
     */
    @Test
    @Tag("fmuc-R24")
    @Tag("fmuc-R25")
    void usersWhoTookTheSameNicknameWhileTheLinkWasDownDoNotBothKeepIt() throws Exception {
        // Arrange
        final Federated federated = federate();
        final String nickname = "same-" + shortId();
        final Occupant one;
        final Occupant two;
        cutRelay();
        try {
            Thread.sleep(3_000);
            // Each room learns that the link is down from a message that comes back.
            federated.first().room.sendMessage(prefix + "sent-during-the-break-in-muc2");
            federated.second().room.sendMessage(prefix + "sent-during-the-break-in-muc4");
            Thread.sleep(3_000);
            one = join(FIRST.port(), FIRST.domain(), FIRST.otherUser(), PASSWORD, FIRST.room(), nickname, MucEnterConfiguration.Builder::requestNoHistory);
            two = join(SECOND.port(), SECOND.domain(), SECOND.otherUser(), PASSWORD, SECOND.room(), nickname, MucEnterConfiguration.Builder::requestNoHistory);
        } finally {
            // Act
            restoreRelay();
        }
        awaitFederation(federated.first(), federated.second());
        final boolean someoneTold = await(() -> toldOfConflict(one) || toldOfConflict(two), DELIVERY_TIMEOUT);
        Thread.sleep(ABSENCE_WINDOW.toMillis());

        // Assert
        final boolean oneTold = toldOfConflict(one);
        final boolean twoTold = toldOfConflict(two);
        Assertions.assertAll(
                () -> Assertions.assertTrue(someoneTold, "Neither of the two users who hold the nickname " + nickname + ", one in each room, was removed with a "
                        + "conflict error after the rooms were federated again. Errors received: " + one.describeErrors() + " and " + two.describeErrors() + "."),
                () -> Assertions.assertEquals(!(oneTold && twoTold), federated.first().seesOccupant(nickname),
                        "A user in muc2 sees the nickname if, and only if, one of the two users kept it. Occupants seen: " + federated.first().describeOccupants() + "."),
                () -> Assertions.assertEquals(!(oneTold && twoTold), federated.second().seesOccupant(nickname),
                        "A user in muc4 sees the nickname if, and only if, one of the two users kept it. Occupants seen: " + federated.second().describeOccupants() + "."),
                () -> Assertions.assertTrue(federated.first().seesOccupant(federated.second().nickname) && federated.second().seesOccupant(federated.first().nickname),
                        "The rooms are federated: the users who were there before see each other."));
    }

    private static boolean toldOfConflict(Occupant occupant) {
        synchronized (occupant.errors) {
            return occupant.errors.stream().anyMatch(stanza -> stanza.getError() != null && stanza.getError().getCondition() == StanzaError.Condition.conflict);
        }
    }
}

package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class for integration tests of how FMUC (XEP-0289, federated MUC) recovers when one of the two servers goes down
 * and comes back: a user is in each federated room, with messages crossing in both directions; one server goes down
 * (as each subclass says: stopped, its process crashed, or its whole host failed); the user on the other server (the
 * survivor) sends a message while it is down; the server is started again, and its user reconnects and rejoins with
 * the same nickname, asking for history.
 *
 * The scenario is performed once, before the tests of the class ({@link #performScenario()}), and each test reports
 * one outcome of it, so that each outcome passes or fails on its own and the server is restarted only once per class.
 * The users stay joined from one test of the class to the next, and everything is restored after the last.
 *
 * The first server's room, muc2, joins the second server's room, muc4. A subclass restarts the joining server (the
 * first) or the joined server (the second); the defects differ (OF-2908).
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class BaseFmucRestartIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(BaseFmucRestartIT.class);

    // Time for messages to cross again after the server is back. Openfire opens a new server-to-server connection when
    // it next has a stanza for the other server, which takes a second or two in this environment, so a minute allows for
    // several attempts.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(60);

    // How long the survivor is watched, after the other server goes down, for a change in what they see of the occupants
    // of that server. It is long enough for the survivor's room to have found out that the link failed (a message of the
    // survivor comes back, or a probe goes unanswered for its timeout, within about half a minute in this environment),
    // and still within the link timeout of two minutes, after which those occupants are shown as leaving.
    private static final int SERVER_DOWN_OBSERVATION_SECONDS = 90;
    private static final Duration SERVER_DOWN_OBSERVATION = Duration.ofSeconds(SERVER_DOWN_OBSERVATION_SECONDS);

    // How many messages of history the user who rejoins asks for: enough for every message of the scenario.
    private static final int REJOIN_HISTORY_STANZAS = 50;

    /**
     * How the server goes down before it is started again.
     */
    protected enum Failure {
        /** Stopped (docker stop): Openfire shuts down as on a host shutdown. */
        STOP("was stopped and started again", "stopped"),
        /** Its process killed (docker kill): Openfire does not shut down, but the operating system still closes its connections. */
        PROCESS_CRASH("had its process crash and was started again", "crashed"),
        /**
         * Its host failed: the link between the servers goes silent first (the relay holds everything back, nothing is
         * closed), then the process is killed and started again, and only then does the link come back. Nothing that
         * the server does as it goes down reaches the other server while it is down.
         */
        HOST_FAILURE("had its host fail and was started again", "failed with its host");

        private final String restarted;
        private final String down;

        Failure(String restarted, String down) {
            this.restarted = restarted;
            this.down = down;
        }
    }

    /**
     * Whether the server that goes down is the first (whose room, muc2, joins muc4), rather than the second.
     */
    protected abstract boolean restartsJoiningServer();

    /**
     * How the server goes down.
     */
    protected abstract Failure failure();

    // What the scenario showed, for the tests to report.
    private Occupant survivor;
    private String returningNickname;
    private String sentWhileDown;
    private boolean sawLeaveWhileDown;
    private String survivorFederationPageWhileDown;
    private Crossing crossing;
    private boolean missedMessageArrived;
    private long missedMessageWaitedSeconds;
    private boolean survivorSeesReturningUser;
    private int survivorServerEntries;

    // The administrator of the survivor's server, in the survivor's room from just after the federation is established
    // until the end of the class, who asks for the room's lists of occupants at the end of the scenario.
    private Occupant moderator;
    private String survivorOccupantsAfterReturn;
    private boolean relayHeld;

    @Override
    protected boolean keepUsersBetweenTests() {
        return true;
    }

    private String restartedDescription() {
        return restartsJoiningServer() ? "the first server" : "the second server";
    }

    private String restartedRoom() {
        return restartsJoiningServer() ? "muc2 on the first server" : "muc4 on the second server";
    }

    private String survivorRoom() {
        return restartsJoiningServer() ? "muc4 on the second server" : "muc2 on the first server";
    }

    private String context() {
        return "After " + restartedDescription() + " " + failure().restarted + " and " + returningNickname + " reconnected and rejoined "
                + restartedRoom() + ", ";
    }

    /**
     * Performs the scenario, recording what it shows. Only what a scenario needs in order to show anything is asserted
     * here (each sender sees their own message, the server comes back), so that every outcome is reported by its own test.
     */
    @BeforeAll
    void performScenario() throws Exception {
        Assumptions.assumeTrue(isFmuc(), "FMUC is not enabled for this run");
        prefix = newPrefix();
        final String restartedDomain = restartsJoiningServer() ? XMPP1_DOMAIN : XMPP2_DOMAIN;
        final String survivorDomain = restartsJoiningServer() ? XMPP2_DOMAIN : XMPP1_DOMAIN;
        final String survivorRoomAddress = restartsJoiningServer() ? FEDERATED_ROOM_2 : FEDERATED_ROOM_1;

        final Federated federated = federate();
        survivor = restartsJoiningServer() ? federated.second() : federated.first();
        final Occupant leaving = restartsJoiningServer() ? federated.first() : federated.second();
        returningNickname = leaving.nickname;

        // The moderator who counts the survivor's occupants at the end joins now, once the test users' joins have
        // started the federation, and stays, silent, until the end of the class: a join later on would be a new local
        // join of the survivor's room, which on the joining side makes the room try to join the other again, and so
        // would change what the scenario measures.
        moderator = join(restartsJoiningServer() ? XMPP2_PORT : XMPP1_PORT, survivorDomain, ADMIN, ADMIN_PASSWORD, survivorRoomAddress,
                "fmuc-counting-moderator-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        survivor.awaitOccupant(moderator.nickname, true, DELIVERY_TIMEOUT);
        final int presencesBeforeDown = survivor.presences.size();

        // The server goes down, and the survivor sends a message.
        if (failure() == Failure.HOST_FAILURE) {
            relayHeld = true;
            holdRelayed();
        }
        if (failure() == Failure.STOP) {
            stopServer(restartedDomain);
        } else {
            killServer(restartedDomain);
        }
        // Something for the survivor's room to send, so that it finds out that the link failed without waiting for
        // an idle probe.
        survivor.room.sendMessage(prefix + "sent-as-" + restartedDomain + "-went-down");
        sawLeaveWhileDown = survivor.awaitOccupant(returningNickname, false, SERVER_DOWN_OBSERVATION);
        survivorFederationPageWhileDown = survivorConsole.roomFederationText(survivorRoomAddress);
        logger.info("Observed: after {} {}, {} in {} {} {} leave within {} seconds; occupants seen: {}.", restartedDescription(), failure().down,
                survivor.nickname, survivorRoom(), sawLeaveWhileDown ? "saw" : "did not see", returningNickname,
                SERVER_DOWN_OBSERVATION.toSeconds(), survivor.describeOccupants());
        sentWhileDown = prefix + "sent-while-" + restartedDomain + "-was-down";
        survivor.room.sendMessage(sentWhileDown);
        Assertions.assertTrue(survivor.awaitBody(sentWhileDown, DELIVERY_TIMEOUT).isPresent(), survivor.nickname + " sent a message in "
                + survivorRoom() + " while " + restartedDescription() + " was down, and did not see it, so the scenario could not show anything.");

        // The server comes back, and its user reconnects and rejoins, asking for history.
        startServer(restartedDomain);
        if (relayHeld) {
            releaseRelayed();
            relayHeld = false;
        }
        final Instant back = Instant.now();
        final Occupant rejoined = join(restartsJoiningServer() ? XMPP1_PORT : XMPP2_PORT, restartedDomain,
                restartsJoiningServer() ? USER_1 : USER_4, PASSWORD, restartsJoiningServer() ? FEDERATED_ROOM_1 : FEDERATED_ROOM_2,
                returningNickname, enter -> enter.requestMaxStanzasHistory(REJOIN_HISTORY_STANZAS));
        crossing = restartsJoiningServer() ? awaitCrossing(rejoined, survivor, RECOVERY_TIMEOUT) : awaitCrossing(survivor, rejoined, RECOVERY_TIMEOUT);
        missedMessageArrived = rejoined.awaitBody(sentWhileDown, ABSENCE_WINDOW).isPresent();
        missedMessageWaitedSeconds = Duration.between(back, Instant.now()).toSeconds();

        // Whether the survivor saw the user leave and then come back, and how many occupants with that nickname the
        // survivor's server holds.
        survivorSeesReturningUser = survivor.awaitOccupant(returningNickname, true, DELIVERY_TIMEOUT);
        // The survivor's server may hold the user's old session beside the new one until the restarted room's first
        // message or probe arrives, which the probing above provided; a moment is allowed for it to act on that.
        final Instant entriesDeadline = Instant.now().plus(DELIVERY_TIMEOUT);
        survivorServerEntries = occupantsWithNicknameAsAModeratorIsTold(returningNickname);
        while (survivorServerEntries != 1 && Instant.now().isBefore(entriesDeadline)) {
            Thread.sleep(1_000);
            survivorServerEntries = occupantsWithNicknameAsAModeratorIsTold(returningNickname);
        }
        logger.info("Observed: since the server went down, {} received from {} the presences {} ({}).", survivor.nickname, returningNickname,
                survivor.describePresencesOf(returningNickname), leaveThenReturnSeen(presencesBeforeDown) ? "a leave, then a return" : "no leave followed by a return");
        survivorOccupantsAfterReturn = survivor.describeOccupants();
        logger.info("Observed: after {} {}, {} saw the occupants {}; {} saw {} and the presences of {}: {}; a moderator of {} on {} is told of {} occupant(s) named {}.",
                restartedDescription(), failure().restarted, rejoined.nickname, rejoined.describeOccupants(), survivor.nickname,
                survivorOccupantsAfterReturn, returningNickname, survivor.describePresencesOf(returningNickname), survivorRoomAddress,
                survivorDomain, survivorServerEntries, returningNickname);
    }

    /**
     * How many occupants with a nickname the survivor's server holds in its room, as a moderator in the room is told
     * when they ask for the room's lists of moderators and of participants (XEP-0045 muc#admin queries). The asking
     * moderator is the server's administrator, who owns the room and has been in it, silent, since just after the
     * federation was established ({@link #moderator}), so that asking causes no join.
     *
     * Openfire answers each list with one item for each occupant that holds that role, with the occupant's nickname, so
     * an occupant held twice under one nickname is listed twice; Smack keeps one entry for each item. A client's own
     * view of the room keeps one entry per nickname, so it cannot show this. Visitors are not counted: neither list
     * includes them.
     */
    private int occupantsWithNicknameAsAModeratorIsTold(String nickname) throws Exception {
        final List<org.jivesoftware.smackx.muc.Occupant> listed = new ArrayList<>(moderator.room.getModerators());
        listed.addAll(moderator.room.getParticipants());
        return (int) listed.stream().filter(occupant -> nickname.equals(occupant.getNick().toString())).count();
    }

    /**
     * Whether the survivor received, after the server went down, an unavailable presence of the returning user followed
     * by an available one.
     */
    private boolean leaveThenReturnSeen(int presencesBeforeDown) {
        synchronized (survivor.presences) {
            final List<Presence> since = new ArrayList<>(survivor.presences.subList(presencesBeforeDown, survivor.presences.size()));
            boolean left = false;
            for (final Presence presence : since) {
                if (!returningNickname.equals(presence.getFrom().getResourceOrEmpty().toString())) {
                    continue;
                }
                if (presence.getType() == Presence.Type.unavailable) {
                    left = true;
                } else if (left && presence.isAvailable()) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * New messages that the returning user sends are seen by the survivor.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R48")
    @Tag("fmuc-R52")
    void newMessagesFromRestartedServerCrossAgain() {
        final boolean fromRestarted = restartsJoiningServer() ? crossing.firstToSecond() : crossing.secondToFirst();
        Assertions.assertTrue(fromRestarted, context() + "a user in " + survivorRoom() + " expected to see new messages that "
                + returningNickname + " sent, but saw none of those sent over " + crossing.waited().toSeconds() + " seconds.");
    }

    /**
     * New messages that the survivor sends are seen by the returning user.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R48")
    @Tag("fmuc-R52")
    void newMessagesToRestartedServerCrossAgain() {
        final boolean toRestarted = restartsJoiningServer() ? crossing.secondToFirst() : crossing.firstToSecond();
        Assertions.assertTrue(toRestarted, context() + returningNickname + " expected to see new messages that " + survivor.nickname
                + " sent in " + survivorRoom() + ", but saw none of those sent over " + crossing.waited().toSeconds() + " seconds.");
    }

    /**
     * The message that the survivor sent while the other server was down reaches the returning user (as history, or
     * otherwise).
     *
     * XEP-0289 leaves undefined whether nodes catch up on what they missed; that they do is a decision of this project;
     * the XEP does not require it. This outcome also depends on other defects being fixed. When the joining server
     * (the first) is restarted, the message is in muc4's history, and can reach the returning user only in the answer
     * to muc2's new request to join muc4: so muc4 must answer it at all (it treats it as an ordinary join, as it still
     * holds muc2's join from before the restart, OF-2908), muc2 must keep the history in that answer (it discards it),
     * and muc2 must pass it to the user whose join started federation (it sends that user its own history before the
     * answer arrives). When the joined server (the second) is restarted, the message was bounced while it was down, and
     * nothing sends it again; muc4 must also accept muc2 again (it ignores muc2 as an unknown room, OF-2908).
     */
    @Test
    @Tag("fmuc-R64")
    @Tag("fmuc-R63")
    @Tag("fmuc-R36")
    void messageSentWhileServerWasDownArrivesAfterwards() {
        Assertions.assertTrue(missedMessageArrived, context() + returningNickname + " expected to see the message that " + survivor.nickname
                + " sent in " + survivorRoom() + " while " + restartedDescription() + " was down (in the room's history or otherwise), "
                + "but had not seen it " + missedMessageWaitedSeconds + " seconds after the server was back. New messages: "
                + crossing.describe() + ".");
    }

    /**
     * The survivor sees the returning user in the room, and the survivor's server holds that user once: it does not hold
     * an entry for the user's old session as well as one for the new.
     *
     * Whether the survivor sees the user leave in between is not asserted. The profile of the FMUC rework has the room
     * that stayed up replace what it knew of the other room by difference when that room joins again (R10, R15), so
     * that its occupants see only real changes: a user who is back under the same nickname need not be shown leaving.
     */
    @Test
    @Tag("fmuc-R15")
    @Tag("fmuc-R52")
    void survivorSeesReturningUserOnce() {
        Assertions.assertAll(
                () -> Assertions.assertTrue(survivorSeesReturningUser, context() + survivor.nickname + " in " + survivorRoom()
                        + " expected to see " + returningNickname + " among the occupants, but received the presences "
                        + survivor.describePresencesOf(returningNickname) + " from them since the server went down. The occupants they saw: "
                        + survivorOccupantsAfterReturn + "."),
                () -> Assertions.assertEquals(1, survivorServerEntries, context() + "a moderator of " + survivorRoom()
                        + " who asked for the room's moderators and participants expected to be told of one occupant named "
                        + returningNickname + ", but was told of " + survivorServerEntries + "."));
    }

    /**
     * While the other server is down, the survivor sees no change: the occupants of the other room stay listed for the
     * {@value #SERVER_DOWN_OBSERVATION_SECONDS} seconds that the survivor is watched, which is well within the link
     * timeout of two minutes (R57, R61 of the profile of the FMUC rework). They are shown as leaving only when the link
     * timeout has passed without the other room joining again.
     */
    @Test
    @Tag("fmuc-R57")
    @Tag("fmuc-R61")
    void survivorSeesNoChangeWhileOtherServerIsDown() {
        // A server that is stopped in an orderly way may still announce that its users leave as their sessions end
        // (R21), which the survivor would rightly be shown. Only a crash and a host failure are sure to say nothing.
        Assumptions.assumeTrue(failure() != Failure.STOP, "A server that is stopped may announce its users' leaves as it shuts down.");
        Assertions.assertFalse(sawLeaveWhileDown, "After " + restartedDescription() + " " + failure().down + ", " + survivor.nickname
                + " in " + survivorRoom() + " expected to go on seeing " + returningNickname + ", who was in " + restartedRoom()
                + ", for as long as the link timeout has not passed, but saw them leave within " + SERVER_DOWN_OBSERVATION.toSeconds()
                + " seconds.");
    }

    /**
     * While the other server is down, the survivor's room has found out: within the
     * {@value #SERVER_DOWN_OBSERVATION_SECONDS} seconds that the survivor is watched, its Federation page no longer
     * shows the federation as standing, but as waiting to join again (when the survivor's room is the joining room) or
     * as interrupted (when it is the joined room); with the hold-and-repeat layer on, as Unconfirmed on either side, which
     * it stays until the link timeout of two minutes has passed (R74). Together with {@link #survivorSeesNoChangeWhileOtherServerIsDown()}
     * this shows that the occupants stay listed although the failure was seen, and not because it went unnoticed.
     */
    @Test
    @Tag("fmuc-R55")
    @Tag("fmuc-R71")
    void survivorsRoomFindsOutThatTheLinkFailedWhileOtherServerIsDown() {
        final boolean survivorJoins = !restartsJoiningServer();
        // With the hold-and-repeat layer on (the profile fmuc-hold-and-repeat), a failure makes the link Unconfirmed on
        // either side and does not interrupt the federation until the link timeout has passed (R74).
        final String expected = isFmucHoldAndRepeat() ? "Unconfirmed" : survivorJoins ? "Waiting (or Joining again)" : "Interrupted";
        final boolean foundOut = isFmucHoldAndRepeat()
                ? survivorFederationPageWhileDown.contains("Unconfirmed")
                : survivorJoins
                ? survivorFederationPageWhileDown.contains("Waiting") || survivorFederationPageWhileDown.contains("Joining")
                : survivorFederationPageWhileDown.contains("Interrupted");
        Assertions.assertTrue(foundOut, "After " + restartedDescription() + " " + failure().down + ", the Federation page of " + survivorRoom()
                + " expected to show, " + SERVER_DOWN_OBSERVATION.toSeconds() + " seconds later, that its federation is "
                + expected + ", but showed: " + survivorFederationPageWhileDown);
    }

    /**
     * Restores the environment after the last test of the class, whether the scenario succeeded or not: the link is
     * released, both servers are running, the users leave, and federation of both rooms is switched off and on again.
     */
    @AfterAll
    void restoreAfterScenario() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, () -> {
            if (relayHeld) {
                releaseRelayed();
                relayHeld = false;
            }
        });
        for (final String domain : List.of(XMPP1_DOMAIN, XMPP2_DOMAIN)) {
            attempt(problems, () -> startServer(domain));
        }
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }
}

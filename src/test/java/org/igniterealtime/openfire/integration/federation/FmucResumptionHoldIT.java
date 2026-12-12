package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of the resumption hold of FMUC (XEP-0289, federated MUC) with Stream Management (XEP-0198) on the
 * server-to-server connections (R90 of the profile of the FMUC rework): while the outgoing session to the other server
 * is detached and can still be resumed, a room holds its join, probe and link timeouts for at most the hold, which is
 * set here to {@link #HOLD} on both servers (by default it is zero, and nothing is held).
 *
 * A break of the link that resumption repairs within the hold shows no one leaving; a crashed server is still found
 * out, within the hold plus the probe and link timeouts.
 *
 * Runs only when {@value FederatedTestEnvironment#STREAM_MANAGEMENT_PROPERTY} is {@code true} (the profile
 * fmuc-stream-management, with fmuc), which enables Stream Management with resumption on both servers and routes their
 * connections through the relay that the tests control.
 */
@Tag("fmuc")
public class FmucResumptionHoldIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucResumptionHoldIT.class);

    // The system property of the hold, and the value that both servers are given for these tests, in seconds.
    private static final String HOLD_PROPERTY = "xmpp.muc.room.fmuc.link.resumption-hold";
    private static final Duration HOLD = Duration.ofSeconds(60);

    // The timings of FMUC in this environment (fmuc.sql): a probe that is not answered within 10 seconds is a failure,
    // and the link timeout keeps its default of 10.
    private static final Duration PROBE_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration LINK_TIMEOUT = Duration.ofSeconds(10);

    // Allowance for the second at which deadlines are acted on, for the leave to reach the client, and for the server
    // going down not to be instantaneous.
    private static final Duration MARGIN = Duration.ofSeconds(10);

    // How long the link is cut: longer than the probe and link timeouts, so that without the hold the users would be
    // shown each other leaving, and shorter than the hold.
    private static final Duration BREAK = Duration.ofSeconds(30);

    // Time for messages to cross again once the link is back, or the server is.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(60);

    private boolean holdSet;
    private boolean relayCut;
    private String killedDomain;

    @BeforeEach
    void setTheHold() throws Exception {
        Assumptions.assumeTrue(isFmuc(), "FMUC is not enabled for this run");
        Assumptions.assumeTrue(isStreamManagement(), "Stream Management on server-to-server connections is not enabled for this run");
        prefix = newPrefix();
        for (final AdminConsole console : List.of(CONSOLE_1, CONSOLE_2)) {
            console.setSystemProperty(HOLD_PROPERTY, Long.toString(HOLD.toSeconds()));
        }
        holdSet = true;
    }

    /**
     * The link between the servers is cut for {@link #BREAK}, longer than the probe and link timeouts and shorter than
     * the hold, and comes back. Each server's outgoing session is detached and resumed, which delivers what waited in
     * it, so neither user is shown the other leaving, and messages cross again.
     */
    @Test
    @Tag("fmuc-R90")
    @Tag("fmuc-R66")
    void breakThatResumptionRepairsWithinTheHoldShowsNoLeave() throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant first = federated.first();
        final Occupant second = federated.second();
        final int firstPresencesBefore = first.presences.size();
        final int secondPresencesBefore = second.presences.size();

        // Act: nobody speaks; the link is cut, and restored before the hold has passed.
        relayCut = true;
        cutRelay();
        final Instant cut = Instant.now();
        Thread.sleep(BREAK.toMillis());
        restoreRelay();
        relayCut = false;
        // Watched until the hold and the timeouts after it would all have passed, had the session not been resumed.
        final Instant watchedUntil = cut.plus(HOLD).plus(PROBE_TIMEOUT).plus(LINK_TIMEOUT).plus(MARGIN);
        final Crossing crossing = awaitCrossing(first, second, RECOVERY_TIMEOUT);
        final Duration rest = Duration.between(Instant.now(), watchedUntil);
        if (!rest.isNegative()) {
            Thread.sleep(rest.toMillis());
        }
        logger.info("Observed: after a break of {} seconds with a hold of {} seconds, {} received from {} the presences {}, and {} from {} the presences {}; {}.",
                BREAK.toSeconds(), HOLD.toSeconds(), first.nickname, second.nickname, first.describePresencesOf(second.nickname),
                second.nickname, first.nickname, second.describePresencesOf(first.nickname), crossing.describe());

        // Assert
        Assertions.assertAll(
                () -> Assertions.assertTrue(crossing.both(), "Messages did not cross again after the link was restored (" + crossing.describe() + ")."),
                () -> Assertions.assertFalse(sawLeave(first, second.nickname, firstPresencesBefore), "With a resumption hold of " + HOLD.toSeconds()
                        + " seconds, a break of " + BREAK.toSeconds() + " seconds that resumption repaired must show no one leaving, but " + first.nickname
                        + " received from " + second.nickname + " the presences " + first.describePresencesOf(second.nickname) + "."),
                () -> Assertions.assertFalse(sawLeave(second, first.nickname, secondPresencesBefore), "With a resumption hold of " + HOLD.toSeconds()
                        + " seconds, a break of " + BREAK.toSeconds() + " seconds that resumption repaired must show no one leaving, but " + second.nickname
                        + " received from " + first.nickname + " the presences " + second.describePresencesOf(first.nickname) + "."));
    }

    /**
     * The second server's process crashes. Its connections close, and the first server's outgoing session to it is
     * detached, and could be resumed for longer than the hold; the first server's user is still shown the second
     * server's user leaving within the hold plus the probe and link timeouts (and a margin).
     */
    @Test
    @Tag("fmuc-R90")
    @Tag("fmuc-R58")
    @Tag("fmuc-R59")
    void crashedServerIsShownLeavingWithinTheHoldAndTheTimeouts() throws Exception {
        // Arrange
        final Federated federated = federate();
        final Occupant survivor = federated.first();
        final String leaving = federated.second().nickname;
        final Duration allowed = HOLD.plus(PROBE_TIMEOUT).plus(LINK_TIMEOUT).plus(MARGIN);

        // Act
        final Instant down = Instant.now();
        killedDomain = XMPP2_DOMAIN;
        killServer(XMPP2_DOMAIN);
        final boolean sawLeave = survivor.awaitOccupant(leaving, false, allowed);
        final Duration leaveAfter = Duration.between(down, Instant.now());
        logger.info("Observed: after the second server crashed, with a hold of {} seconds, {} {} {} leave after {} ms (allowed {} seconds).",
                HOLD.toSeconds(), survivor.nickname, sawLeave ? "saw" : "did not see", leaving, leaveAfter.toMillis(), allowed.toSeconds());

        // Assert
        Assertions.assertTrue(sawLeave, "After the second server crashed, with a resumption hold of " + HOLD.toSeconds() + " seconds, " + survivor.nickname
                + " expected to be shown " + leaving + " leaving within " + allowed.toSeconds() + " seconds (the hold, the probe timeout, the link timeout and "
                + MARGIN.toSeconds() + " seconds), but still saw them. The occupants they saw: " + survivor.describeOccupants() + ".");
    }

    private static boolean sawLeave(Occupant viewer, String nickname, int presencesBefore) {
        synchronized (viewer.presences) {
            return viewer.presences.subList(presencesBefore, viewer.presences.size()).stream()
                    .anyMatch(presence -> presence.getType() == Presence.Type.unavailable && nickname.equals(presence.getFrom().getResourceOrEmpty().toString()));
        }
    }

    /**
     * Restores the environment after each test, whether it passed or not: the link is restored, a crashed server is
     * started again, the users leave, the hold is set back to its default (no hold) on both servers, and federation of
     * both rooms is switched off and on again; last, the server-to-server sessions start again over a clean link, and both servers reach
     * each other ({@link #restoreServerToServer}).
     */
    @AfterEach
    void restore() throws Exception {
        if (!isFmuc() || !isStreamManagement()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, () -> {
            if (relayCut) {
                restoreRelay();
                relayCut = false;
            }
        });
        attempt(problems, () -> {
            if (killedDomain != null) {
                startServer(killedDomain);
                killedDomain = null;
            }
        });
        attempt(problems, this::leaveAll);
        if (holdSet) {
            for (final AdminConsole console : List.of(CONSOLE_1, CONSOLE_2)) {
                attempt(problems, () -> console.setSystemProperty(HOLD_PROPERTY, "0"));
            }
            holdSet = false;
        }
        attempt(problems, BaseFmucIT::resetFederation);
        restoreServerToServer(problems);
        throwIfAny(problems);
    }
}

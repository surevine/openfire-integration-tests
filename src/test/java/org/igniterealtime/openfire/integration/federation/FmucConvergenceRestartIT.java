package org.igniterealtime.openfire.integration.federation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The convergence soak of FMUC (XEP-0289, federated MUC), second variant: the seeded series of {@link FmucConvergenceIT}
 * (joins, leaves, messages, status and subject changes by three users on each server), in which one server at a time is
 * stopped or killed and started again, up to three times, instead of the link failing. While a server is down its users
 * are gone; when it is back, its observer joins again asking for history, and its other users join again in later steps.
 * See {@link BaseFmucConvergenceIT} for the series, the seed and what a failure reports.
 *
 * After the series both servers are running, and the tests check what the FMUC profile of Openfire
 * (doc/plans/2026-11-28-fmuc-federated-muc-rework.md) promises after a restart: both rooms show the same occupants with
 * the same status, and the same subject; no client saw a message twice; every message of the side that stayed up
 * reached the other side; neither server logged an error; both Federation pages show the federation standing. What a
 * server had accepted and not yet sent when it went down is not required to arrive ("What is and is not recovered").
 *
 * Tagged "fmuc-soak-restarts" and not "fmuc-soak", so that the profile fmuc-soak runs it only when asked to:
 * -Dopenfire.it.fmuc.soak.groups=fmuc-soak-restarts (or "fmuc-soak | fmuc-soak-restarts" for both variants).
 */
@Tag("fmuc")
@Tag("fmuc-soak-restarts")
public class FmucConvergenceRestartIT extends BaseFmucConvergenceIT {

    @Override
    protected boolean withRestarts() {
        return true;
    }

    /**
     * Every step ran, and after each restart the federation carried a message in each direction again within the
     * recovery time.
     */
    @Test
    @Tag("fmuc-R8")
    @Tag("fmuc-R64")
    void everyStepRanAndEveryRestartWasRepaired() {
        final Check check = everyStepRanCheck();
        Assertions.assertTrue(check.passed(), report("every step runs, and the federation carries messages again after each restart", check));
    }

    /**
     * Both observers show exactly the users who are in the two rooms, each with the status they set last.
     */
    @Test
    @Tag("fmuc-R10")
    @Tag("fmuc-R15")
    @Tag("fmuc-R64")
    void bothRoomsShowTheSameOccupantsWithTheSameStatus() {
        final Check check = occupantsCheck();
        Assertions.assertTrue(check.passed(), report("both rooms show the users who are in them, with the status each set last", check));
    }

    /**
     * Both observers show the same subject.
     */
    @Test
    @Tag("fmuc-R34")
    @Tag("fmuc-R64")
    void bothRoomsShowTheSameSubject() {
        final Check check = subjectCheck();
        Assertions.assertTrue(check.passed(), report("both rooms show the same subject", check));
    }

    /**
     * No client saw a message more than once, also after joining again with history.
     */
    @Test
    @Tag("fmuc-R28")
    @Tag("fmuc-R64")
    void noClientSeesAMessageTwice() {
        final Check check = noDuplicatesCheck();
        Assertions.assertTrue(check.passed(), report("no client sees a message twice", check));
    }

    /**
     * Every message of the side that stayed up reached an observer of the other side: what was said while the other
     * server was down (from history, R62, or sent back, R63), and what was said while both were up and had time to cross.
     */
    @Test
    @Tag("fmuc-R62")
    @Tag("fmuc-R63")
    @Tag("fmuc-R64")
    void nothingThatTheSideThatStayedUpSaidIsLost() {
        final Check check = survivorsMessagesCheck();
        Assertions.assertTrue(check.passed(), report("every message of the side that stayed up reaches the other side", check));
    }

    /**
     * Neither server logged a line at level ERROR while the series ran, the restarts included.
     */
    @Test
    @Tag("fmuc-R43")
    void neitherServerLogsAnError() {
        final Check check = noErrorLoggedCheck();
        Assertions.assertTrue(check.passed(), report("neither server logs a line at level ERROR", check));
    }

    /**
     * The Federation page of each room shows its federation with the other as Federated.
     */
    @Test
    @Tag("fmuc-R71")
    void bothFederationPagesShowTheFederationAsFederated() {
        final Check check = federatedOnBothPagesCheck();
        Assertions.assertTrue(check.passed(), report("the Federation page of each room shows the federation as Federated", check));
    }
}

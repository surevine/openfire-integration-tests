package org.igniterealtime.openfire.integration.federation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

/**
 * The convergence soak of FMUC (XEP-0289, federated MUC), first variant: a seeded series of random joins, leaves,
 * messages, status changes and subject changes by three users on each server, in the federated rooms muc2 and muc4,
 * while the link between the servers is cut and restored ({@link FederatedTestEnvironment#cutRelay()}) or held and
 * released, a silent network failure ({@link FederatedTestEnvironment#holdRelayed()}), each time for well under the link
 * timeout. See {@link BaseFmucConvergenceIT} for the series, the seed and what a failure reports.
 *
 * After the series every outage is over, and the tests check what the FMUC profile of Openfire
 * (doc/plans/2026-11-28-fmuc-federated-muc-rework.md) promises: both rooms show the same occupants with the same status,
 * and the same subject; each observer saw every message once; no user was shown someone of the other room leaving who
 * had not left; neither server logged an error; both Federation pages show the federation standing.
 *
 * Tagged "fmuc-soak", so that only the Maven profile fmuc-soak runs it, and not -Pfmuc.
 */
@Tag("fmuc")
@Tag("fmuc-soak")
public class FmucConvergenceIT extends BaseFmucConvergenceIT {

    @Override
    protected boolean withRestarts() {
        return false;
    }

    /**
     * Every step ran, whatever the state of the link (a user joins, speaks and changes the subject at once, R8), and
     * after each outage the federation carried a message in each direction again within the recovery time (R14, R56).
     */
    @Test
    @Tag("fmuc-R8")
    @Tag("fmuc-R14")
    @Tag("fmuc-R56")
    void everyStepRanAndEveryOutageWasRepaired() {
        final Check check = everyStepRanCheck();
        Assertions.assertTrue(check.passed(), report("every step runs, and the federation carries messages again after each outage", check));
    }

    /**
     * Both observers show exactly the users who are in the two rooms, each with the status they set last.
     */
    @Test
    @Tag("fmuc-R10")
    @Tag("fmuc-R12")
    @Tag("fmuc-R15")
    @Tag("fmuc-R18")
    @Tag("fmuc-R19")
    @Tag("fmuc-R21")
    void bothRoomsShowTheSameOccupantsWithTheSameStatus() {
        final Check check = occupantsCheck();
        Assertions.assertTrue(check.passed(), report("both rooms show the users who are in them, with the status each set last", check));
    }

    /**
     * Both observers show the same subject.
     */
    @Test
    @Tag("fmuc-R32")
    @Tag("fmuc-R33")
    @Tag("fmuc-R34")
    void bothRoomsShowTheSameSubject() {
        final Check check = subjectCheck();
        Assertions.assertTrue(check.passed(), report("both rooms show the same subject", check));
    }

    /**
     * Each observer saw every message sent in either room exactly once: live, or after an outage as a delayed message.
     */
    @Test
    @Tag("fmuc-R26")
    @Tag("fmuc-R27")
    @Tag("fmuc-R28")
    @Tag("fmuc-R36")
    @Tag("fmuc-R62")
    @Tag("fmuc-R63")
    void everyMessageIsSeenOnceOnBothSides() {
        final Check check = exactlyOnceCheck();
        Assertions.assertTrue(check.passed(), report("each observer sees every message sent in either room exactly once", check));
    }

    /**
     * No user was shown an occupant of the other room leaving wrongly. An outage that lasts beyond the link timeout
     * rightly shows the other side leaving and, once the federation is re-established, returning; a leave of someone
     * who had not left is wrong when no outage had started at least the link timeout earlier, when it came after the
     * recovery from that outage, or when it was never followed by a return although that occupant was still there.
     */
    @Test
    @Tag("fmuc-R57")
    @Tag("fmuc-R59")
    @Tag("fmuc-R61")
    void noOccupantOfTheOtherRoomIsShownLeavingWrongly() {
        final Check check = noWrongLeavesCheck();
        Assertions.assertTrue(check.passed(), report("no user is shown an occupant of the other room leaving, except after an outage that lasted the link timeout, and then returning", check));
    }

    /**
     * Neither server logged a line at level ERROR while the series ran.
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

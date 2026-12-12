package org.igniterealtime.openfire.integration.federation;

import org.igniterealtime.openfire.integration.federation.BaseFmucNetworkIT.Sent;
import org.igniterealtime.openfire.integration.federation.BaseFmucNetworkIT.Watch;
import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of {@link Watch#assertOrderPerSender}, which the FMUC scenarios use to check that one sender's messages are shown
 * in the order sent. No containers are used.
 */
class FmucOrderAssertionTest {
    private static final Instant AT = Instant.parse("2026-12-12T10:00:00Z");

    @Test
    void messagesOfOneSenderShownInTheOrderSentPass() {
        final Sent sent = new Sent();
        sent.note("m1.", "ada", 1);
        sent.note("m2.", "ada", 2);
        final Watch watch = new Watch(null);
        watch.sawBody("m1.", AT);
        watch.sawBody("m2.", AT);

        assertDoesNotThrow(() -> watch.assertOrderPerSender("messages", sent), "messages shown in the order sent must pass");
    }

    @Test
    void messageOfOneSenderShownBeforeOneSentEarlierFailsEvenWithTheSameTime() {
        final Sent sent = new Sent();
        sent.note("m1.", "ada", 1);
        sent.note("m2.", "ada", 2);
        final Watch watch = new Watch(null);
        watch.sawBody("m2.", AT);
        watch.sawBody("m1.", AT);

        final AssertionFailedError failure = assertThrows(AssertionFailedError.class, () -> watch.assertOrderPerSender("messages", sent),
                "a message shown before one sent earlier must fail, also when the clock gives both sights the same time");
        assertTrue(failure.getMessage().contains("m2. was shown"), "the failure must name the message shown too early: " + failure.getMessage());
    }

    @Test
    void orderIsCheckedAcrossGroupsByWhenEachMessageWasSent() {
        final Sent duringTheOutage = new Sent();
        final Sent afterIt = new Sent();
        duringTheOutage.note("m1.", "ada", 1);
        afterIt.note("m2.", "ada", 2);
        final Watch watch = new Watch(null);
        watch.sawBody("m2.", AT);
        watch.sawBody("m1.", AT);

        assertThrows(AssertionFailedError.class, () -> watch.assertOrderPerSender("messages", afterIt, duringTheOutage),
                "messages of one sender in different groups are ordered by when they were sent, not by group");
    }

    @Test
    void differentSendersMayBeShownInAnyOrder() {
        final Sent sent = new Sent();
        sent.note("m1.", "ada", 1);
        sent.note("m2.", "ben", 2);
        final Watch watch = new Watch(null);
        watch.sawBody("m2.", AT);
        watch.sawBody("m1.", AT);

        assertDoesNotThrow(() -> watch.assertOrderPerSender("messages", sent), "there is no order between two senders");
    }

    @Test
    void messageNotSeenAndMessageShownTwiceCountByTheirFirstSight() {
        final Sent sent = new Sent();
        sent.note("m1.", "ada", 1);
        sent.note("m2.", "ada", 2);
        sent.note("m3.", "ada", 3);
        final Watch watch = new Watch(null);
        watch.sawBody("m1.", AT);
        watch.sawBody("m3.", AT);
        watch.sawBody("m1.", AT);

        assertDoesNotThrow(() -> watch.assertOrderPerSender("messages", sent),
                "a lost message is left to the loss assertions, and a message shown again later counts by its first sight");
    }
}

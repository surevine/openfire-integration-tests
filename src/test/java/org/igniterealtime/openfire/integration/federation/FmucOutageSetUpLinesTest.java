package org.igniterealtime.openfire.integration.federation;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests of how {@link FmucOutageScenarioIT} reads the session set-up lines of a server's log, with lines as Openfire
 * logs them (colour codes and thread names included). No containers are used.
 */
class FmucOutageSetUpLinesTest {
    private static final String FIRST = "xmpp1.localhost.example";
    private static final String SECOND = "xmpp2.localhost.example";

    private static final String STARTED = "2026.12.11 10:42:05.568 \u001B[36mDEBUG\u001B[m [S2SOutgoingPromise-10]: "
            + "org.jivesoftware.openfire.session.LocalOutgoingServerSession[Create outgoing session for: "
            + "{conference.xmpp2.localhost.example -> conference.xmpp1.localhost.example}] - Creating new session...";
    private static final String TIMED_OUT = "2026.12.11 10:42:17.568 \u001B[33mWARN \u001B[m [S2SOutgoingPromise-10]: "
            + "org.jivesoftware.openfire.session.LocalOutgoingServerSession - Cannot connect to XMPP domain "
            + "'conference.xmpp1.localhost.example' (from 'conference.xmpp2.localhost.example'): The connection attempt timed out "
            + "after PT10S. This is typically caused by a network configuration issue (eg: missing or invalid DNS records, "
            + "restrictive firewalls, etc.).";
    private static final String COMPLETED = "2026.12.11 10:42:53.387 \u001B[36mDEBUG\u001B[m [S2SOutgoingPromise-10]: "
            + "org.jivesoftware.openfire.session.LocalOutgoingServerSession[Authenticate local domain: "
            + "'conference.xmpp2.localhost.example' to remote domain: 'conference.xmpp1.localhost.example'] - Created a new session.";

    @Test
    void anAttemptBetweenTheGroupChatServicesIsOneBetweenTheirServers() {
        assertTrue(FmucOutageScenarioIT.names(STARTED, FmucOutageScenarioIT.SET_UP_STARTED_DOMAINS, 1, 2, SECOND, FIRST),
                "a started attempt from the second server's group chat service must count for the second server's direction");
        assertTrue(FmucOutageScenarioIT.names(TIMED_OUT, FmucOutageScenarioIT.SET_UP_TIMED_OUT_DOMAINS, 2, 1, SECOND, FIRST),
                "a timed-out attempt names the remote domain first; it must count for the direction from the second server");
        assertTrue(FmucOutageScenarioIT.names(COMPLETED, FmucOutageScenarioIT.SET_UP_COMPLETED_DOMAINS, 1, 2, SECOND, FIRST),
                "a completed attempt from the second server's group chat service must count for the second server's direction");
    }

    @Test
    void anAttemptDoesNotCountForTheOtherDirection() {
        assertFalse(FmucOutageScenarioIT.names(STARTED, FmucOutageScenarioIT.SET_UP_STARTED_DOMAINS, 1, 2, FIRST, SECOND),
                "a started attempt from the second server must not count for the direction from the first");
        assertFalse(FmucOutageScenarioIT.names(TIMED_OUT, FmucOutageScenarioIT.SET_UP_TIMED_OUT_DOMAINS, 2, 1, FIRST, SECOND),
                "a timed-out attempt from the second server must not count for the direction from the first");
        assertFalse(FmucOutageScenarioIT.names(COMPLETED, FmucOutageScenarioIT.SET_UP_COMPLETED_DOMAINS, 1, 2, FIRST, SECOND),
                "a completed attempt from the second server must not count for the direction from the first");
    }

    @Test
    void aDomainThatOnlyEndsInTheServerNameIsNotOneOfItsSubdomains() {
        final String elsewhere = STARTED.replace("{conference.xmpp2.localhost.example", "{otherxmpp2.localhost.example");
        assertFalse(FmucOutageScenarioIT.names(elsewhere, FmucOutageScenarioIT.SET_UP_STARTED_DOMAINS, 1, 2, SECOND, FIRST),
                "a domain is the server's only when it is the server's domain or a subdomain of it");
    }
}

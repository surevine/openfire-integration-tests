package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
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
 * How FMUC (XEP-0289) recovers when the first server, whose room muc2 joins muc4 on the second, is stopped (docker
 * stop, so that Openfire shuts down) and started again. See {@link BaseFmucRestartIT} for the scenario and the outcomes
 * that each test reports.
 *
 * The same restart also shows what a room that keeps its history across a restart asks for when it joins again: muc1
 * on the first server (persistent, with its conversation logged) joins a room of the fake FMUC node
 * ({@link FakeFmucNode}, a component of the second server, which stays up) before the restart and receives a message
 * from it; after the restart a user joins muc1 again, and the node sees whether the join request asks for the history
 * since the mark that muc1 kept, rather than for all of it (R64).
 */
@Tag("fmuc")
public class FmucJoiningServerRestartIT extends BaseFmucRestartIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucJoiningServerRestartIT.class);

    private static final String MARKED_ROOM = UNFEDERATED_ROOM_1;
    private static final String BEN = "ben";
    private static final Duration WIRE_TIMEOUT = Duration.ofSeconds(20);

    // How far before the latest timestamp received from the peer the history asked for at a join starts (R62).
    private static final Duration SINCE_MARGIN = Duration.ofMinutes(1);

    // Allowance for the clocks of the test and of the server, and for the time a stanza takes to cross.
    private static final Duration CLOCK_ALLOWANCE = Duration.ofSeconds(5);

    private FakeFmucNode node;
    private FakeFmucNode.JoinedRoom joined;
    private Instant messageSentAt;
    private int requestsBeforeRestart;
    private Presence requestAfterRestart;
    private final List<String> markProblems = new ArrayList<>();

    @Override
    protected boolean restartsJoiningServer() {
        return true;
    }

    @Override
    protected Failure failure() {
        return Failure.STOP;
    }

    /**
     * muc1 joins a room of the fake node, and receives a message from it whose timestamp becomes muc1's mark.
     */
    @Override
    protected void beforeServerGoesDown() {
        try {
            node = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
            final String nodeRoom = "marked-" + shortId();
            final String benUser = "ben@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk";
            joined = node.playJoinedRoom(nodeRoom).occupant(BEN, benUser, "participant", "none", "");
            CONSOLE_1.setRoomFederation(MARKED_ROOM, true, node.room(nodeRoom));
            final Occupant ada = join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, MARKED_ROOM, USER_2 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
            if (!joined.awaitJoinRequests(1, WIRE_TIMEOUT) || !ada.awaitOccupant(BEN, true, DELIVERY_TIMEOUT)) {
                markProblems.add("muc1 did not join the node's room before the restart: " + FakeFmucNode.describe(node.received()));
                return;
            }
            node.sendMessagesToBareAddress(true);
            final String body = prefix + "sets-the-mark";
            messageSentAt = Instant.now();
            node.sendGroupchat(nodeRoom, MARKED_ROOM, BEN, benUser, body);
            if (ada.awaitBody(body, DELIVERY_TIMEOUT).isEmpty()) {
                markProblems.add("The user in muc1 did not see the node's message before the restart.");
            }
            requestsBeforeRestart = joined.joinRequests().size();
        } catch (Exception e) {
            logger.warn("Could not prepare muc1's federation with the node before the restart.", e);
            markProblems.add("Could not prepare muc1's federation with the node before the restart: " + e);
        }
    }

    /**
     * A user joins muc1 again, which makes it ask the node's room to join again.
     */
    @Override
    protected void afterServerIsBack() {
        if (!markProblems.isEmpty()) {
            return;
        }
        try {
            join(XMPP1_PORT, XMPP1_DOMAIN, USER_2, PASSWORD, MARKED_ROOM, USER_2 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
            if (!joined.awaitJoinRequests(requestsBeforeRestart + 1, WIRE_TIMEOUT)) {
                markProblems.add("muc1 did not ask the node's room to join again after the restart: " + FakeFmucNode.describe(node.received()));
                return;
            }
            requestAfterRestart = joined.joinRequests().get(requestsBeforeRestart);
            logger.info("Observed: after the restart, muc1 asked to join with {}", FakeFmucNode.xml(requestAfterRestart));
        } catch (Exception e) {
            logger.warn("Could not observe muc1's join request after the restart.", e);
            markProblems.add("Could not observe muc1's join request after the restart: " + e);
        }
    }

    /**
     * After the restart, a room that keeps its history across a restart asks for the history since the mark it stored
     * before the restart (the timestamp of the latest message it received from the peer, less the minute of R62),
     * rather than for all the peer's history.
     */
    @Test
    @Tag("fmuc-R64")
    @Tag("fmuc-R62")
    void rejoinAfterTheRestartAsksForHistorySinceTheStoredMark() {
        Assertions.assertEquals(List.of(), markProblems, "The observation of muc1's rejoin could not be made.");
        final String since = FakeFmucNode.attributeOf(requestAfterRestart, "history", "since");
        Assertions.assertNotNull(since, "After the restart, muc1 (persistent, with its conversation logged) asked to join the node's room again "
                + "without 'since', so it asked for all the history instead of the history since its stored mark: " + FakeFmucNode.xml(requestAfterRestart));
        final Instant asked = Instant.parse(since);
        final Instant expected = messageSentAt.minus(SINCE_MARGIN);
        Assertions.assertTrue(!asked.isBefore(expected.minus(CLOCK_ALLOWANCE)) && !asked.isAfter(expected.plus(CLOCK_ALLOWANCE)),
                "After the restart, muc1 asked for the history since " + asked + "; the mark it stored was the time of the node's message, "
                        + messageSentAt + ", so it was expected to ask from a minute before that, " + expected + ".");
    }

    /**
     * Sets muc1 back to not federated (which also removes its stored mark) and disconnects the node, before the base
     * class restores the rest.
     */
    @AfterAll
    void restoreMarkedRoom() {
        if (!isFmuc()) {
            return;
        }
        try {
            CONSOLE_1.setRoomFederation(MARKED_ROOM, false, null);
        } catch (Exception e) {
            logger.warn("Could not set muc1 back to not federated.", e);
        }
        if (node != null) {
            node.close();
            node = null;
        }
    }
}

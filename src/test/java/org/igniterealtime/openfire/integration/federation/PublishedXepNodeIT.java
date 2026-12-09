package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Openfire federated with the reference node that follows only the published XEP-0289 (0.2.1), {@link PublishedXepNode},
 * in both roles: the node's room joins muc2 on the first server, and muc1 on the first server joins a room of the node.
 * Messages and presence cross in both directions, and a probe of Openfire's room, a ping to the node's room, is
 * answered as the node answers any request it does not implement (with an error), which Openfire must take as
 * confirming the link. A last test sends the presences of the node's occupants addressed in each of the ways the XEP's
 * examples show (claim C39).
 *
 * The node is an external component of the second server, so what it exchanges with a room on the first server crosses
 * the server-to-server connection between the servers. Its users are on {@value FakeFmucNode#REMOTE_USER_DOMAIN}, which
 * no server of the test environment hosts (R44). muc2 lists the node's room "permitted" as a room that may join it;
 * muc1 is given a room of the node to join, in the admin console, for the length of a test.
 *
 * These tests run in the FMUC run (-Pfmuc), over a healthy link. After each test the node's occupants leave, the node
 * disconnects, the users leave, muc1 is set back to not federated, and federation of muc2 and muc4 is switched off and
 * on again.
 */
@Tag("fmuc")
public class PublishedXepNodeIT extends BaseFmucWireIT {
    private static final Logger logger = LoggerFactory.getLogger(PublishedXepNodeIT.class);

    // The node's room that muc2 lists as a room that may join it.
    private static final String NODE_ROOM = FMUC_PERMITTED_PEER_ROOM.substring(0, FMUC_PERMITTED_PEER_ROOM.indexOf('@'));

    // The room that joins a room of the node.
    private static final String JOINING_ROOM = UNFEDERATED_ROOM_1;

    private static final String BEN = "ben";

    private static final Duration JOIN_ANSWER_TIMEOUT = Duration.ofSeconds(30);

    // The state that the Federation page shows for a federation that stands.
    private static final String FEDERATED = "Federated";

    private String benUser;
    private final List<PublishedXepNode> rooms = new ArrayList<>();
    private final List<Step> undo = new ArrayList<>();

    @BeforeEach
    void connectTheNode() throws Exception {
        if (!isFmuc()) {
            return;
        }
        connectNode();
        benUser = "ben-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk";
    }

    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        for (final PublishedXepNode room : rooms) {
            for (final PublishedXepNode.Occupant occupant : room.localOccupants()) {
                attempt(problems, () -> room.leave(occupant.nickname()));
            }
        }
        rooms.clear();
        for (final Step step : undo) {
            attempt(problems, step);
        }
        undo.clear();
        attempt(problems, this::closeNode);
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        throwIfAny(problems);
    }

    // --- Helpers ----------------------------------------------------------------------------------------------------

    private String received() {
        return FakeFmucNode.describe(node.received());
    }

    private Occupant memberJoinsMuc2() throws Exception {
        return join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, FEDERATED_ROOM_1, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
    }

    /**
     * The node's room "permitted" joins muc2, where a member already is, with Ben as its occupant; returns once its join
     * is answered and the member sees Ben.
     */
    private PublishedXepNode nodeJoinsMuc2(final Occupant member) throws Exception {
        final PublishedXepNode room = PublishedXepNode.joining(node, NODE_ROOM, FEDERATED_ROOM_1);
        rooms.add(room);
        room.join(BEN, benUser, "participant", "none");
        Assertions.assertTrue(PublishedXepNode.await(room::isAnswered, JOIN_ANSWER_TIMEOUT), "muc2 did not answer the join of the reference node's "
                + "room with a subject, so the test could not show anything: " + room + ". The node received: " + received());
        Assertions.assertTrue(member.awaitOccupant(BEN, true, DELIVERY_TIMEOUT), member.nickname + " in muc2 did not see " + BEN
                + ", the occupant of the reference node's room, so the test could not show anything.");
        return room;
    }

    /**
     * A room of the node, with Ben as its occupant, that muc1 is given to join.
     */
    private PublishedXepNode muc1WillJoinANodeRoom() throws Exception {
        final PublishedXepNode room = PublishedXepNode.joined(node, "xep-joined-" + shortId());
        rooms.add(room);
        room.join(BEN, benUser, "moderator", "owner");
        undo.add(() -> CONSOLE_1.setRoomFederation(JOINING_ROOM, false, null));
        CONSOLE_1.setRoomFederation(JOINING_ROOM, true, room.address());
        return room;
    }

    /**
     * user1 joins muc1, which joins the node's room; returns once the node answered and user1 sees Ben.
     */
    private Occupant adaJoinsMuc1(final PublishedXepNode room) throws Exception {
        final Occupant ada = join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, JOINING_ROOM, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(PublishedXepNode.await(() -> room.answeredRooms().contains(JOINING_ROOM), WIRE_TIMEOUT), "muc1 did not join the "
                + "reference node's room when " + ada.nickname + " joined, so the test could not show anything: " + room + ". The node received: " + received());
        Assertions.assertTrue(ada.awaitOccupant(BEN, true, DELIVERY_TIMEOUT), ada.nickname + " did not see the occupant of the reference node's room, "
                + "so the test could not show anything. The node received: " + received());
        return ada;
    }

    private static boolean sawPresenceWithStatus(final PublishedXepNode room, final String nickname, final String status) {
        return room.presenceChanges().stream().anyMatch(change -> nickname.equals(change.nickname()) && status.equals(change.status()));
    }

    /**
     * The lines of a server's log in which a room says that its link or join to the peer failed (FMUCHandler.linkFailed
     * and its join failure), excluding stanza dumps.
     */
    private static long failuresLoggedFor(final String domain, final String peer) throws Exception {
        long count = 0;
        for (final String text : List.of("The link to '" + peer + "'", "The join request to '" + peer + "'")) {
            count += serverLogLinesContaining(domain, text).stream().filter(line -> !line.contains("<")).count();
        }
        return count;
    }

    /**
     * The state that a room's Federation page shows for its federation with a peer (Joining, Federated, Waiting,
     * Interrupted or Unconfirmed), and when it last heard from the peer, or empty if the page lists no such federation.
     */
    private static Optional<String[]> federationState(final String page, final String peer) {
        final Matcher matcher = Pattern.compile(Pattern.quote(peer) + "\\s+(?:This room joins it|It joins this room)\\s+(\\S+)\\s+(\\d+ seconds ago|Never)").matcher(page);
        return matcher.find() ? Optional.of(new String[]{matcher.group(1), matcher.group(2)}) : Optional.empty();
    }

    // --- The reference node as the joining node -------------------------------------------------------------------

    /**
     * The reference node's room joins muc2 as the XEP describes, and both rooms' occupants see each other's messages
     * and presence; when its last occupant leaves, muc2 confirms with 'left'.
     */
    @Test
    @Tag("fmuc-R9")
    @Tag("fmuc-R50")
    void joiningReferenceNodeFederatesAndMessagesAndPresenceCross() throws Exception {
        final Occupant member = memberJoinsMuc2();
        final PublishedXepNode room = nodeJoinsMuc2(member);
        final boolean nodeSeesMember = PublishedXepNode.await(() -> room.hasRemoteOccupant(member.nickname), WIRE_TIMEOUT);
        final String fromNode = prefix + "from-the-node";
        final String fromMember = prefix + "from-the-member";
        final String memberStatus = prefix + "member-busy";
        final String benStatus = prefix + "ben-away";

        room.say(BEN, fromNode);
        member.room.sendMessage(fromMember);
        member.room.changeAvailabilityStatus(memberStatus, Presence.Mode.dnd);
        room.setStatus(BEN, "away", benStatus);
        final boolean memberGotIt = member.awaitBody(fromNode, DELIVERY_TIMEOUT).isPresent();
        final boolean nodeGotIt = PublishedXepNode.await(() -> room.timesDelivered(fromMember) > 0, DELIVERY_TIMEOUT);
        final boolean nodeSawStatus = PublishedXepNode.await(() -> sawPresenceWithStatus(room, member.nickname, memberStatus), DELIVERY_TIMEOUT);
        final boolean memberSawStatus = member.awaitOccupantPresence(BEN, presence -> benStatus.equals(presence.getStatus()), DELIVERY_TIMEOUT);
        room.leave(BEN);
        final boolean memberSawLeave = member.awaitOccupant(BEN, false, DELIVERY_TIMEOUT);
        final boolean left = PublishedXepNode.await(() -> room.leftReceived() > 0, WIRE_TIMEOUT);
        Thread.sleep(QUIET.toMillis());

        Assertions.assertAll(
                () -> Assertions.assertTrue(nodeSeesMember, "muc2's answer lists its occupant, which the node's room then knows of: " + room),
                () -> Assertions.assertTrue(memberGotIt, "A message from the node's occupant, sent to muc2's bare address, is delivered to the member."),
                () -> Assertions.assertEquals(1, timesReceived(member, fromNode), "It is delivered once."),
                () -> Assertions.assertTrue(nodeGotIt, "The member's message reaches the node's room: " + received()),
                () -> Assertions.assertEquals(1, room.timesDelivered(fromMember), "It reaches the node's room once."),
                () -> Assertions.assertEquals(0, room.timesDelivered(fromNode), "The node's own message is not sent back to it (primary-primary)."),
                () -> Assertions.assertTrue(nodeSawStatus, "The member's status change reaches the node's room: " + room.presenceChanges()),
                () -> Assertions.assertTrue(memberSawStatus, "The status change of the node's occupant is shown to the member. Presences seen: " + member.describePresencesOf(BEN)),
                () -> Assertions.assertTrue(memberSawLeave, "The leave of the node's occupant is shown to the member."),
                () -> Assertions.assertTrue(left, "Once the node's last occupant has left, muc2 confirms with 'left': " + received()),
                () -> Assertions.assertFalse(room.isInSet(), "The node's room is then out of the FMUC set."));
    }

    // --- The reference node as the joined node --------------------------------------------------------------------

    /**
     * muc1 joins a room of the reference node, which answers as the XEP's example does (occupants, the joiner echoed,
     * history with the legacy delay element, the subject from the occupant who set it); the user whose join started the
     * federation receives what the node holds, and messages and presence cross; when that user leaves, the node
     * confirms with 'left'.
     */
    @Test
    @Tag("fmuc-R10")
    @Tag("fmuc-R36")
    @Tag("fmuc-R50")
    void joinedReferenceNodeFederatesAndMessagesAndPresenceCross() throws Exception {
        final PublishedXepNode room = muc1WillJoinANodeRoom();
        final String before = prefix + "said-before-the-federation";
        final String subject = prefix + "subject-of-the-node";
        room.say(BEN, before);
        room.setSubject(BEN, subject);
        final String fromNode = prefix + "from-the-node";
        final String fromAda = prefix + "from-ada";
        final String adaStatus = prefix + "ada-busy";
        final String benStatus = prefix + "ben-away";

        final Occupant ada = adaJoinsMuc1(room);
        final boolean historyShown = ada.awaitBody(before, DELIVERY_TIMEOUT).isPresent();
        final boolean subjectShown = ada.awaitSubject(subject, DELIVERY_TIMEOUT);
        room.say(BEN, fromNode);
        ada.room.sendMessage(fromAda);
        ada.room.changeAvailabilityStatus(adaStatus, Presence.Mode.dnd);
        room.setStatus(BEN, "away", benStatus);
        final boolean adaGotIt = ada.awaitBody(fromNode, DELIVERY_TIMEOUT).isPresent();
        final boolean nodeGotIt = PublishedXepNode.await(() -> room.timesDelivered(fromAda) > 0, DELIVERY_TIMEOUT);
        final boolean nodeSawStatus = PublishedXepNode.await(() -> sawPresenceWithStatus(room, ada.nickname, adaStatus), DELIVERY_TIMEOUT);
        final boolean adaSawStatus = ada.awaitOccupantPresence(BEN, presence -> benStatus.equals(presence.getStatus()), DELIVERY_TIMEOUT);
        Thread.sleep(QUIET.toMillis());
        final long historyTimes = timesReceived(ada, before);
        final int benListed = CONSOLE_1.occupantsWithNickname(JOINING_ROOM, BEN);
        ada.room.leave();
        final boolean left = PublishedXepNode.await(() -> room.leftSent().contains(JOINING_ROOM), WIRE_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(historyShown, "The node's history reaches the user whose join started the federation."),
                () -> Assertions.assertEquals(1, historyTimes, "It is shown once."),
                () -> Assertions.assertTrue(subjectShown, "The node's subject, sent as the occupant who set it, is adopted. Subjects seen: " + ada.describeSubjects()),
                () -> Assertions.assertEquals(1, benListed, "While the federation stands, muc1 lists the node's occupant once."),
                () -> Assertions.assertTrue(adaGotIt, "A message from the node's occupant, sent to muc1's bare address, is delivered."),
                () -> Assertions.assertEquals(1, timesReceived(ada, fromNode), "It is delivered once."),
                () -> Assertions.assertTrue(nodeGotIt, "The user's message reaches the node's room: " + received()),
                () -> Assertions.assertEquals(1, room.timesDelivered(fromAda), "It reaches the node's room once."),
                () -> Assertions.assertEquals(0, room.timesDelivered(fromNode), "The node's own message is not sent back to it (primary-primary)."),
                () -> Assertions.assertTrue(nodeSawStatus, "The user's status change reaches the node's room: " + room.presenceChanges()),
                () -> Assertions.assertTrue(adaSawStatus, "The status change of the node's occupant is shown to the user. Presences seen: " + ada.describePresencesOf(BEN)),
                () -> Assertions.assertTrue(left, "When muc1's last user leaves, the node sees the last occupant known through muc1 leave and confirms with 'left': " + room),
                () -> Assertions.assertFalse(room.joiningRooms().contains(JOINING_ROOM), "muc1 is then out of the node's FMUC set."));
    }

    // --- The probe ------------------------------------------------------------------------------------------------

    /**
     * muc2, as the joined node, probes the reference node's room with a ping to its bare address. The node does not
     * implement XEP-0199, which XEP-0289 does not include, so it answers as RFC 6120 requires of a request it does not
     * understand: with the error service-unavailable. muc2 takes the answer as confirming the link: the federation
     * stays Federated, no failure is logged, and the node's occupant stays and goes on being heard.
     */
    @Test
    @Tag("fmuc-R54")
    void probeOfTheJoinedNodeIsAnsweredWithAnErrorAndTheLinkStaysConfirmed() throws Exception {
        final Occupant member = memberJoinsMuc2();
        final PublishedXepNode room = nodeJoinsMuc2(member);
        final long failuresBefore = failuresLoggedFor(XMPP1_DOMAIN, room.address());
        final int pingsBefore = room.pingsReceived().size();

        member.room.sendMessage(prefix + "followed-by-a-probe");
        final boolean probed = PublishedXepNode.await(() -> room.pingsReceived().size() > pingsBefore, CONFIRM_DELAY.plus(WIRE_TIMEOUT));
        Assertions.assertTrue(probed, "muc2 sent no probe after its message, so the test could not show anything: " + received());
        final FakeFmucNode.Arrival probe = room.pingsReceived().get(pingsBefore);
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(4).toMillis());
        final String page = CONSOLE_1.roomFederationText(FEDERATED_ROOM_1);
        final Optional<String[]> state = federationState(page, room.address());
        final long failuresAfter = failuresLoggedFor(XMPP1_DOMAIN, room.address());
        final String after = prefix + "after-the-probe";
        room.say(BEN, after);
        final boolean heard = member.awaitBody(after, DELIVERY_TIMEOUT).isPresent();
        logger.info("Observed: muc2 probed {} with {}; the node answered with service-unavailable; {}s later muc2's Federation page showed {} "
                        + "(last heard from: {}); failures logged for the node's room: {} before, {} after.", room.address(), FakeFmucNode.xml(probe.stanza()),
                PROBE_TIMEOUT.plusSeconds(4).toSeconds(), state.map(s -> s[0]).orElse("no row"), state.map(s -> s[1]).orElse("-"), failuresBefore, failuresAfter);

        Assertions.assertAll(
                () -> Assertions.assertEquals(FEDERATED_ROOM_1, probe.stanza().getFrom().toString(), "The probe comes from muc2's bare address."),
                () -> Assertions.assertEquals(room.address(), probe.stanza().getTo().toString(), "The probe goes to the node's room's bare address."),
                () -> Assertions.assertEquals(FEDERATED, state.map(s -> s[0]).orElse(null), "After the probe timeout, muc2's federation with the node's room is still Federated: " + page),
                () -> Assertions.assertEquals(failuresBefore, failuresAfter, "muc2 logs no failure of the link to the node's room."),
                () -> Assertions.assertEquals(0, room.leftReceived(), "muc2 sends the node's room no end notice: " + received()),
                () -> Assertions.assertTrue(member.seesOccupant(BEN), "The node's occupant stays in muc2."),
                () -> Assertions.assertTrue(heard, "What the node's occupant says is still delivered."));
    }

    /**
     * muc1, as the joining node, probes the reference node's room in the same way, and takes the error as confirming
     * the link: the federation stays Federated, no failure is logged, and muc1 does not join again.
     */
    @Test
    @Tag("fmuc-R54")
    void probeOfTheJoiningNodeIsAnsweredWithAnErrorAndTheLinkStaysConfirmed() throws Exception {
        final PublishedXepNode room = muc1WillJoinANodeRoom();
        final Occupant ada = adaJoinsMuc1(room);
        final long failuresBefore = failuresLoggedFor(XMPP1_DOMAIN, room.address());
        final int pingsBefore = room.pingsReceived().size();

        ada.room.sendMessage(prefix + "followed-by-a-probe");
        final boolean probed = PublishedXepNode.await(() -> room.pingsReceived().size() > pingsBefore, CONFIRM_DELAY.plus(WIRE_TIMEOUT));
        Assertions.assertTrue(probed, "muc1 sent no probe after its message, so the test could not show anything: " + received());
        final FakeFmucNode.Arrival probe = room.pingsReceived().get(pingsBefore);
        Thread.sleep(PROBE_TIMEOUT.plusSeconds(4).toMillis());
        final String page = CONSOLE_1.roomFederationText(JOINING_ROOM);
        final Optional<String[]> state = federationState(page, room.address());
        final long failuresAfter = failuresLoggedFor(XMPP1_DOMAIN, room.address());
        final String after = prefix + "after-the-probe";
        room.say(BEN, after);
        final boolean heard = ada.awaitBody(after, DELIVERY_TIMEOUT).isPresent();
        logger.info("Observed: muc1 probed {} with {}; the node answered with service-unavailable; {}s later muc1's Federation page showed {} "
                        + "(last heard from: {}); failures logged for the node's room: {} before, {} after; join requests received: {}.", room.address(),
                FakeFmucNode.xml(probe.stanza()), PROBE_TIMEOUT.plusSeconds(4).toSeconds(), state.map(s -> s[0]).orElse("no row"),
                state.map(s -> s[1]).orElse("-"), failuresBefore, failuresAfter, room.joinRequests().size());

        Assertions.assertAll(
                () -> Assertions.assertEquals(JOINING_ROOM, probe.stanza().getFrom().toString(), "The probe comes from muc1's bare address."),
                () -> Assertions.assertEquals(room.address(), probe.stanza().getTo().toString(), "The probe goes to the node's room's bare address."),
                () -> Assertions.assertEquals(FEDERATED, state.map(s -> s[0]).orElse(null), "After the probe timeout, muc1's federation with the node's room is still Federated: " + page),
                () -> Assertions.assertEquals(failuresBefore, failuresAfter, "muc1 logs no failure of the link to the node's room."),
                () -> Assertions.assertEquals(1, room.joinRequests().size(), "muc1 does not join the node's room again: " + received()),
                () -> Assertions.assertTrue(ada.seesOccupant(BEN), "The node's occupant stays in muc1."),
                () -> Assertions.assertTrue(heard, "What the node's occupant says is still delivered."));
    }

    // --- Addressing (claim C39) -----------------------------------------------------------------------------------

    /**
     * The XEP's examples address an occupant's presence from the joined node to the joining node in three ways: to the
     * joining room's bare address (the answer to a join), to the same nickname in the joining room (Hatter's join, in
     * "Additional user joins FMUC room"), and to another occupant's nickname there (Hatter's leave, sent to Hamlet, in
     * "User leaves FMUC node"). Openfire, as the joining node, shows a join and a leave sent in each.
     */
    @Test
    @DisplayName("C39: presence from the joined node is shown however the XEP's examples address it")
    void presenceFromTheJoinedNodeIsShownInEachAddressingOfTheExamples() throws Exception {
        final PublishedXepNode room = muc1WillJoinANodeRoom();
        final Occupant ada = adaJoinsMuc1(room);
        final String bare = JOINING_ROOM;
        final String sameNickname = JOINING_ROOM + "/";
        final String otherNickname = JOINING_ROOM + "/" + ada.nickname;
        final String cleo = "cleo-" + shortId();
        final String dan = "dan-" + shortId();
        final String eve = "eve-" + shortId();

        room.joinAddressedTo(bare, cleo, "cleo-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk", "participant", "none");
        room.joinAddressedTo(sameNickname + dan, dan, "dan-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk", "participant", "none");
        room.joinAddressedTo(otherNickname, eve, "eve-" + shortId() + "@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk", "participant", "none");
        final boolean cleoJoined = ada.awaitOccupant(cleo, true, DELIVERY_TIMEOUT);
        final boolean danJoined = ada.awaitOccupant(dan, true, DELIVERY_TIMEOUT);
        final boolean eveJoined = ada.awaitOccupant(eve, true, DELIVERY_TIMEOUT);
        room.leaveAddressedTo(bare, cleo);
        room.leaveAddressedTo(sameNickname + dan, dan);
        room.leaveAddressedTo(otherNickname, eve);
        final boolean cleoLeft = ada.awaitOccupant(cleo, false, DELIVERY_TIMEOUT);
        final boolean danLeft = ada.awaitOccupant(dan, false, DELIVERY_TIMEOUT);
        final boolean eveLeft = ada.awaitOccupant(eve, false, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(cleoJoined, "A join addressed to the joining room's bare address is shown."),
                () -> Assertions.assertTrue(danJoined, "A join addressed to the same nickname in the joining room is shown."),
                () -> Assertions.assertTrue(eveJoined, "A join addressed to another occupant's nickname in the joining room is shown."),
                () -> Assertions.assertTrue(cleoLeft, "A leave addressed to the joining room's bare address is shown."),
                () -> Assertions.assertTrue(danLeft, "A leave addressed to the same nickname in the joining room is shown."),
                () -> Assertions.assertTrue(eveLeft, "A leave addressed to another occupant's nickname in the joining room is shown."),
                () -> Assertions.assertTrue(ada.seesOccupant(BEN), "The node's first occupant stays listed throughout."));
    }
}

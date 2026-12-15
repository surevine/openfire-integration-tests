package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of the Federation page of a room in the admin console (muc-room-federation.jsp), as the FMUC
 * profile of Openfire (doc/plans/2026-11-28-fmuc-federated-muc-rework.md, R69 to R71) describes it: the page sets
 * whether federation is on, the room that the room joins and the rooms that may join it, refuses settings that
 * cannot work, shows the state of each federation, and can stop one.
 *
 * What the tests read from the page, and expect the page to keep:
 *
 * - the field {@value AdminConsole#PERMITTED_ROOMS_PARAMETER}: a text area with one bare room address on each line;
 * - for each federation, the address of the other room and the name of its state as the profile's model has it:
 *   "Joining", "Federated", "Waiting" or "Interrupted";
 * - the reason for the last change of state (for a refusal, the text of the refusal);
 * - "there is no ongoing federation" when the room has none, as the page says today.
 *
 * The settings are tried on muc1 of the first server, which the other FMUC tests leave unfederated, and are set back
 * after each test.
 */
@Tag("fmuc")
public class FmucAdminConsoleIT extends BaseFmucWireIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucAdminConsoleIT.class);

    private static final String ROOM = UNFEDERATED_ROOM_1;
    private static final String ROOM_NAME = ROOM.substring(0, ROOM.indexOf('@'));

    // The conference service of the first server, whose FMUC settings page is tried, and a list of presence extensions
    // to save on it.
    private static final String SERVICE = "conference";
    private static final String STRIPPED = "http://jabber.org/protocol/caps,{vcard-temp:x:update}x";

    private static final String FIRST_PERMITTED = "first-permitted@conference.elsewhere.example";
    private static final String SECOND_PERMITTED = "second-permitted@rooms.another.example";

    // The names of the states of a federation, as the page shows them.
    private static final String FEDERATED = "Federated";
    private static final String WAITING = "Waiting";

    // Time for a federation that an administrator stopped to be re-established by the joining room's retry.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(60);

    private final List<Step> undo = new ArrayList<>();

    @BeforeEach
    void rememberToRestoreTheRoom() {
        undo.add(() -> {
            final AdminConsole.SaveResult cleared = CONSOLE_1.saveRoomFederation(ROOM, false, null, List.of());
            if (!cleared.saved()) {
                // A page without the field for the permitted rooms (an Openfire without the rework) still takes the rest.
                CONSOLE_1.setRoomFederation(ROOM, false, null);
            }
        });
    }

    @AfterEach
    void restore() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        attempt(problems, this::leaveAll);
        for (final Step step : undo) {
            attempt(problems, step);
        }
        undo.clear();
        attempt(problems, this::closeNode);
        throwIfAny(problems);
    }

    @Test
    @Tag("fmuc-R70")
    @Tag("fmuc-R69")
    void permittedRoomsAreSavedShownAndStoredWithTheRoom() throws Exception {
        final AdminConsole.SaveResult result = CONSOLE_1.saveRoomFederation(ROOM, true, null, List.of(FIRST_PERMITTED, SECOND_PERMITTED));

        final List<String> shown = CONSOLE_1.permittedRooms(ROOM);
        final String stored = fmucInboundNodes(XMPP1_DOMAIN, ROOM_NAME);
        Assertions.assertAll(
                () -> Assertions.assertTrue(result.saved(), "The Federation page did not save a list of permitted rooms: " + result.pageText()),
                () -> Assertions.assertEquals(List.of(FIRST_PERMITTED, SECOND_PERMITTED), shown, "The page shows the rooms that may join the room, one on each line."),
                () -> Assertions.assertNotNull(stored, "The permitted rooms are stored with the room's settings (fmucInboundNodes)."),
                () -> Assertions.assertEquals(List.of(FIRST_PERMITTED, SECOND_PERMITTED), stored == null ? null : Arrays.stream(stored.split("\\R")).map(String::trim).filter(line -> !line.isEmpty()).toList(),
                        "The permitted rooms are stored as they were entered, in the column that held them before: there is no schema change."));
    }

    @Test
    @Tag("fmuc-R70")
    void savingThePageWithoutChangingTheListKeepsIt() throws Exception {
        Assertions.assertTrue(CONSOLE_1.saveRoomFederation(ROOM, true, null, List.of(FIRST_PERMITTED)).saved(), "The Federation page did not save a list of permitted rooms, so the test could not show anything.");

        CONSOLE_1.setRoomFederation(ROOM, false, null);

        Assertions.assertEquals(List.of(FIRST_PERMITTED), CONSOLE_1.permittedRooms(ROOM), "Saving the page with the list as it shows it keeps the list.");
    }

    @Test
    @Tag("fmuc-R70")
    void addressesThatCannotBePermittedRoomsAreRefused() throws Exception {
        Assertions.assertTrue(CONSOLE_1.saveRoomFederation(ROOM, true, null, List.of(FIRST_PERMITTED)).saved(), "The Federation page did not save a list of permitted rooms, so the test could not show anything.");
        final List<List<String>> refused = List.of(
                List.of("not an address"),
                List.of("domain-only.example"),
                List.of("room@conference.elsewhere.example/nickname"),
                List.of(FIRST_PERMITTED, "@conference.elsewhere.example"),
                List.of(ROOM));

        for (final List<String> permitted : refused) {
            final AdminConsole.SaveResult result = CONSOLE_1.saveRoomFederation(ROOM, true, null, permitted);
            Assertions.assertFalse(result.saved(), "The Federation page saved a list of permitted rooms that holds an address that is not a bare room address, or the room's own address: " + permitted);
            Assertions.assertFalse(result.pageText().isBlank(), "The page says why it did not save.");
        }
        Assertions.assertEquals(List.of(FIRST_PERMITTED), CONSOLE_1.permittedRooms(ROOM), "Settings that are refused change nothing: the list is as it was.");
    }

    @Test
    @Tag("fmuc-R70")
    void outboundPeersThatCannotWorkAreRefused() throws Exception {
        final AdminConsole.SaveResult self = CONSOLE_1.saveRoomFederation(ROOM, true, ROOM, List.of());
        final AdminConsole.SaveResult alsoPermitted = CONSOLE_1.saveRoomFederation(ROOM, true, FIRST_PERMITTED, List.of(FIRST_PERMITTED, SECOND_PERMITTED));
        final AdminConsole.SaveResult withResource = CONSOLE_1.saveRoomFederation(ROOM, true, FIRST_PERMITTED + "/nickname", List.of());
        final AdminConsole.SaveResult good = CONSOLE_1.saveRoomFederation(ROOM, true, FIRST_PERMITTED, List.of(SECOND_PERMITTED));

        Assertions.assertAll(
                () -> Assertions.assertFalse(self.saved(), "A room cannot be given its own address as the room that it joins."),
                () -> Assertions.assertFalse(alsoPermitted.saved(), "The room that a room joins cannot also be on its list of rooms that may join it."),
                () -> Assertions.assertFalse(withResource.saved(), "The room that a room joins must be a bare room address."),
                () -> Assertions.assertTrue(good.saved(), "An outbound peer and a list of permitted rooms that do not overlap are saved: " + good.pageText()));
    }

    /**
     * The FMUC settings page of a conference service saves a timing default for the service, an override for one peer
     * server and a list of presence extensions, shows them when it is opened again, and stores them as properties of
     * the service (so that no table or column is added). Everything is set back after the test.
     */
    @Test
    @Tag("fmuc-R86")
    @Tag("fmuc-R85")
    void serviceFederationSettingsAreSavedAndShown() throws Exception {
        final String peer = "conference-" + shortId() + ".south.example";
        undo.add(() -> CONSOLE_1.saveServiceFederation(SERVICE, Map.of(), ""));
        undo.add(() -> CONSOLE_1.removePeerFederation(SERVICE, peer));

        final AdminConsole.SaveResult service = CONSOLE_1.saveServiceFederation(SERVICE, Map.of("PROBE_TIMEOUT", 45L), STRIPPED);
        final AdminConsole.SaveResult override = CONSOLE_1.savePeerFederation(SERVICE, peer, Map.of("LINK_TIMEOUT", 75L));
        final AdminConsole.SaveResult refused = CONSOLE_1.savePeerFederation(SERVICE, "room@" + peer, Map.of("LINK_TIMEOUT", 75L));

        final String shownDefault = CONSOLE_1.serviceFederationField(SERVICE, "service_PROBE_TIMEOUT");
        final String shownStrip = CONSOLE_1.serviceFederationField(SERVICE, "strip");
        final String page = CONSOLE_1.serviceFederationText(SERVICE);
        Assertions.assertAll(
                () -> Assertions.assertTrue(service.saved(), "The FMUC settings page of the service did not save the service's default and list: " + service.pageText()),
                () -> Assertions.assertTrue(override.saved(), "The FMUC settings page of the service did not save an override for a peer: " + override.pageText()),
                () -> Assertions.assertFalse(refused.saved(), "The page refuses an address that is not a domain as the name of a peer."),
                () -> Assertions.assertEquals("45", shownDefault, "The page shows the service's default as it was saved."),
                () -> Assertions.assertEquals(STRIPPED, shownStrip, "The page shows the list of presence extensions as it was saved."),
                () -> Assertions.assertTrue(page.contains(peer) && page.contains("link timeout 75 s"), "The page lists the peer with a summary of its override: " + page),
                () -> Assertions.assertEquals("45", mucServiceProperty(XMPP1_DOMAIN, SERVICE, "fmuc.timing.link.probe-timeout"),
                        "The service's default is stored as a property of the service, in seconds."),
                () -> Assertions.assertEquals("link.timeout=75", mucServiceProperty(XMPP1_DOMAIN, SERVICE, "fmuc.peer." + peer),
                        "The override is stored as a property of the service named after the peer's domain."),
                () -> Assertions.assertEquals(STRIPPED, listProperty(XMPP1_DOMAIN, "xmpp.muc.room.fmuc.relay.presence.strip"),
                        "The list of presence extensions is stored as the server-wide list property that the rooms read."));
    }

    @Test
    @Tag("fmuc-R71")
    void pageShowsTheStateOfTheFederationOnBothSides() throws Exception {
        final Federated federated = federate();

        final String joining = CONSOLE_1.roomFederationText(FEDERATED_ROOM_1);
        final String joinedPage = CONSOLE_2.roomFederationText(FEDERATED_ROOM_2);
        logger.info("Observed: the Federation page of muc2 with {} and {} in the rooms: {}", federated.first().nickname, federated.second().nickname, joining);

        Assertions.assertAll(
                () -> Assertions.assertTrue(joining.contains(FEDERATED_ROOM_2), "The page of the joining room names its outbound peer: " + joining),
                () -> Assertions.assertTrue(joining.contains(FEDERATED), "The page of the joining room shows the state of its federation, Federated: " + joining),
                () -> Assertions.assertTrue(joinedPage.contains(FEDERATED_ROOM_1), "The page of the joined room names each room that joined it: " + joinedPage),
                () -> Assertions.assertTrue(joinedPage.contains(FEDERATED), "The page of the joined room shows the state of each joining node, Federated: " + joinedPage));
    }

    @Test
    @Tag("fmuc-R71")
    void pageShowsWhyAJoinFailedAndThatItWillBeTriedAgain() throws Exception {
        connectNode();
        final String nodeRoom = "refusing-" + shortId();
        final String reason = "Refused for the test " + shortId() + ".";
        final FakeFmucNode.JoinedRoom refusing = node.playJoinedRoom(nodeRoom).refuse(reason);
        CONSOLE_1.setRoomFederation(ROOM, true, node.room(nodeRoom));

        join(XMPP1_PORT, XMPP1_DOMAIN, USER_1, PASSWORD, ROOM, USER_1 + "-" + shortId(), MucEnterConfiguration.Builder::requestNoHistory);
        Assertions.assertTrue(refusing.awaitJoinRequests(1, WIRE_TIMEOUT), "muc1 did not ask the node's room to join it, so the test could not show anything.");
        Thread.sleep(1_000);
        final String page = CONSOLE_1.roomFederationText(ROOM);

        Assertions.assertAll(
                () -> Assertions.assertTrue(page.contains(node.room(nodeRoom)), "The page names the outbound peer: " + page),
                () -> Assertions.assertTrue(page.contains(WAITING) || page.contains("Joining"), "The page shows the state of the federation after a refusal, Waiting (or Joining, during a new attempt): " + page),
                () -> Assertions.assertTrue(page.contains(reason), "The page shows the reason for the last change of state: the text of the refusal: " + page));
    }

    @Test
    @Tag("fmuc-R71")
    void administratorCanStopAFederationWhichTheJoiningRoomThenReEstablishes() throws Exception {
        final Federated federated = federate();

        CONSOLE_1.stopRoomFederation(FEDERATED_ROOM_1, FEDERATED_ROOM_2);
        final boolean firstSawLeave = federated.first().awaitOccupant(federated.second().nickname, false, DELIVERY_TIMEOUT);
        final Crossing crossing = awaitCrossing(federated.first(), federated.second(), RECOVERY_TIMEOUT);
        final boolean firstSeesSecondAgain = federated.first().awaitOccupant(federated.second().nickname, true, DELIVERY_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(firstSawLeave, "When an administrator stops the federation of muc2, the occupants of the other room are removed, which users of muc2 see as leaving."),
                () -> Assertions.assertTrue(federated.first().room.isJoined() && federated.second().room.isJoined(), "The users stay in their own rooms."),
                () -> Assertions.assertTrue(crossing.both(), "A federation that an administrator stops may be re-established by the joining room's retry: " + crossing.describe() + "."),
                () -> Assertions.assertTrue(firstSeesSecondAgain, "Once it is re-established the occupants of the other room are listed again."));
    }
}

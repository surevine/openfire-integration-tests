package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smackx.mam.MamManager;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.impl.JidCreate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of searching the history of a room in FMUC (XEP-0289, federated MUC): a user who searches the
 * archive of the federated room on their own server, with Message Archive Management (XEP-0313), finds the messages
 * that were sent in the room on both servers.
 *
 * In Openfire, Message Archive Management on a room is provided by the Monitoring plugin, which the FMUC run installs on
 * both servers (FederatedTestEnvironment, {@value FederatedTestEnvironment#FMUC_PLUGIN_DIRECTORY_PROPERTY}). Each test
 * puts one user in each federated room, waits until messages cross in both directions, and has each of them send a
 * message, which the other sees live. A user of one server who is not in the room then searches that server's room.
 * The archive is written in the background, so the search is repeated until it finds both messages, or until
 * {@link #ARCHIVE_TIMEOUT} passes. The message sent on the searcher's own server is asserted on first, so that a test
 * fails, saying so, if the archive does not work at all.
 *
 * The tests assert what a user finds, not how the servers store it.
 */
@Tag("fmuc")
public class FmucHistoryIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucHistoryIT.class);

    // Time for a message to be found in the archive of a room after it was sent.
    private static final Duration ARCHIVE_TIMEOUT = Duration.ofSeconds(30);

    // Time between searches while waiting for the archive.
    private static final Duration SEARCH_INTERVAL = Duration.ofSeconds(2);

    // How many archived messages are asked for per page of search results.
    private static final int PAGE_SIZE = 100;

    // How far back a search goes. The rooms keep their archives for the whole run, so a search is limited to the
    // messages of the last few minutes; the margin covers a difference between the clocks of the host and the servers.
    private static final Duration SEARCH_WINDOW = Duration.ofMinutes(10);

    /**
     * One side of the federation: a server, its federated room, the user who sends in it, and the user who searches it.
     */
    private record Side(String description, int port, String domain, String room, String sender, String searcher) {
        String where() {
            return room.substring(0, room.indexOf('@')) + " on " + description;
        }
    }

    private static final Side FIRST = new Side("the first server", XMPP1_PORT, XMPP1_DOMAIN, FEDERATED_ROOM_1, USER_1, USER_2);
    private static final Side SECOND = new Side("the second server", XMPP2_PORT, XMPP2_DOMAIN, FEDERATED_ROOM_2, USER_4, USER_3);

    /**
     * A user of the first server who searches the archive of muc2 finds a message sent in muc2 and a message sent in
     * muc4 on the second server.
     */
    @Test
    @Tag("fmuc-R68")
    void archiveSearchOnFirstServerFindsMessagesFromBothServers() throws Exception {
        assertArchiveSearchFindsBoth(FIRST, SECOND);
    }

    /**
     * A user of the second server who searches the archive of muc4 finds a message sent in muc4 and a message sent in
     * muc2 on the first server.
     */
    @Test
    @Tag("fmuc-R68")
    void archiveSearchOnSecondServerFindsMessagesFromBothServers() throws Exception {
        assertArchiveSearchFindsBoth(SECOND, FIRST);
    }

    private void assertArchiveSearchFindsBoth(Side searchSide, Side otherSide) throws Exception {
        // Arrange
        final Occupant local = join(searchSide);
        final Occupant remote = join(otherSide);
        awaitFederation(local, remote);
        awaitFederation(remote, local);

        final String localBody = prefix + "sent-on-" + searchSide.domain();
        final String remoteBody = prefix + "sent-on-" + otherSide.domain();
        local.room.sendMessage(localBody);
        remote.room.sendMessage(remoteBody);
        Assertions.assertTrue(remote.awaitBody(localBody, DELIVERY_TIMEOUT).isPresent(),
                "A user in " + otherSide.where() + " did not see the message sent in " + searchSide.where()
                + ", so the test could not show what the archive holds.");
        Assertions.assertTrue(local.awaitBody(remoteBody, DELIVERY_TIMEOUT).isPresent(),
                "A user in " + searchSide.where() + " did not see the message sent in " + otherSide.where()
                + ", so the test could not show what the archive holds.");

        final AbstractXMPPConnection searcherConnection = connect(searchSide.port(), searchSide.domain(), searchSide.searcher(), PASSWORD);
        final MamManager archive = MamManager.getInstanceFor(searcherConnection, JidCreate.entityBareFrom(searchSide.room()));
        Assertions.assertTrue(archive.isSupported(),
                searchSide.where() + " does not offer Message Archive Management (XEP-0313), so the test could not search "
                + "it. The Monitoring plugin provides it.");

        // Act
        final Set<String> wanted = Set.of(localBody, remoteBody);
        Set<String> found = Set.of();
        final Instant deadline = Instant.now().plus(ARCHIVE_TIMEOUT);
        while (true) {
            found = search(archive).stream().filter(wanted::contains).collect(Collectors.toSet());
            if (found.containsAll(wanted) || !Instant.now().isBefore(deadline)) {
                break;
            }
            Thread.sleep(SEARCH_INTERVAL.toMillis());
        }
        logger.info("A search of the archive of {} by {} found, of the messages of this test: {}.", searchSide.where(), searchSide.searcher(), found);

        // Assert
        Assertions.assertTrue(found.contains(localBody),
                "A user of " + searchSide.description() + " who searched the archive of " + searchSide.where()
                + " did not find, within " + ARCHIVE_TIMEOUT.toSeconds() + " seconds, a message sent in that room by "
                + local.nickname + ", a user of the same server, so the archive of the room does not work at all.");
        Assertions.assertTrue(found.contains(remoteBody),
                "A user of " + searchSide.description() + " who searched the archive of " + searchSide.where()
                + " found the message sent on that server, but did not find, within " + ARCHIVE_TIMEOUT.toSeconds()
                + " seconds, the message that " + remote.nickname + " sent in " + otherSide.where()
                + ", which users in " + searchSide.where() + " saw live.");
    }

    /**
     * Searches the archive for the messages of the last {@link #SEARCH_WINDOW}, page by page.
     *
     * @return the bodies of the messages found, in order
     */
    private static List<String> search(MamManager archive) throws Exception {
        final MamManager.MamQuery query = archive.queryArchive(MamManager.MamQueryArgs.builder()
                .limitResultsSince(Date.from(Instant.now().minus(SEARCH_WINDOW)))
                .setResultPageSizeTo(PAGE_SIZE)
                .build());
        final List<Message> messages = new ArrayList<>(query.getMessages());
        while (!query.isComplete()) {
            final List<Message> page = query.pageNext(PAGE_SIZE);
            if (page.isEmpty()) {
                break;
            }
            messages.addAll(page);
        }
        return messages.stream().map(Message::getBody).filter(Objects::nonNull).toList();
    }

    private Occupant join(Side side) throws Exception {
        final String nickname = side.sender() + "-" + prefix.substring("fmuc-".length(), "fmuc-".length() + 8);
        return join(side.port(), side.domain(), side.sender(), PASSWORD, side.room(), nickname, MucEnterConfiguration.Builder::requestNoHistory);
    }
}

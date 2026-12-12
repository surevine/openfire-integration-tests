package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Stanza;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * A diagnostic, not a test of a rule: it measures and records what Openfire returns to a room when a stanza that the
 * room sent to another server cannot be delivered, and what an Openfire room answers to a ping from the bare address of
 * a room. The failure detection of FMUC is designed on these two answers, so they are measured rather than assumed.
 *
 * The room that sends is a room of the fake FMUC node ({@link FakeFmucNode}), an external component of the second
 * server: what the second server returns to it is what Openfire returns to any room it hosts, since both are
 * components to its routing.
 *
 * Every measurement is logged, and written to {@code fmuc-link-measurement.txt} in the directory of the run's server
 * logs. The class is tagged {@code fmuc-diagnostic}, which the FMUC run leaves out; run it with
 * {@code ./mvnw verify -Pfmuc -Dopenfire.it.fmuc.diagnostics=fmuc-excludes-nothing -Dit.test=FmucLinkMeasurementIT}.
 */
@Tag("fmuc")
@Tag("fmuc-diagnostic")
public class FmucLinkMeasurementIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(FmucLinkMeasurementIT.class);

    private static final String FMUC = "<fmuc xmlns='" + FakeFmucNode.FMUC_NAMESPACE + "' from='measure@" + FakeFmucNode.REMOTE_USER_DOMAIN + "/desk'/>";

    // A domain that no DNS resolves (RFC 6761), with the name of a conference service.
    private static final String UNRESOLVABLE_SERVICE = "conference.unreachable.invalid";

    // Time for the second server to give up on a connection to another server and return what it could not deliver.
    private static final Duration RETURN_TIMEOUT = Duration.ofMinutes(3);

    // Time for a room on the first server to answer a ping over an established link.
    private static final Duration ANSWER_TIMEOUT = Duration.ofSeconds(30);

    private static final List<String> MEASUREMENTS = new ArrayList<>();

    private FakeFmucNode node;
    private String room;

    @BeforeEach
    void connectNode() throws Exception {
        if (!isFmuc()) {
            return;
        }
        node = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
        room = "measure-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @AfterEach
    void disconnectNode() throws Exception {
        try {
            if (isFmuc()) {
                restoreRelay();
            }
        } finally {
            if (node != null) {
                node.close();
            }
        }
        if (isFmuc()) {
            final List<Exception> problems = new ArrayList<>();
            restoreServerToServer(problems);
            throwIfAny(problems);
        }
    }

    @AfterAll
    static void writeMeasurements() throws Exception {
        if (MEASUREMENTS.isEmpty()) {
            return;
        }
        final Path directory = Path.of(System.getProperty(LOG_DIRECTORY_PROPERTY, ".")).toAbsolutePath();
        Files.createDirectories(directory);
        final Path file = directory.resolve("fmuc-link-measurement.txt");
        Files.write(file, MEASUREMENTS, StandardCharsets.UTF_8);
        logger.info("Measurements written to {}.", file);
    }

    /**
     * A presence, a groupchat message and a ping to a room on a domain that cannot be resolved.
     */
    @Test
    void stanzasToADomainThatCannotBeResolvedAreReturned() throws Exception {
        final String target = "harbour@" + UNRESOLVABLE_SERVICE;

        final List<Optional<Stanza>> returned = sendAndAwaitReturns("unresolvable domain", target);

        Assertions.assertEquals(3, returned.stream().filter(Optional::isPresent).count(), "The second server must return "
                + "each of the three stanzas that it could not deliver to a domain that cannot be resolved; see the measurements logged.");
    }

    /**
     * A presence, a groupchat message and a ping to a room on the first server, while the link between the servers is
     * down: connections are closed and new ones refused.
     */
    @Test
    void stanzasToAServerThatRefusesConnectionsAreReturned() throws Exception {
        cutRelay();

        final List<Optional<Stanza>> returned = sendAndAwaitReturns("link down, connections refused", FEDERATED_ROOM_1);

        Assertions.assertEquals(3, returned.stream().filter(Optional::isPresent).count(), "The second server must return "
                + "each of the three stanzas that it could not deliver while the link to the first server was down; see the measurements logged.");
    }

    /**
     * A ping from the bare address of a room to a room that exists on the first server, and to one that does not.
     */
    @Test
    void pingFromARoomAddressIsAnsweredByRoomsThatExistAndThatDoNot() throws Exception {
        final String from = node.room(room);
        final String missing = "no-such-room-" + UUID.randomUUID().toString().substring(0, 8) + "@conference." + XMPP1_DOMAIN;

        final Optional<Stanza> existing = ping("ping to a room that exists (" + FEDERATED_ROOM_1 + ")", from, FEDERATED_ROOM_1, ANSWER_TIMEOUT);
        final Optional<Stanza> absent = ping("ping to a room that does not exist", from, missing, ANSWER_TIMEOUT);
        final Optional<Stanza> service = ping("ping to the conference service", from, "conference." + XMPP1_DOMAIN, ANSWER_TIMEOUT);

        Assertions.assertAll(
                () -> Assertions.assertTrue(existing.isPresent(), "A ping from a room address to a room that exists must be answered; see the measurements logged."),
                () -> Assertions.assertTrue(absent.isPresent(), "A ping from a room address to a room that does not exist must be answered; see the measurements logged."),
                () -> Assertions.assertTrue(service.isPresent(), "A ping from a room address to the conference service must be answered; see the measurements logged."));
    }

    private List<Optional<Stanza>> sendAndAwaitReturns(final String situation, final String target) throws Exception {
        final String occupant = node.room(room) + "/Measure";
        final String presenceId = "presence-" + UUID.randomUUID();
        final String messageId = "message-" + UUID.randomUUID();

        final Instant sent = Instant.now();
        node.sendRaw("<presence id='" + presenceId + "' from='" + occupant + "' to='" + target + "/Measure'>"
                + "<x xmlns='http://jabber.org/protocol/muc'/><x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/></x>"
                + FMUC + "</presence>");
        node.sendRaw("<message type='groupchat' id='" + messageId + "' from='" + occupant + "' to='" + target + "'>"
                + "<body>measurement</body>" + FMUC + "</message>");

        final List<Optional<Stanza>> returned = new ArrayList<>();
        returned.add(awaitAndRecord(situation + ": presence to " + target + "/Measure", presenceId, sent, RETURN_TIMEOUT));
        returned.add(awaitAndRecord(situation + ": groupchat message to " + target, messageId, sent, RETURN_TIMEOUT));
        returned.add(ping(situation + ": ping to " + target, node.room(room), target, RETURN_TIMEOUT));
        return returned;
    }

    private Optional<Stanza> ping(final String what, final String from, final String to, final Duration timeout) throws Exception {
        final String id = "ping-" + UUID.randomUUID();
        final Instant sent = Instant.now();
        node.sendRaw("<iq type='get' id='" + id + "' from='" + from + "' to='" + to + "'><ping xmlns='urn:xmpp:ping'/></iq>");
        return awaitAndRecord(what + " from " + from, id, sent, timeout);
    }

    private Optional<Stanza> awaitAndRecord(final String what, final String id, final Instant sent, final Duration timeout) throws Exception {
        final Optional<Stanza> answer = node.await(stanza -> id.equals(stanza.getStanzaId()), timeout);
        final String line = "MEASUREMENT [" + what + "] after " + Duration.between(sent, Instant.now()).toMillis() + " ms: "
                + answer.map(stanza -> "from='" + stanza.getFrom() + "' to='" + stanza.getTo() + "' fmuc element "
                        + (stanza.toXML().toString().contains(FakeFmucNode.FMUC_NAMESPACE) ? "kept" : "absent") + " xml=" + stanza.toXML())
                .orElse("nothing was returned within " + timeout.toSeconds() + " s");
        logger.info(line);
        synchronized (MEASUREMENTS) {
            MEASUREMENTS.add(line);
        }
        return answer;
    }
}

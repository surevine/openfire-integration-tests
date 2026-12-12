package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smack.tcp.XMPPTCPConnectionConfiguration;
import org.jivesoftware.smackx.iqversion.VersionManager;
import org.jivesoftware.smackx.iqversion.packet.Version;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jxmpp.jid.impl.JidCreate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Integration tests of Stream Management (XEP-0198) on server-to-server connections, with resumption: when the
 * connection between the two servers breaks, the stream is resumed on a new connection, and every message arrives once,
 * in order.
 *
 * The tests show that the stream was resumed, and not only that the messages were sent again: before the break, the
 * acknowledgements of some messages that did arrive are lost. Only on resumption does the sending server learn that
 * they arrived (from the 'h' of {@code <resumed/>}), so that it doesn't send them again. Without resumption, it sends
 * every unacknowledged message again on the new connection, and those messages arrive twice.
 *
 * Runs only when {@value FederatedTestEnvironment#STREAM_MANAGEMENT_PROPERTY} is {@code true}, which enables Stream
 * Management with resumption on both servers and routes their connections through a relay that the tests control, and
 * only against Openfire {@value #FIRST_VERSION} or later, which has Stream Management on server-to-server connections
 * (OF-2425). Against an earlier version, such as on Openfire's maintenance branches, the tests are skipped.
 */
@Tag("federation")
@Tag("stream-management")
public class StreamManagementFederationIT extends BaseFederationIT {
    private static final Logger logger = LoggerFactory.getLogger(StreamManagementFederationIT.class);

    // The first Openfire version with Stream Management on server-to-server connections.
    static final String FIRST_VERSION = "5.2.0";

    // Messages that arrive before the connection breaks, but whose acknowledgements are lost; that are lost in flight;
    // and that are sent while the connection is broken.
    private static final int UNACKNOWLEDGED = 4;
    private static final int IN_FLIGHT = 3;
    private static final int WHILE_BROKEN = 2;

    // Time for all messages to arrive after the break: the stream is resumed on a new connection.
    private static final Duration DELIVERY_TIMEOUT = Duration.ofSeconds(60);

    // Time for the messages to be lost in flight to leave the sending server and reach the relay.
    private static final Duration IN_FLIGHT_TIMEOUT = Duration.ofSeconds(10);

    // How long the recipient is watched once every message has arrived, for one that arrives twice.
    private static final Duration DUPLICATE_WINDOW = Duration.ofSeconds(2);

    // How often a wait checks its condition.
    private static final Duration POLL_INTERVAL = Duration.ofMillis(200);

    // The version of Openfire under test, as the first server reports it.
    private static String version;

    @BeforeAll
    static void findServerVersion() throws Exception {
        if (isStreamManagement()) {
            version = serverVersion();
        }
    }

    // Checked before each test, rather than once for the class, so that each skipped test is reported as skipped.
    @BeforeEach
    void requireStreamManagement() {
        Assumptions.assumeTrue(isStreamManagement(), "Stream Management on server-to-server connections is not enabled for this run");
        Assumptions.assumeTrue(isAtLeast(version, FIRST_VERSION),
                "Openfire " + version + " has no Stream Management on server-to-server connections (added in " + FIRST_VERSION + ")");
    }

    /**
     * The version of Openfire that the first server reports (XEP-0092).
     */
    private static String serverVersion() throws Exception {
        final AbstractXMPPConnection connection = connect(XMPP1_PORT, XMPP1_DOMAIN, USER_1);
        try {
            final Version version = VersionManager.getInstanceFor(connection).getVersion(JidCreate.domainBareFrom(XMPP1_DOMAIN));
            return version.getVersion();
        } finally {
            connection.disconnect();
        }
    }

    /**
     * Whether a version string, such as "5.2.0 Alpha" or "5.1.1", is at least a version such as "5.2.0". Only the
     * numbers at its start are compared.
     */
    static boolean isAtLeast(String version, String minimum) {
        final int[] actual = numbers(version);
        final int[] required = numbers(minimum);
        for (int i = 0; i < required.length; i++) {
            final int part = i < actual.length ? actual[i] : 0;
            if (part != required[i]) {
                return part > required[i];
            }
        }
        return true;
    }

    private static int[] numbers(String version) {
        final Matcher matcher = Pattern.compile("^\\s*(\\d+(?:\\.\\d+)*)").matcher(version);
        if (!matcher.find()) {
            throw new IllegalArgumentException("Not a version: " + version);
        }
        final String[] parts = matcher.group(1).split("\\.");
        final int[] result = new int[parts.length];
        for (int i = 0; i < parts.length; i++) {
            result[i] = Integer.parseInt(parts[i]);
        }
        return result;
    }

    /**
     * Messages from a user of the first server to a user of the second server, over the connection that the first server
     * opened: some arrive but their acknowledgements are lost, then some are lost in flight, then the connection breaks,
     * and more are sent while it is broken.
     */
    @Test
    void messagesArriveOnceAfterBrokenConnection() throws Exception {
        assertDeliveredOnceAfterBreak(XMPP1_PORT, XMPP1_DOMAIN, USER_1, XMPP2_PORT, XMPP2_DOMAIN, USER_3);
    }

    /**
     * As {@link #messagesArriveOnceAfterBrokenConnection()}, from the second server to the first, so that each server
     * is tested as the server that resumes its outgoing stream and as the server on which the stream is resumed.
     */
    @Test
    void messagesArriveOnceAfterBrokenConnectionFromSecondServer() throws Exception {
        assertDeliveredOnceAfterBreak(XMPP2_PORT, XMPP2_DOMAIN, USER_4, XMPP1_PORT, XMPP1_DOMAIN, USER_2);
    }

    private void assertDeliveredOnceAfterBreak(int senderPort, String senderDomain, String sender,
                                               int recipientPort, String recipientDomain, String recipient) throws Exception {
        final AbstractXMPPConnection senderConnection = connect(senderPort, senderDomain, sender);
        final AbstractXMPPConnection recipientConnection = connect(recipientPort, recipientDomain, recipient);
        final List<String> received = Collections.synchronizedList(new ArrayList<>());
        // The start of the body of each message that this run of the test sends, by which the recipient tells them from
        // messages that other tests, or earlier runs of this one, left behind (such as offline messages).
        final String prefix = "sm-" + UUID.randomUUID() + "-";
        try {
            // A synchronous listener is called in the order in which the stanzas arrive. Only this run's messages are counted.
            recipientConnection.addStanzaListener(
                    stanza -> received.add(((Message) stanza).getBody()),
                    stanza -> stanza instanceof Message message && message.getType() == Message.Type.chat
                            && message.getBody() != null && message.getBody().startsWith(prefix));

            // Messages go to the recipient's full JID: one to the bare JID can be stored offline if it arrives before the
            // recipient's initial presence has been processed.
            final String to = recipientConnection.getUser().toString();

            // The first message sets up the server-to-server connection, on which Stream Management is enabled.
            final String first = send(senderConnection, to, prefix);
            waitFor(received, List.of(first), Duration.ofSeconds(30), Duration.ZERO);
            Assertions.assertTrue(received.contains(first), "The first message, which sets up the server-to-server connection, was not received.");

            final List<String> sent = new ArrayList<>();
            logger.info("Dropping what {} sends back: the next {} message(s) arrive, but are not acknowledged.", recipientDomain, UNACKNOWLEDGED);
            dropRelayed(recipientDomain, RelayDirection.TO_SENDING_SERVER);
            for (int i = 0; i < UNACKNOWLEDGED; i++) {
                sent.add(send(senderConnection, to, prefix));
            }
            waitFor(received, sent, Duration.ofSeconds(30), Duration.ZERO);
            Assertions.assertTrue(received.containsAll(sent), "The messages sent before the connection was broken did not arrive.");

            logger.info("Dropping what {} sends: the next {} message(s) are lost in flight.", senderDomain, IN_FLIGHT);
            dropRelayed(recipientDomain, RelayDirection.TO_RECEIVING_SERVER);
            final long receivedFromSenderBefore = relayedBytesFrom(senderDomain);
            final List<String> inFlight = new ArrayList<>();
            for (int i = 0; i < IN_FLIGHT; i++) {
                inFlight.add(send(senderConnection, to, prefix));
            }
            sent.addAll(inFlight);
            // Those messages must have left the sending server and reached the relay, which drops them, so that they are
            // lost in flight rather than sent after the break: the relay has received at least their bodies from it.
            final long inFlightBytes = inFlight.stream().mapToLong(body -> body.getBytes(StandardCharsets.UTF_8).length).sum();
            final boolean leftTheSender = awaitCondition(() -> relayedBytesFrom(senderDomain) - receivedFromSenderBefore >= inFlightBytes, IN_FLIGHT_TIMEOUT);
            Assertions.assertTrue(leftTheSender, "The messages to be lost in flight did not reach the relay from " + senderDomain + " within "
                    + IN_FLIGHT_TIMEOUT.toSeconds() + " s, so the test could not show that they were lost in flight.");

            logger.info("Breaking the connection, and sending {} message(s) while it is broken.", WHILE_BROKEN);
            breakRelayedConnections();
            for (int i = 0; i < WHILE_BROKEN; i++) {
                sent.add(send(senderConnection, to, prefix));
            }

            waitFor(received, sent, DELIVERY_TIMEOUT, DUPLICATE_WINDOW);
            final List<String> arrived = new ArrayList<>(received);
            arrived.remove(first);
            Assertions.assertEquals(sent, arrived,
                    "Each message must arrive once, in the order in which it was sent, after the server-to-server connection broke. "
                    + "A message that arrives twice was sent again although it had arrived: the stream was not resumed.");
        } finally {
            if (senderConnection.isConnected()) {
                senderConnection.disconnect();
            }
            if (recipientConnection.isConnected()) {
                recipientConnection.disconnect();
            }
        }
    }

    private static AbstractXMPPConnection connect(int port, String domain, String user) throws Exception {
        final XMPPTCPConnectionConfiguration config = XMPPTCPConnectionConfiguration.builder()
                .setHost("localhost")
                .setPort(port)
                .setXmppDomain(domain)
                .setUsernameAndPassword(user, PASSWORD)
                .setSecurityMode(XMPPTCPConnectionConfiguration.SecurityMode.disabled)
                .setConnectTimeout(5000)
                .build();
        final AbstractXMPPConnection connection = new XMPPTCPConnection(config);
        connection.connect();
        connection.login();
        return connection;
    }

    private static String send(AbstractXMPPConnection connection, String to, String prefix) throws Exception {
        // The body identifies the message: a copy that is sent again carries the same body.
        final String id = prefix + UUID.randomUUID();
        final Message message = connection.getStanzaFactory()
                .buildMessageStanza()
                .to(JidCreate.from(to))
                .ofType(Message.Type.chat)
                .setBody(id)
                .build();
        connection.sendStanza(message);
        return id;
    }

    /**
     * Waits until every expected ID was received, or the timeout passes, and then for the given time more, so that a
     * message that arrives twice is seen.
     *
     * @param duplicates how long to go on watching once everything expected has arrived (zero where a duplicate does not
     *                   matter yet)
     */
    private static void waitFor(List<String> received, List<String> expected, Duration timeout, Duration duplicates) throws Exception {
        awaitCondition(() -> {
            synchronized (received) {
                return received.containsAll(expected);
            }
        }, timeout);
        if (!duplicates.isZero()) {
            Thread.sleep(duplicates.toMillis());
        }
    }

    /**
     * A condition that may need I/O to check, such as reading the relay's counters.
     */
    private interface Condition {
        boolean holds() throws Exception;
    }

    /**
     * Checks a condition every {@link #POLL_INTERVAL} until it holds or the timeout passes.
     *
     * @return whether it held in time
     */
    private static boolean awaitCondition(Condition condition, Duration timeout) throws Exception {
        final Instant deadline = Instant.now().plus(timeout);
        while (true) {
            if (condition.holds()) {
                return true;
            }
            if (!Instant.now().isBefore(deadline)) {
                return false;
            }
            Thread.sleep(POLL_INTERVAL.toMillis());
        }
    }

    /**
     * Leaves the relay as the next test expects to find it, whether this test passed or not: it relays in both
     * directions again, and the connections on which this test dropped data are broken, so that later tests start on
     * new ones.
     */
    @AfterEach
    void restoreTheRelay() throws Exception {
        if (!isStreamManagement()) {
            return;
        }
        restoreRelay();
        breakRelayedConnections();
    }
}

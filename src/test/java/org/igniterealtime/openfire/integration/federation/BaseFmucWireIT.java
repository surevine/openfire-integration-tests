package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.packet.Stanza;
import org.jivesoftware.smackx.muc.packet.MUCUser;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class for the wire-level tests of FMUC (XEP-0289, federated MUC): one Openfire room against the fake FMUC node
 * ({@link FakeFmucNode}), which plays the other room, sends exactly what a test tells it to and keeps exactly what
 * Openfire sends. Each side of Openfire is thereby tested on its own against the wire format of its FMUC profile
 * (Openfire, doc/plans/2026-11-28-fmuc-federated-muc-rework.md): two Openfire servers that are wrong in the same way
 * cannot pass these tests.
 *
 * The node is an external component of the second server, so what it exchanges with a room on the first server
 * crosses the ordinary server-to-server connection.
 */
public abstract class BaseFmucWireIT extends BaseFmucIT {
    // Time for a stanza to cross between Openfire and the fake node, in either direction.
    protected static final Duration WIRE_TIMEOUT = Duration.ofSeconds(20);

    // How long the node, or a user, is watched for something that must not arrive.
    protected static final Duration QUIET = Duration.ofSeconds(6);

    // The timings that fmuc.sql sets for the FMUC run, which the tests of timers wait for.
    protected static final Duration JOIN_TIMEOUT = Duration.ofSeconds(10);
    protected static final Duration RETRY_INITIAL = Duration.ofSeconds(2);
    protected static final Duration CONFIRM_DELAY = Duration.ofSeconds(1);
    protected static final Duration PROBE_INTERVAL_SETTING = Duration.ofSeconds(20);
    protected static final Duration PROBE_TIMEOUT = Duration.ofSeconds(10);

    // The link timeout, which fmuc.sql leaves at its default: after a failure, the occupants known through the peer stay
    // listed for this long, and are then shown as leaving. A test that shows that occupants see no change after a
    // failure looks within this grace.
    protected static final Duration LINK_TIMEOUT = Duration.ofSeconds(10);

    // How long a test that has just seen a failure watches for something that must not happen, and still ends well
    // within the link timeout of the failure.
    protected static final Duration WITHIN_THE_GRACE = Duration.ofSeconds(3);

    // The system property of the hold-and-repeat layer.
    protected static final String HOLD_AND_REPEAT_PROPERTY = "xmpp.muc.room.fmuc.link.hold-and-repeat";

    // The value of the hold-and-repeat property that the run starts the servers with (true in the profile
    // fmuc-hold-and-repeat), to which a test that switches the layer on sets it back.
    protected static final String HOLD_AND_REPEAT_OF_THE_RUN = Boolean.toString(isFmucHoldAndRepeat());

    private static final Pattern UUID_FORM = Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    protected FakeFmucNode node;

    protected void connectNode() throws Exception {
        node = FakeFmucNode.connect(fmucPeerComponentAddress(), FMUC_PEER_COMPONENT_DOMAIN, FMUC_PEER_COMPONENT_SECRET);
    }

    protected void closeNode() {
        if (node != null) {
            node.close();
            node = null;
        }
    }

    /**
     * A condition on a stanza that the node received: that it came from a room (its bare address, or an occupant address
     * in it) and also matches the given condition.
     */
    protected static Predicate<Stanza> from(final String room, final Predicate<Stanza> condition) {
        return stanza -> stanza.getFrom() != null && stanza.getFrom().asBareJid().toString().equals(room) && condition.test(stanza);
    }

    protected static String nicknameOf(final Stanza stanza) {
        return stanza.getFrom() == null ? null : stanza.getFrom().getResourceOrEmpty().toString();
    }

    protected static boolean isAvailablePresenceOf(final Stanza stanza, final String nickname) {
        return stanza instanceof Presence presence && presence.getType() == Presence.Type.available && nickname.equals(nicknameOf(stanza))
                && !FakeFmucNode.isEndNotice(stanza) && !FakeFmucNode.isRejection(stanza);
    }

    protected static boolean isUnavailablePresenceOf(final Stanza stanza, final String nickname) {
        return stanza instanceof Presence presence && presence.getType() == Presence.Type.unavailable && nickname.equals(nicknameOf(stanza));
    }

    protected static boolean isGroupchatWithBody(final Stanza stanza, final String body) {
        return stanza instanceof Message message && message.getType() == Message.Type.groupchat && FakeFmucNode.hasBody(stanza, body);
    }

    protected static boolean isUuid(final String text) {
        return text != null && UUID_FORM.matcher(text).matches();
    }

    /**
     * Waits until the node has received, from a room, a stanza that matches a condition.
     */
    protected Optional<Stanza> awaitFrom(final String room, final Predicate<Stanza> condition, final Duration timeout) throws InterruptedException {
        return node.await(from(room, condition), timeout);
    }

    /**
     * The stanzas that the node has received from a room that match a condition, in order.
     */
    protected List<Stanza> receivedFrom(final String room, final Predicate<Stanza> condition) {
        return node.received().stream().filter(from(room, condition)).toList();
    }

    /**
     * Whether a user was sent, from an occupant of their room, an unavailable presence that carries a status code.
     */
    protected static boolean sawLeaveWithStatus(final Occupant viewer, final String nickname, final int code) {
        synchronized (viewer.presences) {
            return viewer.presences.stream()
                    .filter(presence -> presence.getType() == Presence.Type.unavailable && nickname.equals(nicknameOf(presence)))
                    .map(MUCUser::from)
                    .anyMatch(user -> user != null && user.getStatus().contains(MUCUser.Status.create(code)));
        }
    }

    /**
     * Whether a user was sent an unavailable presence from an occupant of their room since a given number of presences.
     */
    protected static boolean sawLeaveSince(final Occupant viewer, final String nickname, final int presencesBefore) {
        synchronized (viewer.presences) {
            return viewer.presences.subList(presencesBefore, viewer.presences.size()).stream()
                    .anyMatch(presence -> presence.getType() == Presence.Type.unavailable && nickname.equals(nicknameOf(presence)));
        }
    }

    /**
     * How many messages with a body a user has received.
     */
    protected static long timesReceived(final Occupant viewer, final String body) {
        synchronized (viewer.received) {
            return viewer.received.stream().filter(message -> body.equals(message.getBody())).count();
        }
    }

    /**
     * The instant that a timestamp states, or null when there is none or it cannot be parsed, so that an assertion on a
     * stanza that lacks one fails with its message and not with an exception.
     */
    protected static Instant parseStamp(final String stamp) {
        try {
            return stamp == null ? null : Instant.parse(stamp);
        } catch (java.time.format.DateTimeParseException e) {
            return null;
        }
    }

    /**
     * Whether a timestamp states an instant that is not before one instant and not after another.
     */
    protected static boolean isBetween(final String stamp, final Instant notBefore, final Instant notAfter) {
        final Instant instant = parseStamp(stamp);
        return instant != null && !instant.isBefore(notBefore) && !instant.isAfter(notAfter);
    }
}

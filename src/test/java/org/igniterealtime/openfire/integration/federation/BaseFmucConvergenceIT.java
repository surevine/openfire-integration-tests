package org.igniterealtime.openfire.integration.federation;

import org.jivesoftware.smack.AbstractXMPPConnection;
import org.jivesoftware.smack.filter.AndFilter;
import org.jivesoftware.smack.filter.FromMatchesFilter;
import org.jivesoftware.smack.filter.StanzaTypeFilter;
import org.jivesoftware.smack.packet.Message;
import org.jivesoftware.smack.packet.Presence;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smackx.delay.packet.DelayInformation;
import org.jivesoftware.smackx.muc.MucEnterConfiguration;
import org.jivesoftware.smackx.muc.MultiUserChat;
import org.jivesoftware.smackx.muc.MultiUserChatManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestInstance;
import org.jxmpp.jid.EntityBareJid;
import org.jxmpp.jid.EntityFullJid;
import org.jxmpp.jid.impl.JidCreate;
import org.jxmpp.jid.parts.Resourcepart;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.igniterealtime.openfire.integration.federation.FederatedTestEnvironment.*;

/**
 * Base class of the convergence soak of FMUC (XEP-0289, federated MUC): a seeded series of random steps by three users
 * on each server, in the federated rooms muc2 (first server, the joining room) and muc4 (second server, the joined
 * room), with faults between the steps; then everything is restored, the test waits for quiet, and each test of the
 * class checks one invariant that the FMUC profile of Openfire (doc/plans/2026-11-28-fmuc-federated-muc-rework.md)
 * promises after any such series.
 *
 * The users of each server are its administrator, who is a moderator of the rooms, changes the subject and stays in the
 * room throughout (the observer, from whose client the invariants are checked), and two users who join and leave. The
 * steps are: a user joins (under a nickname not used before in the run), leaves, sends a message, changes their status,
 * or an observer changes the subject; and the faults that a subclass adds (a break or a silent failure of the link
 * between the servers, or a server that goes down and comes back). After a fault is repaired, each observer sends a
 * message and the series waits until the other observer has seen it (a recovery step), so that each outage is over
 * before the next begins. While a fault lasts, at most {@value #MESSAGES_PER_OUTAGE} messages are sent, so that what
 * the federation must recover stays within the 25 messages that a room's history keeps by default (R37).
 *
 * The series is a function of the seed alone: the steps are generated before any is run, from the seed and a model of
 * who is in which room, and logged with the seed before the first step. The seed is the system property
 * {@value #SEED_PROPERTY} (a number, or "random" for a new one), {@value #DEFAULT_SEED} by default; the number of
 * steps is {@value #STEPS_PROPERTY}, {@value #DEFAULT_STEPS} by default. A step that cannot be run (a join that fails,
 * say) is recorded with its error and the series goes on; what the users do afterwards follows from what really
 * happened, so the timings, not the steps, are all that can differ between two runs of a seed.
 *
 * A failure names the seed, the first step at which the check diverges (the step that last touched what differs), the
 * steps around it, and the file beside the server logs that holds the whole step list with the time each step ran
 * ({@code fmuc-soak-<class>-seed-<seed>.txt} in {@value FederatedTestEnvironment#LOG_DIRECTORY_PROPERTY}).
 *
 * The scenario runs once, before the tests of the class; each test reports one invariant. The users stay in the rooms
 * from one test to the next, and everything is restored after the last.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public abstract class BaseFmucConvergenceIT extends BaseFmucIT {
    private static final Logger logger = LoggerFactory.getLogger(BaseFmucConvergenceIT.class);

    /** The system property that holds the seed of the series: a number, or "random". */
    public static final String SEED_PROPERTY = "openfire.it.fmuc.soak.seed";

    /** The system property that holds the number of steps of the series. */
    public static final String STEPS_PROPERTY = "openfire.it.fmuc.soak.steps";

    /** The seed when none is given: one fixed series, so that the soak of each gate repeats the same steps. */
    public static final long DEFAULT_SEED = 20261128L;

    /** The number of steps when none is given. */
    public static final int DEFAULT_STEPS = 200;

    // The most messages sent while a fault lasts, until the recovery step after it. The rooms keep the default of 25
    // messages of history (R37), and what is recovered after a fault is drawn from it (R62, R63); the margin covers the
    // messages sent just before the fault that had not yet been confirmed, and the two messages of the recovery step.
    protected static final int MESSAGES_PER_OUTAGE = 15;

    // How long a recovery step waits for each observer's message to reach the other observer. A failure is seen within
    // the probe timeout of 10 seconds, a failed join is retried within 10, so a federation is normally re-established
    // within half a minute.
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(90);

    // The link timeout, which fmuc.sql leaves at its default of 10 seconds: once it has passed since a failure, the
    // occupants of the other room are rightly shown leaving, and shown again when the federation is re-established
    // (R57, R59, R61). A failure is seen no sooner than the fault that causes it, so a leave that is right comes no
    // sooner than this after the fault started; the allowance covers the second at which deadlines are acted on.
    private static final Duration LINK_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration LEAVE_ALLOWANCE = Duration.ofSeconds(2);

    // How long the end of the series waits for both observers to show the same occupants, with the same status, and the
    // same subject, as the model: the time for the last presences to cross, and for removals by difference (R15) that
    // wait for the next probe.
    private static final Duration CONVERGENCE_TIMEOUT = Duration.ofSeconds(90);

    // How long the end of the series then waits with nothing happening, so that a message delivered a second time late
    // (a repeat after a join, R63) is seen before the messages are counted.
    private static final Duration QUIET_AFTER_CONVERGENCE = Duration.ofSeconds(15);

    // The shortest and longest pause after each step.
    private static final int MIN_PAUSE_MS = 100;
    private static final int MAX_PAUSE_MS = 1200;

    // How many steps a fault lasts: from the step that starts it, a number of other steps in this range.
    private static final int MIN_FAULT_STEPS = 3;
    private static final int MAX_FAULT_STEPS = 20;

    // The most times a server goes down in a series (the variant with restarts); each restart takes up to a minute.
    private static final int MAX_RESTARTS = 3;

    // How much history the observer of a server that came back asks for when it joins again: what a room keeps.
    private static final int REJOIN_HISTORY_STANZAS = 25;

    // What the Federation page of a room shows for a federation in the Federated state (as FmucAdminConsoleIT reads it).
    private static final String FEDERATED = "Federated";

    // What a server's log marks a line at level ERROR with (as FmucForgedSenderIT reads it).
    private static final String ERROR_IN_LOG = "ERROR";

    // How many steps before and after the first diverging step a failure message shows.
    private static final int STEPS_AROUND = 6;

    // The modes that a status change chooses from.
    private static final Presence.Mode[] MODES = {Presence.Mode.available, Presence.Mode.away, Presence.Mode.xa, Presence.Mode.dnd, Presence.Mode.chat};

    /**
     * The two servers, each with its federated room and its admin console.
     */
    protected enum Side {
        FIRST(1, XMPP1_PORT, XMPP1_DOMAIN, FEDERATED_ROOM_1, CONSOLE_1, USER_1, USER_2),
        SECOND(2, XMPP2_PORT, XMPP2_DOMAIN, FEDERATED_ROOM_2, CONSOLE_2, USER_3, USER_4);

        final int number;
        final int port;
        final String domain;
        final String room;
        final AdminConsole console;
        final List<String> users;

        Side(int number, int port, String domain, String room, AdminConsole console, String... users) {
            this.number = number;
            this.port = port;
            this.domain = domain;
            this.room = room;
            this.console = console;
            this.users = List.of(users);
        }

        Side other() {
            return this == FIRST ? SECOND : FIRST;
        }

        String describe() {
            return (this == FIRST ? "muc2 on the first server" : "muc4 on the second server");
        }
    }

    /**
     * A user of one server: the observer (its administrator) or one of the two users who come and go.
     */
    protected record Participant(Side side, String user, String password, boolean observer) {
        String label() {
            return user + "@" + side.number;
        }
    }

    /**
     * What a step does.
     */
    protected enum Kind {
        JOIN, LEAVE, MESSAGE, STATUS, SUBJECT,
        /** The relay closes every connection between the servers and refuses new ones ({@link FederatedTestEnvironment#cutRelay()}). */
        CUT, RESTORE,
        /** The relay holds back everything between the servers, closing nothing ({@link FederatedTestEnvironment#holdRelayed()}). */
        HOLD, RELEASE,
        /** Each observer sends a message, and the step waits until the other observer has seen it. */
        RECOVER,
        /** A server is stopped or killed ({@link Fault}). */
        DOWN, UP,
        /** The observer of a server that came back joins again, asking for history. */
        REJOIN
    }

    /**
     * How a server goes down in a step of kind {@link Kind#DOWN}.
     */
    protected enum Fault {
        /** Stopped: Openfire shuts down. */
        STOP,
        /** Its process killed: Openfire does not shut down, its connections are closed. */
        KILL
    }

    /**
     * One step of the series, and what happened when it ran.
     */
    protected static final class Step {
        final int index;
        final Kind kind;
        final Participant who;
        final Side side;
        final Presence.Mode mode;
        final String text;
        final Fault fault;
        final long pauseMillis;
        Instant started;
        Instant ended;
        String outcome = "not run";
        // The nickname that the step acted as (a join, a leave, a message, a status change), once known.
        String nickname;

        Step(int index, Kind kind, Participant who, Side side, Presence.Mode mode, String text, Fault fault, long pauseMillis) {
            this.index = index;
            this.kind = kind;
            this.who = who;
            this.side = side;
            this.mode = mode;
            this.text = text;
            this.fault = fault;
            this.pauseMillis = pauseMillis;
        }

        String describe() {
            final StringBuilder description = new StringBuilder("#" + index + " " + kind);
            if (who != null) {
                description.append(" ").append(who.label());
            }
            if (nickname != null) {
                description.append(" as ").append(nickname);
            }
            if (side != null && who == null) {
                description.append(" ").append(side.domain);
            }
            if (fault != null) {
                description.append(" (").append(fault).append(")");
            }
            if (mode != null) {
                description.append(" ").append(mode);
            }
            if (text != null) {
                description.append(" '").append(text).append("'");
            }
            return description.toString();
        }

        String describeRun() {
            return describe() + " [" + (started == null ? "-" : started) + " to " + (ended == null ? "-" : ended) + ", then " + pauseMillis
                    + " ms]: " + outcome;
        }
    }

    /**
     * Something that a client received, and when.
     */
    protected record Seen<T>(Instant at, T stanza) {
    }

    /**
     * A user's client in a room for one session (from a join until the leave, or until its server goes down), and
     * everything that it received from the room in that time.
     */
    protected static final class Client {
        final Participant participant;
        final String nickname;
        final AbstractXMPPConnection connection;
        final MultiUserChat room;
        final List<Seen<Presence>> presences = Collections.synchronizedList(new ArrayList<>());
        final List<Seen<Message>> messages = Collections.synchronizedList(new ArrayList<>());
        Presence.Mode mode = Presence.Mode.available;
        String status = "";
        // When the user started to leave, or the user's server went down; null while in the room.
        Instant leftAt;
        boolean dropped;

        Client(Participant participant, String nickname, AbstractXMPPConnection connection, MultiUserChat room) {
            this.participant = participant;
            this.nickname = nickname;
            this.connection = connection;
            this.room = room;
        }

        boolean inRoom() {
            return leftAt == null;
        }

        /**
         * How many messages with the body the client received.
         */
        long count(String body) {
            synchronized (messages) {
                return messages.stream().filter(seen -> body.equals(seen.stanza().getBody())).count();
            }
        }

        /**
         * The occupants that the client sees in its room, by nickname, each with its mode and status.
         */
        Map<String, String> view() throws Exception {
            final Map<String, String> view = new TreeMap<>();
            for (final EntityFullJid address : room.getOccupants()) {
                final Presence presence = room.getOccupantPresence(address);
                view.put(address.getResourceOrEmpty().toString(), presence == null ? "(no presence)" : state(presence.getMode(), presence.getStatus()));
            }
            return view;
        }
    }

    /**
     * A message that a step sent.
     */
    protected record Sent(String body, Side side, int step, Instant at) {
    }

    /**
     * A fault that kept the servers apart: when it started (the link was cut or held, or a server went down) and when
     * it ended (the link was restored or released, or the server was started again).
     */
    protected record Outage(Instant start, Instant end) {
        Duration length() {
            return Duration.between(start, end);
        }
    }

    /**
     * The problems that a check found, and the first step at which it diverged (-1 for none).
     */
    protected record Check(List<String> problems, int firstStep) {
        boolean passed() {
            return problems.isEmpty();
        }
    }

    // --- What the subclass chooses ------------------------------------------------------------------------------------

    /**
     * Whether the series takes the link between the servers down and holds it (the first variant), or stops or kills
     * a server and starts it again (the second). The two are not mixed.
     */
    protected abstract boolean withRestarts();

    // --- The run ---------------------------------------------------------------------------------------------------------

    protected long seed;
    protected List<Step> steps = List.of();
    protected final List<Client> clients = Collections.synchronizedList(new ArrayList<>());
    protected final List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
    private final Map<Participant, Client> current = new LinkedHashMap<>();
    private final Map<Participant, Integer> joins = new HashMap<>();
    private final Map<String, List<Integer>> stepsByNickname = new HashMap<>();
    private final Map<Side, List<String>> errorLinesBefore = new HashMap<>();
    private final List<Outage> outages = new ArrayList<>();
    private Instant outageStarted;
    private Kind faultInPlace;
    private Path stepFile;
    private boolean scenarioRan;

    // What the end of the series found, for the tests to report.
    protected final Map<Side, Map<String, String>> finalViews = new HashMap<>();
    protected Map<String, String> expectedView = Map.of();
    protected final Map<Side, String> finalSubjects = new HashMap<>();
    protected final Map<Side, String> federationPages = new HashMap<>();
    protected final Map<Side, List<String>> newErrorLines = new HashMap<>();

    @Override
    protected boolean keepUsersBetweenTests() {
        return true;
    }

    protected static Participant observer(Side side) {
        return new Participant(side, ADMIN, ADMIN_PASSWORD, true);
    }

    protected static List<Participant> participants() {
        final List<Participant> all = new ArrayList<>();
        for (final Side side : Side.values()) {
            all.add(observer(side));
            for (final String user : side.users) {
                all.add(new Participant(side, user, PASSWORD, false));
            }
        }
        return all;
    }

    /**
     * Generates the series, runs it, restores everything, waits for quiet, and records what each observer then shows.
     */
    @BeforeAll
    void performScenario() throws Exception {
        Assumptions.assumeTrue(isFmuc(), "FMUC is not enabled for this run");
        prefix = newPrefix();
        seed = seed();
        final int count = Integer.getInteger(STEPS_PROPERTY, DEFAULT_STEPS);
        steps = plan(new Random(seed), count);
        stepFile = Path.of(System.getProperty(LOG_DIRECTORY_PROPERTY, "target")).resolve("fmuc-soak-" + getClass().getSimpleName() + "-seed-" + seed + ".txt");
        logger.info("FMUC soak {}: seed {} (rerun with -D{}={}), {} steps:\n{}", getClass().getSimpleName(), seed, SEED_PROPERTY, seed, steps.size(),
                steps.stream().map(Step::describe).collect(Collectors.joining("\n")));
        writeStepFile();

        for (final Side side : Side.values()) {
            errorLinesBefore.put(side, serverLogLinesContaining(side.domain, ERROR_IN_LOG));
        }

        // The observers join, and messages cross in both directions before the first step.
        for (final Side side : Side.values()) {
            joinClient(observer(side), -1, false);
        }
        final Step start = new Step(0, Kind.RECOVER, null, null, null, null, null, 0);
        runRecover(start);
        if (!start.outcome.startsWith("recovered")) {
            throw new IllegalStateException("Seed " + seed + ": the federation of muc2 and muc4 did not carry a message in each direction before the "
                    + "first step, so the soak could not show anything: " + start.outcome);
        }

        scenarioRan = true;
        for (final Step step : steps) {
            run(step);
        }
        awaitQuiet();
        writeStepFile();
    }

    private long seed() {
        final String value = System.getProperty(SEED_PROPERTY);
        if (value == null || value.isBlank()) {
            return DEFAULT_SEED;
        }
        if ("random".equalsIgnoreCase(value.trim())) {
            return new SecureRandom().nextLong() & Long.MAX_VALUE;
        }
        return Long.parseLong(value.trim());
    }

    // --- Generating the series --------------------------------------------------------------------------------------------

    /**
     * The steps of the series, from the seed and a model of who is in which room.
     */
    private List<Step> plan(Random random, int count) {
        final List<Step> planned = new ArrayList<>();
        final List<Participant> all = participants();
        final Set<Participant> present = new java.util.HashSet<>(List.of(observer(Side.FIRST), observer(Side.SECOND)));
        Kind fault = null;
        Side down = null;
        int faultSteps = 0;
        int windowMessages = 0;
        int restarts = 0;

        while (planned.size() < count) {
            if (fault != null && faultSteps <= 0) {
                planned.add(step(planned, random, fault == Kind.CUT ? Kind.RESTORE : Kind.RELEASE, null, null, null, null, null));
                planned.add(step(planned, random, Kind.RECOVER, null, null, null, null, null));
                fault = null;
                windowMessages = 0;
                continue;
            }
            if (down != null && faultSteps <= 0) {
                planned.add(step(planned, random, Kind.UP, null, down, null, null, null));
                planned.add(step(planned, random, Kind.REJOIN, observer(down), down, null, null, null));
                present.add(observer(down));
                planned.add(step(planned, random, Kind.RECOVER, null, null, null, null, null));
                down = null;
                windowMessages = 0;
                continue;
            }

            final Side serverDownNow = down;
            final boolean inWindow = fault != null || down != null;
            final List<Participant> up = all.stream().filter(p -> p.side() != serverDownNow).toList();
            final List<Participant> absent = up.stream().filter(p -> !p.observer() && !present.contains(p)).toList();
            final List<Participant> leavers = up.stream().filter(p -> !p.observer() && present.contains(p)).toList();
            final List<Participant> speakers = up.stream().filter(present::contains).toList();
            final List<Participant> moderators = speakers.stream().filter(Participant::observer).toList();

            final List<Map.Entry<Integer, Supplier<Step>>> options = new ArrayList<>();
            if (!absent.isEmpty()) {
                options.add(Map.entry(30, () -> step(planned, random, Kind.JOIN, pick(random, absent), null, null, null, null)));
            }
            if (!leavers.isEmpty()) {
                options.add(Map.entry(20, () -> step(planned, random, Kind.LEAVE, pick(random, leavers), null, null, null, null)));
            }
            if (!speakers.isEmpty() && (!inWindow || windowMessages < MESSAGES_PER_OUTAGE)) {
                options.add(Map.entry(50, () -> step(planned, random, Kind.MESSAGE, pick(random, speakers), null, null, prefix + "m" + (planned.size() + 1), null)));
            }
            if (!speakers.isEmpty()) {
                options.add(Map.entry(20, () -> step(planned, random, Kind.STATUS, pick(random, speakers), null, MODES[random.nextInt(MODES.length)],
                        "status " + (planned.size() + 1), null)));
            }
            if (!moderators.isEmpty()) {
                options.add(Map.entry(10, () -> step(planned, random, Kind.SUBJECT, pick(random, moderators), null, null, prefix + "subject-" + (planned.size() + 1), null)));
            }
            if (!withRestarts() && !inWindow) {
                options.add(Map.entry(5, () -> step(planned, random, Kind.CUT, null, null, null, null, null)));
                options.add(Map.entry(5, () -> step(planned, random, Kind.HOLD, null, null, null, null, null)));
            }
            if (withRestarts() && !inWindow && restarts < MAX_RESTARTS) {
                options.add(Map.entry(5, () -> step(planned, random, Kind.DOWN, null, random.nextBoolean() ? Side.FIRST : Side.SECOND, null, null,
                        random.nextBoolean() ? Fault.STOP : Fault.KILL)));
            }

            final int total = options.stream().mapToInt(Map.Entry::getKey).sum();
            int choice = random.nextInt(total);
            Step step = null;
            for (final Map.Entry<Integer, Supplier<Step>> option : options) {
                choice -= option.getKey();
                if (choice < 0) {
                    step = option.getValue().get();
                    break;
                }
            }
            final Step chosen = step;
            planned.add(chosen);

            switch (chosen.kind) {
                case JOIN -> present.add(chosen.who);
                case LEAVE -> present.remove(chosen.who);
                case MESSAGE -> windowMessages += inWindow ? 1 : 0;
                case CUT, HOLD -> {
                    fault = chosen.kind;
                    faultSteps = MIN_FAULT_STEPS + random.nextInt(MAX_FAULT_STEPS - MIN_FAULT_STEPS + 1);
                    windowMessages = 0;
                    continue;
                }
                case DOWN -> {
                    down = chosen.side;
                    restarts++;
                    present.removeIf(p -> p.side() == chosen.side);
                    faultSteps = MIN_FAULT_STEPS + random.nextInt(MAX_FAULT_STEPS - MIN_FAULT_STEPS + 1);
                    windowMessages = 0;
                    continue;
                }
                default -> {
                }
            }
            if (fault != null || down != null) {
                faultSteps--;
            }
        }

        // Everything is restored at the end, and one more recovery step shows that messages cross in both directions.
        if (fault != null) {
            planned.add(step(planned, random, fault == Kind.CUT ? Kind.RESTORE : Kind.RELEASE, null, null, null, null, null));
        }
        if (down != null) {
            planned.add(step(planned, random, Kind.UP, null, down, null, null, null));
            planned.add(step(planned, random, Kind.REJOIN, observer(down), down, null, null, null));
        }
        planned.add(step(planned, random, Kind.RECOVER, null, null, null, null, null));
        return planned;
    }

    private static Step step(List<Step> planned, Random random, Kind kind, Participant who, Side side, Presence.Mode mode, String text, Fault fault) {
        return new Step(planned.size() + 1, kind, who, side, mode, text, fault, MIN_PAUSE_MS + random.nextInt(MAX_PAUSE_MS - MIN_PAUSE_MS + 1));
    }

    private static <T> T pick(Random random, List<T> from) {
        return from.get(random.nextInt(from.size()));
    }

    // --- Running the series -------------------------------------------------------------------------------------------------

    private void run(Step step) throws InterruptedException {
        step.started = Instant.now();
        try {
            switch (step.kind) {
                case JOIN -> {
                    final Client client = joinClient(step.who, step.index, false);
                    step.nickname = client.nickname;
                    step.outcome = "joined";
                }
                case REJOIN -> {
                    final Client client = joinClient(step.who, step.index, true);
                    step.nickname = client.nickname;
                    step.outcome = "joined again, asking for " + REJOIN_HISTORY_STANZAS + " messages of history";
                }
                case LEAVE -> {
                    final Client client = requireInRoom(step);
                    step.nickname = client.nickname;
                    touch(client.nickname, step.index);
                    client.leftAt = Instant.now();
                    client.room.leave();
                    client.connection.disconnect();
                    current.remove(step.who);
                    step.outcome = "left";
                }
                case MESSAGE -> {
                    final Client client = requireInRoom(step);
                    step.nickname = client.nickname;
                    client.room.sendMessage(step.text);
                    sent.add(new Sent(step.text, step.who.side(), step.index, Instant.now()));
                    step.outcome = "sent";
                }
                case STATUS -> {
                    final Client client = requireInRoom(step);
                    step.nickname = client.nickname;
                    touch(client.nickname, step.index);
                    client.room.changeAvailabilityStatus(step.text, step.mode);
                    client.mode = step.mode;
                    client.status = step.text;
                    step.outcome = "changed";
                }
                case SUBJECT -> {
                    final Client client = requireInRoom(step);
                    step.nickname = client.nickname;
                    client.room.changeSubject(step.text);
                    step.outcome = "changed";
                }
                case CUT -> {
                    cutRelay();
                    startFault(Kind.CUT);
                    step.outcome = "the link is down";
                }
                case HOLD -> {
                    holdRelayed();
                    startFault(Kind.HOLD);
                    step.outcome = "the link holds everything back";
                }
                case RESTORE, RELEASE -> {
                    endFault();
                    step.outcome = "the link is back after " + outages.get(outages.size() - 1).length().toSeconds() + " s";
                }
                case DOWN -> {
                    outageStarted = Instant.now();
                    for (final Client client : List.copyOf(current.values())) {
                        if (client.participant.side() == step.side) {
                            touch(client.nickname, step.index);
                        }
                    }
                    if (step.fault == Fault.STOP) {
                        stopServer(step.side.domain);
                    } else {
                        killServer(step.side.domain);
                    }
                    dropClientsOf(step.side);
                    step.outcome = "down";
                }
                case UP -> {
                    startServer(step.side.domain);
                    outages.add(new Outage(outageStarted, Instant.now()));
                    outageStarted = null;
                    step.outcome = "up after " + outages.get(outages.size() - 1).length().toSeconds() + " s";
                }
                case RECOVER -> runRecover(step);
            }
        } catch (Exception e) {
            step.outcome = "FAILED: " + e;
            logger.warn("Seed {}: step {} failed.", seed, step.describe(), e);
        } finally {
            step.ended = Instant.now();
            logger.info("Seed {}: {}", seed, step.describeRun());
        }
        Thread.sleep(step.pauseMillis);
    }

    private Client requireInRoom(Step step) {
        final Client client = current.get(step.who);
        if (client == null) {
            throw new IllegalStateException(step.who.label() + " is not in the room (an earlier step that would have put them there failed)");
        }
        return client;
    }

    private void touch(String nickname, int stepIndex) {
        stepsByNickname.computeIfAbsent(nickname, key -> new ArrayList<>()).add(stepIndex);
    }

    private void startFault(Kind kind) {
        faultInPlace = kind;
        outageStarted = Instant.now();
    }

    private void endFault() throws IOException {
        if (faultInPlace == Kind.CUT) {
            restoreRelay();
        } else if (faultInPlace == Kind.HOLD) {
            releaseRelayed();
        }
        faultInPlace = null;
        outages.add(new Outage(outageStarted, Instant.now()));
        outageStarted = null;
    }

    /**
     * The clients of a server that went down: their connections are gone, and the users are no longer in the room.
     */
    private void dropClientsOf(Side side) {
        for (final Map.Entry<Participant, Client> entry : List.copyOf(current.entrySet())) {
            if (entry.getKey().side() == side) {
                final Client client = entry.getValue();
                client.leftAt = Instant.now();
                client.dropped = true;
                if (client.connection instanceof XMPPTCPConnection tcp) {
                    tcp.instantShutdown();
                }
                current.remove(entry.getKey());
            }
        }
    }

    /**
     * Connects a user and joins the user's room under a nickname not used before in the run, recording everything that
     * the client receives from the room from before the join.
     *
     * @param withHistory whether to ask for the history that a room keeps (an observer joining again) or for none
     */
    private Client joinClient(Participant participant, int stepIndex, boolean withHistory) throws Exception {
        final int number = joins.merge(participant, 1, Integer::sum);
        final String nickname = "s" + participant.side().number + "-" + participant.user() + "-" + number + "-" + shortId();
        final AbstractXMPPConnection connection = connect(participant.side().port, participant.side().domain, participant.user(), participant.password());
        final EntityBareJid roomJid = JidCreate.entityBareFrom(participant.side().room);
        final MultiUserChat muc = MultiUserChatManager.getInstanceFor(connection).getMultiUserChat(roomJid);
        final Client client = new Client(participant, nickname, connection, muc);
        connection.addStanzaListener(stanza -> client.presences.add(new Seen<>(Instant.now(), (Presence) stanza)),
                new AndFilter(StanzaTypeFilter.PRESENCE, FromMatchesFilter.create(roomJid)));
        muc.addMessageListener(message -> {
            if (message.getBody() != null) {
                client.messages.add(new Seen<>(Instant.now(), message));
            }
        });
        final MucEnterConfiguration.Builder enter = muc.getEnterConfigurationBuilder(Resourcepart.from(nickname));
        if (withHistory) {
            enter.requestMaxStanzasHistory(REJOIN_HISTORY_STANZAS);
        } else {
            enter.requestNoHistory();
        }
        clients.add(client);
        touch(nickname, Math.max(0, stepIndex));
        muc.join(enter.build());
        current.put(participant, client);
        return client;
    }

    /**
     * Each observer that is in its room sends a message, and the step waits until the other observer has seen it.
     */
    private void runRecover(Step step) throws Exception {
        final Map<Side, String> markers = new LinkedHashMap<>();
        for (final Side side : Side.values()) {
            final Client observer = current.get(observer(side));
            if (observer != null && current.get(observer(side.other())) != null) {
                final String body = prefix + "recovery-" + step.index + "-from-" + side.number;
                observer.room.sendMessage(body);
                sent.add(new Sent(body, side, step.index, Instant.now()));
                markers.put(side, body);
            }
        }
        final Instant start = Instant.now();
        final boolean crossed = await(() -> markers.entrySet().stream().allMatch(marker -> {
            final Client other = current.get(observer(marker.getKey().other()));
            return other != null && other.count(marker.getValue()) > 0;
        }), RECOVERY_TIMEOUT);
        final long seconds = Duration.between(start, Instant.now()).toSeconds();
        step.outcome = crossed
                ? "recovered: each observer's message reached the other within " + seconds + " s"
                : "NOT RECOVERED: " + markers.entrySet().stream()
                        .filter(marker -> current.get(observer(marker.getKey().other())) == null || current.get(observer(marker.getKey().other())).count(marker.getValue()) == 0)
                        .map(marker -> "the message of the observer of " + marker.getKey().describe() + " did not reach the other")
                        .collect(Collectors.joining("; ")) + " within " + RECOVERY_TIMEOUT.toSeconds() + " s";
    }

    /**
     * Waits until both observers show the occupants of the model, each with its status, and the same subject; then waits
     * a while longer, and records what each shows.
     */
    private void awaitQuiet() throws Exception {
        expectedView = expectedView();
        await(() -> {
            try {
                for (final Side side : Side.values()) {
                    final Client observer = current.get(observer(side));
                    if (observer == null || !observer.view().equals(expectedView)) {
                        return false;
                    }
                }
                final String first = current.get(observer(Side.FIRST)).room.getSubject();
                return first != null && first.equals(current.get(observer(Side.SECOND)).room.getSubject());
            } catch (Exception e) {
                return false;
            }
        }, CONVERGENCE_TIMEOUT);
        Thread.sleep(QUIET_AFTER_CONVERGENCE.toMillis());
        for (final Side side : Side.values()) {
            final Client observer = current.get(observer(side));
            finalViews.put(side, observer == null ? Map.of() : observer.view());
            finalSubjects.put(side, observer == null ? null : observer.room.getSubject());
            try {
                federationPages.put(side, side.console.roomFederationText(side.room));
            } catch (Exception e) {
                federationPages.put(side, "(the page could not be read: " + e + ")");
            }
            try {
                newErrorLines.put(side, newServerLogLines(side.domain, ERROR_IN_LOG, errorLinesBefore.getOrDefault(side, List.of())));
            } catch (Exception e) {
                newErrorLines.put(side, List.of("(the log could not be read: " + e + ")"));
            }
        }
    }

    /**
     * The occupants that the rooms should show at the end: every user in a room, by nickname, with their status.
     */
    private Map<String, String> expectedView() {
        final Map<String, String> view = new TreeMap<>();
        for (final Client client : current.values()) {
            view.put(client.nickname, state(client.mode, client.status));
        }
        return view;
    }

    private static String state(Presence.Mode mode, String status) {
        return (mode == null ? Presence.Mode.available : mode) + " '" + (status == null ? "" : status) + "'";
    }

    // --- The checks ----------------------------------------------------------------------------------------------------------

    /**
     * Both observers show the occupants that are in the rooms, each with the status they set last.
     */
    protected Check occupantsCheck() {
        final List<String> problems = new ArrayList<>();
        final Set<String> nicknames = new TreeSet<>();
        for (final Side side : Side.values()) {
            final Map<String, String> shown = finalViews.getOrDefault(side, Map.of());
            final Set<String> all = new TreeSet<>(expectedView.keySet());
            all.addAll(shown.keySet());
            for (final String nickname : all) {
                final String expected = expectedView.get(nickname);
                final String actual = shown.get(nickname);
                if (expected == null) {
                    problems.add("the observer of " + side.describe() + " shows " + nickname + " (" + actual + "), who is not in either room");
                } else if (actual == null) {
                    problems.add("the observer of " + side.describe() + " does not show " + nickname + ", who is in a room (" + expected + ")");
                } else if (!expected.equals(actual)) {
                    problems.add("the observer of " + side.describe() + " shows " + nickname + " as " + actual + ", whose status is " + expected);
                } else {
                    continue;
                }
                nicknames.add(nickname);
            }
        }
        final int first = nicknames.stream().mapToInt(this::lastStepOf).min().orElse(-1);
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    /**
     * Both observers show the same subject.
     */
    protected Check subjectCheck() {
        final String first = finalSubjects.get(Side.FIRST);
        final String second = finalSubjects.get(Side.SECOND);
        if (first != null && first.equals(second)) {
            return new Check(List.of(), -1);
        }
        final int lastSubject = steps.stream().filter(step -> step.kind == Kind.SUBJECT).mapToInt(step -> step.index).max().orElse(-1);
        return new Check(List.of("the observer of " + Side.FIRST.describe() + " shows the subject '" + first + "' and the observer of "
                + Side.SECOND.describe() + " shows '" + second + "'; the subjects set in the run, in order: "
                + steps.stream().filter(step -> step.kind == Kind.SUBJECT).map(step -> "#" + step.index + " '" + step.text + "' (" + step.outcome + ")")
                .collect(Collectors.joining(", "))), lastSubject);
    }

    /**
     * Every message sent in the run was seen exactly once by each observer (the first variant, where the observers stay
     * in their rooms throughout).
     */
    protected Check exactlyOnceCheck() {
        final List<String> problems = new ArrayList<>();
        int first = Integer.MAX_VALUE;
        for (final Sent message : List.copyOf(sent)) {
            for (final Side side : Side.values()) {
                final long seen = observerClients(side).stream().mapToLong(client -> client.count(message.body())).sum();
                if (seen != 1) {
                    problems.add("step #" + message.step() + ": the message '" + message.body() + "', sent in " + message.side().describe() + ", was seen "
                            + seen + " times by the observer of " + side.describe());
                    first = Math.min(first, message.step());
                }
            }
        }
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    /**
     * No client saw a message more than once.
     */
    protected Check noDuplicatesCheck() {
        final List<String> problems = new ArrayList<>();
        int first = Integer.MAX_VALUE;
        for (final Sent message : List.copyOf(sent)) {
            for (final Client client : List.copyOf(clients)) {
                final long seen = client.count(message.body());
                if (seen > 1) {
                    problems.add("step #" + message.step() + ": " + client.nickname + " in " + client.participant.side().describe() + " saw the message '"
                            + message.body() + "', sent in " + message.side().describe() + ", " + seen + " times");
                    first = Math.min(first, message.step());
                }
            }
        }
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    /**
     * Every message that the side that stayed up sent reached the other side's observer (the variant with restarts): a
     * message sent while the other server was down, and a message sent while both were up that a later recovery step
     * shows to have had time to cross before its own server went down. What a server had accepted and not yet sent
     * when it went down is not required (the profile, "What is and is not recovered").
     */
    protected Check survivorsMessagesCheck() {
        final List<String> problems = new ArrayList<>();
        int first = Integer.MAX_VALUE;
        for (final Sent message : List.copyOf(sent)) {
            if (!mustReachOtherSide(message)) {
                continue;
            }
            final Side other = message.side().other();
            final long seen = observerClients(other).stream().mapToLong(client -> client.count(message.body())).sum();
            if (seen == 0) {
                problems.add("step #" + message.step() + ": the message '" + message.body() + "', sent in " + message.side().describe()
                        + ", was never seen by an observer of " + other.describe());
                first = Math.min(first, message.step());
            }
        }
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    private boolean mustReachOtherSide(Sent message) {
        final Step sentAt = steps.stream().filter(step -> step.index == message.step()).findFirst().orElse(null);
        if (sentAt == null) {
            // The recovery step before the first step.
            return true;
        }
        final Side own = message.side();
        for (final Step step : steps) {
            if (step.index <= message.step()) {
                continue;
            }
            if (step.kind == Kind.RECOVER && step.outcome.startsWith("recovered")) {
                return true;
            }
            if (step.kind == Kind.DOWN && step.side == own) {
                return false;
            }
        }
        return true;
    }

    /**
     * No client was shown an occupant of the other room leaving wrongly. A leave of an occupant who had not left is
     * right only when an outage made it so: it came at least the link timeout after an outage started, and no later
     * than the end of the recovery step after that outage, by which the federation was re-established (R57, R59, R61);
     * and, if the occupant was still in their room when that recovery step ended, the client was shown them return
     * afterwards (R61). Any other such leave is wrong: one during an outage too short for it, one outside any outage,
     * or one that was never followed by a return once the other side was back.
     */
    protected Check noWrongLeavesCheck() {
        final Map<String, Client> byNickname = new HashMap<>();
        for (final Client client : List.copyOf(clients)) {
            byNickname.put(client.nickname, client);
        }
        final List<String> problems = new ArrayList<>();
        int first = Integer.MAX_VALUE;
        for (final Client viewer : List.copyOf(clients)) {
            final List<Seen<Presence>> presences;
            synchronized (viewer.presences) {
                presences = List.copyOf(viewer.presences);
            }
            for (final Seen<Presence> seen : presences) {
                if (seen.stanza().getType() != Presence.Type.unavailable) {
                    continue;
                }
                final String nickname = seen.stanza().getFrom().getResourceOrEmpty().toString();
                final Client occupant = byNickname.get(nickname);
                if (occupant == null || occupant == viewer || occupant.participant.side() == viewer.participant.side()) {
                    continue;
                }
                if (occupant.leftAt != null && !seen.at().isBefore(occupant.leftAt)) {
                    continue;
                }
                final String wrong = wrongLeave(seen, occupant, presences);
                if (wrong != null) {
                    final int during = stepAt(seen.at());
                    problems.add(viewer.nickname + " in " + viewer.participant.side().describe() + " was shown " + nickname + " leaving at " + seen.at()
                            + " (during step #" + during + "), who " + (occupant.leftAt == null ? "never left" : "left only at " + occupant.leftAt)
                            + ", " + wrong + ": " + seen.stanza().toXML());
                    first = Math.min(first, during);
                }
            }
        }
        if (!problems.isEmpty()) {
            problems.add("the outages of the run: " + (outages.isEmpty() ? "none" : outages.stream()
                    .map(outage -> outage.start() + " for " + outage.length().toSeconds() + " s").collect(Collectors.joining(", ")))
                    + " (the link timeout is " + LINK_TIMEOUT.toSeconds() + " s)");
        }
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    /**
     * Why a leave of an occupant who had not left is wrong, or null when an outage made it right (see
     * {@link #noWrongLeavesCheck()}).
     *
     * @param presences everything the viewing client received from its room, in order
     */
    private String wrongLeave(Seen<Presence> leave, Client occupant, List<Seen<Presence>> presences) {
        for (final Outage outage : outages) {
            final Instant earliest = outage.start().plus(LINK_TIMEOUT).minus(LEAVE_ALLOWANCE);
            final Instant latest = recoveredAfter(outage);
            if (leave.at().isBefore(earliest) || leave.at().isAfter(latest)) {
                continue;
            }
            if (occupant.leftAt != null && !occupant.leftAt.isAfter(latest)) {
                return null;
            }
            final boolean returned = presences.stream().anyMatch(later -> later.at().isAfter(leave.at())
                    && later.stanza().getType() != Presence.Type.unavailable
                    && occupant.nickname.equals(later.stanza().getFrom().getResourceOrEmpty().toString()));
            return returned ? null : "during an outage that started at " + outage.start() + ", but was never shown them return once the other side was back";
        }
        return "with no outage that started at least the link timeout earlier and whose recovery had not yet ended";
    }

    /**
     * When the recovery step after an outage ended, by which each observer's message had reached the other: the end of
     * the first recovery step that started after the outage ended, or, if there is none, the end of the outage and the
     * time a recovery step waits.
     */
    private Instant recoveredAfter(Outage outage) {
        return steps.stream()
                .filter(step -> step.kind == Kind.RECOVER && step.started != null && step.ended != null && !step.started.isBefore(outage.end()))
                .map(step -> step.ended)
                .findFirst()
                .orElse(outage.end().plus(RECOVERY_TIMEOUT));
    }

    /**
     * Neither server logged a line at level ERROR during the run.
     */
    protected Check noErrorLoggedCheck() {
        final List<String> problems = new ArrayList<>();
        for (final Side side : Side.values()) {
            for (final String line : newErrorLines.getOrDefault(side, List.of())) {
                problems.add(side.domain + ": " + line);
            }
        }
        return new Check(problems, -1);
    }

    /**
     * The Federation page of each room shows its federation as Federated.
     */
    protected Check federatedOnBothPagesCheck() {
        final List<String> problems = new ArrayList<>();
        for (final Side side : Side.values()) {
            final String page = federationPages.getOrDefault(side, "");
            if (!page.contains(FEDERATED) || !page.contains(side.other().room)) {
                problems.add("the Federation page of " + side.describe() + " does not show its federation with " + side.other().room + " as " + FEDERATED + ": " + page);
            }
        }
        return new Check(problems, -1);
    }

    /**
     * Every step ran without an error, and every recovery step recovered.
     */
    protected Check everyStepRanCheck() {
        final List<String> problems = new ArrayList<>();
        int first = Integer.MAX_VALUE;
        for (final Step step : steps) {
            if (step.outcome.startsWith("FAILED") || step.outcome.startsWith("NOT RECOVERED") || "not run".equals(step.outcome)) {
                problems.add(step.describeRun());
                first = Math.min(first, step.index);
            }
        }
        return new Check(problems, problems.isEmpty() ? -1 : first);
    }

    private List<Client> observerClients(Side side) {
        return clients.stream().filter(client -> client.participant.observer() && client.participant.side() == side).toList();
    }

    private int lastStepOf(String nickname) {
        final List<Integer> touched = stepsByNickname.getOrDefault(nickname, List.of());
        return touched.isEmpty() ? -1 : touched.get(touched.size() - 1);
    }

    private int stepAt(Instant at) {
        int during = 0;
        for (final Step step : steps) {
            if (step.started != null && !step.started.isAfter(at)) {
                during = step.index;
            }
        }
        return during;
    }

    /**
     * The failure message for a check: the seed, the first diverging step and the steps around it, the problems, and
     * where the whole step list is.
     */
    protected String report(String invariant, Check check) {
        final StringBuilder report = new StringBuilder();
        report.append("Seed ").append(seed).append(" (rerun with -D").append(SEED_PROPERTY).append('=').append(seed).append("): ").append(invariant).append(". ");
        if (!scenarioRan) {
            report.append("The series did not run. ");
        }
        if (check.firstStep() >= 0) {
            report.append("First diverging step: #").append(check.firstStep()).append(". Steps around it:\n");
            steps.stream().filter(step -> Math.abs(step.index - check.firstStep()) <= STEPS_AROUND)
                    .forEach(step -> report.append("  ").append(step.describeRun()).append('\n'));
        }
        report.append(check.problems().size()).append(" problem(s):\n");
        check.problems().stream().limit(40).forEach(problem -> report.append("  ").append(problem).append('\n'));
        if (check.problems().size() > 40) {
            report.append("  ...\n");
        }
        report.append("The whole step list, with the time each step ran: ").append(stepFile);
        return report.toString();
    }

    private void writeStepFile() {
        if (stepFile == null) {
            return;
        }
        try {
            Files.createDirectories(stepFile.getParent());
            final String text = "Seed " + seed + " (-D" + SEED_PROPERTY + "=" + seed + "), " + steps.size() + " steps, prefix " + prefix + "\n"
                    + steps.stream().map(Step::describeRun).collect(Collectors.joining("\n")) + "\n";
            Files.writeString(stepFile, text, StandardCharsets.UTF_8);
        } catch (IOException e) {
            logger.warn("Could not write the step list to {}.", stepFile, e);
        }
    }

    /**
     * Restores the environment after the last test of the class, whether the scenario succeeded or not: the link is
     * back, both servers are running, the users leave, and federation of both rooms is switched off and on again; last,
     * the server-to-server sessions start again over a clean link, and both servers reach each other
     * ({@link #restoreServerToServer}).
     */
    @AfterAll
    void restoreAfterScenario() throws Exception {
        if (!isFmuc()) {
            return;
        }
        final List<Exception> problems = new ArrayList<>();
        writeStepFile();
        attempt(problems, () -> {
            if (faultInPlace != null) {
                endFault();
            }
        });
        for (final Side side : Side.values()) {
            attempt(problems, () -> startServer(side.domain));
        }
        attempt(problems, () -> {
            for (final Client client : List.copyOf(current.values())) {
                if (client.connection.isConnected() && client.room.isJoined()) {
                    client.room.leave();
                }
            }
            current.clear();
        });
        attempt(problems, this::leaveAll);
        attempt(problems, BaseFmucIT::resetFederation);
        restoreServerToServer(problems);
        throwIfAny(problems);
    }
}

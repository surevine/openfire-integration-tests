package org.igniterealtime.openfire.integration.federation;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

/**
 * Manages the test environment for federated XMPP integration tests.
 *
 * This environment consists of:
 * - Two Openfire XMPP servers in a federated configuration
 * - Two PostgreSQL databases (one for each server)
 * - Custom network configuration for server-to-server communication
 * - Pre-configured users and chat rooms on each server
 *
 * The environment is managed through Docker Compose, using configurations from
 * https://github.com/surevine/openfire-docker-compose which is included as a
 * Git submodule. This provides the container definitions, networking setup,
 * and base configuration for the federated environment.
 *
 * Local SQL overlays and additional configuration files are applied on top of
 * the base setup to customize it for integration testing.
 *
 * The system property {@value #S2S_AUTHENTICATION_PROPERTY} selects how the servers authenticate to each other:
 * {@code dialback} (the default), with server-to-server TLS disabled, or {@code sasl-external}, with TLS enabled and
 * dialback disabled, so that the servers authenticate with the certificates of the federation environment.
 *
 * When the system property {@value #STREAM_MANAGEMENT_PROPERTY} is {@code true}, both servers use Stream Management
 * (XEP-0198) with resumption on their server-to-server connections.
 *
 * When Stream Management is enabled, or the system property {@value #RELAY_PROPERTY} is {@code true}, each server
 * reaches the other through a relay: a Toxiproxy container on the network of the federated environment. A test can make
 * the relay drop what it relays ({@link #dropRelayed(String, RelayDirection)}), break the connections through it
 * ({@link #breakRelayedConnections()}), or take the link between the servers down and up again ({@link #cutRelay()},
 * {@link #restoreRelay()}), or hold back everything it relays without closing anything, a silent network failure
 * ({@link #holdRelayed()}, {@link #releaseRelayed()}).
 *
 * A test can also stop one server, or kill its process, and start it again ({@link #stopServer(String)},
 * {@link #killServer(String)}, {@link #startServer(String)}): its container is stopped (or killed) and started, so that
 * it keeps its database and its files.
 *
 * When the system property {@value #FMUC_PROPERTY} is {@code true}, both servers have FMUC (XEP-0289, federated MUC)
 * enabled, and room {@code muc2} on the first server is federated with room {@code muc4} on the second. Each of the
 * two lists the rooms that may join it: {@code muc4} lists {@code muc2}, and {@code muc2} lists only a room on the
 * fake FMUC node of the tests ({@link #FMUC_PERMITTED_PEER_ROOM}). Rooms {@code muc1} and {@code muc3} are not
 * federated. The plugins in the directory that {@value #FMUC_PLUGIN_DIRECTORY_PROPERTY} names are then installed on
 * both servers.
 */
public class FederatedTestEnvironment {
    private static final Logger logger = LoggerFactory.getLogger(FederatedTestEnvironment.class);
    // Whether the environment is ready for the tests: running, and, for the FMUC tests, with their plugins installed.
    private static boolean initialized = false;

    // Whether the containers of the environment have been started (and so need to be stopped).
    private static boolean running = false;

    // Why the plugins that the FMUC tests need could not be installed, if they could not.
    private static Exception pluginInstallationFailure;

    /**
     * The system property that selects how the servers authenticate to each other: {@code dialback} or
     * {@code sasl-external}.
     */
    public static final String S2S_AUTHENTICATION_PROPERTY = "openfire.it.s2s-authentication";

    // The SQL overlay that configures each way of authenticating, and the name under which it is copied.
    private static final String DIALBACK_OVERLAY = "disable-starttls.sql";
    private static final String SASL_EXTERNAL_OVERLAY = "sasl-external.sql";
    private static final String OVERLAY_TARGET = "zz-s2s-authentication.sql";

    /**
     * The system property that, when {@code true}, enables Stream Management with resumption on server-to-server
     * connections, and routes them through the relay container.
     */
    public static final String STREAM_MANAGEMENT_PROPERTY = "openfire.it.stream-management";

    // The SQL overlay that enables Stream Management on both servers, and its target.
    private static final String STREAM_MANAGEMENT_OVERLAY = "stream-management.sql";
    private static final String STREAM_MANAGEMENT_OVERLAY_TARGET = "zz-stream-management.sql";

    /**
     * The system property that, when {@code true}, routes the server-to-server connections through the relay container
     * without enabling Stream Management. Stream Management always uses the relay.
     */
    public static final String RELAY_PROPERTY = "openfire.it.s2s-relay";

    // The SQL, written for each server, that points the server at the relay for its connections to the other server.
    private static final String RELAY_OVERLAY_TARGET = "zz-s2s-relay.sql";

    /**
     * The system property that, when {@code true}, enables FMUC (XEP-0289) on both servers and federates room
     * {@code muc2} on the first server with room {@code muc4} on the second.
     */
    public static final String FMUC_PROPERTY = "openfire.it.fmuc";

    // The SQL overlay that enables FMUC and federates the rooms, and its target. The same script is applied to both
    // servers: each of its room updates matches a room on one server only.
    private static final String FMUC_OVERLAY = "fmuc.sql";
    private static final String FMUC_OVERLAY_TARGET = "zz-fmuc.sql";

    /**
     * The system property that names a directory of Openfire plugins (jar files) to install on both servers when
     * {@value #FMUC_PROPERTY} is {@code true}. The Maven profile {@code fmuc} sets it to a directory to which it copies
     * the Monitoring plugin, which provides Message Archive Management (XEP-0313) on MUC rooms.
     */
    public static final String FMUC_PLUGIN_DIRECTORY_PROPERTY = "openfire.it.fmuc.plugin-directory";

    // Where a plugin is installed in an Openfire container (the image links Openfire's plugin directory to it), and the
    // Openfire log in which the server reports having loaded it.
    private static final String CONTAINER_PLUGIN_DIRECTORY = "/var/lib/openfire/plugins/";
    private static final String CONTAINER_LOG = "/var/log/openfire/openfire.log";

    // Time for both servers to find and load the installed plugins. Openfire looks for new plugins every 20 seconds.
    private static final Duration PLUGIN_LOAD_WAIT = Duration.ofMinutes(2);

    // The start of the domain of each server's conference service.
    private static final String CONFERENCE_SUBDOMAIN = "conference.";

    /**
     * The domain of the external component (XEP-0114) that the FMUC tests connect to the second server, to act as a room
     * on another FMUC node ({@link FakeFmucNode}). When {@value #FMUC_PROPERTY} is {@code true}, the second server
     * accepts external components with the secret {@link #FMUC_PEER_COMPONENT_SECRET}, and the first server reaches this
     * domain through the relay, as it reaches the second server's conference service.
     */
    public static final String FMUC_PEER_COMPONENT_DOMAIN = "fmuc-peer." + FederatedTestEnvironment.XMPP2_DOMAIN;

    /**
     * The secret with which the external component of {@link #FMUC_PEER_COMPONENT_DOMAIN} authenticates (XEP-0114
     * handshake) to the second server.
     */
    public static final String FMUC_PEER_COMPONENT_SECRET = "fmuc-peer-secret";

    // The SQL, written for the second server only, that enables external components with that secret.
    private static final String COMPONENT_OVERLAY_TARGET = "zz-fmuc-peer-component.sql";

    // The port on which Openfire accepts external components (XEP-0114), inside the container. The federated environment
    // does not publish it, so the relay forwards a port on the host to it (see startRelay), with a proxy of its own that
    // the methods that break the link between the servers leave alone.
    private static final int COMPONENT_PORT = 5275;
    private static final String COMPONENT_PROXY = "fmuc-peer-component";
    private static InetSocketAddress componentAddress;

    // The rooms that the FMUC overlay federates, and the unfederated rooms, on the conference service of each server.
    public static final String FEDERATED_ROOM_1 = "muc2@" + CONFERENCE_SUBDOMAIN + FederatedTestEnvironment.XMPP1_DOMAIN;
    public static final String FEDERATED_ROOM_2 = "muc4@" + CONFERENCE_SUBDOMAIN + FederatedTestEnvironment.XMPP2_DOMAIN;
    public static final String UNFEDERATED_ROOM_1 = "muc1@" + CONFERENCE_SUBDOMAIN + FederatedTestEnvironment.XMPP1_DOMAIN;
    public static final String UNFEDERATED_ROOM_2 = "muc3@" + CONFERENCE_SUBDOMAIN + FederatedTestEnvironment.XMPP2_DOMAIN;

    /**
     * The address of the room on the fake FMUC node ({@link #FMUC_PEER_COMPONENT_DOMAIN}) that may join muc2: fmuc.sql
     * lists it, and only it, as a room that may join muc2 (fmucInboundNodes), so that the tests of what a joining room
     * can do are made with a room that muc2 permits.
     */
    public static final String FMUC_PERMITTED_PEER_ROOM = "permitted@" + FMUC_PEER_COMPONENT_DOMAIN;

    /**
     * The address of a room on the fake FMUC node that no list names, so that the tests of which rooms may join can
     * make it ask to join.
     */
    public static final String FMUC_UNLISTED_PEER_ROOM = "unlisted@" + FMUC_PEER_COMPONENT_DOMAIN;

    // The names of the plugins that installFmucPlugins() installed (file names without ".jar"), which a server that is
    // started again must load again.
    private static List<String> installedPlugins = List.of();

    // How many times each server's log had reported loading each installed plugin when the server was stopped or killed,
    // by service, so that startServer() can wait until it has loaded each of them once more.
    private static final Map<String, Map<String, Integer>> pluginLoadsWhenStopped = new java.util.HashMap<>();

    // The containers of the federated environment, as Docker Compose names them, and the services they run.
    private static final String COMPOSE_PROJECT = "openfire";
    private static final Map<String, String> SERVICES = Map.of(FederatedTestEnvironment.XMPP1_DOMAIN, "xmpp1", FederatedTestEnvironment.XMPP2_DOMAIN, "xmpp2");

    // The database service of each server, and how to log in to it (as the compose file of the environment sets it up).
    private static final Map<String, String> DATABASES = Map.of(FederatedTestEnvironment.XMPP1_DOMAIN, "db1", FederatedTestEnvironment.XMPP2_DOMAIN, "db2");
    private static final String DATABASE_USER = "openfire";
    private static final String DATABASE_NAME = "openfire";

    // The relay: a Toxiproxy container, which joins the network of the federated environment under the name RELAY_HOST.
    // It has a proxy for each server, named after the server's domain, which leads to that server's port 5269. Each
    // server reaches the other through it.
    private static final String RELAY_CONTAINER = "openfire-s2s-relay";
    private static final String RELAY_IMAGE = "ghcr.io/shopify/toxiproxy:2.12.0";
    private static final String RELAY_HOST = "s2s-relay";
    private static final int RELAY_API_PORT = 8474;
    private static final Map<String, Integer> RELAY_PORTS = Map.of(FederatedTestEnvironment.XMPP1_DOMAIN, 5270, FederatedTestEnvironment.XMPP2_DOMAIN, 5269);
    private static final int SERVER_PORT = 5269;
    private static ToxiproxyClient relay;

    // The name of the toxics with which holdRelayed() holds back what the relay relays, and how long they hold it: far
    // longer than any test, so that the data is held until releaseRelayed() removes them.
    private static final String HOLD_TOXIC = "hold";
    private static final Duration HOLD_LATENCY = Duration.ofHours(1);

    // How long releaseRelayed() waits for the relay to remove the hold toxics before it closes the connections instead.
    // A removal that can flush what was held takes milliseconds; one that cannot (the connection's other end has closed)
    // makes Toxiproxy retry the write every 5 seconds and answer 503 only much later, and its HTTP client has no timeout.
    private static final Duration RELEASE_TIMEOUT = Duration.ofSeconds(5);
    // When that removal fails, releaseRelayed() disables the proxy, removes its toxics and enables it again through the
    // relay's API directly (with timeouts, and reading whatever the relay answers, which is not always JSON while a
    // removal is stuck), retrying every RESET_BACK_OFF for up to FALLBACK_TIMEOUT; then, if that has not worked, it
    // resets the whole relay (POST /reset: every proxy enabled, every toxic removed), retrying for up to RESET_TIMEOUT.
    private static final Duration FALLBACK_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration RESET_TIMEOUT = Duration.ofSeconds(15);
    private static final Duration RESET_BACK_OFF = Duration.ofMillis(500);
    private static final int RELAY_API_CONNECT_TIMEOUT_MS = 1000;
    private static final int RELAY_API_READ_TIMEOUT_MS = 3000;
    // The relay's API, as http://host:port, for the calls that do not go through the client library.
    private static String relayApi;

    // Runs calls to the relay's API that releaseRelayed() may abandon; daemon threads, so that one still blocked in the
    // relay does not keep the JVM alive.
    private static final ExecutorService RELAY_API_CALLS = Executors.newCachedThreadPool(runnable -> {
        final Thread thread = new Thread(runnable, "relay-api-call");
        thread.setDaemon(true);
        return thread;
    });

    /**
     * What the relay drops, on the connections to a server: what the server that opened the connection sends on it, or
     * what the server it leads to sends back, such as acknowledgements.
     */
    public enum RelayDirection {
        TO_RECEIVING_SERVER(ToxicDirection.UPSTREAM),
        TO_SENDING_SERVER(ToxicDirection.DOWNSTREAM);

        private final ToxicDirection toxicDirection;

        RelayDirection(final ToxicDirection toxicDirection) {
            this.toxicDirection = toxicDirection;
        }
    }

    // The name under which earlier versions of these tests copied the overlay that disables server-to-server TLS.
    private static final String LEGACY_OVERLAY_TARGET = "zz-disable-starttls.sql";

    /**
     * The system property that names the directory to which the Openfire logs are exported when the environment
     * stops. Defaults to the working directory.
     */
    public static final String LOG_DIRECTORY_PROPERTY = "openfire.it.log-directory";

    // Time to wait for services to start up completely
    private static final Duration STARTUP_WAIT = Duration.of(3, ChronoUnit.MINUTES);

    // Time for a server that was started again to accept client connections.
    private static final Duration RESTART_WAIT = Duration.ofMinutes(3);

    // Port configuration for each XMPP server
    public static final int XMPP1_PORT = 5221;  // First server client port
    public static final int XMPP2_PORT = 5222;  // Second server client port

    // The admin console (HTTP) of each server, on the host. The administrator is admin / admin.
    public static final int XMPP1_ADMIN_CONSOLE_PORT = 9091;
    public static final int XMPP2_ADMIN_CONSOLE_PORT = 9092;

    // The client port inside a server's container, which the image's health check connects to.
    private static final int CONTAINER_CLIENT_PORT = 5222;

    // Domain names for the federated servers
    public static final String XMPP1_DOMAIN = "xmpp1.localhost.example";
    public static final String XMPP2_DOMAIN = "xmpp2.localhost.example";

    // Pre-configured test users
    // Server 1 users: user1, user2
    // Server 2 users: user3, user4
    public static final String USER_1 = "user1";
    public static final String USER_2 = "user2";
    public static final String USER_3 = "user3";
    public static final String USER_4 = "user4";
    public static final String PASSWORD = "password";

    /**
     * Initializes and starts the federated test environment.
     *
     * This method:
     * 1. Sets up SQL overlay directories with required configuration
     * 2. Launches the Docker containers using docker-compose
     * 3. Waits for services to initialize
     * 4. Registers a shutdown hook for cleanup
     *
     * The method is idempotent - subsequent calls will have no effect
     * if the environment is already initialized.
     *
     * @throws Exception if environment setup fails
     */
    public static synchronized void start() throws Exception {
        if (pluginInstallationFailure != null) {
            throw new IllegalStateException("The plugins that the FMUC tests need could not be installed when the environment "
                    + "started, so the FMUC tests cannot run.", pluginInstallationFailure);
        }
        if (!initialized) {
            if (!running) {
                setupSqlOverlay();
                startFederatedEnvironment();
                if (isRelay()) {
                    startRelay();
                }
                waitForFederatedEnvironment();
                running = true;
                // Register shutdown hook to ensure cleanup happens even if tests fail
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        stop();
                    } catch (Exception e) {
                        logger.error("Error during environment cleanup", e);
                    }
                }));
            }
            if (isFmuc()) {
                // The environment is not ready for the FMUC tests until both servers have loaded the plugins; if they
                // cannot, every later start fails with the reason, rather than running the tests without them.
                try {
                    installFmucPlugins();
                } catch (Exception e) {
                    pluginInstallationFailure = e;
                    throw e;
                }
            }
            initialized = true;
        }
    }

    /**
     * Stops the federated test environment and performs cleanup.
     *
     * This method:
     * 1. Removes SQL overlay files
     * 2. Stops and removes Docker containers
     * 3. Removes the data directory that the containers wrote to
     *
     * The method is idempotent - subsequent calls will have no effect
     * if the environment is already stopped.
     *
     * @throws Exception if environment cleanup fails
     */
    public static synchronized void stop() throws Exception {
        if (running) {
            exportLogs();
            cleanupSqlOverlay();
            removeRelay();
            stopFederatedEnvironment();
            removeDataDirectory();
            running = false;
            initialized = false;
        }
    }

    /**
     * Returns the name of the SQL overlay for the way of authenticating that {@value #S2S_AUTHENTICATION_PROPERTY}
     * selects.
     *
     * @return the file name of the overlay in {@code src/test/resources/docker/federation}
     * @throws IllegalArgumentException if the property has a value other than {@code dialback} or {@code sasl-external}
     */
    static String s2sAuthenticationOverlay() {
        final String mode = System.getProperty(S2S_AUTHENTICATION_PROPERTY, "dialback");
        return switch (mode) {
            case "dialback" -> DIALBACK_OVERLAY;
            case "sasl-external" -> SASL_EXTERNAL_OVERLAY;
            default -> throw new IllegalArgumentException("Unsupported value for " + S2S_AUTHENTICATION_PROPERTY + ": " + mode);
        };
    }

    /**
     * Whether {@value #STREAM_MANAGEMENT_PROPERTY} enables Stream Management on server-to-server connections.
     *
     * @return {@code true} if the property is {@code true}
     */
    static boolean isStreamManagement() {
        return Boolean.parseBoolean(System.getProperty(STREAM_MANAGEMENT_PROPERTY, "false"));
    }

    /**
     * Whether the servers reach each other through the relay: with Stream Management, or when {@value #RELAY_PROPERTY}
     * is {@code true}.
     *
     * @return {@code true} if the server-to-server connections go through the relay
     */
    static boolean isRelay() {
        return isStreamManagement() || Boolean.parseBoolean(System.getProperty(RELAY_PROPERTY, "false"));
    }

    /**
     * Whether {@value #FMUC_PROPERTY} enables FMUC and federates the rooms.
     *
     * @return {@code true} if the property is {@code true}
     */
    static boolean isFmuc() {
        return Boolean.parseBoolean(System.getProperty(FMUC_PROPERTY, "false"));
    }

    /**
     * Sets up SQL overlay directories with configuration files.
     *
     * Copies the script that configures how the servers authenticate to each other: with dialback, which disables
     * server-to-server TLS, or with SASL EXTERNAL, which disables dialback. Removes the overlay under the name that
     * earlier versions of these tests used, so that a file left behind by an interrupted run can't affect either run.
     *
     * @throws IOException if file operations fail
     */
    private static void setupSqlOverlay() throws IOException {
        final String overlay = s2sAuthenticationOverlay();
        logger.info("Setting up SQL overlay directories for server-to-server authentication with {}...", overlay);
        for (int i = 1; i <= 2; i++) {
            Files.createDirectories(Path.of("openfire-docker-compose/federation/sql/" + i));
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + LEGACY_OVERLAY_TARGET));
            Files.copy(
                    Path.of("src/test/resources/docker/federation/" + overlay),
                    Path.of("openfire-docker-compose/federation/sql/" + i + "/" + OVERLAY_TARGET),
                    StandardCopyOption.REPLACE_EXISTING
            );
            final Path streamManagementTarget = Path.of("openfire-docker-compose/federation/sql/" + i + "/" + STREAM_MANAGEMENT_OVERLAY_TARGET);
            if (isStreamManagement()) {
                Files.copy(Path.of("src/test/resources/docker/federation/" + STREAM_MANAGEMENT_OVERLAY), streamManagementTarget, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.deleteIfExists(streamManagementTarget);
            }
            final Path relayTarget = Path.of("openfire-docker-compose/federation/sql/" + i + "/" + RELAY_OVERLAY_TARGET);
            if (isRelay()) {
                final String otherDomain = i == 1 ? XMPP2_DOMAIN : XMPP1_DOMAIN;
                Files.writeString(relayTarget, relayOverride(otherDomain));
            } else {
                Files.deleteIfExists(relayTarget);
            }
            final Path fmucTarget = Path.of("openfire-docker-compose/federation/sql/" + i + "/" + FMUC_OVERLAY_TARGET);
            if (isFmuc()) {
                Files.copy(Path.of("src/test/resources/docker/federation/" + FMUC_OVERLAY), fmucTarget, StandardCopyOption.REPLACE_EXISTING);
            } else {
                Files.deleteIfExists(fmucTarget);
            }
            final Path componentTarget = Path.of("openfire-docker-compose/federation/sql/" + i + "/" + COMPONENT_OVERLAY_TARGET);
            if (isFmuc() && i == 2) {
                Files.writeString(componentTarget, componentOverlay());
            } else {
                Files.deleteIfExists(componentTarget);
            }
        }
    }

    /**
     * The SQL that points a server at the relay for its connections to another domain, and to that domain's conference
     * service, by a DNS override. A DNS override applies to the domain that it names only, and the conference services
     * of the two servers (such as their federated rooms) connect to each other as domains of their own.
     *
     * @param domain the domain that the server connects to
     * @return an SQL statement that sets the DNS override
     */
    private static String relayOverride(final String domain) {
        final String target = RELAY_HOST + ":" + RELAY_PORTS.get(domain);
        String override = "{" + domain + "," + target + "},{" + CONFERENCE_SUBDOMAIN + domain + "," + target + "}";
        if (isFmuc() && XMPP2_DOMAIN.equals(domain)) {
            // The external component that acts as a room on another FMUC node is a domain of the second server's too.
            override += ",{" + FMUC_PEER_COMPONENT_DOMAIN + "," + target + "}";
        }
        return "\n-- Added by FederatedTestEnvironment: this server reaches " + domain + " through the relay.\n"
                + "INSERT INTO ofProperty (name, propValue)\n"
                + "VALUES ('dnsutil.dnsOverride', '" + override + "')\n"
                + "    ON CONFLICT (name) DO UPDATE SET propValue = '" + override + "';\n";
    }

    /**
     * The SQL that makes the second server accept external components (XEP-0114) on its component port, with
     * {@link #FMUC_PEER_COMPONENT_SECRET} as the secret of any component that has no secret of its own. Openfire's default
     * permission policy for components ("blacklist", with nothing blocked) then lets any subdomain connect.
     */
    private static String componentOverlay() {
        return "-- Added by FederatedTestEnvironment: external components, for the FMUC tests' fake FMUC node ("
                + FMUC_PEER_COMPONENT_DOMAIN + ").\n"
                + "INSERT INTO ofProperty (name, propValue)\n"
                + "VALUES ('xmpp.component.socket.active', 'true')\n"
                + "    ON CONFLICT (name) DO UPDATE SET propValue = 'true';\n"
                + "INSERT INTO ofProperty (name, propValue)\n"
                + "VALUES ('xmpp.component.defaultSecret', '" + FMUC_PEER_COMPONENT_SECRET + "')\n"
                + "    ON CONFLICT (name) DO UPDATE SET propValue = '" + FMUC_PEER_COMPONENT_SECRET + "';\n";
    }

    /**
     * Where the test can connect an external component (XEP-0114) to the second server: a port on the host that the
     * relay forwards to the second server's component port. Only when {@value #FMUC_PROPERTY} is {@code true}.
     *
     * @return the host and port to connect to
     * @throws IllegalStateException if the environment does not forward a port to the component port
     */
    public static InetSocketAddress fmucPeerComponentAddress() {
        if (componentAddress == null) {
            throw new IllegalStateException("The environment forwards no port to the component port of the second server; it does so only when " + FMUC_PROPERTY + " is true.");
        }
        return componentAddress;
    }

    /**
     * Installs the plugins in the directory that {@value #FMUC_PLUGIN_DIRECTORY_PROPERTY} names on both running servers,
     * and waits until each server's log reports that it has loaded each of them.
     *
     * The plugins are copied into the containers, rather than into the plugin directory of the federated environment,
     * so that the openfire-docker-compose submodule is left as it is. Openfire finds a new plugin in its plugin
     * directory while it runs, and loads it. The FMUC tests need these plugins, so a missing property or an empty
     * directory is an error.
     *
     * @throws IOException if the directory cannot be read, or a docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws IllegalStateException if the directory is not named or holds no plugin, or a server does not load a plugin
     * in time
     */
    private static void installFmucPlugins() throws IOException, InterruptedException {
        final String directory = System.getProperty(FMUC_PLUGIN_DIRECTORY_PROPERTY);
        if (directory == null || directory.isBlank()) {
            throw new IllegalStateException("The FMUC tests need the plugins that the Maven profile fmuc copies, but "
                    + FMUC_PLUGIN_DIRECTORY_PROPERTY + " is not set. Run them with ./mvnw verify -Pfmuc.");
        }
        final List<Path> plugins;
        try (Stream<Path> files = Files.list(Path.of(directory))) {
            plugins = files.filter(file -> file.getFileName().toString().endsWith(".jar")).sorted().toList();
        }
        if (plugins.isEmpty()) {
            throw new IllegalStateException("The FMUC tests need the plugins that the Maven profile fmuc copies, but "
                    + directory + " (" + FMUC_PLUGIN_DIRECTORY_PROPERTY + ") holds none.");
        }
        for (final Path plugin : plugins) {
            for (final String service : SERVICES.values()) {
                logger.info("Installing plugin {} on {}...", plugin.getFileName(), service);
                docker(true, "cp", plugin.toAbsolutePath().toString(), container(service) + ":" + CONTAINER_PLUGIN_DIRECTORY + plugin.getFileName());
            }
        }
        installedPlugins = plugins.stream().map(plugin -> plugin.getFileName().toString().replaceFirst("\\.jar$", "")).toList();
        final Instant deadline = Instant.now().plus(PLUGIN_LOAD_WAIT);
        for (final String name : installedPlugins) {
            for (final String service : SERVICES.values()) {
                awaitPluginLoads(service, name, 1, deadline);
            }
        }
    }

    /**
     * Waits until a server's log reports that it has loaded a plugin at least a number of times: once after the plugin
     * was installed, and once more after each start of the server since then.
     *
     * @throws IllegalStateException if it has not by the deadline
     */
    private static void awaitPluginLoads(final String service, final String name, final int times, final Instant deadline) throws IOException, InterruptedException {
        System.out.print("Waiting for " + service + " to load plugin " + name + "...");
        while (pluginLoads(service, name) < times) {
            if (Instant.now().isAfter(deadline)) {
                throw new IllegalStateException("Timed out waiting for " + service + " to load plugin " + name);
            }
            Thread.sleep(1_000);
            System.out.print(".");
        }
        System.out.println(" loaded.");
    }

    /**
     * How many times a server's log reports that it has loaded a plugin. The server logs "Successfully loaded plugin
     * 'name'." or "Successfully loaded plugin 'name-version'." each time it loads it, also when it starts again.
     */
    private static int pluginLoads(final String service, final String name) throws IOException, InterruptedException {
        final String count = docker(false, "exec", container(service), "grep", "-c", "Successfully loaded plugin '" + name, CONTAINER_LOG);
        return count.matches("[0-9]+") ? Integer.parseInt(count) : 0;
    }

    /**
     * Reads, from a server's database, the list of rooms that may join one of its rooms in FMUC (column
     * fmucInboundNodes of ofMucRoom), as Openfire stores it: the addresses, one per line; an empty string for none; or
     * null, which Openfire reads as "every room may join".
     *
     * @param domain the domain of the server
     * @param room   the name of the room (its node part)
     * @return the stored value, or null if it is null
     * @throws IllegalStateException if the room does not exist
     */
    public static String fmucInboundNodes(final String domain, final String room) throws IOException, InterruptedException {
        // Each row starts with a marker, so that a row with an empty list is told apart from no row at all.
        final String row = "row:";
        final String nullValue = "(null)";
        final String output = docker(true, "exec", container(DATABASES.get(domain)), "psql", "-U", DATABASE_USER, "-d", DATABASE_NAME,
                "-tAc", "SELECT '" + row + "' || COALESCE(fmucInboundNodes, '" + nullValue + "') FROM ofMucRoom WHERE name = '" + room + "'");
        if (!output.startsWith(row)) {
            throw new IllegalStateException("Room " + room + " was not found in the database of " + domain + ": " + output);
        }
        final String value = output.substring(row.length());
        return nullValue.equals(value) ? null : value;
    }

    /**
     * Starts the relay container, through which each server reaches the other ({@link #isRelay()}), on the network of
     * the federated environment, and creates its proxies. A container left behind by an interrupted run is
     * removed first.
     *
     * @throws IOException if the docker command cannot be run, or the relay cannot be configured
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     */
    private static void startRelay() throws IOException, InterruptedException {
        logger.info("Starting the relay container for server-to-server connections...");
        docker(false, "rm", "-f", RELAY_CONTAINER);
        // The network that Docker Compose created for the environment, as the first server's container uses it (the
        // first, should it be on more than one).
        final String network = docker(true, "inspect", "--format",
                "{{range $name, $settings := .NetworkSettings.Networks}}{{$name}} {{end}}", container("xmpp1")).split(" ")[0];
        final List<String> run = new ArrayList<>(List.of("run", "-d", "--name", RELAY_CONTAINER, "--network", network,
                "--network-alias", RELAY_HOST, "-p", "127.0.0.1::" + RELAY_API_PORT));
        if (isFmuc()) {
            run.addAll(List.of("-p", "127.0.0.1::" + COMPONENT_PORT));
        }
        run.add(RELAY_IMAGE);
        docker(true, run.toArray(new String[0]));
        final String api = docker(true, "port", RELAY_CONTAINER, RELAY_API_PORT + "/tcp").lines().findFirst().orElseThrow();
        relay = new ToxiproxyClient(api.substring(0, api.lastIndexOf(':')), Integer.parseInt(api.substring(api.lastIndexOf(':') + 1)));
        relayApi = "http://" + api;
        final Instant deadline = Instant.now().plus(Duration.ofSeconds(30));
        while (true) {
            try {
                relay.version();
                break;
            } catch (IOException e) {
                if (Instant.now().isAfter(deadline)) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
        for (final Map.Entry<String, Integer> entry : RELAY_PORTS.entrySet()) {
            relay.createProxy(entry.getKey(), "0.0.0.0:" + entry.getValue(), SERVICES.get(entry.getKey()) + ":" + SERVER_PORT);
        }
        if (isFmuc()) {
            // A port on the host for the fake FMUC node to connect to the second server as an external component.
            relay.createProxy(COMPONENT_PROXY, "0.0.0.0:" + COMPONENT_PORT, SERVICES.get(XMPP2_DOMAIN) + ":" + COMPONENT_PORT);
            final String published = docker(true, "port", RELAY_CONTAINER, COMPONENT_PORT + "/tcp").lines().findFirst().orElseThrow();
            componentAddress = new InetSocketAddress(published.substring(0, published.lastIndexOf(':')),
                    Integer.parseInt(published.substring(published.lastIndexOf(':') + 1)));
        }
    }

    /**
     * Makes the relay drop, from now on, what it relays in one direction on the connections to a server, until
     * {@link #breakRelayedConnections()}.
     *
     * @param receivingDomain the domain of the server that the connections lead to
     * @param direction       the direction in which data is dropped
     * @throws IOException if the relay cannot be configured
     */
    public static void dropRelayed(final String receivingDomain, final RelayDirection direction) throws IOException {
        relay.getProxy(receivingDomain).toxics().timeout("drop-" + direction.name().toLowerCase(), direction.toxicDirection, 0);
    }

    /**
     * Holds back, from now on, everything that the relay relays in both directions on every connection between the
     * servers, without closing any connection, until {@link #releaseRelayed()}: a silent network failure. Nothing gets
     * through, and neither server is told.
     *
     * This uses Toxiproxy's latency toxic, with a latency far longer than any test, on both directions of each server's
     * proxy. The relay accepts what each server sends and holds it in order instead of passing it on: it takes in what
     * the toxic holds, and what arrives after that waits in the relay's socket buffers, so each server's writes succeed
     * for as long as those buffers have room. That is ample for the few stanzas of these tests; a busy room could fill
     * them, after which a server's writes would block, as they would on a real network whose peer stopped acknowledging.
     * A connection that a server opens during the failure is accepted by the relay and connected to the other server, and
     * what either side sends on it is held too. A server that closes a connection during the failure (an orderly close)
     * is seen by the other server only once what was held before it has been passed on.
     *
     * This is how a network outage that TCP rides out looks to the servers: TCP retransmits what is unacknowledged and
     * delivers it, in order, once the network is back, and nothing tells the application in the meantime. What it does
     * not reproduce: TCP giving up on a connection whose data has gone unacknowledged for long enough (about 15 minutes
     * with Linux's defaults), and connection attempts during the failure timing out rather than being accepted.
     *
     * The timeout toxic, which {@link #dropRelayed(String, RelayDirection)} uses, is not suitable here: it discards the
     * data, and removing it closes the connection (TimeoutToxic.Cleanup), so ending the failure would also close every
     * connection between the servers.
     *
     * @throws IOException if the relay cannot be configured
     */
    public static void holdRelayed() throws IOException {
        for (final Proxy proxy : serverToServerProxies()) {
            for (final ToxicDirection direction : ToxicDirection.values()) {
                proxy.toxics().latency(HOLD_TOXIC + "-" + direction.name().toLowerCase(), direction, HOLD_LATENCY.toMillis());
            }
        }
    }

    /**
     * Ends the silent network failure that {@link #holdRelayed()} started: the relay removes the latency toxics, which
     * passes on what it held, at once and in order (Toxiproxy forwards the data that a latency toxic holds when the toxic
     * is removed), and relays as normal from then on. Connections stay open, unless a server closed one during the
     * failure.
     *
     * Toxiproxy cannot remove a latency toxic that holds data for a connection whose other end has closed meanwhile: it
     * cannot write that data, retries every 5 seconds, and eventually answers 503. This happens with Stream Management,
     * where the servers keep writing to (and resume over) the held connections. When removing a proxy's hold toxics fails,
     * or takes longer than {@link #RELEASE_TIMEOUT}, the relay disables that proxy, which closes every connection through
     * it and drops what it held, removes its toxics and enables it again: the failure then ends with dead connections.
     * These calls go to the relay's API directly, with timeouts, and are retried for up to {@link #FALLBACK_TIMEOUT},
     * since the relay answers them with errors (not always JSON) while the abandoned removal is still running; if that
     * does not work, the whole relay is reset ({@link #RESET_TIMEOUT}). Warnings in the log say when this happened,
     * with what the relay answered, and the last line says how long the release took. Either way, every proxy is left
     * enabled and without toxics.
     *
     * @throws IOException if the relay cannot be configured, or is not left enabled without toxics
     */
    public static void releaseRelayed() throws IOException {
        final Instant started = Instant.now();
        final Map<String, CompletableFuture<Void>> removals = new LinkedHashMap<>();
        for (final String name : RELAY_PORTS.keySet()) {
            removals.put(name, CompletableFuture.runAsync(() -> {
                try {
                    for (final var toxic : relay.getProxy(name).toxics().getAll()) {
                        if (toxic.getName().startsWith(HOLD_TOXIC)) {
                            toxic.remove();
                        }
                    }
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            }, RELAY_API_CALLS));
        }
        final Instant deadline = started.plus(RELEASE_TIMEOUT);
        final List<String> stuck = new ArrayList<>();
        for (final Map.Entry<String, CompletableFuture<Void>> removal : removals.entrySet()) {
            final String name = removal.getKey();
            final Duration remaining = Duration.between(Instant.now(), deadline);
            try {
                removal.getValue().get(Math.max(0, remaining.toMillis()), TimeUnit.MILLISECONDS);
            } catch (final ExecutionException | TimeoutException e) {
                final String reason = e instanceof TimeoutException
                        ? "it did not answer within " + RELEASE_TIMEOUT.toSeconds() + " s"
                        : String.valueOf(e.getCause());
                logger.warn("The relay could not pass on what it held for {} ({}): it cannot flush data that its hold toxic "
                        + "buffered for a connection whose other end has closed. Closing every connection through that proxy "
                        + "instead, which drops what it held; the silent failure ends with dead connections.", name, reason);
                stuck.add(name);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while releasing the relay", e);
            }
        }
        if (!stuck.isEmpty()) {
            final Instant fallbackDeadline = Instant.now().plus(FALLBACK_TIMEOUT);
            boolean allReset = true;
            for (final String name : stuck) {
                allReset &= resetHeldProxy(name, fallbackDeadline);
            }
            if (!allReset) {
                resetRelay(Instant.now().plus(RESET_TIMEOUT));
            }
        }
        final String unclean = uncleanServerToServerProxies();
        if (unclean != null) {
            throw new IOException("The relay was not left with every server-to-server proxy enabled and without toxics after the release: " + unclean);
        }
        logger.info("Released the relay, {} ms after the release began{}.", Duration.between(started, Instant.now()).toMillis(),
                stuck.isEmpty() ? "" : " (closing the connections through " + stuck + ")");
    }

    /**
     * Ends the hold on one proxy when removing its hold toxic failed, through the relay's API directly: disables the
     * proxy, which closes every connection through it, removes what toxics are left, and enables the proxy again. A
     * removal that was abandoned may still be running in the relay, which then answers other calls for that proxy with
     * an error (not always JSON), so each step is retried until the deadline.
     *
     * @return whether the proxy was left enabled without toxics before the deadline
     */
    private static boolean resetHeldProxy(final String name, final Instant deadline) throws IOException {
        final String path = "/proxies/" + name;
        if (!retryRelayApi("disable " + name, deadline, () -> requireOk(callRelayApi("POST", path, "{\"enabled\":false}")))) {
            return false;
        }
        logger.info("Disabled the relay's proxy {}, which closed every connection through it.", name);
        final boolean toxicsRemoved = retryRelayApi("remove the toxics of " + name, deadline, () -> {
            final RelayApiAnswer listed = callRelayApi("GET", path + "/toxics", null);
            requireOk(listed);
            final List<String> left = new ArrayList<>();
            for (final JsonElement toxic : JsonParser.parseString(listed.body()).getAsJsonArray()) {
                left.add(toxic.getAsJsonObject().get("name").getAsString());
            }
            for (final String toxic : left) {
                final RelayApiAnswer removed = callRelayApi("DELETE", path + "/toxics/" + toxic, null);
                if (removed.status() != 404) {
                    requireOk(removed);
                }
            }
            return true;
        });
        if (!toxicsRemoved) {
            return false;
        }
        if (!retryRelayApi("enable " + name, deadline, () -> requireOk(callRelayApi("POST", path, "{\"enabled\":true}")))) {
            return false;
        }
        logger.info("Removed the toxics of the relay's proxy {} and enabled it again; it relays new connections as normal.", name);
        return true;
    }

    /**
     * Resets the whole relay (POST /reset), which enables every proxy and removes every toxic, retrying until the
     * deadline. The last resort of {@link #releaseRelayed()}.
     */
    private static void resetRelay(final Instant deadline) throws IOException {
        logger.warn("Resetting the whole relay, as disabling and cleaning its proxies one by one did not work within {} s.", FALLBACK_TIMEOUT.toSeconds());
        if (!retryRelayApi("reset the relay", deadline, () -> requireOk(callRelayApi("POST", "/reset", "{}")) && uncleanServerToServerProxies() == null)) {
            throw new IOException("The relay could not be reset within " + RESET_TIMEOUT.toSeconds() + " s: " + uncleanServerToServerProxies());
        }
        logger.info("Reset the relay: every proxy is enabled and without toxics.");
    }

    /**
     * Describes each server-to-server proxy of the relay that is disabled or has toxics, as the relay's API reports it,
     * or returns null when there is none.
     */
    private static String uncleanServerToServerProxies() {
        try {
            final RelayApiAnswer answer = callRelayApi("GET", "/proxies", null);
            if (!answer.ok()) {
                return "the relay answered " + answer;
            }
            final JsonObject proxies = JsonParser.parseString(answer.body()).getAsJsonObject();
            final List<String> unclean = new ArrayList<>();
            for (final String name : RELAY_PORTS.keySet()) {
                final JsonObject proxy = proxies.getAsJsonObject(name);
                if (proxy == null) {
                    unclean.add(name + " is missing");
                } else if (!proxy.get("enabled").getAsBoolean() || !proxy.getAsJsonArray("toxics").isEmpty()) {
                    unclean.add(name + " " + proxy);
                }
            }
            return unclean.isEmpty() ? null : String.join("; ", unclean);
        } catch (final IOException | RuntimeException e) {
            return "the relay's proxies could not be read: " + e;
        }
    }

    /**
     * What the relay's API answered: the HTTP status and the body as text, whatever its format.
     */
    private record RelayApiAnswer(int status, String body) {
        boolean ok() {
            return status >= 200 && status < 300;
        }

        @Override
        public String toString() {
            return "HTTP " + status + ": " + body.strip();
        }
    }

    /**
     * Returns true when the relay's API answered with success, and otherwise throws an exception that carries what it
     * answered, so that the retry logs it.
     */
    private static boolean requireOk(final RelayApiAnswer answer) throws IOException {
        if (!answer.ok()) {
            throw new IOException("the relay answered " + answer);
        }
        return true;
    }

    /**
     * A step of the release that may fail while the relay is busy; true when it is done.
     */
    @FunctionalInterface
    private interface RelayApiStep {
        boolean attempt() throws IOException;
    }

    /**
     * Calls the relay's API directly, with connect and read timeouts, and returns what it answered, whatever the status
     * and format of the body.
     */
    private static RelayApiAnswer callRelayApi(final String method, final String path, final String json) throws IOException {
        final HttpURLConnection connection = (HttpURLConnection) URI.create(relayApi + path).toURL().openConnection();
        try {
            connection.setConnectTimeout(RELAY_API_CONNECT_TIMEOUT_MS);
            connection.setReadTimeout(RELAY_API_READ_TIMEOUT_MS);
            connection.setRequestMethod(method);
            if (json != null) {
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                try (OutputStream out = connection.getOutputStream()) {
                    out.write(json.getBytes(StandardCharsets.UTF_8));
                }
            }
            final int status = connection.getResponseCode();
            final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
            final String body;
            if (in == null) {
                body = "";
            } else {
                try (in) {
                    body = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                }
            }
            return new RelayApiAnswer(status, body);
        } finally {
            connection.disconnect();
        }
    }

    /**
     * Runs a step against the relay's API until it is done or the deadline passes, logging each failed attempt (an
     * exception, or what the relay answered, is in the step's own log line when it returns false).
     *
     * @return whether the step was done before the deadline
     */
    private static boolean retryRelayApi(final String what, final Instant deadline, final RelayApiStep step) throws IOException {
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                if (step.attempt()) {
                    return true;
                }
                logger.info("The relay did not yet {} (attempt {}).", what, attempt);
            } catch (final IOException | RuntimeException e) {
                logger.info("The relay did not yet {} (attempt {}): {}", what, attempt, e.toString());
            }
            if (Instant.now().plus(RESET_BACK_OFF).isAfter(deadline)) {
                logger.warn("The relay did not {} before the deadline, after {} attempts.", what, attempt);
                return false;
            }
            try {
                Thread.sleep(RESET_BACK_OFF.toMillis());
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while trying to " + what, e);
            }
        }
    }

    /**
     * Breaks every connection through the relay, without closing the streams on them: the relay closes each in an
     * orderly way (TCP FIN) towards both servers, and drops nothing from then on. What was in flight is lost.
     * Connections made later are relayed as normal.
     *
     * A reset connection is not used: Openfire does not keep a session for resumption when its connection is reset
     * (OF-3464).
     *
     * @throws IOException if the relay cannot be configured
     */
    public static void breakRelayedConnections() throws IOException {
        for (final Proxy proxy : serverToServerProxies()) {
            proxy.disable();
            for (final var toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
            proxy.enable();
        }
    }

    /**
     * Takes the link between the servers down: the relay closes every connection through it, in an orderly way (TCP
     * FIN) towards both servers, and refuses new ones, until {@link #restoreRelay()}. What was in flight is lost.
     *
     * Both servers therefore see their server-to-server connections close at once, and a server that tries to connect
     * to the other during the break is refused at once: the link is down, and both servers can tell.
     *
     * @throws IOException if the relay cannot be configured
     */
    public static void cutRelay() throws IOException {
        for (final Proxy proxy : serverToServerProxies()) {
            proxy.disable();
        }
    }

    /**
     * Brings the link between the servers back up after {@link #cutRelay()}: the relay accepts and relays new
     * connections again, with nothing dropped.
     *
     * @throws IOException if the relay cannot be configured
     */
    public static void restoreRelay() throws IOException {
        for (final Proxy proxy : serverToServerProxies()) {
            for (final var toxic : proxy.toxics().getAll()) {
                toxic.remove();
            }
            proxy.enable();
        }
    }

    /**
     * The relay's proxies for the connections between the servers (one for each server, named after its domain).
     */
    private static List<Proxy> serverToServerProxies() throws IOException {
        final List<Proxy> proxies = new ArrayList<>();
        for (final String domain : RELAY_PORTS.keySet()) {
            proxies.add(relay.getProxy(domain));
        }
        return proxies;
    }

    /**
     * The lines of a running server's Openfire log that contain a text, as they stand now, so that a test can report
     * what the server logged while it ran (by comparing with the lines found before).
     *
     * @param domain the domain of the server
     * @param text   the text to look for (not a pattern)
     * @return the matching lines, in order, each prefixed with its line number and a colon
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     */
    public static List<String> serverLogLinesContaining(final String domain, final String text) throws IOException, InterruptedException {
        final String output = docker(false, "exec", container(SERVICES.get(domain)), "grep", "-n", "-F", "--", text, CONTAINER_LOG);
        return output.isEmpty() ? List.of() : output.lines().toList();
    }

    private static void removeRelay() throws IOException, InterruptedException {
        componentAddress = null;
        if (isRelay()) {
            docker(false, "rm", "-f", RELAY_CONTAINER);
        }
    }

    /**
     * Stops a server: its container is stopped (Openfire is shut down as on a host shutdown, with a SIGTERM), and
     * keeps its files; the server's database keeps running.
     *
     * @param domain the domain of the server
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     */
    public static void stopServer(final String domain) throws IOException, InterruptedException {
        logger.info("Stopping the server of {}...", domain);
        recordPluginLoads(domain);
        docker(true, "stop", container(SERVICES.get(domain)));
    }

    /**
     * Kills a server's process, as a crash of the process would: its container is killed (a SIGKILL, so Openfire does
     * not shut down and sends nothing), and keeps its files; the server's database keeps running. The operating system
     * still closes the server's TCP connections as the process ends, so the other server and the relay see them close
     * at once. A failure of the whole host, which closes nothing, is a kill during a silent network failure
     * ({@link #holdRelayed()}).
     *
     * @param domain the domain of the server
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     */
    public static void killServer(final String domain) throws IOException, InterruptedException {
        logger.info("Killing the server of {}...", domain);
        recordPluginLoads(domain);
        docker(true, "kill", container(SERVICES.get(domain)));
    }

    /**
     * Records how many times the server's log has reported loading each installed plugin, before the server goes down,
     * so that {@link #startServer(String)} can wait until it has loaded them again.
     */
    private static void recordPluginLoads(final String domain) throws IOException, InterruptedException {
        final String service = SERVICES.get(domain);
        final Map<String, Integer> loads = new java.util.HashMap<>();
        for (final String plugin : installedPlugins) {
            loads.put(plugin, pluginLoads(service, plugin));
        }
        pluginLoadsWhenStopped.put(service, loads);
    }

    /**
     * Starts a server that {@link #stopServer(String)} stopped or {@link #killServer(String)} killed, and waits until it
     * accepts client connections, which is what the image's health check tests, and has loaded the installed plugins
     * again. The health check itself runs only once a minute, so it is run here directly, every second. Does nothing but
     * wait when the server is already running.
     *
     * @param domain the domain of the server
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws IllegalStateException if the server does not accept client connections, or load the plugins, in time
     */
    public static void startServer(final String domain) throws IOException, InterruptedException {
        final String service = SERVICES.get(domain);
        final String container = container(service);
        if (!isServerRunning(domain)) {
            logger.info("Starting the server of {}...", domain);
            docker(true, "start", container);
        }
        System.out.print("Waiting for " + container + " to accept client connections...");
        final Instant deadline = Instant.now().plus(RESTART_WAIT);
        while (true) {
            final Process process = new ProcessBuilder("docker", "exec", container, "bash", "-c",
                    "(echo > /dev/tcp/localhost/" + CONTAINER_CLIENT_PORT + ") 2>/dev/null").redirectErrorStream(true).start();
            process.getInputStream().readAllBytes();
            if (process.waitFor() == 0) {
                System.out.println(" accepting.");
                break;
            }
            if (Instant.now().isAfter(deadline)) {
                throw new IllegalStateException("Timed out waiting for " + container + " to accept client connections");
            }
            Thread.sleep(1_000);
            System.out.print(".");
        }
        final Map<String, Integer> loadsWhenStopped = pluginLoadsWhenStopped.get(service);
        if (loadsWhenStopped != null) {
            final Instant pluginDeadline = Instant.now().plus(PLUGIN_LOAD_WAIT);
            for (final Map.Entry<String, Integer> plugin : loadsWhenStopped.entrySet()) {
                awaitPluginLoads(service, plugin.getKey(), plugin.getValue() + 1, pluginDeadline);
            }
            pluginLoadsWhenStopped.remove(service);
        }
    }

    /**
     * Whether the container of a server is running.
     *
     * @param domain the domain of the server
     * @return {@code true} if its container is running
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     */
    public static boolean isServerRunning(final String domain) throws IOException, InterruptedException {
        return "true".equals(docker(false, "inspect", "--format", "{{.State.Running}}", container(SERVICES.get(domain))));
    }

    private static String container(final String service) {
        return COMPOSE_PROJECT + "-" + service + "-1";
    }

    private static String docker(final boolean mustSucceed, final String... args) throws IOException, InterruptedException {
        final String[] command = new String[args.length + 1];
        command[0] = "docker";
        System.arraycopy(args, 0, command, 1, args.length);
        final Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        final String output = new String(process.getInputStream().readAllBytes()).trim();
        final int exitCode = process.waitFor();
        if (mustSucceed && exitCode != 0) {
            throw new IllegalStateException("Command failed (exit code " + exitCode + "): " + String.join(" ", command) + ": " + output);
        }
        return output;
    }

    /**
     * Launches the federated environment using Docker Compose.
     *
     * Executes the start script which:
     * 1. Sets up Docker networks
     * 2. Launches PostgreSQL databases
     * 3. Launches Openfire servers
     * 4. Configures federation between servers
     *
     * @throws IOException if script execution fails
     * @throws InterruptedException if script execution is interrupted
     * @throws RuntimeException if script exits with non-zero status
     */
    private static void startFederatedEnvironment() throws IOException, InterruptedException {
        logger.info("Starting federated environment...");

        File startScript = new File("openfire-docker-compose/federation/start.sh");
        startScript.setExecutable(true);

        ProcessBuilder processBuilder = new ProcessBuilder("/bin/bash", startScript.getPath())
                .directory(new File("."))
                .inheritIO();

        // Set Openfire image name
        // Check environment variable first, fallback to "openfire" if not set
        String openFireImage = System.getenv("OPENFIRE_IMAGE");
        if (openFireImage == null || openFireImage.trim().isEmpty()) {
            openFireImage = "openfire";
        }

        // Set Openfire version tag
        // Check environment variable first, fallback to "latest" if not set
        String openFireTag = System.getenv("OPENFIRE_TAG");
        if (openFireTag == null || openFireTag.trim().isEmpty()) {
            openFireTag = "latest";
        }

        logger.info("Configured to use Openfire Docker image {}:{}", openFireImage, openFireTag);
        processBuilder.environment().put("OPENFIRE_IMAGE", openFireImage);
        processBuilder.environment().put("OPENFIRE_TAG", openFireTag);

        Process process = processBuilder.start();
        int exitCode = process.waitFor();

        if (exitCode != 0) {
            throw new RuntimeException("Failed to start federated environment, exit code: " + exitCode);
        }
    }

    /**
     * Waits for the federated environment to have fully initialized and all servers to be healthy.
     * <p>
     * Blocks until all Openfire instances in the federated environment report a healthy status,
     * or until {@link #STARTUP_WAIT} has elapsed.
     *
     * @throws IllegalStateException if any server does not become healthy within the allotted time
     * @throws InterruptedException if the thread is interrupted while waiting
     * @throws IOException if an error occurs communicating with the Docker daemon
     */
    private static void waitForFederatedEnvironment() throws IllegalStateException, InterruptedException, IOException
    {
        logger.info("Waiting up to {} seconds for servers to initialize...", STARTUP_WAIT.toSeconds());
        final Instant deadline = Instant.now().plus(STARTUP_WAIT);
        waitForHealthy(COMPOSE_PROJECT, "xmpp1", deadline);
        waitForHealthy(COMPOSE_PROJECT, "xmpp2", deadline);
    }

    /**
     * Blocks until a specific Docker container reports a healthy status, or the deadline is reached.
     *
     * The container is identified by the standard Compose naming convention: {@code <project>-<service>-1}.
     *
     * Health status is polled using the Docker inspect command.
     *
     * @param project  the Docker Compose project name
     * @param service  the service name within the Compose project
     * @param deadline the point in time after which the wait is abandoned
     * @throws IllegalStateException if the container does not become healthy before the deadline
     * @throws InterruptedException  if the thread is interrupted while waiting
     * @throws IOException           if an error occurs communicating with the Docker daemon
     */
    private static void waitForHealthy(String project, String service, Instant deadline) throws IOException, InterruptedException
    {
        System.out.print("Waiting for " + service + "...");
        while (Instant.now().isBefore(deadline)) {
            if (isContainerHealthy(project, service)) {
                System.out.println(" healthy.");
                return;
            }
            Thread.sleep(1_000);
            System.out.print(".");
        }
        throw new IllegalStateException("Timed out waiting for " + service + " to become healthy");
    }

    /**
     * Checks whether a Docker container is currently reporting a healthy status.
     *
     * Invokes {@code docker inspect} to retrieve the container's health status. Returns {@code false} for any status
     * other than {@code healthy}, including {@code starting}, {@code unhealthy}, or if the container cannot be found.
     *
     * @param project the Docker Compose project name
     * @param service the service name within the Compose project
     * @return {@code true} if the container's health status is {@code healthy}, {@code false} otherwise
     * @throws InterruptedException if the thread is interrupted while waiting for the {@code docker inspect} process to complete
     * @throws IOException if the {@code docker} executable cannot be found or an I/O error occurs
     */
    private static boolean isContainerHealthy(String project, String service) throws IOException, InterruptedException
    {
        final String containerName = project + "-" + service + "-1";
        final ProcessBuilder pb = new ProcessBuilder("docker", "inspect", "--format", "{{.State.Health.Status}}", containerName);
        pb.redirectErrorStream(true);

        final Process process = pb.start();
        final String output = new String(process.getInputStream().readAllBytes()).trim();
        process.waitFor();

        return "healthy".equals(output);
    }

    /**
     * Invokes the get_logs.sh script to export Openfire logs from the images, into the directory that
     * {@value #LOG_DIRECTORY_PROPERTY} names, so that each run's logs are kept next to its test reports.
     *
     * @throws IOException if script execution fails
     * @throws InterruptedException if script execution is interrupted
     */
    private static void exportLogs() throws IOException, InterruptedException {
        final Path logDirectory = Path.of(System.getProperty(LOG_DIRECTORY_PROPERTY, ".")).toAbsolutePath();
        Files.createDirectories(logDirectory);
        logger.info("Exporting Openfire logs to {}...", logDirectory);

        final File script = new File("openfire-docker-compose/scripts/get_logs.sh").getAbsoluteFile();
        script.setExecutable(true);

        // The script writes to relative paths, so it is run from the log directory.
        final ProcessBuilder processBuilder = new ProcessBuilder("/bin/bash", script.getPath())
            .directory(logDirectory.toFile())
            .inheritIO();
        processBuilder.start().waitFor();
    }

    /**
     * Removes SQL overlay files created during setup.
     *
     * @throws IOException if file deletion fails
     */
    private static void cleanupSqlOverlay() throws IOException {
        logger.info("Cleaning up SQL overlay files...");
        for (int i = 1; i <= 2; i++) {
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + OVERLAY_TARGET));
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + STREAM_MANAGEMENT_OVERLAY_TARGET));
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + RELAY_OVERLAY_TARGET));
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + FMUC_OVERLAY_TARGET));
            Files.deleteIfExists(Path.of("openfire-docker-compose/federation/sql/" + i + "/" + COMPONENT_OVERLAY_TARGET));
        }
    }

    /**
     * Stops the federated environment by executing the stop script.
     * This terminates and removes all Docker containers.
     *
     * @throws IOException if script execution fails
     * @throws InterruptedException if script execution is interrupted
     */
    private static void stopFederatedEnvironment() throws IOException, InterruptedException {
        logger.info("Stopping federated environment...");

        File stopScript = new File("openfire-docker-compose/stop.sh");
        stopScript.setExecutable(true);

        ProcessBuilder processBuilder = new ProcessBuilder("/bin/bash", stopScript.getPath())
                .directory(new File("."))
                .inheritIO();

        Process process = processBuilder.start();
        process.waitFor();
    }

    /**
     * Removes the {@code _data} directory of the federated environment, which the Openfire containers write to.
     *
     * On Linux, files that the containers create there are owned by the user that the containers run as, so the user
     * that runs the tests cannot always delete them. The start script deletes this directory, so without this, the
     * environment could not be started again in the same build, as the run with SASL EXTERNAL does after the run with
     * dialback. The directory is therefore deleted from a container, as root.
     *
     * @throws IOException if the docker command cannot be run
     * @throws InterruptedException if the thread is interrupted while waiting for the command
     * @throws IllegalStateException if the directory could not be deleted
     */
    private static void removeDataDirectory() throws IOException, InterruptedException {
        final Path federation = Path.of("openfire-docker-compose/federation").toAbsolutePath();
        if (!Files.exists(federation.resolve("_data"))) {
            return;
        }
        logger.info("Removing the data directory of the federated environment...");
        final ProcessBuilder processBuilder = new ProcessBuilder("docker", "run", "--rm",
                "-v", federation + ":/federation", "alpine:3.20", "rm", "-rf", "/federation/_data")
                .inheritIO();
        final int exitCode = processBuilder.start().waitFor();
        if (exitCode != 0 || Files.exists(federation.resolve("_data"))) {
            throw new IllegalStateException("Failed to remove " + federation.resolve("_data") + ", exit code: " + exitCode);
        }
    }
}

package org.igniterealtime.openfire.integration.federation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.CookieManager;
import java.net.CookiePolicy;
import java.net.HttpCookie;
import java.net.URI;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Drives the admin console of one Openfire server over HTTP, as a browser would: logs in as the administrator, and
 * posts the forms of the pages that change settings that cannot be changed over XMPP, with the CSRF token that each page
 * hands out.
 *
 * Used by the FMUC tests to post the forms that change settings that nothing else can change on a running server: the
 * Federation page of a room (its federation settings, and stopping a federation), the System Properties page and the
 * Idle User Settings page of a conference service. The tests that check the Federation page itself, and those that need
 * to know what the server holds where XMPP does not show it (such as whether it holds the same nickname twice), also
 * read what a room's Federation and Occupants pages show. Each server has its own instance: the consoles of both
 * servers are on localhost, so they would otherwise share cookies.
 *
 * A session that the server no longer knows, such as after the server was restarted, is replaced by logging in again.
 */
public class AdminConsole {
    private static final Logger logger = LoggerFactory.getLogger(AdminConsole.class);

    private static final String USERNAME = "admin";
    private static final String PASSWORD = "admin";

    // The cookie in which a page hands out its CSRF token, which a form post must send back as the parameter "csrf".
    private static final String CSRF_COOKIE = "csrf";

    // How long the console is retried for while it does not accept connections (for example, while its server starts).
    private static final Duration UNREACHABLE_WAIT = Duration.ofMinutes(2);

    private static final Pattern CSRF_FIELD = Pattern.compile("name=\"csrf\" value=\"([^\"]*)\"");
    /**
     * The name of the field of a room's Federation page that holds the rooms that may join the room: a text area with
     * one bare room address on each line.
     */
    public static final String PERMITTED_ROOMS_PARAMETER = "roomconfig_fmuc_inbound_jids";

    private static final Pattern PERMITTED_ROOMS_FIELD = Pattern.compile("(?s)<textarea[^>]*name=\"" + PERMITTED_ROOMS_PARAMETER + "\"[^>]*>(.*?)</textarea>");

    private static final Pattern PROPERTY_SAVED = Pattern.compile("The property \\S+ was (created|updated)");

    // The Server Sessions page, and the link of each server that it lists: to the server's details, or, for a server that
    // the last attempt to connect to failed, to the failure.
    private static final String SERVER_SESSIONS_PAGE = "server-session-summary.jsp";
    private static final Pattern LISTED_SERVER_LINK = Pattern.compile("server-session-(?:failure-)?details\\.jsp\\?hostname=([^&\"]+)\"");

    private final String base;
    private final CookieManager cookies = new CookieManager(null, CookiePolicy.ACCEPT_ALL);
    private final HttpClient client;

    /**
     * @param port the port of the admin console (HTTP) on localhost
     */
    public AdminConsole(final int port) {
        this.base = "http://localhost:" + port + "/";
        this.client = HttpClient.newBuilder()
                .cookieHandler(cookies)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
    }

    /**
     * Saves a system property on the System Properties page, as an administrator who types its name and value and
     * clicks Save would.
     *
     * @throws IllegalStateException if the page does not report the property as saved
     */
    public void setSystemProperty(final String name, final String value) throws IOException, InterruptedException {
        get("server-properties.jsp");
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("action", "save");
        form.put("key", name);
        form.put("value", value);
        form.put("encrypt", "false");
        final HttpResponse<String> response = post("server-properties.jsp", form);
        final String page = follow(response);
        if (!PROPERTY_SAVED.matcher(page).find()) {
            throw new IllegalStateException("The admin console at " + base + " did not report system property " + name + " as saved (HTTP " + response.statusCode() + ").");
        }
        logger.info("Admin console {}: system property {} set to {}.", base, name, value);
    }

    /**
     * Saves the Federation page of a room (muc-room-federation.jsp), as an administrator who ticks or clears "Allow
     * federation", fills in the outbound peer (the room this room joins), and clicks Save would.
     *
     * @param room          the address of the room
     * @param enabled       whether federation is allowed for the room
     * @param outboundPeer  the address of the room that this room joins, or {@code null} for none
     * @throws IllegalStateException if the page does not report the settings as saved
     */
    public void setRoomFederation(final String room, final boolean enabled, final String outboundPeer) throws IOException, InterruptedException {
        final String page = "muc-room-federation.jsp";
        final String html = get(page + "?roomJID=" + encode(room));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("roomJID", room);
        form.put("csrf", csrfCookie());
        form.put("save", "true");
        if (enabled) {
            form.put("fmuc-enabled", "on");
        }
        form.put("roomconfig_fmuc_outbound_jid", outboundPeer == null ? "" : outboundPeer);
        // A page that has a field for the rooms that may join this room is sent back what it shows, so that saving the
        // page does not change that list.
        final Matcher permitted = PERMITTED_ROOMS_FIELD.matcher(html);
        if (permitted.find()) {
            form.put(PERMITTED_ROOMS_PARAMETER, unescape(permitted.group(1)).trim());
        }
        final HttpResponse<String> response = post(page, form);
        final String location = response.headers().firstValue("Location").orElse("");
        if (response.statusCode() != 302 || !location.contains("success=true")) {
            throw new IllegalStateException("The admin console at " + base + " did not save the federation settings of " + room
                    + " (HTTP " + response.statusCode() + ", Location '" + location + "').");
        }
        logger.info("Admin console {}: federation of {} set to enabled={}, outbound peer={}.", base, room, enabled, outboundPeer);
    }

    /**
     * Submits the Federation page of a room with all three of its settings, as an administrator who fills in the form
     * and clicks Save would, and reports what the page answered instead of throwing when it refuses the settings.
     *
     * The rooms that may join the room are the field {@value #PERMITTED_ROOMS_PARAMETER}: a text area with one bare
     * room address on each line.
     *
     * @param room           the address of the room
     * @param enabled        whether federation is allowed for the room
     * @param outboundPeer   the address of the room that this room joins, or {@code null} for none
     * @param permittedRooms the addresses of the rooms that may join this room
     * @return whether the page saved the settings, and the text of the page that it answered with
     */
    public SaveResult saveRoomFederation(final String room, final boolean enabled, final String outboundPeer, final List<String> permittedRooms)
            throws IOException, InterruptedException {
        final String page = "muc-room-federation.jsp";
        get(page + "?roomJID=" + encode(room));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("roomJID", room);
        form.put("csrf", csrfCookie());
        form.put("save", "true");
        if (enabled) {
            form.put("fmuc-enabled", "on");
        }
        form.put("roomconfig_fmuc_outbound_jid", outboundPeer == null ? "" : outboundPeer);
        form.put(PERMITTED_ROOMS_PARAMETER, String.join("\n", permittedRooms));
        final HttpResponse<String> response = post(page, form);
        final String location = response.headers().firstValue("Location").orElse("");
        final boolean saved = response.statusCode() == 302 && location.contains("success=true");
        final String text = saved ? "" : text(response.body());
        logger.info("Admin console {}: federation of {} submitted with enabled={}, outbound peer={}, permitted rooms={}: {}.", base, room, enabled,
                outboundPeer, permittedRooms, saved ? "saved" : "not saved (" + text + ")");
        return new SaveResult(saved, text);
    }

    /**
     * Whether a page saved what was submitted, and the text of the page that it answered with when it did not.
     */
    public record SaveResult(boolean saved, String pageText) {
    }

    /**
     * The rooms that may join a room, as the Federation page of the room shows them in its field
     * {@value #PERMITTED_ROOMS_PARAMETER}.
     *
     * @return the addresses, in the order shown, or {@code null} if the page has no such field
     */
    public List<String> permittedRooms(final String room) throws IOException, InterruptedException {
        final Matcher permitted = PERMITTED_ROOMS_FIELD.matcher(get("muc-room-federation.jsp?roomJID=" + encode(room)));
        if (!permitted.find()) {
            return null;
        }
        return unescape(permitted.group(1)).lines().map(String::trim).filter(line -> !line.isEmpty()).toList();
    }

    /**
     * Stops the federation of a room with one peer, as an administrator who clicks the stop button beside that peer on
     * the Federation page of the room would. Stopping a federation changes state, so it is a form post (the admin
     * console accepts no state-changing action over GET), carrying the CSRF token that the page handed out.
     *
     * @param room the address of the room
     * @param peer the address of the room that it is federated with
     */
    public void stopRoomFederation(final String room, final String peer) throws IOException, InterruptedException {
        final String page = "muc-room-federation.jsp";
        get(page + "?roomJID=" + encode(room));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("roomJID", room);
        form.put("stopSession", peer);
        form.put("csrf", csrfCookie());
        final HttpResponse<String> response = post(page, form);
        if (response.statusCode() != 200 && response.statusCode() != 302) {
            throw new IllegalStateException("The admin console at " + base + " did not stop the federation of " + room + " with " + peer
                    + " (HTTP " + response.statusCode() + ").");
        }
        logger.info("Admin console {}: federation of {} with {} stopped.", base, room, peer);
    }

    /**
     * Sets after how many minutes without activity a conference service removes an occupant from its rooms (the "kick
     * idle users" setting of the service's Idle User Settings page, muc-tasks.jsp), and switches the idle ping on with
     * the same time or off.
     *
     * @param service        the name of the conference service (such as "conference")
     * @param minutesOrNull  the idle time in minutes, or {@code null} to switch both the kick and the ping off
     * @throws IllegalStateException if the page does not report the settings as saved
     */
    public void setIdleUserSettings(final String service, final Integer minutesOrNull) throws IOException, InterruptedException {
        final String page = "muc-tasks.jsp";
        get(page + "?mucname=" + encode(service));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("mucname", service);
        form.put("idleSettings", "true");
        if (minutesOrNull != null) {
            form.put("kickEnabled", "true");
            form.put("idletime", String.valueOf(minutesOrNull));
            form.put("pingEnabled", "true");
            form.put("pingtime", String.valueOf(minutesOrNull));
        }
        final HttpResponse<String> response = post(page, form);
        final String location = response.headers().firstValue("Location").orElse("");
        if (response.statusCode() != 302 || !location.contains("idleSettingSuccess=true")) {
            throw new IllegalStateException("The admin console at " + base + " did not save the idle user settings of " + service
                    + " (HTTP " + response.statusCode() + ", Location '" + location + "').");
        }
        logger.info("Admin console {}: idle kick and idle ping of {} set to {} minute(s).", base, service, minutesOrNull);
    }

    /**
     * The page of a conference service that holds its FMUC settings: the timing defaults of the service, the overrides
     * for each peer server, and the presence extensions that its rooms leave out of what they relay.
     */
    public static final String SERVICE_FEDERATION_PAGE = "muc-service-federation.jsp";

    /**
     * Saves the defaults of a conference service on its FMUC settings page, as an administrator who fills in the
     * service's fields and clicks Save would. A timing setting that is not given is left blank, so that it takes the
     * server-wide value.
     *
     * @param service        the name of the conference service (such as "conference")
     * @param timingSeconds  the timing settings to set, in seconds, by the name of the field without its "service_"
     *                       prefix (such as "PROBE_TIMEOUT")
     * @param strippedPresenceExtensions the list of presence extensions that the service's rooms leave out of what
     *                       they relay, or an empty string for none
     * @return whether the page saved the settings, and the text of the page that it answered with when it did not
     */
    public SaveResult saveServiceFederation(final String service, final Map<String, Long> timingSeconds, final String strippedPresenceExtensions)
            throws IOException, InterruptedException {
        get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("mucname", service);
        form.put("action", "saveService");
        timingSeconds.forEach((name, seconds) -> form.put("service_" + name, String.valueOf(seconds)));
        form.put("strip", strippedPresenceExtensions);
        return submitServiceFederation(service, form, "saved=service");
    }

    /**
     * Saves the overrides of a conference service for one peer server on the service's FMUC settings page, as an
     * administrator who fills in the peer's domain and settings and clicks Save would.
     *
     * @param service       the name of the conference service
     * @param peerDomain    the domain of the peer
     * @param timingSeconds the settings to override, in seconds, by the name of the field without its "peer_" prefix
     * @return whether the page saved the settings, and the text of the page that it answered with when it did not
     */
    public SaveResult savePeerFederation(final String service, final String peerDomain, final Map<String, Long> timingSeconds)
            throws IOException, InterruptedException {
        get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("mucname", service);
        form.put("action", "savePeer");
        form.put("peerDomain", peerDomain);
        timingSeconds.forEach((name, seconds) -> form.put("peer_" + name, String.valueOf(seconds)));
        return submitServiceFederation(service, form, "saved=peer");
    }

    /**
     * Sets, among the overrides of a conference service for one peer server, whether the service's rooms carry out the
     * kicks that the peer's rooms announce for their users, as an administrator who fills in the peer's domain, chooses
     * the setting and clicks Save would. No timing is overridden.
     *
     * @param service     the name of the conference service
     * @param peerDomain  the domain of the peer (its subdomains are covered too)
     * @param remoteKicks whether such kicks are carried out
     * @return whether the page saved the setting, and the text of the page that it answered with when it did not
     */
    public SaveResult savePeerRemoteKicks(final String service, final String peerDomain, final boolean remoteKicks)
            throws IOException, InterruptedException {
        get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("mucname", service);
        form.put("action", "savePeer");
        form.put("peerDomain", peerDomain);
        form.put("peer_REMOTE_KICKS", String.valueOf(remoteKicks));
        return submitServiceFederation(service, form, "saved=peer");
    }

    /**
     * Removes the overrides of a conference service for one peer server, as an administrator who clicks Remove beside
     * the peer on the service's FMUC settings page would.
     */
    public void removePeerFederation(final String service, final String peerDomain) throws IOException, InterruptedException {
        get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service));
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("csrf", csrfCookie());
        form.put("mucname", service);
        form.put("action", "removePeer");
        form.put("peerDomain", peerDomain);
        final SaveResult result = submitServiceFederation(service, form, "removed=true");
        if (!result.saved()) {
            throw new IllegalStateException("The admin console at " + base + " did not remove the FMUC settings of " + service + " for " + peerDomain + ": " + result.pageText());
        }
    }

    private SaveResult submitServiceFederation(final String service, final Map<String, String> form, final String success)
            throws IOException, InterruptedException {
        final HttpResponse<String> response = post(SERVICE_FEDERATION_PAGE, form);
        final String location = response.headers().firstValue("Location").orElse("");
        final boolean saved = response.statusCode() == 302 && location.contains(success);
        final String text = saved ? "" : "HTTP " + response.statusCode() + ", Location '" + location + "': " + text(response.body());
        logger.info("Admin console {}: FMUC settings of service {} submitted ({}): {}.", base, service, form.get("action"), saved ? "saved" : "not saved (" + text + ")");
        return new SaveResult(saved, text);
    }

    /**
     * The value that a field of a conference service's FMUC settings page shows (such as "service_PROBE_TIMEOUT" or
     * "strip"), or null when the page has no such field.
     */
    public String serviceFederationField(final String service, final String field) throws IOException, InterruptedException {
        final String html = get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service));
        final Matcher value = Pattern.compile("(?s)name=\"" + Pattern.quote(field) + "\"[^>]*?value=\"([^\"]*)\"").matcher(html);
        return value.find() ? unescape(value.group(1)) : null;
    }

    /**
     * The text of a conference service's FMUC settings page (its HTML with the tags removed), which lists the peers
     * that have settings of their own.
     */
    public String serviceFederationText(final String service) throws IOException, InterruptedException {
        return text(get(SERVICE_FEDERATION_PAGE + "?mucname=" + encode(service)));
    }

    /**
     * The text of the Federation page of a room (its HTML with the tags removed), which lists the room's ongoing
     * federation: the room it joined, and the rooms that joined it.
     */
    public String roomFederationText(final String room) throws IOException, InterruptedException {
        return text(get("muc-room-federation.jsp?roomJID=" + encode(room)));
    }

    private static String text(final String html) {
        return html.replaceAll("(?s)<script.*?</script>", " ")
                .replaceAll("<[^>]+>", " ")
                .replace("&#64;", "@")
                .replaceAll("\\s+", " ")
                .trim();
    }

    private static String unescape(final String html) {
        return html.replace("&#64;", "@").replace("&#10;", "\n").replace("&#13;", "").replace("&lt;", "<").replace("&gt;", ">")
                .replace("&quot;", "\"").replace("&#39;", "'").replace("&#x27;", "'").replace("&amp;", "&");
    }

    /**
     * How many occupants of a room have a nickname, as the room's Occupants page lists them (one row per occupant that
     * the server holds, with the occupant's nickname in a cell of its own). Unlike a client, which keeps one entry per
     * nickname, this shows whether the server holds the same nickname twice.
     */
    public int occupantsWithNickname(final String room, final String nickname) throws IOException, InterruptedException {
        final String html = get("muc-room-occupants.jsp?roomJID=" + encode(room));
        final Matcher cell = Pattern.compile("<td>\\s*" + Pattern.quote(nickname) + "\\s*</td>").matcher(html);
        int count = 0;
        while (cell.find()) {
            count++;
        }
        return count;
    }

    /**
     * Closes every server-to-server session of this server, with each server that the Server Sessions page lists, as an
     * administrator who clicks the close link beside each server would. The page closes a session without resumption:
     * it makes the session one that Stream Management will not resume before it closes it, and ends it at once if it
     * is detached, so that nothing of it is kept to resume, even while its connection is still closing.
     *
     * The page may list the servers again straight away: closing a session routes again what the other server had
     * not yet acknowledged on it, which opens a new session where the server is still served. Such a session is new and
     * carries no earlier state, so it is left open.
     *
     * @return the servers whose sessions were closed
     * @throws IllegalStateException if the console does not report the sessions with a server as closed
     */
    public List<String> closeServerSessions() throws IOException, InterruptedException {
        // A server that the page lists as failed has no close link, but may still have a session; the page closes it
        // all the same.
        final List<String> servers = listedServers(LISTED_SERVER_LINK, get(SERVER_SESSIONS_PAGE));
        for (final String server : servers) {
            // The page hands out a new CSRF token with each answer, which the next close must send back.
            get(SERVER_SESSIONS_PAGE);
            final HttpResponse<String> response = send(HttpRequest.newBuilder(URI.create(base + SERVER_SESSIONS_PAGE + "?hostname=" + encode(server)
                    + "&close=true&csrf=" + encode(csrfCookie()))).GET().build());
            final String location = response.headers().firstValue("Location").orElse("");
            if (response.statusCode() != 302 || !location.contains("close=success")) {
                throw new IllegalStateException("The admin console at " + base + " did not close the sessions with " + server + " (HTTP "
                        + response.statusCode() + ", Location '" + location + "').");
            }
        }
        logger.info("Admin console {}: closed the server-to-server sessions with {}.", base, servers);
        return servers;
    }

    private static List<String> listedServers(final Pattern link, final String page) {
        final Matcher matcher = link.matcher(page);
        final List<String> servers = new ArrayList<>();
        while (matcher.find()) {
            final String server = URLDecoder.decode(matcher.group(1), StandardCharsets.UTF_8);
            if (!servers.contains(server)) {
                servers.add(server);
            }
        }
        return servers;
    }

    /**
     * Gets a page, logging in first when the session is not (or no longer) logged in.
     *
     * @return the page's HTML
     */
    private String get(final String path) throws IOException, InterruptedException {
        HttpResponse<String> response = send(HttpRequest.newBuilder(URI.create(base + path)).GET().build());
        if (isLoginRedirect(response)) {
            login();
            response = send(HttpRequest.newBuilder(URI.create(base + path)).GET().build());
        }
        if (response.statusCode() != 200) {
            throw new IllegalStateException("GET " + base + path + ": HTTP " + response.statusCode());
        }
        return response.body();
    }

    private String follow(final HttpResponse<String> response) throws IOException, InterruptedException {
        if (response.statusCode() == 301 || response.statusCode() == 302) {
            final String location = response.headers().firstValue("Location").orElseThrow();
            return get(location.substring(location.lastIndexOf('/') + 1));
        }
        return response.body();
    }

    private void login() throws IOException, InterruptedException {
        // A fresh session: the old one is no longer valid.
        cookies.getCookieStore().removeAll();
        final String page = send(HttpRequest.newBuilder(URI.create(base + "login.jsp")).GET().build()).body();
        final Matcher csrf = CSRF_FIELD.matcher(page);
        if (!csrf.find()) {
            throw new IllegalStateException("The login page of " + base + " has no CSRF token.");
        }
        final Map<String, String> form = new LinkedHashMap<>();
        form.put("username", USERNAME);
        form.put("password", PASSWORD);
        form.put("login", "true");
        form.put("url", "");
        form.put("csrf", csrf.group(1));
        final HttpResponse<String> response = post("login.jsp", form);
        if (response.statusCode() != 302 || response.headers().firstValue("Location").orElse("").contains("login.jsp")) {
            throw new IllegalStateException("Could not log in to the admin console at " + base + " (HTTP " + response.statusCode() + ").");
        }
    }

    private HttpResponse<String> post(final String path, final Map<String, String> form) throws IOException, InterruptedException {
        final String body = form.entrySet().stream()
                .map(field -> encode(field.getKey()) + "=" + encode(field.getValue()))
                .collect(Collectors.joining("&"));
        return send(HttpRequest.newBuilder(URI.create(base + path))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build());
    }

    /**
     * Sends a request, retrying while the console does not accept connections.
     */
    private HttpResponse<String> send(final HttpRequest request) throws IOException, InterruptedException {
        final Instant deadline = Instant.now().plus(UNREACHABLE_WAIT);
        while (true) {
            try {
                return client.send(request, HttpResponse.BodyHandlers.ofString());
            } catch (IOException e) {
                // A refused connection, or one that the server closes while it starts.
                if (Instant.now().isAfter(deadline)) {
                    throw e;
                }
                Thread.sleep(1_000);
            }
        }
    }

    private static boolean isLoginRedirect(final HttpResponse<String> response) {
        return (response.statusCode() == 301 || response.statusCode() == 302)
                && response.headers().firstValue("Location").orElse("").contains("login.jsp");
    }

    private String csrfCookie() {
        return cookies.getCookieStore().getCookies().stream()
                .filter(cookie -> CSRF_COOKIE.equals(cookie.getName()))
                .map(HttpCookie::getValue)
                .reduce((first, second) -> second)
                .orElseThrow(() -> new IllegalStateException("The admin console at " + base + " handed out no CSRF cookie."));
    }

    private static String encode(final String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}

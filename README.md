# Openfire Integration Tests

Integration tests for Openfire XMPP server, focusing on federation scenarios. These tests verify server-to-server (S2S) communication, user authentication, and message routing in a federated environment.

## Test Infrastructure

These tests run against a federated Openfire environment provided by the [openfire-docker-compose](https://github.com/surevine/openfire-docker-compose) project, which is included as a Git submodule. That project provides:

- A complete Docker-based federation environment
- Network configuration for server-to-server testing
- Certificate management infrastructure
- Pre-configured users and databases

For full details of the test infrastructure, see the [openfire-docker-compose documentation](https://github.com/surevine/openfire-docker-compose/blob/main/federation/README.md).

## Prerequisites

- Java 17 or later
- Docker and Docker Compose

### Building the Openfire Image

The docker-compose-based test environment [currently requires a local Openfire Docker image](https://github.com/surevine/openfire-docker-compose/issues/77) tagged as `openfire:latest`. To build this:

1. Clone the Openfire repository:
```bash
git clone https://github.com/igniterealtime/Openfire.git
cd Openfire
```

2. Build the Docker image:
```bash
docker build -t openfire:latest .
```

## Setup

1. Clone this repository:
```bash
git clone https://github.com/surevine/openfire-integration-tests.git
cd openfire-integration-tests
```

2. Initialise and update the openfire-docker-compose submodule:
```bash
git submodule update --init
```

## Running Tests

The project uses Maven Wrapper (no local Maven installation required).

### Running All Tests
```bash
./mvnw verify
```

### Running Specific Tests
```bash
# Run a single test class
./mvnw verify -Dit.test=ConnectAndAuthenticateIT

# Run a specific test method
./mvnw verify -Dit.test=FederatedChatIT#federatedMessageTest
```

### Server-to-Server Configurations

`./mvnw verify` runs the tests in three configurations, each on a fresh federated environment:

- **Dialback** (Failsafe execution `dialback`): server-to-server TLS is disabled, so the servers authenticate to each
  other with dialback.
- **SASL EXTERNAL** (Failsafe execution `sasl-external`): TLS is enabled and dialback disabled, so the servers
  authenticate with the certificates of the federation environment. `xmpp.server.outgoing.accept-reused-stream-id` is
  false on both servers, so this run also fails if a server does not send a new stream ID when the stream is restarted
  after SASL.
- **Stream Management** (Failsafe execution `stream-management`): SASL EXTERNAL as above, with Stream Management
  (XEP-0198) and resumption enabled on server-to-server connections. Besides the federation tests, it runs
  `StreamManagementFederationIT`, which tests that a stream is resumed after its connection breaks, and that every
  message then arrives once, in order. That test is skipped against Openfire versions before 5.2.0, which don't have
  Stream Management on server-to-server connections (OF-2425).

Each run writes its test reports, and the Openfire logs of both servers (`1-openfire.log`, `2-openfire.log`), to its own
directory: `target/failsafe-reports/dialback`, `target/failsafe-reports/sasl-external` and
`target/failsafe-reports/stream-management`.

### FMUC

`./mvnw verify -Pfmuc` runs the tests of FMUC ([XEP-0289](https://xmpp.org/extensions/xep-0289.html), federated group
chat), and only those, in the Failsafe execution `fmuc`, on a fresh federated environment in which the servers
authenticate to each other with dialback. `xmpp.muc.room.fmuc.enabled` is true on both servers, and room `muc2` on the
first server is federated with room `muc4` on the second (`muc2` joins `muc4`, in master-master mode). Each of the two
lists the rooms that may join it (`fmucInboundNodes`, which the admin console does not show): `muc4` lists `muc2`, and
`muc2` lists only a room of the tests' fake FMUC node (`permitted@fmuc-peer.xmpp2.localhost.example`, see below). Rooms
`muc1` and `muc3` are not federated. The SQL overlay `src/test/resources/docker/federation/fmuc.sql` sets this up.
It also shortens the timings of an FMUC that probes the link between the rooms and repairs a federation after a
failure (`xmpp.muc.room.fmuc.join.timeout`, `.retry.*`, `.link.*`), which the tests' expectations about the link
assume; Openfire 5.2.0 and earlier have none of these properties and ignore them. Where a test needs to know that a
room asked another to join it, it looks in the server's log for a new line that names both rooms, whatever its
wording.

Run one class, or one test, with `-Dit.test`, which needs the profile too:

```bash
./mvnw verify -Pfmuc -Dit.test=FmucMessagingIT
./mvnw verify -Pfmuc -Dit.test=FmucAccessIT#unlistedRoomOfAnotherNodeIsRejected
```

A full FMUC run takes well over fifteen minutes: several tests wait out a network failure of up to two minutes, and
each restart class stops and starts a server. Some of the tests fail by design: they reproduce defects of FMUC, an
experimental feature of Openfire, and pass once those are fixed. The pull request that adds them and the Openfire
tickets that they reproduce list which. They are therefore not part of the default `./mvnw verify`, which Openfire's CI
runs.

What the classes test:

- `FmucMessagingIT`, `FmucOccupantsIT`: messages, occupants joining and leaving, presence, subject and history, as the
  users of each room see those of the other.
- `FmucHistoryIT`: searching each room's archive with Message Archive Management.
- `FmucAccessIT`: whether a room that `muc2` does not list (`muc3`, and a room of the fake node) can join it.
- `FmucForgedSenderIT`: what a room that `muc2` lists can make `muc2` do when it lies: messages under another
  occupant's name, and moderator or owner standing claimed for one of its occupants.
- `FmucResilienceIT`: a broken link, a silent network failure, federation switched off and on, a client that drops.
- `FmucJoiningServerRestartIT`, `FmucJoinedServerRestartIT`, and the `ProcessCrash` and `HostFailure` variants of each:
  one server goes down and comes back. Each class performs its scenario once, and each test reports one outcome of it.
- `FmucJoinedNodeWireIT`, `FmucJoiningNodeWireIT`: one Openfire room against the fake FMUC node (see below), which plays
  the other room, sends exactly what a test tells it to and keeps exactly what Openfire sends. In the first, a room of
  the fake node joins `muc2`; in the second, `muc1` on the first server is given a room of the fake node to join, in
  the admin console, for the length of each test. They check the stanzas of the wire format, which a test that only
  compares what the users of two Openfire servers see cannot: two servers that are wrong in the same way would pass it.
- `FmucPublishedXepPeerIT`: each side of Openfire against the fake FMUC node restricted to what the published XEP
  shows (no first-join marker, no timestamps, no message identity, the legacy delay element, the joiner echoed, the
  XEP's own end signals): that what Openfire sends such a peer is in the XEP's forms, and that what such a peer sends
  is handled as the profile's table for such a peer says. It runs in the FMUC run.
- `PublishedXepNodeIT`: Openfire federated, in both roles, with a reference node (`PublishedXepNode`, a room built on the
  fake FMUC node) that does what XEP-0289 0.2.1 describes and nothing more: no probes, retries, de-duplication or
  resynchronisation, and an error in answer to a ping, as XMPP requires of an entity that does not implement it. It
  tests that messages and presence cross, that Openfire takes that error as confirming the link, and that Openfire
  accepts a peer's presence addressed in each of the ways the XEP's examples show. It runs in the FMUC run. The scenarios
  over an impaired link can put the reference node in place of the far server (`BaseFmucNetworkIT.watch` and
  `sendMessage` take one of its rooms), so that what goes wrong can be attributed to the published XEP.
- `FmucAdminConsoleIT`: the Federation page of a room: the rooms that may join it, settings that it refuses, the state
  of each federation, and stopping one.
- `FmucLinkMeasurementIT`: not a test of FMUC but a measurement of what Openfire returns for a stanza that it cannot
  deliver to another server, and of what a room answers to a ping. It is tagged `fmuc-diagnostic` and left out of the
  FMUC run; run it with `./mvnw verify -Pfmuc -Dopenfire.it.fmuc.diagnostics=fmuc-excludes-nothing
  -Dit.test=FmucLinkMeasurementIT`. It writes `fmuc-link-measurement.txt` beside the server logs.

Each FMUC test names the rules that it proves of the FMUC profile of Openfire (the plan
`doc/plans/2026-11-28-fmuc-federated-muc-rework.md` in the Openfire repository, rules R1 to R80), with JUnit tags:

- `fmuc-R<n>`: the test proves rule R<n>, and fails until Openfire implements it;
- `fmuc-needs-R<n>`: the test cannot pass until rule R<n> is implemented as well;
- `fmuc-baseline-R<n>`: the test is about rule R<n> and passes on Openfire as it is, so it is never left out;
- `fmuc-hold-and-repeat`: the test switches on the layer of rules R73 to R75
  (`xmpp.muc.room.fmuc.link.hold-and-repeat`) for itself, and sets it back to what the run started with;
- `fmuc-without-hold-and-repeat`: the test proves a base rule in a way that the layer of rules R73 to R75 deliberately
  changes (a join, or an end notice, after a failure), so the run with the layer on leaves it out.

A run can leave out the tests of rules that are not implemented yet, with a JUnit tag expression:
`./mvnw verify -Pfmuc -Dopenfire.it.fmuc.excluded="fmuc-R17 | fmuc-needs-R17 | fmuc-hold-and-repeat"`. By default
nothing is left out.

The FMUC run shortens the timings of FMUC (`fmuc.sql`, in seconds): a join that is not answered times out after 10, a
failed join is retried after 2, doubling to 10, a probe follows what was sent after 1, an idle link is probed every 20,
and a probe that is not answered within 10 is a failure. The link timeout (`xmpp.muc.room.fmuc.link.timeout`) keeps
its default of 10, after which the occupants of a room that cannot be reached are shown as leaving, and the tests rely
on it. A silent network failure that is to go unnoticed is therefore shorter than the probe timeout (7 seconds), and a
break that occupants must not see lasts 2 seconds, so that the join that repairs it completes within the link timeout.
When a server stops or crashes, or the link between the servers is cut, the connections close and each room probes at
once, so its users are shown the other side leaving within a probe timeout and a link timeout; when a host fails,
nothing closes, and they are shown it within a probe interval, a probe timeout and a link timeout.

Before the first test of each class, FMUC is switched on for both servers and federation of `muc2` and `muc4` is
switched off and on again, so that no class depends on the one before it. The servers reach each other through the
relay (see "Breaking connections between the servers"), so that the tests can take the link between them down, but
without Stream Management on the server-to-server connections, which is how Openfire is configured by default. Several
classes stop, kill and start a server, and change the federation settings of a room and system properties through each
server's admin console (`AdminConsole`); each restores what it changed afterwards, whether its tests passed or not. The
tests use the admin console to post the forms of settings that nothing else can change on a running server (a room's
Federation page, the System Properties page and a conference service's Idle User Settings page). `FmucAdminConsoleIT`
tests the Federation page itself, and a few other tests read a room's Federation or Occupants page for what XMPP does
not show: the state of a federation, or whether a server holds the same nickname twice.

`./mvnw verify -Pfmuc,fmuc-stream-management` runs the same tests with Stream Management (XEP-0198) and resumption on
the server-to-server connections (the overlay `stream-management.sql`), and writes to
`target/failsafe-reports/fmuc-stream-management`. It shows what resumption changes for FMUC, and is not part of the
FMUC run.

`./mvnw verify -Pfmuc,fmuc-hold-and-repeat` runs the same tests with the hold-and-repeat layer of FMUC (rules R73 to
R75) switched on for both servers from the start (the overlay `fmuc-hold-and-repeat.sql`, which sets
`xmpp.muc.room.fmuc.link.hold-and-repeat` to true), and writes to `target/failsafe-reports/fmuc-hold-and-repeat`. It
leaves out the tests tagged `fmuc-without-hold-and-repeat`: `FmucJoiningNodeWireIT`'s
`unansweredProbeIsRepairedByAJoinThatOccupantsDoNotSee` and `FmucJoinedNodeWireIT`'s
`unansweredProbeInterruptsTheFederationWithoutVisibleChange` and
`interruptedNodeThatJoinsAgainIsSentWhatItAsksForAndSeenWithoutChange`, which need a failure to interrupt the federation
at once (R56), where the layer first makes the link Unconfirmed and repairs it by repeating what it held (R74, R75).
The restart classes also accept a joined survivor's Federation page that still lists the federation as Interrupted
once the link timeout has passed, as the layer re-establishes the federation by a join (R74). Every other test,
including `FmucResilienceIT`, is expected to pass unchanged. With `fmuc-stream-management` as well, this
profile's directory is used, unless `-Dopenfire.it.fmuc.reports=<name>` names another.

The FMUC run also installs the [Monitoring plugin](https://github.com/igniterealtime/openfire-monitoring-plugin) on
both servers, as it provides Message Archive Management ([XEP-0313](https://xmpp.org/extensions/xep-0313.html)) on MUC
rooms, with which `FmucHistoryIT` searches the history of the federated rooms. The profile copies the version that the
property `monitoring-plugin.version` names (2.8.0, which needs Openfire 5.1.0 or later) from the Ignite Realtime Maven
repository to `target/fmuc-plugins`, and `FederatedTestEnvironment` copies it into each running server and waits until
the server's log reports that it has loaded it. Openfire looks for new plugins every 20 seconds, so this adds up to half
a minute to the start of the run. The plugin is not installed in the default run.

`FmucForgedSenderIT`, `FmucAccessIT` and the wire-level classes use a fake FMUC node (`FakeFmucNode`): an external
component ([XEP-0114](https://xmpp.org/extensions/xep-0114.html)) connected to the second server as
`fmuc-peer.xmpp2.localhost.example`, which sends raw FMUC stanzas that reach the rooms of the first server over the
ordinary server-to-server connection. It can play a joining room or a joined room (answering a join request with the
occupants, history and subject that a test gives it, with a refusal, or not at all), answers or ignores pings, and can
restrict itself to what the published XEP shows. For it, the FMUC run makes the second server accept external components (an SQL overlay written for that
server only, with the secret `fmuc-peer-secret`), points the first server's DNS override for that domain at the relay,
and has the relay forward a port on the host to the second server's component port (5275), which the federated
environment does not publish. The methods that break the link between the servers leave that forwarding alone.

The run writes its test reports and Openfire logs to `target/failsafe-reports/fmuc`.

#### The convergence soak

`./mvnw verify -Pfmuc-soak` runs the convergence soak of FMUC, and only that, in the Failsafe execution `fmuc-soak`, in
the same environment as the FMUC run; `-Pfmuc` leaves it out. It writes to `target/failsafe-reports/fmuc-soak`.

- `FmucConvergenceIT` (tag `fmuc-soak`): three users on each server (its administrator, who stays in the room as the
  observer and changes the subject, and two users who come and go) take a series of random steps in muc2 and muc4:
  join, leave, send a message, change status, change the subject; between them the link between the servers is cut
  and restored, or held and released (a silent failure), for a few to twenty steps at a time. After each outage, each
  observer sends a message and the series waits until the other has seen it; at most 15 messages are sent during an
  outage, so that the 25 messages of a room's history can recover them. After the series it waits for quiet, and each
  test checks one invariant: both rooms show the same occupants with the same status, and the same subject; each
  observer saw every message once; no user was shown someone of the other room leaving who had not left, except
  after an outage had lasted the link timeout and before its recovery, and then followed by their return; neither
  server logged an ERROR line; both Federation pages show the federation as Federated.
- `FmucConvergenceRestartIT` (tag `fmuc-soak-restarts`): the same series with a server stopped or killed and started
  again (up to three times) in place of the link failing; its tests check that no client saw a message twice and that
  every message of the side that stayed up reached the other, besides the occupants, the subject, the log and the
  Federation pages. It runs only when asked for.

The series is generated from a seed before its first step, and the seed is logged first, so a failure can be repeated:

```bash
./mvnw verify -Pfmuc-soak                                         # the fixed seed 20261128, 200 steps
./mvnw verify -Pfmuc-soak -Dopenfire.it.fmuc.soak.seed=random     # a new seed, logged
./mvnw verify -Pfmuc-soak -Dopenfire.it.fmuc.soak.seed=42 -Dopenfire.it.fmuc.soak.steps=50
./mvnw verify -Pfmuc-soak -Dopenfire.it.fmuc.soak.groups=fmuc-soak-restarts   # the variant with restarts
./mvnw verify -Pfmuc-soak -Dopenfire.it.fmuc.soak.groups="fmuc-soak | fmuc-soak-restarts"
```

A failure names the seed, the first step at which its check diverges with the steps around it, and the file beside
the server logs that holds the whole step list with the time each step ran (`fmuc-soak-<class>-seed-<seed>.txt`). The
rule tags and `-Dopenfire.it.fmuc.excluded` work as in the FMUC run. With `fmuc-stream-management` as well
(`-Pfmuc-soak,fmuc-stream-management`) the soak runs with Stream Management on the server-to-server connections and
writes to `target/failsafe-reports/fmuc-soak-stream-management`. With `fmuc-hold-and-repeat` as well
(`-Pfmuc-soak,fmuc-hold-and-repeat`) the soak runs with the hold-and-repeat layer switched on for both servers and
writes to `target/failsafe-reports/fmuc-soak-hold-and-repeat`.

#### Tests over an impaired link

`./mvnw verify -Pfmuc-network` runs the tests tagged `fmuc-network`, and only those, in the Failsafe execution
`fmuc-network`, in the same environment as the FMUC run (dialback, so server-to-server TLS is off). Neither the default
run nor `-Pfmuc` runs them. It writes to `target/failsafe-reports/fmuc-network`.

These tests set conditions on each direction of the link between the servers, with `LinkConditions` and
`FederatedTestEnvironment.setLinkConditions`: a latency on the relay (a Toxiproxy latency toxic), and jitter,
bandwidth, loss, reordering and a link that goes down and up in turn with netem (`tc netem`). netem runs in a sidecar
container (`nicolaka/netshoot:v0.14`, with `NET_ADMIN`) that shares the relay's network namespace, and acts only on what
leaves the relay towards a server on the server-to-server ports, so clients' connections are not affected. Bandwidth is
set with netem because Toxiproxy's bandwidth toxic counts whole kilobytes per second and cannot express 2.4 kbit/s.
There are presets for a satellite link, a 64 kbit/s link, a 2.4 kbit/s radio link and a flapping link.

`LinkCapture` runs `tcpdump` in the same sidecar, writes a file per capture to `captures/` in the run's log directory,
and reads it: the bytes and packets of each TCP flow, reassembled (retransmitted bytes counted once, and separately), and,
with TLS off, the bytes split into the units of the XML stream, so that bytes can be attributed to stanzas.
`LinkConditionsSmokeIT` proves the tools: each condition measurably changes the round-trip time, a transfer's time, or
what is lost or reordered, in the direction it was set for, and a capture counts the bytes that the relay counts and
finds a message in them.

Scenarios extend `BaseFmucNetworkIT`, which sets the link conditions of a test, captures the link over a period, sends marked
messages and status changes and times their receipt at a client on the other side, counts the times a server logs an
interruption of federation, and records the metrics with `FmucMetrics`. The results file is `fmuc-metrics.csv` in the run's
log directory (`target/failsafe-reports/fmuc-network`), with one row per scenario, configuration and metric, and the run
header on every row: the Openfire image tag and the commit it names (`OPENFIRE_TAG`), Stream Management on or off, and
hold-and-repeat on or off. The `basis` column says what a value counts: whole stanzas attributed from the capture, what the
clients saw, lines in a server's log, or, for packets dropped and retransmitted bytes, the link itself (TCP packets and
bytes, not stanzas). The calculations have unit tests, run by `./mvnw test`; `FmucMetricsSmokeIT` proves the base class.

`FmucLinkQualityScenarioIT` runs scenarios over a link that stays up but is poor (steady high latency, a busy room at
64 kbit/s, a join at 2.4 kbit/s, loss with jitter, one direction degraded), each with the second server and with the
published-XEP reference node as the far side, using Openfire's default FMUC timings rather than the shorter ones of
`fmuc.sql`. Stream Management and the hold-and-repeat layer combine with these tests as with the FMUC run:
`-Pfmuc-network,fmuc-stream-management` writes to `target/failsafe-reports/fmuc-network-stream-management`,
`-Pfmuc-network,fmuc-hold-and-repeat` to `fmuc-network-hold-and-repeat`, and with both, name the directory with
`-Dopenfire.it.fmuc.network.reports=<name>`.

The run's server-to-server connections are not encrypted (dialback; `disable-starttls.sql` sets
`xmpp.server.tls.policy` to disabled), so that a capture can attribute bytes to stanzas.
`-Dopenfire.it.fmuc.network.s2s-authentication=sasl-external` runs with TLS required instead (the overlay
`sasl-external.sql`). The results file's `s2s_tls` column then reads `on`, a capture reports only the bytes that the link
carried (the metric `link_bytes`, recorded with every window in either setting), and every metric attributed to stanzas
(`basis` is `stanza`) is empty.

`FmucOutageScenarioIT` runs scenarios through outages of the link, with the same default timings: a flapping link, an
outage of two minutes as a silent loss (the relay holds everything, `holdRelayed`) and as a clean close (`cutRelay`),
each with both far sides; and, with the second server only, a long silent outage standing in for hours (ten minutes,
or the ISO-8601 duration `-Dopenfire.it.fmuc.network.long-outage`, under an hour), a clean close over a satellite and a
radio link with `xmpp.server.session.initialise-timeout` at its default of 10 seconds and at 60, and one, five and ten
room pairs, small and busy, federated over one 64 kbit/s link through a clean close. It records detection, recovery and
repair times, what was lost or shown twice, the bytes of the catch-up, false failures and what occupants saw. The
several-rooms scenario creates its rooms as a user (persistent, configured on their Federation pages in the admin
console) and destroys them afterwards. The probes that find out whether a federation has recovered are status changes, which a room keeps no history of, so that they take no place of the messages that a repair brings across. The busy rooms (here and in `FmucLinkQualityScenarioIT`) have 50 occupants, which needs the rooms' limit of occupants (30) raised, as their owner does with the room's configuration form (`muc#roomconfig_maxusers`). The class takes about an hour.

netem needs the kernel of the Docker host to have the `sch_netem` queueing discipline:

- Docker Desktop on macOS: available (checked on Docker Desktop with the LinuxKit kernel 7.0.14, December 2026).
- GitHub Actions' Ubuntu runners: expected to be available, not yet run. The runners use Ubuntu's Azure kernel, and
  Ubuntu 24.04 ships `sch_netem` for it in the kernel's main modules package (`linux-modules-<version>-azure`), not in
  the extra modules; Docker containers there use the runner's kernel.

Where netem is missing, the tests that need it are skipped (`FederatedTestEnvironment.isNetemAvailable()`), and only
latency can be set.

### Configuring Openfire Version

By default, the tests will use the `latest` tag of the Openfire Docker image. You can specify a different version by setting the `OPENFIRE_TAG` environment variable:

```bash
# Run tests with a specific Openfire image tag
OPENFIRE_TAG=4.7.5 ./mvnw verify

# Or set for your shell session
export OPENFIRE_TAG=4.7.5
./mvnw verify
```

Make sure you have built the Openfire image with the corresponding tag:
```bash
docker build -t openfire:4.7.5 .
```

### Test Users

The test environment comes with pre-configured users:

Server 1 (xmpp1.localhost.example):
- user1/password
- user2/password

Server 2 (xmpp2.localhost.example):
- user3/password
- user4/password

## Development

### Adding a Test

- **Choose the configurations with JUnit tags.** A test tagged `federation` (a test of stanzas sent between the
  servers) runs in all three configurations. A test tagged `stream-management` as well runs only in the Stream
  Management configuration. A test tagged `fmuc` runs only in the FMUC configuration (`-Pfmuc`), and never in the
  default run. A test without a tag runs only with dialback. No change to `pom.xml` is needed.
- **Skip a test of a feature that older Openfire versions don't have.** Openfire's maintenance branches (5.0 and 5.1)
  run this repository's tests in their CI too, so such a test must skip itself on those versions, with the reason, as
  `StreamManagementFederationIT` does: it checks the version that the server reports (XEP-0092).
- **Breaking connections between the servers.** In the Stream Management and FMUC configurations, each server reaches
  the other, and the other's conference service, through a relay: a [Toxiproxy](https://github.com/Shopify/toxiproxy)
  container (`openfire-s2s-relay`), which joins the network of the `xmpp1` container as `s2s-relay` and reaches the
  servers by their Compose service names. `FederatedTestEnvironment` defines its settings (the system property
  `openfire.it.s2s-relay` enables it without Stream Management), and lets a test make it drop what it relays
  (`dropRelayed`), break the connections through it (`breakRelayedConnections`), take the link down and up again
  (`cutRelay`, `restoreRelay`), or hold back everything it relays without closing any connection, a silent network
  failure, and release it in order afterwards (`holdRelayed`, `releaseRelayed`, with Toxiproxy's latency toxic).
  Toxiproxy cannot release what it held for a connection whose other end closed during the hold (as happens in the
  long silent failures, where Openfire closes the idle connections), and its API stops answering until it gives up.
  `releaseRelayed` then restarts the relay container (keeping its address on the network) and creates its proxies
  again, which closes every connection through it and drops what it held; it logs a warning, and how long the release
  took.
- **Restarting a server.** `FederatedTestEnvironment.stopServer` and `startServer` stop and start one server's
  container, which keeps its files and its database, and wait until it accepts client connections again and has
  loaded the installed plugins again. `killServer` kills the container instead (`docker kill`), as a crash of the
  process would: Openfire does not shut down, but the operating system still closes its connections. For a failure of
  the whole host, which closes nothing, hold the relay (`holdRelayed`) before the kill and release it after the start.


### Keeping Up to Date

1. Pull latest changes:
```bash
# Update main repository
git pull

# Update openfire-docker-compose submodule to latest version
git submodule update --remote
```

2. When switching branches or updating submodule reference:
```bash
git submodule update --init
```

## License

This project is licensed under the same terms as Openfire. See [Openfire's license](https://github.com/igniterealtime/Openfire/blob/main/LICENSE.txt) for details.
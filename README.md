# Raftwerk (fbtberger-raft)

**Raftwerk** is the product name of this library. The repository is
[fbtberger/raftwerk](https://github.com/fbtberger/raftwerk) (renamed from `fbtberger-raft` on
1 December 2026; old links redirect). The Gradle project, the artifact
`com.fbtberger:fbtberger-raft` and the Java packages keep their names, and the consuming
builds still expect the checkout in a sibling directory called `fbtberger-raft`:

```sh
git clone https://github.com/fbtberger/raftwerk.git fbtberger-raft
```


A from-scratch Java 17 implementation of the Raft consensus algorithm, following
Ongaro & Ousterhout's *"In Search of an Understandable Consensus Algorithm"* and
the PhD dissertation *"Consensus: Bridging Theory and Practice"*.

RPCs are defined with Protocol Buffers and transported over a pluggable transport
layer (gRPC, Netty TCP, or Hadoop RPC); persistent state is stored in a segmented
write-ahead log by default, with Berkeley DB Java Edition as an alternative. Logging uses SLF4J/Logback; observability
is provided via Micrometer/Prometheus metrics.

**New here?** [docs/start-here.md](docs/start-here.md) ([PDF](docs/start-here.pdf)) shows in six
steps which interfaces an application implements to become a complete Raft application.

The complete system architecture (arc42: context, building blocks, runtime, deployment,
cross-cutting concepts, decisions, risks) with UML diagrams is in
[docs/system-architecture/system-architecture.pdf](docs/system-architecture/system-architecture.pdf).
The feature-by-feature architecture notes are in
[docs/architecture.pdf](docs/architecture.pdf).
For a quick API reference, see the
[developer cheatsheet](docs/cheatsheet.pdf).

## What is implemented

- **Leader election** with randomized timeouts and the election-restriction safety
  rule (§5.2, §5.4.1)
- **PreVote + Leader Stickiness** (§4.2.3 / §9.6): prevents partitioned servers
  from disrupting the cluster; `hasLeaderStickiness()` denies votes when a valid
  leader has been heard from recently
- **Leadership transfer** (§3.10): graceful handoff to a target server via
  `TimeoutNow` RPC, with automatic abort on timeout
- **Log replication** via `AppendEntries`, including consistency check, conflicting
  entry truncation, and the "only commit entries from the current term" safety
  rule (§5.3, §5.4.2)
- **Performance optimizations** (§10.2):
  - Parallel leader disk writes (§10.2.1): leader replicates before its own fsync
  - Batching (§10.2.2): up to 1 MB per AppendEntries RPC
  - Pipelining (§10.2.2): optimistic nextIndex advancement, max 2 in-flight RPCs
- **No-op entry** committed by every new leader (§8)
- **Cluster reconfiguration** (§6):
  - Single-step: `addServer()` / `removeServer()` for one-at-a-time changes
  - Joint consensus: `setConfiguration()` for arbitrary multi-server changes via
    a two-phase C_old,new → C_new protocol with separate majorities
  - Non-voting learners (§4.2.1): `addLearner()` / `promoteLearner()` /
    `removeLearner()` — a new server catches up as a learner (replicated to, but
    excluded from every majority) and is promoted to a voter only once caught up,
    so adding capacity never opens an availability gap
  - §4 errata fix (config changes rejected until leader's no-op commits)
- **Certificate reload without restart**: a renewed certificate, key or CA on
  disk is picked up within `tls.reload.interval.seconds` and used for every new
  connection; open connections stay up
- **Overload protection**: the leader refuses commands and reads beyond a
  configurable number waiting, and `RaftClient` backs off and retries the same
  node instead of timing out
- **Witness nodes**: a voting member with a log and no state machine
  (`node.witness=true`). Two data nodes and a witness survive the loss of any one
  node with the state stored twice. A witness leads only to carry committed
  entries to a data node and hands the lead over at once
- **Log compaction / snapshotting** (§7):
  - Chunked InstallSnapshot (Figure 13) with configurable chunk size
  - Copy-on-write async snapshotting (§5.1): `prepareSnapshotWriter()` captures a
    lightweight reference under the lock; serialization and disk I/O run on a
    background thread without blocking the Raft lock
  - Streaming snapshots: written to disk, sent, received and restored chunk by
    chunk, so a snapshot costs one chunk of memory whatever the size of the state
  - Independent per-server compaction with configurable threshold
- **Named state machines**: a node runs its application state machine and any
  number of named ones beside it (`StateMachineRegistry`, one
  `StateMachineRegistration` bean each). A log entry is for exactly one of them:
  `submitCommand(name, command)` appends a `NamedCommand`, and only the state
  machine registered under that name applies it. Each has its own section in the
  snapshot. One state machine, one domain. Every server of a cluster must
  register the same names, and every server must be upgraded before the first
  named command is submitted
- **Leader-side command preparation**: a state machine that also implements
  `LeaderPreparation` gets its commands on the leader only, before they are
  appended, and what `prepare()` returns is what every server applies. The node
  does not inspect the type: the state machine announces its kind through
  `StateMachine.beforeAppend` (double dispatch with `LeaderAppend`). A preparing state
  machine is also told when its command is in the leader's log (`appended`, before
  replication and apply) and when the leader steps down (`leadershipLost`) It is the
  one place a state machine may fix a non-deterministic value (clock,
  randomness) into a command; `fbtberger-common` builds its value issuer on it
  `prepare(Leadership, command)` also tells it the term it leads in and whether
  the leader has applied its own no-op, so a state machine can refuse a command
  before the append (for example on a version conflict) by throwing
- **Transport abstraction layer**: pluggable gRPC, Netty TCP, and Hadoop RPC
  implementations, with per-RPC configurable timeouts and TLS/mTLS support
- **Prometheus metrics + JMX**: counters, timers, and gauges published to both
  Prometheus and JMX; `RaftNodeMXBean` for JConsole/VisualVM
- **Health checks**: `/health` (liveness) and `/ready` (readiness) HTTP endpoints
- **SLF4J/Logback** structured logging
- **Durable storage** behind a `RaftStorage` interface:
  - `WalStorage` (default) — segmented append-only WAL with CRC32 frame checksums,
    configurable max segment size (default 64 MB), and crash recovery
  - `BerkeleyDbStorage` — Berkeley DB JE with synchronous commit, selected with
    `-Draft.storage.type=bdb`
  - `InMemoryStorage` — non-durable, for tests/demos
- **Linearizable reads**:
  - ReadIndex protocol: `readIndex()` confirms leadership with a majority
    heartbeat round before allowing reads
  - Lease-based: `leaseRead()` serves reads immediately when the leader's lease
    is valid (majority acked within election timeout); falls back to ReadIndex
  - Follower reads: `queryAnyRole()` / `ReadMode.FOLLOWER` let a follower or
    learner answer a linearizable read; the leader only supplies the read index
    (`ReadIndex` peer RPC), the follower waits until it has applied that far
- **Exactly-once commands** (§8): client sessions. A command tagged with a client
  id and a sequence number is applied once however often it is retried, across
  leader changes, restarts and log compaction; `RaftClient` tags every `submit()`
- **Client channel authorisation with Keycloak**: with `auth.keycloak.enabled=true`
  every client RPC needs a Keycloak access token, verified offline against the
  realm's keys, and one role per RPC (`raft-read` for Query, `raft-write` for
  Submit, `raft-admin` for membership changes and leadership transfer)
- **Spring IoC** wiring with `@ConditionalOnMissingBean` for overridable components
- **Docker** deployment configuration, and a Compose file for a three-node cluster
  with Keycloak and mutual TLS (`deploy/compose`)
- **JaCoCo** test coverage reporting

## Non-deterministic values (value issuer)

Package `com.fbtberger.raft.nondeterminism`, moved here from fbtberger-common on
1 December 2026. A command declares in its Protobuf definition which fields need a
timestamp, UUID, random number or sequence number:

```protobuf
import "fbtberger/nondeterminism.proto";

message CreateOrder {
  int64 order_id = 1 [(fbtberger.nondeterminism.resolve) = SEQUENCE,
                      (fbtberger.nondeterminism.sequence) = "orders"];
  string correlation_id = 2 [(fbtberger.nondeterminism.resolve) = UUID];
  int64 created_at = 3 [(fbtberger.nondeterminism.resolve) = TIMESTAMP];
}
```

`NondeterminismResolver` obtains the values from the leader, where
`ValueIssuerStateMachine` (registered as `fbt.values`) issues them and writes them to
the log, so they are replicated and never issued twice, also after a leader change.
Timestamps never run backwards when a new leader's clock lags. Spring wiring:
`ValueIssuerConfiguration` and `NondeterminismMetricsConfiguration` on a node,
`NondeterminismConfiguration` on a client. A module that only compiles command
`.proto` files depends on the small artifact
`com.fbtberger:fbtberger-raft-nondeterminism-proto` (directory `nondeterminism-proto/`),
not on the whole library. Specification with UML:
[docs/nondeterminism/nondeterminism-spec.md](docs/nondeterminism/nondeterminism-spec.md).

## Several Raft groups (sharding)

Package `com.fbtberger.raft.sharding`, moved here from fbtberger-common on 1 December 2026,
in the small dependency-free artifact `com.fbtberger:fbtberger-raft-sharding` (directory
`sharding/`), so a front-end can route without the consensus library. `ShardingStrategy`
says which group holds a key (a user); `ShardingStrategyFactory` builds it for a list of
group ids. The default is `RendezvousHash` (highest random weight over SHA-256): whoever
knows the same group ids computes the same assignment, without a table; adding a group
moves about one key in *n*. To exchange the algorithm, implement `ShardingStrategyFactory`
and register it as a Spring bean, or name its class (`ShardingStrategyFactory.named`) in
code without Spring. Every front-end, server and tool must use the same strategy, and
changing it on a running system means moving the keys that now belong elsewhere.

## Project layout

```
fbtberger-raft/
├── build.gradle.kts
├── LICENSE                         # Apache 2.0
├── NOTICE                          # copyright notice that goes with the licence
├── config/
│   ├── Dockerfile                  # container image for the raft node
│   ├── node1.properties            # example 3-node cluster config
│   ├── node2.properties
│   └── node3.properties
├── docs/
│   ├── architecture.pdf            # system architecture with UML diagrams
│   ├── cheatsheet.pdf              # developer quick reference
│   └── *.puml / *.png              # PlantUML diagram sources and renders
└── src/
    ├── main/
    │   ├── proto/
    │   │   ├── raft.proto              # RequestVote, AppendEntries, InstallSnapshot,
    │   │   │                           # PreVote, TimeoutNow, ReadIndex
    │   │   └── client.proto            # Submit, AddServer, RemoveServer
    │   ├── resources/
    │   │   └── logback-raftserver.xml  # logging for the standalone server only
    │   └── java/com/fbtberger/raft/
    │       ├── RaftNode.java               # core algorithm
    │       ├── RaftConfig.java             # node configuration from .properties
    │       ├── RaftMetrics.java            # Micrometer instrumentation
    │       ├── ServerRole.java             # FOLLOWER / CANDIDATE / LEADER
    │       ├── RaftStorage.java            # durable state interface
    │       ├── BerkeleyDbStorage.java      # Berkeley DB JE implementation
    │       ├── WalStorage.java             # segmented WAL with CRC32 checksums
    │       ├── InMemoryStorage.java        # non-durable test implementation
    │       ├── StateMachine.java           # state machine interface (+ COW snapshot)
    │       ├── StateMachineRegistry.java   # application + named state machines, snapshot sections
    │       ├── StateMachineRegistration.java # Spring bean type that adds a named state machine
    │       ├── LeaderPreparation.java      # optional leader-only hook before the append
    │       ├── LeaderAppend.java           # the node's side of the double dispatch with StateMachine.beforeAppend
    │       ├── KeyValueStateMachine.java   # demo key-value store
    │       ├── ClientSessions.java         # replicated session table (exactly-once, §8)
    │       ├── RaftClientGrpcService.java  # client-facing gRPC adapter
    │       ├── RaftNodeMXBean.java         # JMX management interface
    │       ├── RaftNodeMBean.java          # JMX MXBean implementation
    │       ├── HealthCheck.java            # liveness + readiness checks
    │       ├── RaftNodeConfiguration.java  # Spring IoC wiring
    │       ├── RaftServer.java             # main() + interactive CLI
    │       ├── auth/                       # Keycloak authorisation of the client channel
    │       │   ├── ClientAuthConfig.java         # auth.* properties
    │       │   ├── ClientAuthInterceptor.java    # token + role check per client RPC
    │       │   ├── TokenVerifier.java            # verifier interface (injectable)
    │       │   ├── KeycloakTokenVerifier.java    # offline JWT verification (JWKS)
    │       │   ├── KeycloakTokenSupplier.java    # client credentials grant, cached
    │       │   └── BearerTokenInterceptor.java   # client side: attaches the token
    │       ├── transport/
    │       │   ├── RaftTransport.java           # outbound peer interface
    │       │   ├── RaftTransportFactory.java     # connection factory interface
    │       │   ├── RaftTransportServer.java      # inbound server interface
    │       │   ├── RaftRpcHandler.java           # RPC handler interface
    │       │   ├── RpcTimeouts.java              # per-RPC timeout configuration
    │       │   ├── TimeoutTransport.java         # timeout decorator
    │       │   ├── TlsConfig.java                # TLS/mTLS configuration
    │       │   ├── GrpcTransport.java            # gRPC implementation
    │       │   ├── GrpcTransportFactory.java
    │       │   ├── GrpcTransportServer.java
    │       │   ├── NettyTransport.java           # Netty TCP implementation
    │       │   ├── NettyTransportFactory.java
    │       │   ├── NettyTransportServer.java
    │       │   ├── NettyProtocol.java            # wire format constants
    │       │   ├── HadoopTransport.java          # Hadoop RPC implementation
    │       │   ├── HadoopTransportFactory.java
    │       │   ├── HadoopTransportServer.java
    │       │   └── HadoopRaftProtocol.java       # Hadoop protocol interface
    │       └── client/
    │           ├── RaftClient.java               # generic client with leader discovery
    │           ├── KeyValueClient.java            # key-value convenience wrapper
    │           ├── RaftClientException.java        # client error type
    │           └── RaftClientDemo.java            # standalone client process
    └── test/java/com/fbtberger/raft/
        ├── RaftNodeTest.java                   # unit tests (single-node + multi-node)
        ├── ThreeNodeClusterTest.java           # integration tests (3-node gRPC in-process)
        ├── MultiTransportClusterTest.java      # 3-node cluster across all transports
        ├── ChaosTest.java                      # partition simulation (4 scenarios)
        ├── TlsAndTimeoutsTest.java             # TLS/mTLS integration + timeout config
        ├── HealthCheckTest.java                # liveness + readiness tests
        ├── RaftClientGrpcServiceTest.java      # client RPC tests
        ├── RaftNodeConfigurationTest.java      # Spring wiring tests
        ├── RaftStorageContract.java            # ONE invariant set for every RaftStorage impl
        ├── InMemoryStorageContractTest.java    #   -> in-memory (durability tests skipped)
        ├── BerkeleyDbStorageContractTest.java  #   -> Berkeley DB, real environment on disk
        ├── WalStorageContractTest.java         #   -> segmented write-ahead log
        ├── WalStorageSegmentTest.java          # WAL-only: rollover, truncate across segments
        ├── KeyValueStateMachineTest.java       # state machine tests
        ├── RaftBenchmark.java                  # JMH performance benchmarks
        └── transport/
            ├── NettyTransportTest.java         # Netty round-trip tests
            └── HadoopTransportTest.java        # Hadoop round-trip tests
```

## Configuration

All settings are loaded from a `.properties` file:

```properties
# Required
node.id=node1
node.port=9091
data.dir=/var/raft/node1
peer.node1=host1:9091
peer.node2=host2:9092
peer.node3=host3:9093

# Optional (defaults shown)
snapshot.threshold=100          # entries before auto-snapshot
snapshot.chunk.size=1048576     # InstallSnapshot chunk size (bytes)
metrics.port=0                  # Prometheus endpoint (0 = disabled)
node.witness=false              # true: vote and store the log, hold no state
witness.log.retain=10000        # committed entries a witness keeps when it compacts
overload.max.pending.writes=5000  # uncommitted commands the leader accepts (0 = no limit)
overload.max.pending.reads=5000   # waiting linearizable reads it accepts (0 = no limit)

# Election timing (ms); larger values for long round trips (WAN, VPN). Same on every server.
heartbeat.interval.ms=50        # leader heartbeat
election.timeout.min.ms=150     # >= 2 x heartbeat; also lease length and leader stickiness
election.timeout.max.ms=300     # >= min; the timeout is drawn uniformly from [min, max]

# Per-RPC timeouts (ms)
rpc.timeout.request.vote.ms=1000
rpc.timeout.append.entries.ms=2000
rpc.timeout.install.snapshot.ms=30000
rpc.timeout.pre.vote.ms=1000

# Client channel authorisation (optional, off by default)
auth.keycloak.enabled=false
auth.keycloak.issuer=https://keycloak.example/realms/raft
auth.keycloak.audience=          # optional: required "aud" of the token
auth.keycloak.client.id=         # optional: also accept this client's resource roles
auth.role.read=raft-read
auth.role.write=raft-write
auth.role.admin=raft-admin

# TLS (optional)
tls.enabled=false
tls.cert.path=/path/to/cert.pem
tls.key.path=/path/to/key.pem
tls.ca.path=/path/to/ca.pem
tls.mtls.enabled=false
tls.reload.interval.seconds=30  # check the three files for a renewed certificate (0 = never)

```

### The three election guards

Two production incidents left three guards on the election path. All three are unconditional --
until 2026-11-16 each could be switched off at runtime so a talk could show the failure instead
of describing it, and that is gone with the talk.

| Guard | What it stops |
|---|---|
| PreVote quorum latch | **Issue #3.** A decided PreVote round is consumed, so its later grants are dropped. Without it the handler fired once per grant: two peers granting the same round ran two full elections, no step-down in between. |
| Boot grace (`BOOT_DELAY_FACTOR` = 6) | **Issue #2, requester side.** A freshly started node waits six ordinary timeouts before its first campaign, because a live leader's transport needs 498-802 ms to reconnect to it against a 150-300 ms timeout. Only the first timer is scaled. |
| Leader stickiness | **Issue #2, responder side.** A LEADER counts as having leader contact, so it does not grant the (pre-)vote that would unseat it. With three voters that grant *is* the challenger's quorum. |

Issue #2 took both of its guards: the boot grace decides whether the restarting node campaigns,
stickiness decides whether it wins. `ElectionFixesTest` pins each one.

## Building

```
./gradlew build
```

This produces a shadow JAR at `build/libs/fbtberger-raft-1.0.0-all.jar`.

## Versions

All versions (libraries, Gradle plugins, the Java level, google-java-format, the pinned PIT)
live in one file, `gradle/libs.versions.toml`, the Gradle version catalog shared by the root
project, `nondeterminism-proto` and `sharding`. Build scripts name them only as `libs.<alias>`;
`VersionCatalogTest` fails the build if a version number appears in a build script. The Gradle
wrapper is 9.9. Projects that include Raftwerk as a composite build (Raftzeit, the
Aufwandserfassung, Raftspiel) build it with their own Gradle, from 8.8 to 9.9, and some fail on
any Gradle deprecation. Hence:

- the shadow plugin is `com.gradleup.shadow` 8.3 (runs on Gradle 8 and 9; 9.x needs Gradle 9),
- the fat jar (shadow) and mutation testing (PIT) are applied only when Raftwerk is the root
  build: both plugins still call an API that Gradle 9 deprecates, and no including build uses them,
- the protobuf plugin is 0.10 (0.9 uses deprecated dependency notation). Including builds that
  apply the protobuf plugin themselves should use the same version.

Dependabot (`.github/dependabot.yml`) checks the catalog and the wrapper every Monday morning and
opens one grouped pull request for minor and patch updates and one per major update. A Dependabot
pull request is merged only with a green build, like any other change.

## Build speed

`gradle.properties` switches on three Gradle features, and the build script spreads the tests:

| Setting | Effect |
|---|---|
| `org.gradle.caching=true` | Task outputs are kept in the local build cache (`~/.gradle/caches/build-cache-1`) and reused, also after `clean` and when switching branches. |
| `org.gradle.configuration-cache=true` | The configuration phase is skipped when no build script changed. |
| `org.gradle.parallel=true` | Independent projects and included builds build at the same time. |
| `maxParallelForks` (build script) | The test classes run in several JVMs, half the CPU cores. |

The cluster tests pick their ports with `ServerSocket(0)` or run in-process, so two test JVMs
never compete for a port. Keep it that way in new tests. The ratchet tasks
(`gradle/ratchet.gradle.kts`) keep their helpers in an `object`, because the configuration
cache cannot store a task that refers to functions of the script.

Measured in the cloud container (4 cores) on 2026-12-12:

| Build | Before | After |
|---|---|---|
| `clean build`, empty cache | 2 min 35 s | 1 min 45 s |
| `clean build`, cache filled | 2 min 35 s | 1 s |
| `build`, nothing changed | 1 s | 1 s |

If a build behaves oddly, `./gradlew build --no-build-cache --no-configuration-cache` runs it
the old way. `./gradlew clean` does not empty the build cache; delete
`~/.gradle/caches/build-cache-1` for that.

## Running a demo cluster

Open three terminals, one per node:

```
java -jar build/libs/fbtberger-raft-1.0.0-all.jar config/node1.properties
java -jar build/libs/fbtberger-raft-1.0.0-all.jar config/node2.properties
java -jar build/libs/fbtberger-raft-1.0.0-all.jar config/node3.properties
```

Each node runs an interactive CLI:

```
SET foo bar      # submit through Raft, wait for commit
GET foo          # read from local state machine (use readIndex() for linearizable)
ADD n4 host:port        # add a voting member (§6, leader only)
REMOVE n4               # remove a voting member (§6, leader only)
ADDLEARNER n4 host:port # add a non-voting learner (§4.2.1, leader only)
PROMOTE n4             # promote a caught-up learner to a voting member (leader only)
REMOVELEARNER n4       # remove a non-voting learner (leader only)
SNAPSHOT         # force immediate log compaction (§7)
STATUS           # print role, leader, configuration, snapshot boundary
quit             # shut down
```

## Running with Docker

```
./gradlew shadowJar
docker build -f config/Dockerfile -t fbtberger-raft .
```

Without a terminal attached (`docker run -d`, Compose, a service unit) start the node
with `JAVA_OPTS=-Draft.cli.enabled=false`. Otherwise it stops when its stdin ends.

### Three nodes with Docker Compose

`deploy/compose` starts three nodes and a Keycloak: mutual TLS between peers, Keycloak
tokens on the client channel, a health check and a Prometheus endpoint per node.

```
./gradlew shadowJar
cd deploy/compose
./certs.sh
docker compose up --build -d
```

See `deploy/compose/README.md` for the client call, the accounts in the realm,
certificate renewal without a restart and the witness variant.

## Metrics & JMX

When `metrics.port` is configured, the following HTTP endpoints are exposed:

```
curl http://localhost:10091/metrics   # Prometheus scrape
curl http://localhost:10091/health    # liveness (always 200)
curl http://localhost:10091/ready     # readiness (200 if leader known, 503 otherwise)
```

All Micrometer metrics are also published to JMX. A `RaftNodeMXBean` under
`com.fbtberger.raft:type=RaftNode` exposes role, term, cluster members, and
operations (triggerSnapshot, transferLeadership) for JConsole/VisualVM.

See [docs/architecture.pdf](docs/architecture.pdf) for the full metrics table.

## Testing

```
./gradlew test                    # run all tests
./gradlew jacocoTestReport        # generate coverage report
open build/reports/jacoco/test/html/index.html
```

## Known limits

- **Witness nodes**: a witness has no snapshot to send. A data node that is further
  behind than `witness.log.retain` entries can only catch up from another data
  node. Never start a data node on a directory a witness has used; the node
  refuses to start in that case.
- **Snapshot size**: no limit in the formats since 2026-12-22 (8-byte lengths when
  a payload exceeds 2 GiB; every server of the group must run that version before a
  state grows past 2 GiB). State machines that only implement the array methods
  (`takeSnapshot`, `restoreSnapshot(byte[])`) still build their state as one array;
  override the streaming methods to avoid that.
- **Token revocation**: tokens are verified offline, so one revoked in Keycloak
  stays valid on the cluster until it expires. Keep access tokens short-lived.
- **Local operator interfaces are not covered by Keycloak**: the interactive CLI
  on the node's stdin and the JMX MBean act in-process and bypass the client
  channel. Protect them with host access and JMX authentication.

- **Client sessions and mixed versions**: a node older than client sessions stores
  a command's session tag but applies a duplicate anyway. Upgrade every node
  before any client sends tags (every `RaftClient` from this version on does).
- **Session eviction**: at most 4096 client sessions are remembered, least recently
  used first. See section 5.4 of the architecture document.

## License

[Apache License 2.0](LICENSE)

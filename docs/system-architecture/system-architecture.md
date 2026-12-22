---
title: "Raftwerk – System Architecture"
subtitle: "Comprehensive architecture description (arc42)"
author: "fbt Berger · Future Build Technology Berger"
date: "Version 1.7 · 22 December 2026"
---

<div class="docinfo">

| | |
|---|---|
| **Product** | Raftwerk (repository `fbtberger/raftwerk`, artifact `com.fbtberger:fbtberger-raft` 1.0.0) |
| **Licence** | Apache License 2.0 |
| **Code base described** | `master` of 22 December 2026 (apply thread D16, election timing D17, node components D18, snapshot formats D19, public API D20) |
| **Audience** | Developers who build on Raftwerk, architects who evaluate it, operators who run it |
| **Structure** | arc42, sections 1 to 12, plus appendices |
| **Diagrams** | UML (PlantUML sources in `docs/system-architecture/*.puml` and `docs/*.puml`) |

</div>

**How this document relates to the others.** Raftwerk already has three documents in `docs/`:
*Start Here* (the six steps to a first application), the *Developer Cheatsheet* (API reference) and
the feature-by-feature *Architecture* notes (`docs/architecture.pdf`), which explain each
mechanism in depth. This document is the one that puts them together: it describes the whole
system, its context, its building blocks, how they cooperate at run time, how it is deployed,
the rules that hold across all parts, and the decisions behind them. Where a mechanism is
explained in full elsewhere, this document gives the essentials and names the section to read.

<div class="pagebreak"></div>

# 1 Introduction and goals

## 1.1 What Raftwerk is

Raftwerk is a Java library and server for **replicated state machines** based on the Raft consensus
algorithm (Ongaro and Ousterhout, *In Search of an Understandable Consensus Algorithm*, and
Ongaro's dissertation *Consensus: Bridging Theory and Practice*). It is written from scratch, not
derived from another Raft implementation.

An application hands Raftwerk its commands as bytes. Raftwerk orders them in a replicated log,
stores them durably on a majority of servers, and applies them in the same order on every server
to the application's own state machine. As long as a majority of the servers of a group is
running and can reach each other, the application keeps working and no acknowledged command is
lost.

What sets Raftwerk apart from a plain Raft library is what an application needs *around*
consensus to run in production:

| Capability | In short | Detail |
|---|---|---|
| Exactly-once commands | Replicated client sessions; a retried command is applied once, across leader changes, restarts and compaction | §6.3, §8.2 |
| Non-deterministic values | Timestamps, UUIDs, random numbers and sequence numbers are issued by the leader through the log, declared by Protobuf annotations | §6.6 |
| Several state machines per group | Named state machines, each with its own snapshot section; registered at run time through a replicated catalog | §5.4, §6.10 |
| Moving state between groups | Freeze, export, import through the target group's log, retire | §6.10 |
| Several groups (sharding) | Exchangeable `ShardingStrategy`, default rendezvous hashing, in a dependency-free artifact | §5.8, §7.3 |
| Witness nodes | 2 data nodes + 1 witness survive the loss of any one node with state stored twice | §6.9 |
| Learners | Non-voting replicas for catching up, read scaling and consistent backups | §6.8, §7.3 |
| Linearizable reads | ReadIndex, leader lease and follower reads | §6.4 |
| Security | Mutual TLS between nodes with identity bound to the certificate, Keycloak tokens and roles on the client channel, certificate reload without restart | §8.6 |
| Operations | Micrometer metrics (Prometheus and JMX), quorum-aware health checks, overload protection, Docker images | §7, §8.7 |
| Any database per node | Each node has its own independent store for the application state; the store itself is not replicated, the log is | §3, §8.1 |

## 1.2 Quality goals

| Priority | Quality goal | What it means for Raftwerk |
|---|---|---|
| 1 | **Correctness (safety)** | No committed entry is ever lost or applied differently on two servers. Every server applies the same entries in the same order with the same result. |
| 2 | **Availability** | A group with *2f+1* voting members tolerates *f* failed or partitioned members. A returning server must not disrupt a working leader. |
| 3 | **Operability** | A node tells from the outside whether it is alive, ready and serving; every significant event is counted; certificates renew without restarts; overload is refused at the door instead of piling up. |
| 4 | **Understandability** | The code follows the Raft papers closely and names the section it implements; every deviation or addition is documented with its reason. |
| 5 | **Extensibility** | Storage, transport, token verification and sharding strategy are interfaces wired by inversion of control; an application replaces one by declaring its own Spring bean. |
| 6 | **Performance** | Batching, pipelining and parallel leader disk writes (§10.2 of the dissertation); streaming snapshots whose memory cost is one chunk, whatever the state size. |

## 1.3 Stakeholders

| Role | Expectation |
|---|---|
| Application developer | A small, stable SPI (`StateMachine`), clear rules for determinism, a client that hides leader changes and retries |
| Architect evaluating Raftwerk | An honest account of the guarantees, limits and trade-offs |
| Operator | Health endpoints, metrics, documented ports, volumes and upgrade rules |
| fbt Berger | A reference implementation that shows how high availability can be built without replicating the database itself |

<div class="pagebreak"></div>

# 2 Constraints

| Constraint | Background |
|---|---|
| Java 17 (toolchain), Gradle (Kotlin DSL) | Runs on every current JVM; the Raspberry Pi reference cluster runs it on ARM64 |
| Spring Framework 6 for configuration | Pure inversion of control: no Raft class carries a Spring annotation; all wiring is in `@Bean` factory methods (`RaftNodeConfiguration`). Spring Boot is optional (`@ConditionalOnMissingBean` is compiled against it) |
| Protocol Buffers 3 and gRPC 1.62 | Wire format of every peer and client RPC, of the log entries and of the snapshots |
| SLF4J with Logback | Logging API and default backend; the library itself only depends on the API |
| Micrometer 1.13 | Metrics to Prometheus and JMX |
| Keycloak (OpenID Connect) | Default identity provider for the client channel; replaceable through `TokenVerifier` |
| Docker | Deployment unit is a container image built from `config/Dockerfile` |
| Google Java Style | Enforced in the build by Spotless with google-java-format 1.28.0 |
| Apache License 2.0 | Every source file carries the licence header; `LicenseHeaderTest` checks it |
| Tests gate every change | JUnit 5, more than 700 tests; JaCoCo coverage ratchet in `check`, PIT mutation ratchet for the core value classes |

<div class="pagebreak"></div>

# 3 Context and scope

## 3.1 Business context

![System context](context.svg){width=100%}

Raftwerk is not a database and not a service with its own domain. It is the replication core
*inside* an application's server process. The application contributes the state machine and
whatever store the state machine writes to; Raftwerk contributes ordering, durability of the
log, replication, failover and the client protocol.

| Neighbour | Exchanged | Direction |
|---|---|---|
| Application front-end (web, REST, mobile backend) | Commands and queries over `RaftClientService` (gRPC) | in |
| Operator / admin tool | Membership changes, leadership transfer, catalog commands | in |
| Application state machine | `apply`, `read`, snapshot write and restore | out, in-process |
| Application store (per node) | Whatever the state machine writes: PostgreSQL, Berkeley DB, files, memory | state machine only |
| Raft log and snapshots (per node) | Log entries, term and vote, snapshot files | out |
| Keycloak | Realm keys (JWKS), fetched on first use and on key rotation | out |
| Prometheus, JMX console | Metrics scrape, MBean attributes and operations | in |
| Container runtime | Liveness and readiness probes | in |

**Applications built on Raftwerk today:** *Raftzeit* (calendar server with CalDAV, web and Android
clients; two Raft groups, PostgreSQL and Berkeley DB stores mixed in one group), *Raftspiel* (a
card game server with an AI co-player), and *raftload* (the demos of the "Raft by Hand" talk and a
load generator).

## 3.2 Technical context

| Interface | Protocol | Port / location | Protected by |
|---|---|---|---|
| Peer RPCs (`RaftService`): RequestVote, PreVote, AppendEntries, InstallSnapshot, TimeoutNow, ReadIndex | gRPC over HTTP/2 (default); Netty TCP or Hadoop RPC as alternatives | `node.port` | mTLS, sender id bound to certificate CN |
| Client RPCs (`RaftClientService`): Submit, Query, AddServer, RemoveServer, AddLearner, PromoteLearner, RemoveLearner, TransferLeadership | gRPC | same `node.port` | TLS / mTLS, Keycloak bearer token and role |
| Metrics and health | HTTP(S): `/metrics`, `/health`, `/ready` | `metrics.port` | TLS when enabled |
| JMX | `com.fbtberger.raft:type=RaftNode` and Micrometer JMX registry | JVM's JMX connector | JVM settings |
| Configuration | Java `.properties` file | `-Draft.config.path=` | file system |
| Data | WAL segments or Berkeley DB environment, snapshot files | `data.dir` | file system, one volume per node |

<div class="pagebreak"></div>

# 4 Solution strategy

| Goal | Approach |
|---|---|
| Correctness | Follow the Raft papers literally, including the §4 errata fix for single-server membership changes; one lock per node guards all Raft state; every invariant has a regression test, many of them found in reviews and chaos runs |
| Determinism of applications | Non-determinism is removed *before* the log: the leader stamps clock and seed into an issue command (value issuer), business checks run in the application before submission, `apply` only computes from the entry |
| Exactly-once | Session table replicated through the log and the snapshot, decided at apply time on every server alike |
| Availability with less hardware | Witness nodes (log without state) and learners (state without vote) |
| Several domains in one group | Named state machines and a replicated catalog instead of one big state machine |
| Horizontal scale | Several independent groups; keys assigned by an exchangeable sharding strategy; state machines move between groups through the logs |
| Independence of the database | The log is replicated, not the database. Each node applies the log to its own store, so stores of different kinds can be mixed in one group |
| Exchangeability | Interfaces for storage, transport, token verification, sharding strategy, state machine providers; Spring beans with `@ConditionalOnMissingBean` |
| Operability | Micrometer everywhere, quorum-aware readiness, overload limits, hot certificate reload, container-first deployment |

<div class="pagebreak"></div>

# 5 Building block view

## 5.1 Level 1: artifacts and packages

![Gradle artifacts, packages and their consumers](modules.svg){width=100%}

The build produces three artifacts. The two small ones exist so that code that only needs a
definition does not pull in the consensus library:

| Artifact | Content | Used by |
|---|---|---|
| `fbtberger-raft` | The node, the client, transports, storage, security, value issuer | Application servers |
| `fbtberger-raft-nondeterminism-proto` | `fbtberger/nondeterminism.proto` (field options `resolve`, `sequence` and the issuer messages) | Modules that only compile command `.proto` files |
| `fbtberger-raft-sharding` | `ShardingStrategy`, `ShardingStrategyFactory`, `RendezvousHash`; no dependencies | Front-ends that route requests to a group |

| Package | Responsibility |
|---|---|
| `com.fbtberger.raft` | Consensus core (`RaftNode`), configuration, state machine SPI and registry, catalog, client sessions, storage implementations, metrics, health, JMX, Spring wiring, `RaftServer` main class |
| `com.fbtberger.raft.transport` | Transport SPI and the gRPC, Netty and Hadoop RPC implementations; TLS configuration and hot-reloadable key material; per-RPC timeouts |
| `com.fbtberger.raft.auth` | Client channel authorisation: token verification (Keycloak), role check per RPC, client-side token supply |
| `com.fbtberger.raft.client` | `RaftClient` with leader discovery, retries, session tagging and read modes; a key-value convenience client |
| `com.fbtberger.raft.nondeterminism` | Value issuer state machine (`fbt.values`) and the client-side resolver |
| `com.fbtberger.raft.sharding` | Which group holds a key |

## 5.2 Level 2: inside a node

![Components of one Raftwerk node](node.svg){width=100%}

A node is one JVM process with one Spring application context. Its building blocks:

| Building block | Responsibility |
|---|---|
| `RaftServer` | `main()`: loads the configuration, builds the Spring context from `RaftNodeConfiguration`, starts the node after the transport server listens; optional interactive CLI (`raft.cli.enabled`) |
| `RaftConfig` | Immutable node configuration from the `.properties` file (§8.5) |
| `RaftNodeConfiguration` | All `@Bean` definitions and their life cycle: storage is opened before the node and closed after it; the transport server is listening before the election timer starts |
| `RaftNode` | The consensus algorithm: terms, log, commit, apply, snapshots, membership, reads. Peers reach it through `peerRpcHandler()`. Role-dependent behaviour is delegated to `FollowerState`, `CandidateState` and `LeaderState` (State pattern), the concerns to `Membership`, `CommandIntake`, `ReadPath`, `Applier` and `SnapshotKeeper` (§5.3) |
| `ClientSessions` | Replicated table of client sessions (exactly-once) |
| `StateMachineRegistry` | The application state machine plus named state machines; routes each entry to exactly one of them; writes and reads the snapshot container section by section |
| `StateMachineCatalog` (`raft.catalog`) | Replicated list of state machines registered at run time; present when at least one `StateMachineProvider` bean exists |
| `ValueIssuerStateMachine` (`fbt.values`) | Issues non-deterministic values through the log; present when `ValueIssuerConfiguration` is imported |
| `RaftStorage` | Durable term, vote, log and snapshot |
| `RaftTransportFactory` / `RaftTransportServer` | Outbound and inbound peer communication; `TimeoutTransport` decorates every outbound connection with per-RPC timeouts |
| `RaftClientGrpcService` + `ClientAuthInterceptor` | Client RPCs and their authorisation, served on the peer port |
| `RaftMetrics`, `MetricsHttpServer`, `HealthCheck`, `RaftNodeMBean` | Observability |
| `TlsMaterial` | Key and trust managers whose content is replaced when the files on disk change |

## 5.3 Level 3: consensus core (`RaftNode`)

`RaftNode` is the consensus core, split by the **State pattern** (since December 2026). The
class itself is the *context*: it holds what every role shares and keeps across roles -- term and
vote (through `RaftStorage`), commit and apply indexes, the cluster configuration, the peer
connections, client sessions and the state machines -- and it owns the one `ReentrantLock` that
guards all of it. Everything that depends on the role a server plays is delegated to the object in
its `state` field, a `RoleState`:

![RaftNode and its role objects (State pattern)](node-roles.svg){width=100%}

| Class | What it holds and does |
|---|---|
| `RoleState` | Sealed base class. Answers per role: what happens when the election timer fires, whether the server may campaign, whether it still hears a leader (stickiness), whether it is ready to serve, and the transition hooks `enter()` / `exit()` |
| `NonLeaderState` | What follower and candidate share: an expired election timer starts a PreVote round (§4.2.3); leader contact is judged by the time of the last valid AppendEntries |
| `FollowerState` | The receiver side of AppendEntries and InstallSnapshot (Figure 2, Figure 13), including the half-received snapshot. Stays the same object when only the term changes |
| `CandidateState` | One object per term campaigned for: votes for itself, sends RequestVote, counts the grants (separate majorities during joint consensus) |
| `LeaderState` | One object per term won. Holds the leader's volatile state of Figure 2 (nextIndex, matchIndex) and everything else that exists only while leading: pipelining counters, the leader's disk match, the no-op index, the heartbeat, lease acknowledgements, ReadIndex barriers, a leadership transfer in flight, snapshot transfers. Replication, commit, ReadIndex, lease reads, leadership transfer and the witness hand-over live here |

Transitions go through `RaftNode` only (`transitionTo`, `becomeFollowerLocked`,
`becomeLeaderLocked`, `startRealElection`), always under the lock: the old role's `exit()` runs,
the new role is set, then its `enter()` runs. Because a leader's state is a fresh object for every
term, it cannot leak into the next leadership, and every asynchronous callback a leader registers
(AppendEntries and InstallSnapshot answers, disk sync, timers) checks one thing: is this object
still the node's role for the term it was sent in (`LeaderState.leads(term)`)? The role classes are
package-private and use the context's package-private fields; the public API of `RaftNode` did not
change. `RaftNode` itself shrank from about 4,200 to about 2,800 lines (including documentation).

**Components (since version 1.4).** What does not depend on the role but on the concern is split
out as well (decision D18). `RaftNode` keeps the shared state, the lock, the transitions and the
election timer, and its public methods delegate to one component per concern:

![RaftNode and its components](node-components.svg){width=100%}

| Component | Concern |
|---|---|
| `Membership` | Single-server changes, joint consensus, learners; applies configuration entries and recomputes the effective configuration; majority and voting membership. The configuration itself stays in the node's fields, because the role states read it on every RPC |
| `CommandIntake` | The way in for client commands: admission (witness, leadership, transfer, overload), routing to the named state machine, the leader-side `prepare` of `LeaderPreparation` state machines, the append. Commands with and without a client session take the same path (`submit`, `admitLocked`); who prepared a command travels with its entry (`ClientEntry`), not through a field of the node |
| `ReadPath` | ReadIndex, lease reads, follower reads and the wait for the applied index that ends each of them |
| `Applier` | The apply thread (D16): drains committed entries, applies them in log order, restores a snapshot installed from the leader |
| `SnapshotKeeper` | Decides when a snapshot is due, captures it on the apply thread, writes it on the snapshot thread, compacts a witness's log, restores at start |

The components work like the role objects: package-private, one instance per node, they reach
the shared state through their `node` field, and a method named `...Locked` expects the node's
lock to be held. Unlike the role objects they live as long as the node. The public API did not
change. `RaftNode` went from about 3,100 to about 1,900 lines; the five components together have
about 1,650.

**Apply thread (since version 1.2).** Committed entries are not applied in the stack of whoever
moved the commit index -- the follower's AppendEntries handler, the leader's commit -- but on one
thread per node, `raft-apply-<id>`, and **without the Raft lock** (decision D16). The RPC handler
stores the entries, moves `commitIndex` and calls `signalApply()`, which only queues a drain
(signals that arrive meanwhile are folded into it) and returns; the handler answers at once. The
apply thread takes a batch of at most 256 committed entries from the log under the lock, releases
it, and hands the entries to their state machines in log order. A slow `apply` therefore delays
only the entries after it and the reads that wait for them -- no longer heartbeats, votes and
AppendEntries answers, so it can no longer cause an election.

Everything that touches state machine state for writing runs on this one thread: `apply`, the
client session table, the copy-on-write capture for a snapshot, and the restore from a snapshot
installed from the leader (the handler only stores the snapshot; the apply thread notices that
the stored snapshot lies beyond `lastApplied` before it takes the next batch). Two things still
take the lock briefly from the apply thread: a committed configuration entry (the leader proposes
C_new or steps down) and reading the term and configuration that label a snapshot.

`lastApplied` is an `AppliedIndex`: it moves only **after** the state machine has applied the
entry, so whoever reads index *n* finds the effect of entry *n*. Callers that need the state at an
index -- a ReadIndex barrier, a follower read, a single-node read -- get a future from
`awaitApplied(n)`, which the apply thread completes the moment it gets there. Nobody polls any
more (before, those callers looked every 2 to 5 ms on the two timer threads).

A state machine that prepares commands on the leader (`LeaderPreparation`, e.g. the catalog and
the value issuer) compares in `prepare` with what it has applied. Because `prepare` runs under the
Raft lock and `apply` now runs without it, `RaftNode` holds the state machine's own monitor around
`prepare`, `appended`, `leadershipLost` and `apply` of that state machine, so they never overlap.

![Applying committed entries on the apply thread](apply-thread.svg){width=100%}

Its public surface:

| Area | Methods |
|---|---|
| Life cycle | `start()`, `shutdown()` |
| Peer RPC handling | `peerRpcHandler()`: the `RaftRpcHandler` to give the transport server. The `handle...` methods on the node itself are deprecated (D20) |
| Errors | Top-level classes `NotLeaderException` (with `leaderHint`), `OverloadedException` (with `retryAfterMs`), `StaleClientRequestException`, `FollowerReadException`, `ConfigurationChangeException`; the nested `RaftNode.*Exception` names are deprecated aliases (D20) |
| Commands | `submitCommand(command)`, `submitCommand(name, command)`, and the variants with a session tag |
| Reads | `readIndex()`, `leaseRead()`, `query(...)`, `queryWithLease(...)`, `queryAnyRole(...)`, `readIndexAnyRole()` |
| Membership | `addServer`, `removeServer`, `addLearner`, `promoteLearner`, `removeLearner`, `setConfiguration` (joint consensus) |
| Leadership | `transferLeadership(target)` |
| State | `role()`, `knownLeaderId()`, `isReadyToServe()`, `isLearner()`, `isWitness()`, `appliedIndex()`, `snapshotIndex()`, `catalogEntry(name)` |
| Snapshots | `snapshotNow()`; automatic after `snapshot.threshold` applied entries |

Timing: heartbeat every 50 ms, election timeout randomised between 150 and 300 ms by default,
configurable per group since version 1.3 (`heartbeat.interval.ms`, `election.timeout.min.ms`,
`election.timeout.max.ms`, record `ElectionTiming`, decision D17); the shortest election timeout is
also the length of the leader lease and of the leader stickiness window. Fixed: the
first timer after start scaled by 6 (boot grace), a witness campaigns 3 times later, up to 1 MB of
entries per `AppendEntries`, at most 2 `AppendEntries` in flight per follower.

## 5.4 Level 3: state machine SPI

![State machine interfaces and the classes that implement them](sm-classes.svg){width=100%}

| Type | Role |
|---|---|
| `StateMachine` | The one interface an application must implement: `apply(index, command)`, optionally `read(query)` and the snapshot methods. The array-based snapshot methods are defaults over the streaming ones and vice versa, so a simple state machine implements only `takeSnapshot` / `restoreSnapshot(byte[])` |
| `LeaderPreparation` | Optional: the state machine sees each of its commands on the leader before the append (`prepare`), may rewrite it (stamp values) or refuse it (throw), and is told `appended` and `leadershipLost` |
| `LeaderAppend` | The node's side of a double dispatch: `StateMachine.beforeAppend` answers with `asSubmitted` or `prepared`, so the node never tests for the interface |
| `StateMachineRegistry` | Name to state machine; snapshot container (magic `00 46 42 54 53 4D 53 01`, then per section name length, name, length, bytes); without named state machines the snapshot is the application's bytes alone |
| `StateMachineRegistration` | Spring bean type that adds one named state machine; the application's is the only `StateMachine` bean |
| `StateMachineProvider` | SPI for the catalog: `type()`, `open(entry)`, `importFrom(entry, index, section)`, `close(entry)` |
| `StateMachineCatalog`, `CatalogEntry` | The replicated catalog and its entries (§6.10) |
| `WitnessStateMachine` | Replaces the whole registry on a witness: applies every entry, keeps nothing |
| `ClosedStateMachine`, `FrozenStateMachine` | Stand-ins for retired and frozen names |
| `KeyValueStateMachine` | Demo and test state machine with copy-on-write snapshots |

## 5.5 Level 3: storage and transport

![Storage and transport abstractions](infra-classes.svg){width=100%}

**Storage.** `RaftStorage` holds term and vote, the log and the snapshot. Three implementations
pass the same contract test (`RaftStorageContract`):

| Implementation | Durability | Selection |
|---|---|---|
| `WalStorage` (default) | Segmented append-only files `wal-NNNNNN.log`, frames `[length][CRC32][protobuf]`, 64 MB segments, fsync, deferred fsync for the leader | `raft.storage.type=wal` or unset |
| `BerkeleyDbStorage` | Berkeley DB JE with synchronous commit; snapshot payload as file | `raft.storage.type=bdb` |
| `InMemoryStorage` | none | `raft.storage.type=memory` (tests, demos) |

`StorageMigration.reconcile` runs at every start: if the backend not selected holds a more
up-to-date log (Raft's own comparison: last term, then length), it is copied into the selected
one, and the outdated target is moved aside. Changing the backend is therefore a restart with a
different property.

**Transport.** `RaftTransport` (outbound, one per peer), `RaftTransportFactory`,
`RaftTransportServer` (inbound) and `RaftRpcHandler` (`RaftNode.peerRpcHandler()`) decouple the
algorithm from the network library. The Spring wiring uses gRPC, which also carries the client
service on the same port. Netty TCP (length-delimited protobuf) and Hadoop RPC are complete
peer transports, chosen in code by supplying another `RaftTransportFactory` bean;
`MultiTransportClusterTest` runs a cluster over each of them.

## 5.6 Level 3: security (`raft.auth`, `raft.transport`)

| Class | Responsibility |
|---|---|
| `TlsConfig`, `TlsMaterial` | `tls.*` properties; JDK TLS contexts for gRPC, Netty, client channel and metrics endpoint; reload of certificate, key and CA without restart |
| `PeerIdentityInterceptor`, `PeerIdentity` | Under mTLS, bind the sender id of every peer RPC to the certificate's CN |
| `ClientAuthInterceptor` | Requires a bearer token and one role per client RPC |
| `TokenVerifier`, `KeycloakTokenVerifier` | Offline verification of RS256 tokens against the realm's JWKS (Nimbus JOSE), issuer, expiry and optional audience |
| `KeycloakTokenSupplier`, `BearerTokenInterceptor` | Client side: client-credentials grant with caching, attaching the token to each call |

## 5.7 Level 3: client (`raft.client`)

`RaftClient` knows a list of node addresses, finds the leader by following `leader_hint`, and
tags every `submit` with its session (`client_id`, `sequence`, `acked_sequence`), so that a retry
after a timeout or leader change is applied once. It distinguishes a refused request
(`UNAUTHENTICATED`, `PERMISSION_DENIED`, a closed state machine with its redirect) from an
unreachable node and stops walking the cluster for the former. An overloaded leader is asked again
with exponential, jittered backoff (50 ms doubling to 1 s, six attempts). Reads take a `ReadMode`:
`READ_INDEX` (default), `LEASE` or `FOLLOWER`.

## 5.8 Level 3: value issuer and sharding

**Value issuer** (`raft.nondeterminism`): `NondeterminismResolver` (client side) reads the
`resolve` field options of a Protobuf command, obtains the values from `ValueIssuerStateMachine`
on the leader through `CommandSubmitter`, fills them in and submits the completed command.
`LeaderValueSource` is the leader's clock and random source (replaceable in tests);
`IssueListener` / `MicrometerIssueListener` count issued and refused values. Spring:
`ValueIssuerConfiguration` and `NondeterminismMetricsConfiguration` on a node,
`NondeterminismConfiguration` on a client.

**Sharding** (`raft.sharding`): `ShardingStrategy.groupFor(key)` returns one of the configured
group ids; `ShardingStrategyFactory` builds it for a list of groups. The default
`RendezvousHash` (highest random weight over SHA-256) needs no table: everyone who knows the same
group ids computes the same assignment, and adding a group moves about one key in *n*. Another
algorithm is a Spring bean of type `ShardingStrategyFactory`.

<div class="pagebreak"></div>

# 6 Runtime view

## 6.1 Start of a node

1. `RaftServer` loads the `.properties` file named by `raft.config.path` and creates the Spring context.
2. `RaftStorageFactory` reconciles and opens the storage backend; the state machine beans are created.
3. `RaftNode` is constructed: it reads term, vote, log and snapshot, restores the state machines from the snapshot (catalog first, so that named sections find their state machines) and replays nothing yet.
4. The gRPC transport server starts listening (peer and client service on `node.port`), then the metrics endpoint.
5. `RaftNode.start()` arms the first election timer, scaled by the boot grace so that a restarting node does not disturb a leader whose connection to it is still being re-established.
6. On contact with a leader the node applies committed entries and becomes *ready* (`/ready` answers 200).

## 6.2 Roles and leader election

![Node roles and transitions](roles.svg){width=80%}

![Leader election with PreVote](../election.png){width=80%}

An election has two phases. In the **PreVote** round a follower asks whether the others would
vote for it, without raising its term; only with a majority does it start the real election
(term + 1, vote for itself, `RequestVote`). **Leader stickiness**: a server that has heard from a
leader within the minimum election timeout refuses both kinds of vote, and refuses *before*
adopting a higher term, so a server returning from a partition cannot depose a working leader.
A new leader first appends a no-op entry of its term; configuration changes are accepted only
after it has committed (§4 errata fix), and its read index never lies below it.

Guards found in practice and pinned by tests (`ElectionFixesTest`): an election epoch that
invalidates timer tasks that were already running, a latch that decides a PreVote round once, and
the boot grace. Details: *Architecture* §4.

In the code each state of the diagram is a class (§5.3): `FollowerState` (which also runs the
PreVote round, inherited from `NonLeaderState`, while its role stays FOLLOWER), `CandidateState`
and `LeaderState`. A learner and a witness are followers, candidates and leaders like any server;
their difference is a property of the node, not a state of its own.

## 6.3 Writing a command

![A command from the client to every state machine](write-path.svg){width=100%}

1. The client sends `Submit` with the target state machine name (empty for the application), the command bytes and its session tag. The interceptor verifies the token offline and checks the role `raft-write`.
2. A follower answers with the leader hint; the client goes there. An overloaded leader answers `overloaded` with `retry_after_ms`.
3. The leader checks the name (unknown, retired or frozen names are refused before the append) and lets the state machine prepare the command (§5.4). A preparing state machine may stamp values into it or refuse it; nothing is appended then.
4. The leader appends without waiting for its own fsync and sends `AppendEntries` to all followers at once (batched, pipelined). It counts itself towards the majority only when its own fsync has completed.
5. With a majority the entry is committed. Every server, leader and followers alike, applies committed entries in log order on its apply thread, without the Raft lock (§5.3): the session table decides `NEW` (apply, record the result), `DUPLICATE` (return the recorded result, do not apply) or `STALE` (refuse).
6. The leader's apply thread completes the client's future with the state machine's result; the service answers the client.

![Replication with parallel disk writes and pipelining](../replication.png){width=80%}

![A retry across a leader change, recognised by the session](../sessions.png){width=80%}

## 6.4 Reading

![Choice of read path](read-paths.svg){width=70%}

All three paths are linearizable. `READ_INDEX` costs the leader one heartbeat round per read
batch; `LEASE` saves it while the leader holds a lease, under the assumption of bounded clock
drift; `FOLLOWER` moves the read itself to a follower or learner, while the leader still confirms
its leadership. A follower that cannot get an index, or does not catch up within 2 s, fails the
read and the client tries the next node; it never answers from possibly stale state.

![A linearizable read served by a follower](../followerread.png){width=80%}

## 6.5 Snapshots and log compaction

After `snapshot.threshold` applied entries a node takes a snapshot on its own (§7 of the paper).
`prepareSnapshotWriter()` captures the state on the apply thread between two entries
(copy-on-write, without the Raft lock); a background thread
streams it into `RaftStorage.beginSnapshot`; the snapshot replaces the stored one only on commit
and only if it is newer. The log before it is then compacted. A follower that is too far behind
receives the snapshot in chunks (default 1 MB, one per heartbeat), writes each chunk to its own
storage; at the end the apply thread restores the state machines from the stored stream before it
applies the next entry. Client sessions and the
cluster configuration travel with the snapshot. A snapshot costs one chunk of memory whatever
the size of the state. Since version 1.6 a payload may exceed 2 GiB (8-byte lengths, D19).

![Chunked snapshot transfer](../snapshot.png){width=80%}

## 6.6 Issuing non-deterministic values

![Values issued through the log before the command is submitted](value-issuer.svg){width=100%}

A command marks fields in its `.proto` definition:

```protobuf
import "fbtberger/nondeterminism.proto";

message CreateOrder {
  int64 order_id = 1 [(fbtberger.nondeterminism.resolve) = SEQUENCE,
                      (fbtberger.nondeterminism.sequence) = "orders"];
  string correlation_id = 2 [(fbtberger.nondeterminism.resolve) = UUID];
  int64 created_at = 3 [(fbtberger.nondeterminism.resolve) = TIMESTAMP];
}
```

The resolver requests all values of a command in one issue command to `fbt.values`. Only the
leader reads a clock and a random source, in `prepare`, and writes them into the command; `apply`
computes the values on every server from that stamp and the issuer's replicated state. Sequence
numbers are never issued twice; timestamps never go backwards: when a new leader's clock lags,
the timestamp stays at the last issued value until the clock has caught up. A command without
unset marked fields costs nothing extra; one with them costs one additional log entry.
Specification: `docs/nondeterminism/nondeterminism-spec.md`.

## 6.7 Membership changes

| Operation | Mechanism |
|---|---|
| `addServer`, `removeServer` | Single-server change (§4.1 of the dissertation), only after the leader's no-op is committed |
| `setConfiguration(members)` | Joint consensus: C<sub>old,new</sub> needs separate majorities of both, then C<sub>new</sub> follows automatically |
| `addLearner`, `promoteLearner`, `removeLearner` | A new server catches up as a learner; promotion is refused until its match index has reached the commit index |
| `transferLeadership(target)` | The leader stops accepting commands, brings the target up to date and sends `TimeoutNow`; aborted after the maximum election timeout |

## 6.8 Learners

A learner receives the log like a follower and is excluded from every majority: votes, commit,
read-index confirmation and lease. It serves to add a server without an availability gap, to
offload follower reads, and to take consistent backups: a learner can be stopped at any time
without effect on the group, and its data directory then holds log, snapshot and applied state at
the same index. A node starts as learner with `node.learner=true`.

## 6.9 Witness

![A witness carries a committed entry to the surviving data node](../witness.png){width=80%}

A witness (`node.witness=true`) is a voting member with a log and no state. Two data nodes and a
witness survive the loss of any one of the three with the state stored twice. The witness answers
no client and refuses leadership transfers. It does stand for election, three times later than a
data node, because it may hold the only copy of a committed entry besides the failed leader; if
it wins, it replicates to the data nodes and hands the lead to the first that holds the whole
log. It keeps `witness.log.retain` entries (default 10,000) for followers that fell behind and
never sends a snapshot.

## 6.10 State machines registered at run time and moved between groups

![Life cycle of a catalog entry](catalog-states.svg){width=75%}

With at least one `StateMachineProvider` bean the node runs the catalog `raft.catalog`.
`Register(name, type, parameters)` is a log entry; applying it, every server asks the provider to
open the state machine and attaches it, so the next entry can already address it. The catalog is
a `LeaderPreparation`: names that are taken, invalid or unknown types are refused before the log.
Raftzeit uses this to give every user a state machine of their own (`calendar.<user>`), backed
by a database per user.

![Registration by log entry](../catalog.png){width=75%}

Moving a state machine from group g1 to group g2 is a sequence of single commands, each one log
entry in one group: `Freeze` in g1 (commands refused with a redirect, queries still answered),
`Export` query of the frozen snapshot section, `BeginImport`, `ImportChunk`... and
`FinishImport` (with chunk count and SHA-256) through g2's log, so that every g2 server restores
the same bytes at the same index, and finally `Retire` in g1. Nothing spans the two groups
atomically; the statuses (`FROZEN` here, `IMPORTING` there) show how far a mover got, and every
step can be continued or undone.

![A state machine moves from g1 to g2](../move.png){width=90%}

## 6.11 Overload

The leader refuses a command when `overload.max.pending.writes` commands are appended but not
committed, and a read when `overload.max.pending.reads` reads wait for their heartbeat round
(defaults 5,000 each). A refused request leaves no trace; the client retries the same node with
the same session sequence. Membership changes and leadership transfers are never limited.

<div class="pagebreak"></div>

# 7 Deployment view

## 7.1 Deployment unit

One Raftwerk node is one container: the application's fat jar (or Raftwerk's own server with the
demo state machine) started by `RaftServer` as PID 1, so that `docker stop` reaches the JVM as
SIGTERM and the node closes its storage. Each node has its own volume for `data.dir`, and the
application's own store if it has one. Without a terminal the CLI is switched off
(`-Draft.cli.enabled=false`).

| Item | Value |
|---|---|
| Image | `config/Dockerfile` + fat jar (Shadow plugin) |
| Ports | `node.port` (peer and client gRPC), `metrics.port` (HTTP(S) metrics and health) |
| Volume | `data.dir`, one per node, never shared |
| Container health check | `GET /ready` |
| Configuration | one `.properties` file per node, `raft.config.path` |
| Secrets | node certificate (`CN=<node id>`, node addresses as SANs), key (PKCS#8), CA file |

## 7.2 Reference deployment: three nodes with Keycloak

![Docker Compose deployment](deploy-compose.svg){width=95%}

`deploy/compose` is the smallest complete production-like deployment: three nodes with mutual
TLS, certificates from `certs.sh` reloaded every 10 seconds, client channel protected by client
certificate and Keycloak token, one named volume per node, readiness as health check. Every line
of it is checked against the code by `ComposeDeploymentTest`.

## 7.3 Reference deployment: several groups with witnesses and backup learners

![Two groups of two data nodes and a witness each, with backup learners](deploy-groups.svg){width=95%}

The Raftzeit installation on a cluster of six Raspberry Pi shows the larger shape:

* Two Raft groups, each with **two data nodes and a witness**; the two witnesses share a host
  with different ports.
* Front-ends route each user to a group with `RendezvousHash` over the configured group ids;
  a server refuses requests for users it does not hold with a redirect.
* A **learner per group** on a separate host serves as backup source: it is stopped briefly, its
  data directory is copied off-site (restic), and it is started again; the group does not notice.
* One group mixes a PostgreSQL store and a Berkeley DB store on its two data nodes: the log is the
  same, the stores are independent.
* Rollouts replace one node after the other and wait for readiness in between, so a group never
  loses its majority.

## 7.4 Sizing rules

| Topic | Rule |
|---|---|
| Group size | 3 voting members (or 2 data + 1 witness) tolerate 1 failure; 5 tolerate 2 |
| Witnesses | At most so many that every majority you want to survive still contains two data nodes |
| Learners | Do not count toward any majority; add as many as reads or backups need |
| Snapshot threshold | Low in tests to observe compaction, e.g. 300 to 1000 in production; the WAL's recovery time is linear in the entries kept |
| Clock | Nodes must be NTP-synchronised for lease reads and for issued timestamps |

<div class="pagebreak"></div>

# 8 Cross-cutting concepts

## 8.1 Determinism contract for state machines

Raft keeps replicas identical only if every server computes the same result from the same entry.
Raftwerk makes the rules explicit:

1. `apply` must not read a clock, a random source, the network or any state outside the state machine and its own store. Values that must be chosen are obtained beforehand through the value issuer (§6.6).
2. **No business rejections in `apply`.** All business checks run before the command is submitted, in the application's business layer, against the current state. `apply` may only reject for technical reasons (an update of an object that does not exist, a corrupt store), and a refusal is a result that is the same on every server.
3. A state machine with a durable store writes the applied index **in the same transaction** as its data and ignores an index it has already seen, so that replay after a crash is idempotent.
4. One command is one log entry is one store transaction. (A deliberate exception in Raftzeit: very large uploads are split into several entries.)
5. Every server of a group registers the same state machine names; a server that lacks a state machine for a committed entry stops instead of skipping it.
6. Upgrade all servers before clients use a new feature that changes the meaning of the log (sessions, named state machines).

## 8.2 Persistent data formats

| Data | Format |
|---|---|
| Log entry (`LogEntry`) | Protobuf: term, and one of `command`, `configuration` or `named_command` (name + bytes); optional session tag (`client_id`, `sequence`, `acked_sequence`) |
| WAL frame | `[4-byte length][4-byte CRC32][protobuf bytes]`; a frame with a bad checksum ends the log at recovery |
| Snapshot | Metadata (index, term, configuration, session table) plus payload; the payload is the application's bytes or the section container of the registry |
| Snapshot on the wire | `InstallSnapshotRequest.format` 0 (every version): `[4B smLen][smData][cfgData]`, with sessions `[4B smLen|top bit][smData][4B cfgLen][cfgData][sessionData]`. Format 2 (D19), only for a payload above 2 GiB: `[1B flags][8B smLen]` instead of the 4-byte word, the rest alike. A follower refuses a format it does not know and keeps its state |
| Snapshot file (`WalStorage`) | Version 2: `[8B magic][8B index][8B term][8B smLen][smData][4B cfgLen][cfgData][4B sessionLen][sessionData]`. Version 1 (before 1.6, still read): no magic, `[4B smLen]`, session table optional |
| Section of the state machine container | `[2B nameLen][name][4B length][bytes]`; a section above 2 GiB writes `-1` and an 8-byte length (D19) |
| Catalog | `CatalogSnapshot` with entries and import buffers, section `raft.catalog` |
| Issuer | `IssuerSnapshot`, section `fbt.values` |

## 8.3 Concurrency model

* One `ReentrantLock` per node guards all Raft state. RPC handlers, timers and client calls take
  it; nothing blocks on I/O to a peer while holding it.
* A scheduler with two threads per node runs heartbeats and election timers; an election epoch
  makes timer tasks that were cancelled too late harmless.
* `apply` runs on one apply thread per node (`raft-apply-<id>`), in log order, **without** the
  lock (D16). A slow `apply` (or a slow `open` of a catalog provider) delays the entries after it
  and the reads waiting for them, not heartbeats and votes. The applied index moves only after the
  state machine holds the entry; waiting reads are completed by the apply thread, not polled.
* `prepare` of a `LeaderPreparation` state machine (under the lock) and its `apply` (on the apply
  thread) are kept apart by the state machine's monitor. A `prepare` that meets a running `apply`
  of the same state machine waits for it while holding the lock, so such state machines keep
  `apply` short; the catalog and the value issuer do.
* Snapshots are serialised and written on a separate single-thread executor; the state is
  captured on the apply thread between two entries (copy-on-write).
* The leader's own fsync runs in the background; peer RPCs are asynchronous
  (`CompletableFuture`).

## 8.4 Inversion of control and extension points

| Extension point | Default | Replace by |
|---|---|---|
| `StateMachine` | `KeyValueStateMachine` | a `StateMachine` bean (required for a real application) |
| Named state machines | none | `StateMachineRegistration` beans |
| Catalog providers | none (no catalog) | `StateMachineProvider` beans |
| `RaftStorage` | WAL | `raft.storage.type`, or a custom implementation in code |
| `RaftTransportFactory` | gRPC with timeouts | a bean of that type (Netty, Hadoop RPC, custom) |
| `TokenVerifier` | Keycloak | a bean of that type (other identity provider) |
| `ShardingStrategyFactory` | `RendezvousHash` | a bean of that type, or `ShardingStrategyFactory.named(class)` |
| `LeaderValueSource` | system clock, `SecureRandom` | injected for tests |
| `MonotonicClock` (leader contact, lease, stickiness) | `System.nanoTime()` | a `MonotonicClock` bean, or the `RaftNode` constructor (tests move it by hand) |
| Random source of the election timeout | `java.util.Random` | the `RaftNode` constructor (tests fix the draw) |
| `IssueListener` | Micrometer counters | another listener |

No Raft class uses `@Component` or `@Autowired`; all of them can be built by hand, which is what
the tests do.

## 8.5 Configuration

| Property | Default | Meaning |
|---|---|---|
| `node.id`, `node.port` | required | Identity and gRPC port of this node |
| `peer.<id>=host:port` | required | Initial voting members (including this node) |
| `data.dir` | required | Log, snapshots, storage metadata |
| `raft.storage.type` | `wal` | `wal`, `bdb` or `memory` |
| `node.learner` / `node.witness` | false | Start as learner / run as witness |
| `snapshot.threshold`, `snapshot.chunk.size` | 100, 1 MB | Compaction and transfer |
| `witness.log.retain` | 10000 | Entries a witness keeps |
| `overload.max.pending.writes` / `.reads` | 5000 | Admission limits, 0 = off |
| `heartbeat.interval.ms`, `election.timeout.min.ms`, `election.timeout.max.ms` | 50, 150, 300 | Election timing (D17); min at least twice the heartbeat, max not below min; the same on every server |
| `rpc.timeout.request.vote.ms`, `.append.entries.ms`, `.install.snapshot.ms`, `.pre.vote.ms` | built-in | Per-RPC timeouts |
| `tls.enabled`, `tls.mtls.enabled`, `tls.cert.path`, `tls.key.path`, `tls.ca.path`, `tls.reload.interval.seconds` | off, 30 s | Transport security |
| `auth.keycloak.enabled`, `.issuer`, `.jwks.uri`, `.audience`, `.client.id`; `auth.role.read/write/admin` | off; `raft-read`, `raft-write`, `raft-admin` | Client channel authorisation |
| `metrics.port` | none | Metrics and health endpoint |
| System properties `raft.config.path`, `raft.cli.enabled` | – , true | Bootstrap |

## 8.6 Security

| Threat | Measure |
|---|---|
| Eavesdropping, tampering between nodes | TLS on every channel, including the metrics endpoint |
| A foreign process acting as a node | mTLS; the sender id in every peer RPC must equal the certificate's CN, otherwise `PERMISSION_DENIED` |
| Unauthorised clients | Keycloak bearer token, verified offline; one role per RPC (`raft-read` for Query, `raft-write` for Submit, `raft-admin` for everything else, including RPCs added later) |
| Keycloak outage | Verification needs only the cached realm keys; Keycloak is not on the command path. Price: a revoked token stays valid until it expires, so tokens must be short-lived |
| Expiring certificates | Files are re-read every `tls.reload.interval.seconds`; a new pair takes effect only if it parses and key and certificate match; CA rollover by bundling both authorities |
| Misconfiguration | Warnings at start when authorisation is off or tokens are required without TLS |

## 8.7 Observability

* **Metrics**: about 40 Micrometer meters under `raft.*` (elections, votes, step-downs, replication,
  snapshots, client submits, duplicates, overload, follower reads, catalog entries by status, TLS
  expiry and reloads, per-peer match index and last acknowledgement) plus
  `fbtberger.nondeterminism.*`. Tags never carry unbounded values such as names. Published to
  Prometheus (`/metrics`) and JMX. Full list: *Architecture* §11.
* **Health**: `/health` (liveness, the process answers), `/ready` (readiness: a leader is known and
  the node is caught up). A witness is never *serving*.
* **JMX**: `RaftNodeMXBean` with role, term, commit index, members and the operations
  `triggerSnapshot` and `transferLeadership`.
* **Logging**: SLF4J, Logback; repeated peer failures are logged with throttling, the replication
  status every 10 s.

## 8.8 Error handling

| Situation | Answer |
|---|---|
| Not the leader | `NotLeaderException` / `leader_hint`; the client follows it |
| Unknown state machine name | `UnknownStateMachineException`, nothing appended |
| Retired or frozen name | `StateMachineClosedException` with reason and redirect; over gRPC `closed_reason`, `redirect` |
| Overload | `overloaded=true`, `retry_after_ms` |
| Stale session sequence | `StaleClientRequestException` |
| Token missing or invalid / role missing | `UNAUTHENTICATED` / `PERMISSION_DENIED` |
| Value issuer refuses | `ValueIssueException` with the `IssueResult` status |
| Client gives up | `RaftClientException` with `closed()`, `overloaded()` and the cause |

## 8.9 Compatibility and upgrades

Rolling upgrades are supported: snapshot and log formats are backwards compatible, a new field is
optional. The rule for features that change how the log is interpreted (sessions, named state
machines, catalog): upgrade **every server** first, then the clients that use the feature.
Snapshots (D19): the stream to a follower and the container sections keep the old layout whenever
it fits, so mixed versions exchange everything they could before. `WalStorage` writes its snapshot
file in version 2 from 1.6 on; a server that has taken a snapshot since cannot go back to an older
release without deleting its data directory (it then catches up from the leader).

## 8.10 Testing and quality assurance

| Kind | Examples |
|---|---|
| Contract tests | `RaftStorageContract` for every storage, `StateMachineCowContract` |
| Cluster tests in-process | `ThreeNodeClusterTest`, `MultiTransportClusterTest`, `WitnessClusterTest`, `FollowerReadTest`, `StateMachineMoveTest` |
| Fault injection | `ChaosTest` (partitions), `RetryAcrossLeaderChangeTest`, `LeaderCatchesUpWipedPeerViaSnapshotTest`, `ElectionFixesTest` |
| Regression tests from reviews | `ReviewDefectsRegressionTest`, `ReadProofTransferAndWalRegressionTest` |
| Deployment | `ComposeDeploymentTest` checks the Compose files against the code; `LicenseHeaderTest` |
| Benchmarks | JMH `RaftBenchmark`, `StorageBenchmark` |
| Gates | JaCoCo coverage ratchet in `check`; PIT mutation ratchet; Spotless (google-java-format) |
| Load and demos | `fbtberger-raftload` against a real cluster |

<div class="pagebreak"></div>

# 9 Architecture decisions

| # | Decision | Reason | Consequence |
|---|---|---|---|
| D1 | Replicate the **log**, not the database; each node applies to its own store | Any store can be used, also mixed in one group; no dependency on database replication | The state machine must be deterministic (§8.1) |
| D2 | Own Raft implementation instead of an existing library | Full control over correctness fixes, features (witness, catalog, issuer) and documentation | Maintenance stays with fbt Berger; mitigated by tests and the close match with the papers |
| D3 | Segmented **WAL** is the default log storage; the Raft log always stays a WAL even when the application uses Berkeley DB | Plain files, simple recovery, no dependency for the default case | Berkeley DB measured faster in recovery; stays selectable |
| D4 | Non-deterministic values are fixed **on the leader** and written to the log; fields declared by Protobuf annotations | Determinism without application code; never a value issued twice across leader changes | One extra log entry and round trip per command that needs values |
| D5 | A lagging clock of a new leader holds timestamps at the last issued value until it catches up | Monotonic time without shifting or slewing | Several commands can carry the same timestamp for a while |
| D6 | **No business rejections in `apply`**; checks before the log | Every server must reach the same result; error messages belong to the business layer | The business layer loads the current object before submitting |
| D7 | One state machine per domain; named state machines; routing by entry kind and name, not by content | No reserved byte prefixes, independent snapshots | Same names required on every server |
| D8 | Exactly-once via replicated sessions decided at apply time | Only at apply time is a duplicate certain | A duplicate occupies a log entry |
| D9 | Witness instead of a third data node where hardware is scarce | Same fault tolerance, state stored twice | Witness campaigns only to carry entries across |
| D10 | Keycloak tokens verified offline | Identity provider not on the command path | Revocation takes effect at token expiry |
| D11 | Sharding strategy exchangeable, default rendezvous hashing; lives in Raftwerk in its own artifact | No table to replicate; front-ends route without the consensus library | Changing the strategy means moving keys |
| D12 | (Raftzeit) The tenant / shard unit is the individual user (Raftzeit) | An organisation is too large a unit | Many small state machines; catalog and move by log entries |
| D13 | (Applications) Eventually consistent between groups; retries in batch jobs, not inline | Groups stay independent; no distributed transactions | Applications show and reconcile pending deliveries |
| D14 | Spring wiring by `@Bean` only, `@ConditionalOnMissingBean` for extension points | Classes stay framework-free and testable by hand | Wiring lives in one place per module |
| D15 | Role-dependent behaviour of `RaftNode` by the **State pattern** (`FollowerState`, `CandidateState`, `LeaderState`), one shared lock kept in the context | Removes the `role == LEADER` checks spread over the class; leader-only state cannot outlive its term; smaller, reviewable classes | Role classes are package-private and reach into the context's fields; a transition is only legal through `RaftNode` |
| D16 | Committed entries are applied on **one apply thread per node, without the Raft lock**; the applied index moves after the state machine holds the entry and wakes waiting reads | A slow `apply` (database transaction) must not delay heartbeats and votes and cause elections; reads waiting for an index are told instead of polling | Snapshot capture and restore move to the apply thread too; tests that drive RPC handlers by hand wait for the apply thread; preparing state machines are kept apart from their `apply` by their monitor |
| D17 | Heartbeat interval and election timeout range are **configuration** (`ElectionTiming`), the clock and random source of the election are **injected** (`MonotonicClock`, `RandomGenerator`) | The paper's 50/150/300 ms fit a LAN, not WireGuard links between data centres or Raspberry Pis; tests decide lease expiry and timeout draws without sleeping | Every server of a group must use the same values; a wrong pair is refused at start (min < 2 x heartbeat, max < min) |
| D18 | The concerns of `RaftNode` that do not depend on the role live in **components** (`Membership`, `CommandIntake`, `ReadPath`, `Applier`, `SnapshotKeeper`); the node keeps state, lock, transitions and the public API | One class per concern can be read and reviewed on its own; the public API stays stable for applications | Components reach into the node's package-private fields like the role objects; the node's public methods are thin delegates |
| D19 | Snapshot lengths are **8 bytes** where 4 do not suffice: stream format 2 to followers, version 2 of the `WalStorage` snapshot file, a marked 8-byte length for a container section. The old layouts are still read, and still written on the wire where they fit | The 31-bit length word limited a payload to 2 GiB, and a leader silently could not send a larger one; the stream needed a way to say which layout follows | A follower before 1.6 refuses a snapshot above 2 GiB; a node that wrote a version 2 snapshot file cannot be downgraded with its data directory |
| D20 | The **public API** of `RaftNode` holds what applications use: the exceptions are top-level classes of `com.fbtberger.raft`, the peer RPCs go through `peerRpcHandler()`. Done in two steps: first the old names (`RaftNode.NotLeaderException` & co., `RaftNode` as `RaftRpcHandler`) stay as deprecated aliases and the node keeps throwing the alias types, so `catch` of either name sees every refusal; they are removed once Raftzeit and Raftspiel use the new names | A client of the node saw `handleAppendEntries` beside `submitCommand` and had to name the node to catch its errors; nested exceptions tie every client to the class that throws them | Until the second step the old names compile with removal warnings; the top-level exceptions are not final while their aliases extend them |

<div class="pagebreak"></div>

# 10 Quality requirements

| Scenario | Stimulus | Expected response |
|---|---|---|
| Leader crash | The leader process is killed under load | A new leader within roughly 150 to 300 ms after the timeout; acknowledged commands are kept; clients retry and duplicates are not applied |
| Partitioned follower returns | A follower was cut off and has a higher term attempt pending | PreVote fails, the leader stays, the follower catches up |
| Disk of the leader slow | fsync takes longer than replication | Followers form the majority; the leader counts itself only after its fsync |
| Wiped follower | A follower loses its data directory | It is caught up by snapshot and log |
| Overload | Clients send more than followers can store | Leader refuses beyond the limit; clients back off; no unbounded queue |
| Certificate renewal | New certificate files are written | Taken into use for new connections within the reload interval, no restart |
| Keycloak down | Identity provider unreachable | Clients with valid tokens keep working |
| Data node lost in 2+1 | One data node fails, the witness holds the last committed entry | The witness campaigns and hands the entry and the lead to the surviving data node |
| Backup | Nightly copy | A learner is stopped and copied; the group is not affected |
| Scale out | A second group is added | New keys are hashed across both groups; existing keys move only by explicit moves |

<div class="pagebreak"></div>

# 11 Risks and technical debt

| Risk / debt | Assessment | Mitigation |
|---|---|---|
| `LeaderState` is still a large class (about 1,200 lines); `RaftNode` (about 1,900) and its components share one lock and the node's fields | Split by role since D15 and by concern since D18; the parts still share one lock and the log | Section-by-section tests (`RoleStateTest` for the transitions); comments name the paper section |
| A slow `apply` or catalog `open` | Since D16 it no longer holds the node lock and cannot cause elections, but it delays every later entry, the client answers and the reads waiting for them; for a `LeaderPreparation` state machine it also delays `prepare`, which holds the lock | Keep `apply` short; prepare expensive resources ahead (spare databases); `raft.node.commit.index` minus `raft.node.last.applied` shows the backlog |
| Lease reads depend on clocks | Large drift could break linearizability of `LEASE` | `READ_INDEX` is the default; NTP required |
| Revoked tokens valid until expiry | Accepted for availability | Short token lifetimes |
| Session table bound 4,096 clients | A retry can lose protection if more clients are active meanwhile | Bound is a constant to stay deterministic; documented |
| Large snapshots (no format limit since D19) | A payload of many GiB takes long to send at one chunk per heartbeat, and a follower before 1.6 cannot take one above 2 GiB | Shard into groups or several named state machines; upgrade every server before a state grows past 2 GiB |
| Witness/learner role is a node property, not part of the configuration | Other nodes learn it only from a refused `TimeoutNow` | Documented; deploy as 2+1 |
| Moves between groups are not atomic | A stopped mover leaves `FROZEN` / `IMPORTING` | Every step can be continued or undone; statuses are visible |
| Netty and Hadoop RPC transports are not in the default wiring | Less exercised in production than gRPC | Covered by `MultiTransportClusterTest` |
| Small maintainer team | Bus factor | Documentation, tests, open code under Apache-2.0 |

<div class="pagebreak"></div>

# 12 Glossary

| Term | Meaning |
|---|---|
| Group | A set of Raftwerk nodes that share one log (one Raft cluster) |
| Leader / follower / candidate | Raft roles; only the leader accepts commands |
| Learner | Replica without a vote, excluded from every majority |
| Witness | Voting member with a log and no state |
| Term | Logical election period; at most one leader per term |
| Commit index | Highest entry stored on a majority |
| Apply | Executing a committed entry on a state machine |
| No-op | Empty entry a new leader appends to commit entries of earlier terms |
| PreVote | Election round that does not raise the term |
| ReadIndex | Read that waits for a leadership confirmation and the commit index |
| Lease | Period in which the leader may answer reads without a round trip |
| Session | Client id and sequence numbers that make retries exactly-once |
| Named state machine | A state machine addressed by name in a log entry |
| Catalog (`raft.catalog`) | Replicated list of state machines registered at run time |
| Value issuer (`fbt.values`) | State machine that issues timestamps, UUIDs, random and sequence numbers |
| Snapshot section | The part of a snapshot that belongs to one named state machine |
| Sharding strategy | Function from a key (a user) to a group |
| Joint consensus | Two-phase membership change with separate majorities |

<div class="pagebreak"></div>

# Appendix A – gRPC services

**`RaftService`** (peers, `raft.proto`): `RequestVote`, `PreVote`, `AppendEntries`,
`InstallSnapshot`, `TimeoutNow`, `ReadIndex`.

**`RaftClientService`** (clients, `client.proto`):

| RPC | Role | Purpose |
|---|---|---|
| `Submit` | `raft-write` | Command to the application (empty name) or a named state machine, with session tag |
| `Query` | `raft-read` | Read; `lease` and `allow_follower` select the read path |
| `AddServer`, `RemoveServer` | `raft-admin` | Single-server membership change |
| `AddLearner`, `PromoteLearner`, `RemoveLearner` | `raft-admin` | Learners |
| `TransferLeadership` | `raft-admin` | Graceful handover |

**`raft.catalog`** commands (`catalog.proto`), submitted as named commands: `Register`, `Retire`,
`Freeze`, `Unfreeze`, `BeginImport`, `ImportChunk`, `FinishImport`, `AbortImport`; queries:
listing and `Export`.

**`fbt.values`** (`fbtberger/nondeterminism.proto`): `IssueCommand` → `IssueResult`.

# Appendix B – Related documents

| Document | Location |
|---|---|
| Start Here – six steps to a Raftwerk application | `docs/start-here.pdf` |
| Developer Cheatsheet | `docs/cheatsheet.pdf` |
| Architecture notes, feature by feature | `docs/architecture.pdf` |
| Specification: non-deterministic values | `docs/nondeterminism/nondeterminism-spec.md` |
| Compose deployment | `deploy/compose/README.md` |
| Raft paper and dissertation | raft.github.io |

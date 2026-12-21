---
title: "Raftwerk Developer Cheatsheet"
author: "Felix Berger"
date: "June 2026"
geometry: margin=2cm
fontsize: 10pt
header-includes:
  - \usepackage{float}
  - \floatplacement{figure}{H}
  - \pagestyle{empty}
  - \setlength{\parindent}{0pt}
  - \setlength{\parskip}{4pt}
---

## Quick Start

```java
./gradlew build

java -jar build/libs/fbtberger-raft-1.0.0-all.jar \
  config/node1.properties
```

## Configuration (.properties)

```properties
node.id=node1
node.port=9091
data.dir=/var/raft/node1
peer.node1=host1:9091
peer.node2=host2:9092
peer.node3=host3:9093

snapshot.threshold=100
snapshot.chunk.size=1048576
metrics.port=0

heartbeat.interval.ms=50
election.timeout.min.ms=150
election.timeout.max.ms=300

rpc.timeout.request.vote.ms=1000
rpc.timeout.append.entries.ms=2000
rpc.timeout.install.snapshot.ms=30000
rpc.timeout.pre.vote.ms=1000
```

## Custom State Machine

```java
public class MyStateMachine
    implements StateMachine {

  @Override
  public byte[] apply(byte[] command) {
    return "OK".getBytes();
  }

  @Override
  public byte[] takeSnapshot() {
    return serialize(state);
  }

  @Override
  public void restoreSnapshot(byte[] data) {
    state = deserialize(data);
  }

  // Optional COW override for large state:
  @Override
  public Supplier<byte[]> prepareCowSnapshot() {
    var copy = shallowCopy(state); // fast
    return () -> serialize(copy);  // lazy
  }

  // Optional streaming overrides: no array
  // of the whole state, ever.
  @Override
  public SnapshotWriter prepareSnapshotWriter() {
    var copy = shallowCopy(state);
    return out -> writeTo(copy, out);
  }

  @Override
  public void restoreSnapshot(InputStream in)
      throws IOException {
    state = readFrom(in);
  }
}
```

Register as a Spring bean:

```java
@Bean
public StateMachine stateMachine() {
  return new MyStateMachine();
}
```

## Submitting Commands

**In-process (server-side):**

```java
RaftNode node = ctx.getBean(RaftNode.class);

CompletableFuture<byte[]> f =
    node.submitCommand(cmd);
byte[] result = f.get(2, SECONDS);
```

**Over gRPC (client-side):**

```java
RaftClient client = new RaftClient(
    Map.of("n1","host1:9091",
           "n2","host2:9092",
           "n3","host3:9093"));
byte[] result = client.submit(cmd);
```

**Exactly once (§8):** `RaftClient` tags every command with its own
`clientId` and a sequence number and keeps the tag across retries, so a
retried command is applied once. In-process, pass the tag yourself:

```java
node.submitCommand(cmd, "client-a",
    /*sequence*/ 7, /*acked*/ 6);
```

## Client Authorisation (Keycloak)

Node `.properties`:

```properties
auth.keycloak.enabled=true
auth.keycloak.issuer=https://kc/realms/raft
```

Roles: `Query` needs `raft-read`, `Submit` needs `raft-write`,
everything else `raft-admin`. Client:

```java
var token = new KeycloakTokenSupplier(
    "https://kc/realms/raft",
    "raft-web", clientSecret);
var client = new RaftClient(
    addresses, tlsConfig, token);
```

## Leadership Transfer (new)

```java
node.transferLeadership("n2")
    .get(1, SECONDS);
```

Leader stops accepting commands, catches up the target, sends TimeoutNow. Aborts automatically on timeout.

## Linearizable Reads

**ReadIndex** (one heartbeat round-trip):

```java
node.readIndex().get(1, SECONDS);
String v = stateMachine.get("key");
```

**Lease-based** (zero RTT if lease valid):

```java
node.leaseRead().get(1, SECONDS);
String v = stateMachine.get("key");
```

`leaseRead()` serves instantly if majority acked within election timeout; falls back to `readIndex()` otherwise. Assumes bounded clock skew.

**Follower reads** (linearizable, served off the leader):

```java
client.query(q, timeout,
    ReadMode.FOLLOWER);
node.queryAnyRole(q);   // in-process
```

## Cluster Reconfiguration

**Single-step** (one server at a time):

```java
node.addServer("n4", "host4:9094")
    .get(2, SECONDS);

node.removeServer("n4")
    .get(2, SECONDS);
```

**Joint consensus** (arbitrary changes):

```java
node.setConfiguration(Map.of(
    "n1","host1:9091",
    "n2","host2:9092",
    "n5","host5:9095"))
    .get(5, SECONDS);
```

Two-phase: C\_old,new (separate majorities) then auto-commits C\_new. Rejected until leader's no-op commits (errata fix).

## Transport Layer

**Switch transport** (instead of default gRPC):

```java
@Bean
public RaftTransportFactory transportFactory() {
  return new NettyTransportFactory();
  // or: new HadoopTransportFactory();
}
```

**Custom transport** -- implement `RaftTransport`:

```java
public class MyTransport
    implements RaftTransport {

  CompletableFuture<RequestVoteResponse>
    requestVote(RequestVoteRequest req);
  CompletableFuture<AppendEntriesResponse>
    appendEntries(AppendEntriesRequest req);
  CompletableFuture<InstallSnapshotResponse>
    installSnapshot(InstallSnapshotRequest r);
  CompletableFuture<PreVoteResponse>
    preVote(PreVoteRequest req);
  CompletableFuture<TimeoutNowResponse>
    timeoutNow(TimeoutNowRequest req);
  void close();
}
```

## Available Transports

| Transport | Protocol | Bean class |
|-----------|----------|------------|
| gRPC | HTTP/2 + protobuf | `GrpcTransportFactory` |
| Netty | TCP + len-delimited | `NettyTransportFactory` |
| Hadoop | WritableRpcEngine | `HadoopTransportFactory` |

All transports wrapped with `TimeoutTransport` automatically. gRPC and Netty support TLS/mTLS via `TlsConfig`.

## Storage Implementations

| Class | Durability | Use |
|-------|-----------|-----|
| `WalStorage` | Segmented WAL + CRC32 | Default |
| `BerkeleyDbStorage` | fsync | `-Draft.storage.type=bdb` |
| `InMemoryStorage` | None | Tests only |

```java
@Bean
public RaftStorage raftStorage(RaftConfig cfg) {
  return new WalStorage(cfg.dataDir().toFile());
  // or: new WalStorage(dir, 32*1024*1024)
  //     for 32 MB segment size
}
```

## Key Interfaces

| Interface | Purpose |
|-----------|---------|
| `StateMachine` | Your app logic (+ COW snapshot) |
| `ReadBarrier` | Linearizable read tracking |
| `RaftStorage` | Durable state |
| `RaftTransport` | Peer comms (5 RPCs) |
| `RaftTransportFactory` | Connection factory |
| `RaftRpcHandler` | Incoming RPCs |
| `RpcTimeouts` | Per-RPC timeouts |
| `TlsConfig` | TLS/mTLS settings |

## Node Lifecycle

```java
System.setProperty("raft.config.path",
    "config/node1.properties");
var ctx = new AnnotationConfigApplicationContext(
    RaftNodeConfiguration.class);
RaftNode node = ctx.getBean(RaftNode.class);
node.start();
ctx.close();

// Manual (tests)
RaftNode node = new RaftNode(
    config, storage, stateMachine,
    transportFactory, RaftMetrics.noop());
node.start();
node.shutdown();
```

## Testing

```java
RaftNode node = new RaftNode(cfg,
    new InMemoryStorage(),
    new KeyValueStateMachine(),
    addr -> null,
    RaftMetrics.noop());
node.start();

// In-process gRPC (multi-node)
RaftTransport t = new GrpcTransport(
    InProcessChannelBuilder
        .forName(addr).directExecutor()
        .build());
```

```
./gradlew test
./gradlew jacocoTestReport
```

## Logging

SLF4J + Logback. Config: `src/main/resources/logback-raftserver.xml`, named by
`RaftServer` itself. Not `logback.xml`: a library that ships one at the classpath
root silently overrides the logging configuration of every application embedding it

| Logger | Default level |
|--------|---------------|
| `com.fbtberger.raft` | INFO |
| `io.grpc` | WARN |
| `io.netty` | WARN |
| `com.sleepycat` | WARN |

## Proto RPCs (raft.proto)

| RPC | Direction | Purpose |
|-----|-----------|---------|
| `RequestVote` | peer | Election |
| `PreVote` | peer | Pre-election |
| `AppendEntries` | leader | Replication |
| `InstallSnapshot` | leader | Catch-up |
| `TimeoutNow` | leader | Transfer |

Client RPCs: `Submit`, `AddServer`, `RemoveServer`

## Health Checks

```
curl http://localhost:10091/health  # liveness (always 200)
curl http://localhost:10091/ready   # readiness (200/503)
```

## JMX

MBean: `com.fbtberger.raft:type=RaftNode`

Attributes: role, term, commitIndex, clusterMembers, transferInProgress

Operations: triggerSnapshot(), transferLeadership(targetId)

All Micrometer metrics also published to JMX.

## Metrics (Prometheus + JMX)

```
curl http://localhost:10091/metrics
```

**Counters:** `raft.election.started`, `.won` | `raft.vote.granted` | `raft.stepdown` | `raft.entry.applied` | `raft.replication.sent`, `.success`, `.failure` | `raft.snapshot.taken`, `.installed`, `.chunk.sent`, `.chunk.received` | `raft.client.rejected`

**Timers:** `raft.rpc.append.entries`, `.request.vote`, `.install.snapshot` | `raft.client.submit`

**Gauges:** `raft.node.term`, `.commit.index`, `.last.applied`, `.role`, `.log.last.index`, `.snapshot.index` | `raft.cluster.size`

## Performance Tuning

| Parameter | Default | Effect |
|-----------|---------|--------|
| `snapshot.threshold` | 100 | Entries before auto-snapshot |
| `snapshot.chunk.size` | 1 MB | InstallSnapshot chunk size |
| `node.witness` | false | Vote, store log, no state |
| `witness.log.retain` | 10000 | Entries a witness keeps |
| `tls.reload.interval.seconds` | 30 | Check for renewed certificate |
| `overload.max.pending.writes` | 5000 | Uncommitted commands accepted |
| `overload.max.pending.reads` | 5000 | Waiting reads accepted |
| `rpc.timeout.*.ms` | 1-30s | Per-RPC timeout |
| `heartbeat.interval.ms` | 50 | Heartbeat frequency |
| `election.timeout.min.ms` / `.max.ms` | 150 / 300 | Election timeout range (min >= 2 x heartbeat) |
| `MAX_BATCH_BYTES` | 1 MB | Max AppendEntries size |
| `MAX_INFLIGHT_APPENDS` | 2 | Pipeline depth per peer |

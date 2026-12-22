/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft.nondeterminism;

import static org.assertj.core.api.Assertions.assertThat;

import com.fbtberger.raft.InMemoryStorage;
import com.fbtberger.raft.NotLeaderException;
import com.fbtberger.raft.RaftConfig;
import com.fbtberger.raft.RaftMetrics;
import com.fbtberger.raft.RaftNode;
import com.fbtberger.raft.ServerRole;
import com.fbtberger.raft.StateMachineRegistry;
import com.fbtberger.raft.nondeterminism.example.CreateOrder;
import com.fbtberger.raft.transport.GrpcTransport;
import com.fbtberger.raft.transport.GrpcTransportServer;
import com.fbtberger.raft.transport.RaftTransport;
import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Three real {@link RaftNode}s, talking through real gRPC stubs over gRPC's in-memory transport,
 * and the leader is killed in the middle.
 *
 * <p>What the loopback tests can only argue, this one has to survive: an election, a new leader
 * that was a follower a moment ago, a log replicated by Raft itself, and a node that comes back and
 * has to catch up. The question is always the same -- does every node count on from the last number
 * the log holds, and does time hold still rather than go back.
 */
class NondeterminismThreeNodeFailoverTest {

  private static final String ORDERS = "orders";
  private static final long T = 1_800_000_000_000L;

  @TempDir Path directory;

  /** node id -> address; the address doubles as the in-process server name. */
  private final Map<String, String> peers = new LinkedHashMap<>();

  private final Map<String, RaftNode> live = new ConcurrentHashMap<>();
  private final Map<String, Server> servers = new ConcurrentHashMap<>();
  private final Map<String, InMemoryStorage> storages = new ConcurrentHashMap<>();
  private final Map<String, ValueIssuerStateMachine> issuers = new ConcurrentHashMap<>();
  private final Map<String, RecordingStateMachine> applications = new ConcurrentHashMap<>();
  private final Map<String, AtomicLong> clocks = new ConcurrentHashMap<>();
  private final List<RaftTransport> transports = new CopyOnWriteArrayList<>();
  private final List<RaftNode> everStarted = new CopyOnWriteArrayList<>();

  private NondeterminismResolver resolver;

  @BeforeEach
  void startCluster() throws Exception {
    // Unique names per test instance: in-process server names are JVM-wide.
    String run = Long.toHexString(System.nanoTime());
    for (int i = 1; i <= 3; i++) {
      peers.put("n" + i, "failover-" + run + "-n" + i + ":" + (9300 + i));
    }
    for (String id : peers.keySet()) {
      clocks.put(id, new AtomicLong(T));
      storages.put(id, new InMemoryStorage());
      start(id);
    }
    await("a leader is elected", () -> leaderId() != null);
    resolver = new NondeterminismResolver(this::submitToLeader);
  }

  @AfterEach
  void stopCluster() {
    everStarted.forEach(RaftNode::shutdown);
    transports.forEach(RaftTransport::close);
    servers.values().forEach(Server::shutdownNow);
  }

  @Test
  void afterTheLeaderIsKilledTheNewLeaderCountsOnFromTheLog() throws Exception {
    List<CreateOrder> before = submitOrders(5);
    await(
        "all three nodes applied the first five",
        () -> issuers.values().stream().allMatch(issuer -> issuer.lastSequenceNumber(ORDERS) == 5));

    String oldLeader = leaderId();
    kill(oldLeader);
    await("a new leader is elected", () -> leaderId() != null);
    String newLeader = leaderId();
    List<CreateOrder> after = submitOrders(5);

    assertThat(newLeader).isNotEqualTo(oldLeader);
    assertThat(before).extracting(CreateOrder::getOrderId).containsExactly(1L, 2L, 3L, 4L, 5L);
    assertThat(after).extracting(CreateOrder::getOrderId).containsExactly(6L, 7L, 8L, 9L, 10L);
    assertNoValueWasIssuedTwice(before, after);
    awaitSurvivorsAgree(oldLeader, 10);
  }

  @Test
  void timeDoesNotGoBackWhenTheNewLeadersClockIsBehind() throws Exception {
    String oldLeader = leaderId();
    clocks.get(oldLeader).set(T + 10_000); // the leader's clock is ten seconds ahead of the others
    long issuedByOldLeader = submitOrders(1).get(0).getCreatedAt();
    await(
        "the followers applied it",
        () ->
            issuers.values().stream()
                .allMatch(issuer -> Long.valueOf(T + 10_000).equals(issuer.lastTimestampMillis())));

    kill(oldLeader);
    await("a new leader is elected", () -> leaderId() != null);
    long heldByNewLeader = submitOrders(1).get(0).getCreatedAt();
    clocks.values().forEach(clock -> clock.set(T + 20_000));
    long afterTheClockPassedIt = submitOrders(1).get(0).getCreatedAt();

    assertThat(issuedByOldLeader).isEqualTo(T + 10_000);
    assertThat(heldByNewLeader).as("the new leader's own clock says %d", T).isEqualTo(T + 10_000);
    assertThat(afterTheClockPassedIt).isEqualTo(T + 20_000);
  }

  @Test
  void aNodeThatComesBackCatchesUpToTheSameNumbers() throws Exception {
    submitOrders(3);
    String oldLeader = leaderId();
    kill(oldLeader);
    await("a new leader is elected", () -> leaderId() != null);
    submitOrders(4); // issued while the old leader is down

    // Same Raft storage, brand-new state machines: whatever it knows afterwards
    // it learned from its own log and from the new leader.
    start(oldLeader);
    await(
        "the returning node caught up",
        () ->
            issuers.get(oldLeader).lastSequenceNumber(ORDERS) == 7
                && applications.get(oldLeader).appliedSoFar().size() == 7);

    String survivor =
        live.keySet().stream().filter(id -> !id.equals(oldLeader)).findFirst().orElseThrow();
    assertThat(orderIds(oldLeader)).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
    assertThat(appliedBy(oldLeader)).isEqualTo(appliedBy(survivor));

    List<CreateOrder> next = submitOrders(1);
    assertThat(next.get(0).getOrderId()).isEqualTo(8);
  }

  // ── The cluster ──────────────────────────────────────────────────────────

  private void start(String id) throws Exception {
    RecordingStateMachine application = new RecordingStateMachine();
    AtomicLong clock = clocks.get(id);
    SecureRandom random = new SecureRandom();
    LeaderValueSource source =
        new LeaderValueSource() {
          @Override
          public long clockMillis() {
            return clock.get();
          }

          @Override
          public byte[] seed() {
            byte[] seed = new byte[SEED_BYTES];
            random.nextBytes(seed);
            return seed;
          }
        };
    ValueIssuerStateMachine issuer = new ValueIssuerStateMachine(source, IssueListener.NOOP);
    applications.put(id, application);
    issuers.put(id, issuer);

    // Two state machines side by side; Raft delivers each entry to the one it names.
    StateMachineRegistry stateMachines =
        new StateMachineRegistry(application, Map.of(ValueIssuerStateMachine.NAME, issuer));
    RaftNode node =
        new RaftNode(
            config(id),
            storages.get(id),
            stateMachines,
            address -> {
              GrpcTransport transport =
                  new GrpcTransport(
                      InProcessChannelBuilder.forName(address).directExecutor().build());
              transports.add(transport);
              return transport;
            },
            RaftMetrics.noop());
    servers.put(
        id,
        InProcessServerBuilder.forName(peers.get(id))
            .addService(new GrpcTransportServer.RaftServiceAdapter(node.peerRpcHandler()))
            .build()
            .start());
    everStarted.add(node);
    live.put(id, node);
    node.start();
  }

  /** Takes the node off the network and stops it, as a crash would. */
  private void kill(String id) throws InterruptedException {
    RaftNode node = live.remove(id);
    Server server = servers.remove(id);
    server.shutdownNow();
    node.shutdown();
    server.awaitTermination(5, TimeUnit.SECONDS);
  }

  private String leaderId() {
    return live.entrySet().stream()
        .filter(entry -> entry.getValue().role() == ServerRole.LEADER)
        .map(Map.Entry::getKey)
        .findFirst()
        .orElse(null);
  }

  /**
   * What a client library does: find the leader, submit, and try again if that node turns out not
   * to be the leader any more. A refusal appends nothing, so a retry here cannot use up a number.
   */
  private byte[] submitToLeader(String stateMachine, byte[] command) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (true) {
      String id = leaderId();
      if (id != null) {
        try {
          return live.get(id).submitCommand(stateMachine, command).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
          if (!(e.getCause() instanceof NotLeaderException)) {
            throw e;
          }
        }
      }
      assertThat(System.nanoTime()).as("a leader accepts the command").isLessThan(deadline);
      Thread.sleep(20);
    }
  }

  private RaftConfig config(String id) throws Exception {
    Properties properties = new Properties();
    properties.setProperty("node.id", id);
    properties.setProperty(
        "node.port", peers.get(id).substring(peers.get(id).lastIndexOf(':') + 1));
    properties.setProperty("data.dir", directory.resolve(id).toString());
    peers.forEach((peer, address) -> properties.setProperty("peer." + peer, address));
    properties.setProperty("snapshot.threshold", "1000");
    Path file = Files.createTempFile(directory, "raft-" + id + "-", ".properties");
    try (OutputStream out = Files.newOutputStream(file)) {
      properties.store(out, null);
    }
    return RaftConfig.load(file);
  }

  // ── Assertions ───────────────────────────────────────────────────────────

  private List<CreateOrder> submitOrders(int count) throws Exception {
    List<CreateOrder> orders = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      orders.add(
          CreateOrder.parseFrom(
              resolver.submit(CreateOrder.newBuilder().setCustomer("acme").build())));
    }
    return orders;
  }

  /** The commands a node's application applied, in a form that compares by content. */
  private List<ByteString> appliedBy(String id) {
    return applications.get(id).appliedSoFar().stream().map(ByteString::copyFrom).toList();
  }

  private List<Long> orderIds(String id) throws Exception {
    List<Long> ids = new ArrayList<>();
    for (byte[] command : applications.get(id).appliedSoFar()) {
      ids.add(CreateOrder.parseFrom(command).getOrderId());
    }
    return ids;
  }

  @SafeVarargs
  private static void assertNoValueWasIssuedTwice(List<CreateOrder>... batches) {
    Set<Long> ids = new HashSet<>();
    Set<String> uuids = new HashSet<>();
    int total = 0;
    for (List<CreateOrder> batch : batches) {
      for (CreateOrder order : batch) {
        ids.add(order.getOrderId());
        uuids.add(order.getCorrelationId());
        total++;
      }
    }
    assertThat(ids).hasSize(total);
    assertThat(uuids).hasSize(total);
  }

  /**
   * Both surviving nodes applied the same commands, byte for byte, and stand at the same number.
   */
  private void awaitSurvivorsAgree(String killed, int orders) throws Exception {
    List<String> survivors = peers.keySet().stream().filter(id -> !id.equals(killed)).toList();
    await(
        "both survivors applied all orders",
        () ->
            survivors.stream()
                .allMatch(id -> applications.get(id).appliedSoFar().size() == orders));
    assertThat(appliedBy(survivors.get(0))).isEqualTo(appliedBy(survivors.get(1)));
    for (String id : survivors) {
      assertThat(issuers.get(id).lastSequenceNumber(ORDERS)).isEqualTo(orders);
    }
  }

  private static void await(String what, BooleanSupplier condition) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as(what).isLessThan(deadline);
      Thread.sleep(20);
    }
  }
}

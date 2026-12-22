/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import com.fbtberger.raft.transport.GrpcTransport;
import com.fbtberger.raft.transport.GrpcTransportServer;
import com.fbtberger.raft.transport.RaftTransport;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A group of two data nodes and a witness moves to three other machines while it keeps accepting
 * writes: the way Raftzeit moves from the Pi cluster to Hetzner (raftzeit,
 * docs/hetzner-migration.md).
 *
 * <p>One server per step (§6): a new data node joins as a learner, catches up from the leader's
 * snapshot, is promoted, and an old data node is removed; then the second; then the new witness
 * joins as a voter (a witness cannot be a learner) and the old witness is removed. In the end the
 * old machines are switched off and the new group elects, writes and survives the loss of one of
 * its nodes on its own.
 */
class MembershipMoveTest {

  private static final AtomicInteger RUN = new AtomicInteger();

  /** Snapshot after every few entries, so the newcomers must be caught up by InstallSnapshot. */
  private static final int THRESHOLD = 5;

  private final Map<String, String> addresses = new LinkedHashMap<>();
  private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
  private final Map<String, KeyValueStateMachine> machines = new LinkedHashMap<>();
  private final Map<String, Server> servers = new LinkedHashMap<>();
  private final List<RaftTransport> transports = new ArrayList<>();
  private int run;

  @AfterEach
  void tearDown() {
    nodes.values().forEach(RaftNode::shutdown);
    transports.forEach(RaftTransport::close);
    servers.values().forEach(Server::shutdownNow);
  }

  @Test
  void aGroupMovesToNewMachinesOneServerAtATimeAndKeepsItsData() throws Exception {
    run = RUN.incrementAndGet();
    for (String id : List.of("pi-a", "pi-b", "pi-w")) {
      addresses.put(id, "move-" + run + "-" + id + ":1");
    }
    List<String> old = List.of("pi-a", "pi-b", "pi-w");
    for (String id : old) {
      start(id, old, Mode.VOTER, id.equals("pi-w"));
    }

    for (int i = 1; i <= 12; i++) {
      write("SET before" + i + " " + i);
    }

    // First data node: learner, promoted, one old data node out.
    join("hz-a", List.of("pi-a", "pi-b", "pi-w"));
    write("SET during1 1");
    promote("hz-a");
    remove("pi-a");
    write("SET during2 2");

    // Second data node. From here on the new machines hold the majority.
    join("hz-b", List.of("hz-a", "pi-b", "pi-w"));
    promote("hz-b");
    remove("pi-b");
    write("SET during3 3");

    // The witness: a voter straight away, started once the leader knows it.
    addresses.put("hz-w", "move-" + run + "-hz-w:1");
    change(leader -> leader.addServer("hz-w", address("hz-w")));
    start("hz-w", List.of("hz-a", "hz-b", "pi-w", "hz-w"), Mode.VOTER, true);
    remove("pi-w");
    write("SET after 4");

    for (String id : List.of("hz-a", "hz-b", "hz-w")) {
      Await.until(
          id + " knows the new group only",
          5_000,
          () ->
              nodes.get(id).currentConfiguration().keySet().equals(Set.of("hz-a", "hz-b", "hz-w"))
                  && nodes.get(id).currentLearners().isEmpty());
    }

    // The old machines go away. Everything written before, during and after is on both new data
    // nodes, and the new group carries on without them.
    for (String id : old) {
      stop(id);
    }
    write("SET alone 5");
    for (String id : List.of("hz-a", "hz-b")) {
      KeyValueStateMachine m = machines.get(id);
      Await.until(
          id + " holds every value",
          5_000,
          () ->
              "12".equals(m.get("before12"))
                  && "1".equals(m.get("before1"))
                  && "3".equals(m.get("during3"))
                  && "4".equals(m.get("after"))
                  && "5".equals(m.get("alone")));
    }
    assertEquals(
        null, machines.get("hz-w").get("before1"), "the new witness keeps no state either");

    // And it survives the loss of its leader: the other data node and the witness are a majority.
    String leader = leaderAmong(List.of("hz-a", "hz-b"));
    stop(leader);
    String survivor = leader.equals("hz-a") ? "hz-b" : "hz-a";
    Await.until(survivor + " leads", 10_000, () -> nodes.get(survivor).role() == ServerRole.LEADER);
    nodes
        .get(survivor)
        .submitCommand("SET last 6".getBytes(StandardCharsets.UTF_8))
        .get(3, TimeUnit.SECONDS);
    assertEquals("6", machines.get(survivor).get("last"));
    assertNotEquals(ServerRole.LEADER, nodes.get("hz-w").role());
  }

  // ---- steps -------------------------------------------------------------

  private void join(String id, List<String> voters) throws Exception {
    List<String> bootstrap = new ArrayList<>(voters);
    bootstrap.add(id);
    addresses.put(id, "move-" + run + "-" + id + ":1");
    start(id, bootstrap, Mode.LEARNER, false);
    change(leader -> leader.addLearner(id, address(id)));
  }

  /** Raftwerk refuses a promotion until the learner has caught up; the tool retries the same. */
  private void promote(String id) throws Exception {
    Await.until(
        id + " is promoted",
        10_000,
        () -> {
          try {
            nodes.get(leaderNow()).promoteLearner(id).get(1, TimeUnit.SECONDS);
            return true;
          } catch (Exception notYet) {
            return false;
          }
        });
  }

  private void remove(String id) throws Exception {
    change(leader -> leader.removeServer(id));
    Await.until(
        "a leader without " + id,
        10_000,
        () -> {
          String leader = leaderNow();
          return leader != null
              && !leader.equals(id)
              && !nodes.get(leader).currentConfiguration().containsKey(id);
        });
  }

  /** One configuration change through whoever leads, retried across a change of leader. */
  private void change(Function<RaftNode, CompletableFuture<byte[]>> step) throws Exception {
    Await.until(
        "the change commits",
        10_000,
        () -> {
          String leader = leaderNow();
          if (leader == null) {
            return false;
          }
          try {
            step.apply(nodes.get(leader)).get(2, TimeUnit.SECONDS);
            return true;
          } catch (Exception e) {
            return false;
          }
        });
  }

  private void write(String command) throws Exception {
    Await.until(
        "'" + command + "' commits",
        10_000,
        () -> {
          String leader = leaderNow();
          if (leader == null) {
            return false;
          }
          try {
            nodes
                .get(leader)
                .submitCommand(command.getBytes(StandardCharsets.UTF_8))
                .get(2, TimeUnit.SECONDS);
            return true;
          } catch (Exception e) {
            return false;
          }
        });
  }

  private String leaderNow() {
    for (Map.Entry<String, RaftNode> e : nodes.entrySet()) {
      if (e.getValue().role() == ServerRole.LEADER && !e.getValue().isWitness()) {
        return e.getKey();
      }
    }
    return null;
  }

  private String leaderAmong(List<String> ids) throws Exception {
    return Await.until(
        "one of " + ids + " leads",
        5_000,
        () -> {
          String leader = leaderNow();
          return leader != null && ids.contains(leader) ? leader : null;
        });
  }

  // ---- harness -----------------------------------------------------------

  private enum Mode {
    VOTER,
    LEARNER
  }

  private String address(String id) {
    return addresses.get(id);
  }

  private void start(String id, List<String> bootstrap, Mode mode, boolean witness)
      throws Exception {
    RaftConfig config = config(id, bootstrap, mode);
    if (witness) {
      config = config.asWitness(1_000);
    }
    KeyValueStateMachine machine = new KeyValueStateMachine();
    RaftNode node =
        new RaftNode(
            config,
            new InMemoryStorage(),
            new StateMachineRegistry(machine, Map.of()),
            target -> {
              GrpcTransport grpc =
                  new GrpcTransport(
                      InProcessChannelBuilder.forName(target).directExecutor().build());
              transports.add(grpc);
              return grpc;
            },
            RaftMetrics.noop());
    nodes.put(id, node);
    machines.put(id, machine);
    servers.put(
        id,
        InProcessServerBuilder.forName(address(id))
            .addService(new GrpcTransportServer.RaftServiceAdapter(node.peerRpcHandler()))
            .build()
            .start());
    node.start();
  }

  /** As a machine that is switched off: no more answers, no more messages. */
  private void stop(String id) {
    nodes.remove(id).shutdown();
    servers.remove(id).shutdownNow();
  }

  private RaftConfig config(String id, List<String> bootstrap, Mode mode) throws IOException {
    Properties props = new Properties();
    props.setProperty("node.id", id);
    props.setProperty("node.port", "1");
    props.setProperty("data.dir", "/tmp/raft-membership-move-unused/" + id);
    for (String peer : bootstrap) {
      props.setProperty("peer." + peer, address(peer));
    }
    if (mode == Mode.LEARNER) {
      props.setProperty("node.learner", "true");
    }
    props.setProperty("snapshot.threshold", Integer.toString(THRESHOLD));
    Path file = Files.createTempFile("raft-membership-move-", ".properties");
    try (OutputStream out = Files.newOutputStream(file)) {
      props.store(out, null);
    }
    return RaftConfig.load(file);
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import com.fbtberger.raft.transport.GrpcTransport;
import com.fbtberger.raft.transport.GrpcTransportServer;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A ONE-node group moves to another machine: the new node joins as a learner, is promoted, and the
 * old node removes itself. Both ends of this used to overflow the stack: a node outside a one-voter
 * configuration (the learner, and the old node after its removal) went from resetElectionTimer to
 * startElection and back without end. Traffic goes only from the old node to the new one.
 */
class OneVoterMoveTest {

  private static final AtomicInteger RUN = new AtomicInteger();

  @TempDir Path dir;

  private final List<RaftNode> nodes = new ArrayList<>();
  private final List<Server> servers = new ArrayList<>();
  private final List<GrpcTransport> transports = new ArrayList<>();

  @AfterEach
  void tearDown() {
    nodes.forEach(RaftNode::shutdown);
    transports.forEach(GrpcTransport::close);
    servers.forEach(Server::shutdownNow);
  }

  @Test
  void theOnlyNodeHandsTheGroupToANewOne() throws Exception {
    int run = RUN.incrementAndGet();
    String oldAddress = "one-voter-" + run + "-old:1";
    String newAddress = "one-voter-" + run + "-new:1";
    KeyValueStateMachine oldData = new KeyValueStateMachine();
    RaftNode old = start("old", Map.of("old", oldAddress), false, oldData, oldAddress, Set.of());
    Await.until("old leads", 5_000, () -> old.role() == ServerRole.LEADER);
    for (int i = 1; i <= 8; i++) {
      submit(old, "SET before" + i + " " + i);
    }

    KeyValueStateMachine newData = new KeyValueStateMachine();
    RaftNode next =
        start(
            "new",
            Map.of("old", oldAddress, "new", newAddress),
            true,
            newData,
            newAddress,
            Set.of(oldAddress));
    old.addLearner("new", newAddress).get(5, TimeUnit.SECONDS);
    submit(old, "SET during 1");
    Await.until("new caught up", 5_000, () -> "1".equals(newData.get("during")));
    Await.until(
        "new is promoted",
        10_000,
        () -> {
          try {
            old.promoteLearner("new").get(1, TimeUnit.SECONDS);
            return true;
          } catch (Exception notYet) {
            return false;
          }
        });

    old.removeServer("old").get(5, TimeUnit.SECONDS);
    Await.until(
        "new leads alone",
        10_000,
        () ->
            next.role() == ServerRole.LEADER
                && next.currentConfiguration().keySet().equals(Set.of("new")));
    assertNotEquals(ServerRole.LEADER, old.role());

    old.shutdown();
    submit(next, "SET after 2");
    assertEquals("1", newData.get("before1"));
    assertEquals("8", newData.get("before8"));
    assertEquals("2", newData.get("after"));
  }

  private RaftNode start(
      String id,
      Map<String, String> peers,
      boolean learner,
      KeyValueStateMachine machine,
      String listenOn,
      Set<String> unreachable)
      throws Exception {
    Properties props = new Properties();
    props.setProperty("node.id", id);
    props.setProperty("node.port", "1");
    props.setProperty("data.dir", dir.resolve(id).toString());
    peers.forEach((peer, address) -> props.setProperty("peer." + peer, address));
    if (learner) {
      props.setProperty("node.learner", "true");
    }
    props.setProperty("snapshot.threshold", "4");
    Path file = dir.resolve(id + ".properties");
    try (OutputStream out = Files.newOutputStream(file)) {
      props.store(out, null);
    }
    RaftNode node =
        new RaftNode(
            RaftConfig.load(file),
            new InMemoryStorage(),
            new StateMachineRegistry(machine, Map.of()),
            target -> {
              String name = unreachable.contains(target) ? "nowhere-" + target : target;
              GrpcTransport grpc =
                  new GrpcTransport(InProcessChannelBuilder.forName(name).directExecutor().build());
              transports.add(grpc);
              return grpc;
            },
            RaftMetrics.noop());
    nodes.add(node);
    servers.add(
        InProcessServerBuilder.forName(listenOn)
            .addService(new GrpcTransportServer.RaftServiceAdapter(node.peerRpcHandler()))
            .build()
            .start());
    node.start();
    return node;
  }

  private static void submit(RaftNode leader, String command) throws Exception {
    leader.submitCommand(command.getBytes(StandardCharsets.UTF_8)).get(5, TimeUnit.SECONDS);
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.*;

import com.fbtberger.raft.client.proto.AddServerRequest;
import com.fbtberger.raft.client.proto.QueryRequest;
import com.fbtberger.raft.client.proto.QueryResponse;
import com.fbtberger.raft.client.proto.RaftClientServiceGrpc;
import com.fbtberger.raft.client.proto.ReconfigurationResponse;
import com.fbtberger.raft.client.proto.RemoveServerRequest;
import com.fbtberger.raft.client.proto.SubmitRequest;
import com.fbtberger.raft.client.proto.SubmitResponse;
import com.fbtberger.raft.transport.GrpcTransport;
import com.fbtberger.raft.transport.GrpcTransportServer;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RaftClientGrpcServiceTest {

  private static final String SERVER_NAME = "client-test-server";

  private RaftNode node;
  private Server grpcServer;
  private ManagedChannel channel;
  private RaftClientServiceGrpc.RaftClientServiceBlockingStub clientStub;

  @BeforeEach
  void setUp() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    java.util.Properties props = new java.util.Properties();
    props.setProperty("node.id", "n1");
    props.setProperty("node.port", "9091");
    props.setProperty("data.dir", "/tmp/raft-client-test");
    props.setProperty("peer.n1", SERVER_NAME);
    props.setProperty("snapshot.threshold", "100");
    java.nio.file.Path tmp = java.nio.file.Files.createTempFile("raft-client-", ".properties");
    try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    RaftConfig config = RaftConfig.load(tmp);

    node =
        new RaftNode(
            config,
            store,
            new KeyValueStateMachine(),
            addr ->
                new GrpcTransport(InProcessChannelBuilder.forName(addr).directExecutor().build()),
            RaftMetrics.noop());

    RaftClientGrpcService clientService = new RaftClientGrpcService(node);
    grpcServer =
        InProcessServerBuilder.forName(SERVER_NAME)
            .directExecutor()
            .addService(new GrpcTransportServer.RaftServiceAdapter(node.peerRpcHandler()))
            .addService(clientService)
            .build()
            .start();

    node.start();
    long deadline = System.currentTimeMillis() + 1_000;
    while (node.role() != ServerRole.LEADER && System.currentTimeMillis() < deadline) {
      Thread.sleep(10);
    }

    channel = InProcessChannelBuilder.forName(SERVER_NAME).directExecutor().build();
    clientStub = RaftClientServiceGrpc.newBlockingStub(channel);
  }

  @AfterEach
  void tearDown() {
    node.shutdown();
    channel.shutdownNow();
    grpcServer.shutdown();
  }

  @Test
  void submitCommandSucceeds() {
    SubmitResponse resp =
        clientStub.submit(
            SubmitRequest.newBuilder().setCommand(ByteString.copyFromUtf8("SET x 42")).build());
    assertTrue(resp.getSuccess());
    assertEquals("OK", resp.getResult().toStringUtf8());
  }

  @Test
  void aSubmitRepeatedUnderTheSameSessionTagIsCommittedTwiceAndAppliedOnce() {
    SubmitRequest tagged =
        SubmitRequest.newBuilder()
            .setCommand(ByteString.copyFromUtf8("SET x 42"))
            .setClientId("client-a")
            .setSequence(1)
            .build();
    double before = node.metrics().registry().get("raft.client.duplicate").counter().count();

    SubmitResponse first = clientStub.submit(tagged);
    SubmitResponse retry = clientStub.submit(tagged);

    assertTrue(first.getSuccess());
    assertTrue(retry.getSuccess());
    assertEquals(first.getResult(), retry.getResult());
    assertEquals(1, node.clientSessionCount());
    assertEquals(
        before + 1, node.metrics().registry().get("raft.client.duplicate").counter().count());
  }

  @Test
  void aSubmitWithAnAcknowledgedSequenceFailsWithAReason() {
    clientStub.submit(
        SubmitRequest.newBuilder()
            .setCommand(ByteString.copyFromUtf8("SET x 1"))
            .setClientId("client-a")
            .setSequence(1)
            .build());
    clientStub.submit(
        SubmitRequest.newBuilder()
            .setCommand(ByteString.copyFromUtf8("SET x 2"))
            .setClientId("client-a")
            .setSequence(2)
            .setAckedSequence(1)
            .build());

    SubmitResponse stale =
        clientStub.submit(
            SubmitRequest.newBuilder()
                .setCommand(ByteString.copyFromUtf8("SET x 1"))
                .setClientId("client-a")
                .setSequence(1)
                .build());

    assertFalse(stale.getSuccess());
    assertTrue(stale.getError().contains("already acknowledged"), stale.getError());
  }

  @Test
  void queryReadsBackWhatWasJustCommitted() {
    clientStub.submit(
        SubmitRequest.newBuilder().setCommand(ByteString.copyFromUtf8("SET x 42")).build());

    QueryResponse resp =
        clientStub.query(
            QueryRequest.newBuilder().setQuery(ByteString.copyFromUtf8("GET x")).build());

    // The ReadIndex barrier is what makes this an assertion rather than a race:
    // the query cannot be answered before everything committed ahead of it has
    // been applied.
    assertTrue(resp.getSuccess());
    assertEquals("42", resp.getResult().toStringUtf8());
  }

  @Test
  void queryForAMissingKeyIsAnAnswerNotAFailure() {
    QueryResponse resp =
        clientStub.query(
            QueryRequest.newBuilder()
                .setQuery(ByteString.copyFromUtf8("GET nothing-here"))
                .build());

    // success=false is reserved for "this node could not answer" -- a key that
    // is not in the store is a perfectly good answer from the state machine.
    assertTrue(resp.getSuccess());
    assertEquals("ERR no such key", resp.getResult().toStringUtf8());
  }

  @Test
  void queryOnAFollowerReturnsNotLeader() throws Exception {
    RaftConfig followerConfig =
        loadConfig(
            "qfollower",
            "19996",
            java.util.Map.of(
                "qfollower",
                "localhost:19996",
                "other1",
                "localhost:19995",
                "other2",
                "localhost:19994"));
    RaftNode follower =
        new RaftNode(
            followerConfig,
            new InMemoryStorage(),
            new KeyValueStateMachine(),
            addr -> null,
            RaftMetrics.noop());

    String followerServer = "query-follower-test-server";
    Server srv =
        InProcessServerBuilder.forName(followerServer)
            .directExecutor()
            .addService(new RaftClientGrpcService(follower))
            .build()
            .start();
    ManagedChannel ch = InProcessChannelBuilder.forName(followerServer).directExecutor().build();
    try {
      QueryResponse resp =
          RaftClientServiceGrpc.newBlockingStub(ch)
              .query(QueryRequest.newBuilder().setQuery(ByteString.copyFromUtf8("GET x")).build());

      // Reads are leader-only for the same reason writes are: a follower can be
      // arbitrarily behind, and a partitioned one need not know it was deposed.
      assertFalse(resp.getSuccess());
      assertEquals("not leader", resp.getError());
    } finally {
      follower.shutdown();
      ch.shutdownNow();
      srv.shutdown();
    }
  }

  @Test
  void submitToFollowerReturnsNotLeader() throws Exception {
    RaftConfig followerConfig =
        loadConfig(
            "follower",
            "19999",
            java.util.Map.of(
                "follower",
                "localhost:19999",
                "other1",
                "localhost:19998",
                "other2",
                "localhost:19997"));
    RaftNode follower =
        new RaftNode(
            followerConfig,
            new InMemoryStorage(),
            new KeyValueStateMachine(),
            addr -> null,
            RaftMetrics.noop());
    RaftClientGrpcService clientService = new RaftClientGrpcService(follower);

    String followerServer = "follower-test-server";
    Server srv =
        InProcessServerBuilder.forName(followerServer)
            .directExecutor()
            .addService(clientService)
            .build()
            .start();
    ManagedChannel ch = InProcessChannelBuilder.forName(followerServer).directExecutor().build();
    try {
      RaftClientServiceGrpc.RaftClientServiceBlockingStub stub =
          RaftClientServiceGrpc.newBlockingStub(ch);
      SubmitResponse resp =
          stub.submit(
              SubmitRequest.newBuilder().setCommand(ByteString.copyFromUtf8("SET x 1")).build());
      assertFalse(resp.getSuccess());
      assertEquals("not leader", resp.getError());
    } finally {
      follower.shutdown();
      ch.shutdownNow();
      srv.shutdown();
    }
  }

  @Test
  void addServerThenRemoveServer() {
    ReconfigurationResponse addResp =
        clientStub.addServer(
            AddServerRequest.newBuilder().setId("n2").setAddress("localhost:9092").build());
    assertTrue(addResp.getSuccess());
    assertTrue(node.currentConfiguration().containsKey("n2"));

    ReconfigurationResponse rmResp =
        clientStub.removeServer(RemoveServerRequest.newBuilder().setId("n2").build());
    assertTrue(rmResp.getSuccess());
    assertFalse(node.currentConfiguration().containsKey("n2"));
  }

  @Test
  void addDuplicateServerFails() {
    ReconfigurationResponse resp =
        clientStub.addServer(
            AddServerRequest.newBuilder().setId("n1").setAddress("localhost:9091").build());
    assertFalse(resp.getSuccess());
    assertNotNull(resp.getError());
  }

  @Test
  void removeNonMemberFails() {
    ReconfigurationResponse resp =
        clientStub.removeServer(RemoveServerRequest.newBuilder().setId("nobody").build());
    assertFalse(resp.getSuccess());
  }

  private static RaftConfig loadConfig(String id, String port, java.util.Map<String, String> peers)
      throws Exception {
    java.util.Properties props = new java.util.Properties();
    props.setProperty("node.id", id);
    props.setProperty("node.port", port);
    props.setProperty("data.dir", "/tmp/raft-test-" + id);
    props.setProperty("snapshot.threshold", "100");
    for (var e : peers.entrySet()) {
      props.setProperty("peer." + e.getKey(), e.getValue());
    }
    java.nio.file.Path tmp = java.nio.file.Files.createTempFile("raft-test-", ".properties");
    try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }
}

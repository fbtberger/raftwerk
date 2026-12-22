/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.transport.RaftRpcHandler;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The public API of the node (decision D20): the exceptions are top-level classes, the peer RPCs
 * have their own handler, and code written against the old names keeps working until they are
 * removed.
 */
class PublicApiTest {

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  @Test
  void aRefusalIsCaughtByTheNewNameAndByTheOldOne() {
    node = follower();

    ExecutionException refused =
        assertThrows(
            ExecutionException.class,
            () -> node.submitCommand(new byte[] {1}).get(2, TimeUnit.SECONDS));

    NotLeaderException notLeader = assertInstanceOf(NotLeaderException.class, refused.getCause());
    assertTrue(isOldName(notLeader), "code that catches RaftNode.NotLeaderException still sees it");
  }

  @SuppressWarnings("removal")
  private static boolean isOldName(RuntimeException e) {
    return e instanceof RaftNode.NotLeaderException;
  }

  @Test
  @SuppressWarnings("removal")
  void everyOldNameIsTheNewTypeUnderAnotherName() {
    assertInstanceOf(NotLeaderException.class, new RaftNode.NotLeaderException("n2"));
    assertInstanceOf(OverloadedException.class, new RaftNode.OverloadedException("commands", 3));
    assertInstanceOf(
        StaleClientRequestException.class, new RaftNode.StaleClientRequestException("c", 1));
    assertInstanceOf(FollowerReadException.class, new RaftNode.FollowerReadException("x"));
    assertInstanceOf(
        ConfigurationChangeException.class, new RaftNode.ConfigurationChangeException("x"));
    assertEquals("n2", new RaftNode.NotLeaderException("n2").leaderHint);
    assertEquals(
        OverloadedException.RETRY_AFTER_MS, new RaftNode.OverloadedException("x", 1).retryAfterMs);
  }

  @Test
  void theExceptionsSayWhatHappened() {
    assertEquals("not the leader; try n2", new NotLeaderException("n2").getMessage());
    assertEquals("not the leader", new NotLeaderException(null).getMessage());
    assertTrue(new OverloadedException("reads", 7).getMessage().contains("7 reads"));
    assertTrue(new StaleClientRequestException("c1", 4).getMessage().contains("client c1"));
  }

  @Test
  void peersReachTheNodeThroughItsOwnHandler() {
    node = follower();

    RaftRpcHandler handler = node.peerRpcHandler();

    assertNotSame(node, handler);
    assertSame(handler, node.peerRpcHandler());
    long term =
        node.peerRpcHandler()
            .handlePreVote(
                PreVoteRequest.newBuilder()
                    .setTerm(1)
                    .setCandidateId("n2")
                    .setLastLogIndex(0)
                    .setLastLogTerm(0)
                    .build())
            .getTerm();
    assertEquals(0, term);
    assertFalse(handler instanceof RaftNode);
  }

  private static RaftNode follower() {
    return new RaftNode(
        RaftConfig.of(
            "n1",
            9091,
            Path.of("/tmp/raft-api-unused"),
            Map.of("n1", "localhost:9091", "n2", "localhost:9092", "n3", "localhost:9093")),
        new InMemoryStorage(),
        StateMachineRegistry.of(new KeyValueStateMachine()),
        addr -> null,
        RaftMetrics.noop());
  }
}

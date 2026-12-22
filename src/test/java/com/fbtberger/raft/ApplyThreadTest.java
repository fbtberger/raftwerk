/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.RequestVoteRequest;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Committed entries are applied on a thread of their own, without the Raft lock: a state machine
 * that takes its time in {@code apply} must not hold up AppendEntries answers, votes and
 * heartbeats, and whoever waits for an index is told when it is reached.
 */
class ApplyThreadTest {

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  @Test
  void aSlowApplyHoldsUpNeitherAppendEntriesNorVotes() throws Exception {
    GatedStateMachine sm = new GatedStateMachine();
    node = new RaftNode(config("f1", true), new InMemoryStorage(), sm, addr -> null, noop());
    sm.node = node;

    assertTrue(node.peerRpcHandler().handleAppendEntries(batch(1, 3, 0, 3)).getSuccess());
    assertTrue(sm.entered.await(2, TimeUnit.SECONDS), "the apply thread takes the first entry");

    // The first apply is stuck. Before, it was stuck inside handleAppendEntries, under the
    // lock every other RPC needs; now the next AppendEntries and a vote go straight through.
    CompletableFuture<Boolean> next =
        CompletableFuture.supplyAsync(
            () -> node.peerRpcHandler().handleAppendEntries(batch(4, 5, 3, 5)).getSuccess());
    CompletableFuture<Long> vote =
        CompletableFuture.supplyAsync(
            () ->
                node.peerRpcHandler()
                    .handleRequestVote(
                        RequestVoteRequest.newBuilder()
                            .setTerm(1)
                            .setCandidateId("other1")
                            .setLastLogIndex(5)
                            .setLastLogTerm(1)
                            .build())
                    .getTerm());
    assertTrue(next.get(2, TimeUnit.SECONDS), "AppendEntries answered while an apply runs");
    assertEquals(1, vote.get(2, TimeUnit.SECONDS), "a vote answered while an apply runs");
    assertEquals(5, node.commitIndex());

    // And the applied index tells the truth meanwhile: entry 1 is not in the state yet.
    assertEquals(0, node.appliedIndex());
    CompletableFuture<Void> atFive = node.awaitApplied(5);
    assertFalse(atFive.isDone());

    sm.release.countDown();
    atFive.get(2, TimeUnit.SECONDS);
    assertEquals(5, node.appliedIndex());
    assertEquals("5", sm.delegate.get("k5"));
  }

  @Test
  void entriesAreAppliedOnTheApplyThreadWithoutTheRaftLockAndInOrder() throws Exception {
    GatedStateMachine sm = new GatedStateMachine();
    sm.release.countDown();
    node = new RaftNode(config("f1", true), new InMemoryStorage(), sm, addr -> null, noop());
    sm.node = node;

    assertTrue(node.peerRpcHandler().handleAppendEntries(batch(1, 4, 0, 4)).getSuccess());
    node.awaitApplied(4).get(2, TimeUnit.SECONDS);

    assertEquals(List.of(1L, 2L, 3L, 4L), sm.indexes);
    assertTrue(
        sm.threads.stream().allMatch(name -> name.equals("raft-apply-f1")), sm.threads::toString);
    assertFalse(sm.underRaftLock.get(), "apply ran while this thread held the Raft lock");
  }

  @Test
  void whatWaitsForAnIndexFailsWhenTheServerShutsDown() throws Exception {
    node =
        new RaftNode(
            config("f1", true),
            new InMemoryStorage(),
            new KeyValueStateMachine(),
            a -> null,
            noop());
    CompletableFuture<Void> never = node.awaitApplied(100);

    node.shutdown();

    ExecutionException failed = assertThrows(ExecutionException.class, never::get);
    assertInstanceOf(FollowerReadException.class, failed.getCause());
    node = null;
  }

  @Test
  void prepareWaitsForAnApplyOfTheSameStateMachineToFinish() throws Exception {
    PreparingStateMachine sm = new PreparingStateMachine();
    node = new RaftNode(config("n1", false), new InMemoryStorage(), sm, addr -> null, noop());
    node.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> node.role() == ServerRole.LEADER && node.appliedIndex() >= node.state.noOpIndex());

    sm.blockNextApply.set(true);
    CompletableFuture<byte[]> first = node.submitCommand(utf8("SET a 1"));
    assertTrue(sm.applying.await(2, TimeUnit.SECONDS), "the first command is being applied");

    CompletableFuture<CompletableFuture<byte[]>> second =
        CompletableFuture.supplyAsync(() -> node.submitCommand(utf8("SET b 2")));
    Thread.sleep(100);
    assertFalse(second.isDone(), "prepare must not run while the same state machine applies");
    assertNull(sm.overlap, "prepare and apply overlapped");

    sm.release.countDown();
    first.get(2, TimeUnit.SECONDS);
    second.get(2, TimeUnit.SECONDS).get(2, TimeUnit.SECONDS);
    assertEquals("2", sm.delegate.get("b"));
    assertNull(sm.overlap, "prepare and apply overlapped");
  }

  // ---- helpers ------------------------------------------------------------------------

  /** Records where and when it applies, and can be held at its first apply. */
  private static final class GatedStateMachine implements StateMachine {
    final KeyValueStateMachine delegate = new KeyValueStateMachine();
    final CountDownLatch entered = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final List<Long> indexes = new CopyOnWriteArrayList<>();
    final List<String> threads = new CopyOnWriteArrayList<>();
    final AtomicBoolean underRaftLock = new AtomicBoolean();
    volatile RaftNode node;

    @Override
    public byte[] apply(long index, byte[] command) {
      entered.countDown();
      try {
        if (!release.await(5, TimeUnit.SECONDS)) {
          throw new IllegalStateException("never released");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      indexes.add(index);
      threads.add(Thread.currentThread().getName());
      if (node.lock.isHeldByCurrentThread()) {
        underRaftLock.set(true);
      }
      return delegate.apply(index, command);
    }

    @Override
    public byte[] apply(byte[] command) {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] takeSnapshot() {
      return delegate.takeSnapshot();
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
      delegate.restoreSnapshot(snapshot);
    }
  }

  /** A preparing state machine that notices a prepare running during one of its applies. */
  private static final class PreparingStateMachine implements LeaderPreparation {
    final KeyValueStateMachine delegate = new KeyValueStateMachine();
    final AtomicBoolean blockNextApply = new AtomicBoolean();
    final CountDownLatch applying = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    private volatile boolean inApply;
    volatile String overlap;

    @Override
    public byte[] prepare(byte[] command) {
      if (inApply) {
        overlap = "prepare of " + new String(command, StandardCharsets.UTF_8);
      }
      return command;
    }

    @Override
    public byte[] apply(long index, byte[] command) {
      inApply = true;
      try {
        if (command.length > 0 && blockNextApply.compareAndSet(true, false)) {
          applying.countDown();
          if (!release.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("never released");
          }
        }
        return delegate.apply(index, command);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      } finally {
        inApply = false;
      }
    }

    @Override
    public byte[] apply(byte[] command) {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] takeSnapshot() {
      return delegate.takeSnapshot();
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
      delegate.restoreSnapshot(snapshot);
    }
  }

  private static AppendEntriesRequest batch(int from, int to, long prevIdx, long leaderCommit) {
    AppendEntriesRequest.Builder b =
        AppendEntriesRequest.newBuilder()
            .setTerm(1)
            .setLeaderId("leader")
            .setPrevLogIndex(prevIdx)
            .setPrevLogTerm(prevIdx == 0 ? 0 : 1)
            .setLeaderCommit(leaderCommit);
    for (int i = from; i <= to; i++) {
      b.addEntries(
          LogEntry.newBuilder()
              .setIndex(i)
              .setTerm(1)
              .setCommand(ByteString.copyFromUtf8("SET k" + i + " " + i)));
    }
    return b.build();
  }

  private static RaftMetrics noop() {
    return RaftMetrics.noop();
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static RaftConfig config(String selfId, boolean withPeers) throws Exception {
    Properties props = new Properties();
    props.setProperty("node.id", selfId);
    props.setProperty("node.port", "9091");
    props.setProperty("data.dir", "/tmp/raft-apply-thread-unused/" + selfId);
    props.setProperty("peer." + selfId, "localhost:9091");
    if (withPeers) {
      props.setProperty("peer.other1", "localhost:9092");
      props.setProperty("peer.other2", "localhost:9093");
    }
    Path tmp = Files.createTempFile("raft-apply-thread-", ".properties");
    try (java.io.OutputStream out = Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }
}

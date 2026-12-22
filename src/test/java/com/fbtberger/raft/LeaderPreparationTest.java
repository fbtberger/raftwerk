/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * {@link LeaderPreparation#prepare} is the leader's one chance to fix a non-deterministic value
 * into a command. These tests pin down the things a state machine relying on it has to be able to
 * trust: it runs on the leader, its result is what the log holds and what apply sees, a failure
 * appends nothing, a server that is not the leader never runs it, and a state machine that does not
 * implement the interface is not involved at all.
 */
class LeaderPreparationTest {

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  @Test
  void whatPrepareReturnsIsWhatTheLogHoldsAndWhatApplySees() throws Exception {
    RecordingStateMachine sm = new RecordingStateMachine(command -> concat(command, " @leader"));
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, sm);

    byte[] result = node.submitCommand(utf8("create order")).get(2, TimeUnit.SECONDS);

    assertEquals(List.of("create order"), sm.prepared);
    assertEquals(List.of("create order @leader"), sm.applied);
    assertEquals("create order @leader", text(result));
    assertEquals(
        "create order @leader",
        store.getLogEntry(store.getLastLogIndex()).getCommand().toStringUtf8());
  }

  @Test
  void prepareRunsOncePerSubmission() throws Exception {
    RecordingStateMachine sm = new RecordingStateMachine(UnaryOperator.identity());
    startLeader(new InMemoryStorage(), sm);

    node.submitCommand(utf8("a")).get(2, TimeUnit.SECONDS);
    node.submitCommand(utf8("b")).get(2, TimeUnit.SECONDS);

    assertEquals(List.of("a", "b"), sm.prepared);
    assertEquals(List.of("a", "b"), sm.applied);
  }

  @Test
  void aFailingPrepareFailsTheRequestAndAppendsNothing() throws Exception {
    RecordingStateMachine sm =
        new RecordingStateMachine(
            command -> {
              throw new IllegalArgumentException("cannot prepare");
            });
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, sm);
    long lastIndexBefore = store.getLastLogIndex();

    CompletableFuture<byte[]> future = node.submitCommand(utf8("x"));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
    assertInstanceOf(IllegalArgumentException.class, failure.getCause());
    assertEquals(lastIndexBefore, store.getLastLogIndex());
    assertTrue(sm.applied.isEmpty());
  }

  @Test
  void aNullFromPrepareFailsTheRequestAndAppendsNothing() throws Exception {
    RecordingStateMachine sm = new RecordingStateMachine(command -> null);
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, sm);
    long lastIndexBefore = store.getLastLogIndex();

    CompletableFuture<byte[]> future = node.submitCommand(utf8("x"));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
    assertInstanceOf(IllegalStateException.class, failure.getCause());
    assertEquals(lastIndexBefore, store.getLastLogIndex());
  }

  @Test
  void prepareIsToldTheTermItsLeaderLeadsIn() throws Exception {
    List<LeaderPreparation.Leadership> told = new CopyOnWriteArrayList<>();
    StateMachine sm = new ToldStateMachine(told);
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, sm);

    node.submitCommand(utf8("one")).get(2, TimeUnit.SECONDS);
    node.submitCommand(utf8("two")).get(2, TimeUnit.SECONDS);

    assertEquals(2, told.size());
    assertEquals(store.getCurrentTerm(), told.get(0).term());
    assertEquals(told.get(0).term(), told.get(1).term());
    assertTrue(told.get(1).caughtUp(), "the first command was applied, so the no-op before it was");
  }

  @Test
  void aStateMachineThatOnlyKnowsTheOldPrepareIsStillAsked() throws Exception {
    RecordingStateMachine sm = new RecordingStateMachine(UnaryOperator.identity());
    startLeader(new InMemoryStorage(), sm);

    node.submitCommand(utf8("as before")).get(2, TimeUnit.SECONDS);

    assertEquals(List.of("as before"), sm.prepared);
  }

  /** Records the leadership it was told; otherwise echoes. */
  private static final class ToldStateMachine implements StateMachine, LeaderPreparation {
    private final List<Leadership> told;

    ToldStateMachine(List<Leadership> told) {
      this.told = told;
    }

    @Override
    public byte[] prepare(byte[] command) {
      return command;
    }

    @Override
    public byte[] prepare(Leadership leadership, byte[] command) {
      told.add(leadership);
      return command;
    }

    @Override
    public byte[] apply(byte[] command) {
      return command;
    }

    @Override
    public byte[] takeSnapshot() {
      return new byte[0];
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {}
  }

  @Test
  void aFollowerNeverPrepares() throws Exception {
    RecordingStateMachine sm = new RecordingStateMachine(UnaryOperator.identity());
    node =
        new RaftNode(
            config("f1", "other1", "other2"),
            new InMemoryStorage(),
            sm,
            addr -> null,
            RaftMetrics.noop());
    node.start();
    assertEquals(ServerRole.FOLLOWER, node.role());

    CompletableFuture<byte[]> future = node.submitCommand(utf8("x"));

    assertTrue(future.isCompletedExceptionally());
    assertTrue(sm.prepared.isEmpty());
  }

  @Test
  void aStateMachineWithoutLeaderPreparationGetsItsCommandUnchanged() throws Exception {
    KeyValueStateMachine sm = new KeyValueStateMachine();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, sm);

    node.submitCommand(utf8("SET x 1")).get(2, TimeUnit.SECONDS);

    assertFalse(LeaderPreparation.class.isInstance(sm));
    assertEquals("SET x 1", store.getLogEntry(store.getLastLogIndex()).getCommand().toStringUtf8());
    assertEquals("1", sm.get("x"));
  }

  @Test
  void aStateMachineTellsTheNodeItsKindItself() {
    List<String> called = new ArrayList<>();
    LeaderAppend recording =
        new LeaderAppend() {
          @Override
          public byte[] asSubmitted(StateMachine stateMachine, byte[] command) {
            called.add("asSubmitted");
            return command;
          }

          @Override
          public byte[] prepared(LeaderPreparation stateMachine, byte[] command) {
            called.add("prepared");
            return command;
          }
        };

    new KeyValueStateMachine().beforeAppend(recording, utf8("SET x 1"));
    new RecordingStateMachine(UnaryOperator.identity()).beforeAppend(recording, utf8("x"));

    assertEquals(List.of("asSubmitted", "prepared"), called);
  }

  @Test
  void appendedIsToldAfterTheAppendAndBeforeTheApply() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new TracingStateMachine(events, store, false));

    node.submitCommand(utf8("x")).get(2, TimeUnit.SECONDS);

    // On a single node the entry is committed and applied within the submission: the
    // append has to be reported before that, or the report would come after the apply.
    assertEquals(
        List.of("prepare x", "appended x! at " + store.getLastLogIndex(), "apply x!"), events);
  }

  @Test
  void aCommandThatIsNotAppendedIsNotReportedAsAppended() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new TracingStateMachine(events, store, true));

    CompletableFuture<byte[]> future = node.submitCommand(utf8("x"));

    assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
    assertEquals(List.of("prepare x"), events);
  }

  @Test
  void aLeaderThatStepsDownTellsTheStateMachinesItPreparedFor() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new TracingStateMachine(events, store, false));
    node.submitCommand(utf8("x")).get(2, TimeUnit.SECONDS);
    events.clear();

    long termAsLeader = store.getCurrentTerm();
    node.peerRpcHandler()
        .handleAppendEntries(
            com.fbtberger.raft.proto.AppendEntriesRequest.newBuilder()
                .setTerm(store.getCurrentTerm() + 1)
                .setLeaderId("n1")
                .setPrevLogIndex(0)
                .setPrevLogTerm(0)
                .setLeaderCommit(0)
                .build());

    // Alone in its cluster the node is elected again at once, so its role says nothing;
    // that it stepped down shows in the term and in what the state machine was told.
    assertTrue(store.getCurrentTerm() > termAsLeader);
    assertEquals(List.of("leadership lost"), events);
  }

  @Test
  void aLeaderThatPreparedNothingHasNobodyToTell() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new TracingStateMachine(events, store, false));

    long termAsLeader = store.getCurrentTerm();
    node.peerRpcHandler()
        .handleAppendEntries(
            com.fbtberger.raft.proto.AppendEntriesRequest.newBuilder()
                .setTerm(store.getCurrentTerm() + 1)
                .setLeaderId("n1")
                .setPrevLogIndex(0)
                .setPrevLogTerm(0)
                .setLeaderCommit(0)
                .build());

    assertTrue(store.getCurrentTerm() > termAsLeader);
    assertTrue(events.isEmpty());
  }

  // ---- one way in for both submissions ------------------------------------------

  @Test
  void aCommandWithASessionIsPreparedAndReportedLikeOneWithout() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new TracingStateMachine(events, store, false));

    node.submitCommand(utf8("x"), "client-1", 1, 0).get(2, TimeUnit.SECONDS);

    long index = store.getLastLogIndex();
    assertEquals(List.of("prepare x", "appended x! at " + index, "apply x!"), events);
    assertEquals("client-1", store.getLogEntry(index).getClientId());
    assertEquals(1, store.getLogEntry(index).getSequence());
  }

  @Test
  void whoPreparedACommandTravelsWithItsEntryAndNotToTheNext() throws Exception {
    List<String> preparing = new CopyOnWriteArrayList<>();
    List<String> plain = new CopyOnWriteArrayList<>();
    InMemoryStorage store = new InMemoryStorage();
    TracingStateMachine refusing = new TracingStateMachine(preparing, store, true);
    RecordingStateMachine application = new RecordingStateMachine(UnaryOperator.identity());
    node =
        new RaftNode(
            config("n1"),
            store,
            StateMachineRegistry.of(
                new PlainStateMachine(plain),
                List.of(
                    new StateMachineRegistration("refusing", refusing),
                    new StateMachineRegistration("recording", application))),
            addr -> null,
            RaftMetrics.noop());
    node.start();
    Await.until("single node becomes leader", 2_000, () -> node.role() == ServerRole.LEADER);

    CompletableFuture<byte[]> refused = node.submitCommand("refusing", utf8("x"));
    node.submitCommand(utf8("y"), "client-1", 1, 0).get(2, TimeUnit.SECONDS);
    node.submitCommand("recording", utf8("z")).get(2, TimeUnit.SECONDS);

    assertThrows(ExecutionException.class, () -> refused.get(2, TimeUnit.SECONDS));
    assertEquals(List.of("prepare x"), preparing, "a refused command is not reported appended");
    assertEquals(List.of("apply y"), plain);
    assertEquals(List.of("z"), application.prepared);
  }

  @Test
  void bothSubmissionsAreRefusedTheSameWayOffTheLeader() throws Exception {
    node =
        new RaftNode(
            config("n1", "n2", "n3"),
            new InMemoryStorage(),
            new RecordingStateMachine(UnaryOperator.identity()),
            addr -> null,
            RaftMetrics.noop());

    ExecutionException without =
        assertThrows(
            ExecutionException.class, () -> node.submitCommand(utf8("x")).get(2, TimeUnit.SECONDS));
    ExecutionException with =
        assertThrows(
            ExecutionException.class,
            () -> node.submitCommand(utf8("x"), "client-1", 1, 0).get(2, TimeUnit.SECONDS));

    assertInstanceOf(NotLeaderException.class, without.getCause());
    assertInstanceOf(NotLeaderException.class, with.getCause());
  }

  @Test
  void aSessionThatCannotBeRightIsRefusedBeforeAdmission() throws Exception {
    node =
        new RaftNode(
            config("n1", "n2", "n3"),
            new InMemoryStorage(),
            new RecordingStateMachine(UnaryOperator.identity()),
            addr -> null,
            RaftMetrics.noop());

    for (CompletableFuture<byte[]> future :
        List.of(
            node.submitCommand(utf8("x"), "", 1, 0),
            node.submitCommand(utf8("x"), "client-1", 0, 0),
            node.submitCommand(utf8("x"), "client-1", 2, 2))) {
      ExecutionException e =
          assertThrows(ExecutionException.class, () -> future.get(2, TimeUnit.SECONDS));
      assertInstanceOf(IllegalArgumentException.class, e.getCause());
    }
  }

  /** Applies without preparing, writing down what it applied. */
  private static final class PlainStateMachine implements StateMachine {
    private final List<String> events;

    PlainStateMachine(List<String> events) {
      this.events = events;
    }

    @Override
    public byte[] apply(byte[] command) {
      if (command.length > 0) {
        events.add("apply " + text(command));
      }
      return command;
    }

    @Override
    public byte[] takeSnapshot() {
      return new byte[0];
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {}
  }

  /** Writes down what it is told, in order. Its prepare appends "!" or fails. */
  private static final class TracingStateMachine implements StateMachine, LeaderPreparation {
    private final List<String> events;
    private final boolean failInPrepare;

    private final InMemoryStorage store;

    TracingStateMachine(List<String> events, InMemoryStorage store, boolean failInPrepare) {
      this.events = events;
      this.store = store;
      this.failInPrepare = failInPrepare;
    }

    @Override
    public byte[] prepare(byte[] command) {
      events.add("prepare " + text(command));
      if (failInPrepare) {
        throw new IllegalArgumentException("refused");
      }
      return concat(command, "!");
    }

    @Override
    public void appended(byte[] command) {
      events.add("appended " + text(command) + " at " + store.getLastLogIndex());
    }

    @Override
    public void leadershipLost() {
      events.add("leadership lost");
    }

    @Override
    public byte[] apply(byte[] command) {
      if (command.length > 0) {
        events.add("apply " + text(command));
      }
      return command;
    }

    @Override
    public byte[] takeSnapshot() {
      return new byte[0];
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {}
  }

  // ---- helpers ---------------------------------------------------------

  private void startLeader(InMemoryStorage store, StateMachine sm) throws Exception {
    node = new RaftNode(config("n1"), store, sm, addr -> null, RaftMetrics.noop());
    node.start();
    Await.until("single node becomes leader", 2_000, () -> node.role() == ServerRole.LEADER);
  }

  private static RaftConfig config(String selfId, String... others) throws Exception {
    Properties props = new Properties();
    props.setProperty("node.id", selfId);
    props.setProperty("node.port", "9091");
    props.setProperty("data.dir", "/tmp/raft-test-unused/" + selfId);
    props.setProperty("peer." + selfId, "localhost:9091");
    int port = 9092;
    for (String other : others) {
      props.setProperty("peer." + other, "localhost:" + port++);
    }
    Path tmp = Files.createTempFile("raft-prepare-test-", ".properties");
    try (java.io.OutputStream out = Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  private static String text(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static byte[] concat(byte[] command, String suffix) {
    return utf8(text(command) + suffix);
  }

  /** Records what it was asked to prepare and to apply; echoes the applied command. */
  private static final class RecordingStateMachine implements StateMachine, LeaderPreparation {
    final List<String> prepared = new CopyOnWriteArrayList<>();
    final List<String> applied = new CopyOnWriteArrayList<>();
    private final UnaryOperator<byte[]> onPrepare;

    RecordingStateMachine(UnaryOperator<byte[]> onPrepare) {
      this.onPrepare = onPrepare;
    }

    @Override
    public byte[] prepare(byte[] command) {
      prepared.add(text(command));
      return onPrepare.apply(command);
    }

    @Override
    public byte[] apply(byte[] command) {
      // A new leader commits an empty no-op (§8) and it is applied like any
      // entry; it was never submitted, so it is not what these tests count.
      if (command.length > 0) {
        applied.add(text(command));
      }
      return command;
    }

    @Override
    public byte[] takeSnapshot() {
      return utf8(String.join("\n", new ArrayList<>(applied)));
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
      applied.clear();
    }
  }
}

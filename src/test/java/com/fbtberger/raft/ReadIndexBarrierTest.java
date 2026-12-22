/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.fbtberger.raft.proto.InstallSnapshotResponse;
import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.proto.PreVoteResponse;
import com.fbtberger.raft.proto.RequestVoteRequest;
import com.fbtberger.raft.proto.RequestVoteResponse;
import com.fbtberger.raft.proto.TimeoutNowRequest;
import com.fbtberger.raft.proto.TimeoutNowResponse;
import com.fbtberger.raft.transport.RaftTransport;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The ReadIndex barrier (§6.4) and joint consensus (§4.3), against a real {@link RaftNode} whose
 * peers can be told when to acknowledge.
 *
 * <h2>Why this file exists</h2>
 *
 * {@code RaftNodeTest} already has ReadIndex tests — and every one of them runs against a
 * <b>single-node</b> cluster, where {@code readIndex()} returns before the barrier is ever built:
 *
 * <pre>
 *   if (majority() == 1) { return ...; }        // the tested path
 *   ReadBarrier barrier = new ReadBarrier(ri);  // never reached
 * </pre>
 *
 * So the quorum confirmation, the voting-member rule, and the step-down handling had never once
 * been executed. That is how an earlier bug survived: the barrier's quorum rule was wrong under
 * joint consensus, and nothing ever ran it.
 *
 * <p>Coverage that skips the mechanism is not coverage. These tests build a leader with several
 * voters and withhold acknowledgements on purpose, so the barrier actually has to decide.
 */
class ReadIndexBarrierTest {

  private static final long OK = 2_000; // generous: real election timers are in play

  /** Real-looking addresses: RaftConfig should never have to accept an invented URI scheme. */
  private static final Map<String, String> ADDRESS_OF =
      Map.of(
          "n1",
          "localhost:9001",
          "n2",
          "localhost:9002",
          "n3",
          "localhost:9003",
          "n4",
          "localhost:9004",
          "n5",
          "localhost:9005",
          "L1",
          "localhost:9101");

  private final Map<String, ScriptedPeer> peers = new ConcurrentHashMap<>();
  private RaftNode node;

  private static String idOf(String address) {
    return ADDRESS_OF.entrySet().stream()
        .filter(e -> e.getValue().equals(address))
        .map(Map.Entry::getKey)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("unknown peer address: " + address));
  }

  @AfterEach
  void tearDown() {
    if (node != null) node.shutdown();
  }

  // ── the quorum confirmation ──────────────────────────────────────────────

  @Test
  void aReadIndexIsNotServedUntilAQuorumConfirmsTheLeadership() throws Exception {
    startLeader(); // C = {n1, n2, n3}; majority = 2
    silence("n2", "n3");

    CompletableFuture<Long> read = node.readIndex();

    // Nobody has confirmed us. §6.4 exists precisely so that a deposed leader cannot answer
    // from its own stale state — so this MUST NOT complete.
    assertThrows(
        TimeoutException.class,
        () -> read.get(300, TimeUnit.MILLISECONDS),
        "a read was served without any peer confirming our leadership");

    peers.get("n2").acknowledge(); // one voter is a majority of three, with ourselves

    assertTrue(read.get(OK, TimeUnit.MILLISECONDS) >= 0);
  }

  /**
   * §4.2.1. A learner replicates the log but does not vote — so its acknowledgement says nothing
   * about whether we are still the leader. If it counted, a leader abandoned by every voter could
   * confirm its own leadership with non-voters and serve a stale read as linearizable.
   */
  @Test
  void aLearnersAcknowledgementCannotConfirmLeadership() throws Exception {
    startLeader();
    silence("n2", "n3");
    node.addLearner("L1", ADDRESS_OF.get("L1")); // effective on append; we do not await the commit
    await().atMost(OK, TimeUnit.MILLISECONDS).until(() -> peers.containsKey("L1"));

    CompletableFuture<Long> read = node.readIndex();
    peers.get("L1").acknowledge();

    assertThrows(
        TimeoutException.class,
        () -> read.get(300, TimeUnit.MILLISECONDS),
        "a learner's ack satisfied a read barrier — it is not a vote");

    peers.get("n2").acknowledge(); // a voter, at last

    assertTrue(read.get(OK, TimeUnit.MILLISECONDS) >= 0);
  }

  /**
   * A leader that discovers a higher term is no longer the leader, and the reads it had promised
   * are no longer safe to answer. Leaving them pending — or, worse, completing them — would serve a
   * read on the authority of a leadership that no longer exists.
   */
  @Test
  void aLeaderThatStepsDownFailsTheReadsItHadNotYetServed() throws Exception {
    startLeader();
    silence("n2", "n3");

    CompletableFuture<Long> read = node.readIndex();
    assertFalse(read.isDone());

    // A new leader in a much higher term announces itself. (RaftNode exposes no currentTerm(),
    // and it does not need to: an election here reaches term 1 or 2, so 1000 is unambiguously
    // higher and the node must step down.)
    node.peerRpcHandler()
        .handleAppendEntries(
            AppendEntriesRequest.newBuilder()
                .setTerm(1000)
                .setLeaderId("n2")
                .setPrevLogIndex(0)
                .setPrevLogTerm(0)
                .setLeaderCommit(0)
                .build());

    ExecutionException thrown =
        assertThrows(ExecutionException.class, () -> read.get(OK, TimeUnit.MILLISECONDS));
    assertInstanceOf(
        NotLeaderException.class,
        thrown.getCause(),
        "a pending read must fail as 'not the leader', not hang and not succeed");
  }

  // ── joint consensus (§4.3) — the quorum bug, end to end ────────────────────

  /**
   * THE REGRESSION, in a running node.
   *
   * <p>C_old = {n1, n2, n3}, C_new = {n1, n4, n5}, leader = n1. Under the old rule the barrier
   * needed {@code confirmed.size() + 1 >= max(2, 2)}, so a single ack from n4 was "enough":
   *
   * <pre>
   *   C_new: {n1, n4} = 2 of 3  ->  a majority
   *   C_old: {n1}     = 1 of 3  ->  NOT a majority
   * </pre>
   *
   * The leader would have confirmed its leadership with no majority of C_old behind it, and served
   * the read as linearizable. Joint consensus asks for a majority in BOTH configurations, and that
   * is what the barrier must require.
   */
  @Test
  void duringAConfigurationChange_aMajorityOfTheNewConfigurationAloneDoesNotConfirmLeadership()
      throws Exception {
    startLeader();
    silence("n2", "n3");

    // Enter joint consensus. The entry takes effect on APPEND, so C_old,new is live at once;
    // it cannot commit while C_old stays silent, which is exactly how we hold the node here.
    node.setConfiguration(
        Map.of(
            "n1", ADDRESS_OF.get("n1"),
            "n4", ADDRESS_OF.get("n4"),
            "n5", ADDRESS_OF.get("n5")));
    await()
        .atMost(OK, TimeUnit.MILLISECONDS)
        .until(() -> peers.containsKey("n4") && peers.containsKey("n5"));

    CompletableFuture<Long> read = node.readIndex();
    peers.get("n4").acknowledge(); // a majority of C_new (with ourselves) — and nothing more

    assertThrows(
        TimeoutException.class,
        () -> read.get(400, TimeUnit.MILLISECONDS),
        "C_new alone confirmed the leadership — C_old never had a say");

    peers.get("n2").acknowledge(); // now C_old has a majority too

    assertTrue(
        read.get(OK, TimeUnit.MILLISECONDS) >= 0,
        "with both majorities behind it, the read must be served");
  }

  // ── harness ──────────────────────────────────────────────────────────────

  /**
   * A three-voter leader, with its term's no-op already committed.
   *
   * <p>The peers acknowledge while this runs — they have to, or the no-op never commits and the
   * node may not touch its configuration. Tests call {@link #silence} afterwards to take the quorum
   * away deliberately.
   */
  // ── the other half of §6.4: the leader lease ─────────────────────────────

  /**
   * The lease path answers from the state machine with no confirmation round. That is the whole
   * point of it, and until {@code queryWithLease} existed nothing in this codebase called {@code
   * leaseRead()} at all -- the method was reachable only from its own Javadoc.
   */
  @Test
  void aLeaseReadIsAnsweredWhileTheQuorumIsStillAcknowledging() throws Exception {
    startLeader(); // n2 and n3 are acking, so the lease is held
    node.submitCommand("SET x 42".getBytes(java.nio.charset.StandardCharsets.UTF_8))
        .get(OK, TimeUnit.MILLISECONDS);

    byte[] answer =
        node.queryWithLease("GET x".getBytes(java.nio.charset.StandardCharsets.UTF_8))
            .get(OK, TimeUnit.MILLISECONDS);

    assertEquals("42", new String(answer, java.nio.charset.StandardCharsets.UTF_8));
  }

  /**
   * And this is the test that stops the lease path being sold as something it is not.
   *
   * <p>A lease read is widely described -- including on this project's own slides -- as the fast
   * path you take by accepting that it <em>might</em> answer from stale state. In this
   * implementation it will not, because {@code leaseRead()} falls back to {@code readIndex()} the
   * moment the lease is not held, and the lease is held only while a quorum has acknowledged inside
   * the election-timeout window. Cut a leader off from its majority and this blocks exactly as
   * {@link #query} would.
   *
   * <p>Which locates the real exposure: not a partition, but the window between the last
   * acknowledgement and the next check. A clock that jumps, or a process paused across that window
   * and resumed believing no time passed, answers from a lease it no longer holds. That distinction
   * decides what may honestly be claimed from a stage, so it is pinned here.
   */
  @Test
  void aLeaderWithoutItsQuorumWillNotServeFromTheLeaseEither() throws Exception {
    startLeader();
    silence("n2", "n3");

    // Past the lease window -- 150 ms is ELECTION_TIMEOUT_MIN_MS, and the margin is
    // deliberately large because the assertion below is an assertion about *not*
    // happening, and a flaky one of those is worse than none.
    Thread.sleep(600);

    CompletableFuture<byte[]> read =
        node.queryWithLease("GET x".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    assertThrows(
        TimeoutException.class,
        () -> read.get(1, TimeUnit.SECONDS),
        "a leader that cannot reach a majority must not answer from its lease");
    assertFalse(read.isDone());
  }

  // ── what the leader tells LeaderPreparation ──────────────────────────────

  /** Records the leadership each prepare was told; applies nothing of interest. */
  private static final class PreparingStateMachine implements StateMachine, LeaderPreparation {
    final java.util.List<Leadership> told = new java.util.concurrent.CopyOnWriteArrayList<>();

    @Override
    public byte[] prepare(byte[] command) {
      throw new AssertionError("RaftNode must call prepare(Leadership, byte[])");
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

  /**
   * A state machine that decides in prepare whether a command may be appended compares the command
   * with what it has applied. Right after an election that is not enough: the log may hold entries
   * of the previous leader that are committed but not applied here yet. The leader says so, and
   * says when it is over.
   */
  @Test
  void prepareIsToldWhetherTheLeaderHasAppliedItsOwnNoOp() throws Exception {
    PreparingStateMachine sm = new PreparingStateMachine();
    peersStartSilent = true; // votes are granted, the no-op is not acknowledged
    startLeader(sm, false);

    node.submitCommand("before".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    assertEquals(1, sm.told.size());
    assertFalse(
        sm.told.get(0).caughtUp(), "the no-op of this term is not committed, let alone applied");

    peers.get("n2").acknowledge();
    await().atMost(OK, TimeUnit.MILLISECONDS).until(() -> node.appliedIndex() >= 2);
    node.submitCommand("after".getBytes(java.nio.charset.StandardCharsets.UTF_8));

    assertEquals(2, sm.told.size());
    assertTrue(sm.told.get(1).caughtUp());
    assertEquals(sm.told.get(0).term(), sm.told.get(1).term(), "one unbroken leadership, one term");
    assertTrue(sm.told.get(0).term() >= 1);
  }

  /** Whether a peer created from now on withholds its acknowledgements from the start. */
  private volatile boolean peersStartSilent;

  private void startLeader() throws Exception {
    startLeader(new KeyValueStateMachine(), true);
  }

  private void startLeader(StateMachine stateMachine, boolean awaitOwnNoOp) throws Exception {
    RaftConfig config =
        configFor(
            "n1",
            Map.of(
                "n1", ADDRESS_OF.get("n1"),
                "n2", ADDRESS_OF.get("n2"),
                "n3", ADDRESS_OF.get("n3")));

    node =
        new RaftNode(
            config, new InMemoryStorage(), stateMachine, this::connect, RaftMetrics.noop());
    node.start();

    await().atMost(5, TimeUnit.SECONDS).until(() -> node.role() == ServerRole.LEADER);

    // §4 errata: a leader may not change the configuration until it has committed an entry
    // from its OWN term — otherwise it cannot know what the latest committed configuration is.
    // The no-op it appends on election is what satisfies that, and it is why the peers still
    // acknowledge at this point: silencing them before the no-op commits would make every
    // addLearner()/setConfiguration() below fail with "leader has not yet committed an entry in
    // its current term". Correct behaviour on the node's part — and a rule the harness has to
    // respect rather than trip over.
    if (awaitOwnNoOp) {
      await().atMost(5, TimeUnit.SECONDS).until(() -> node.appliedIndex() >= 1);
    }
  }

  /** Peers stop acknowledging: they stay reachable, they simply say nothing. */
  private void silence(String... ids) {
    for (String id : ids) {
      ScriptedPeer peer = peers.get(id);
      if (peer != null) peer.goSilent();
    }
  }

  private RaftTransport connect(String address) {
    return peers.computeIfAbsent(
        idOf(address),
        id -> {
          ScriptedPeer peer = new ScriptedPeer(id);
          if (peersStartSilent) {
            peer.goSilent();
          }
          return peer;
        });
  }

  private static RaftConfig configFor(String selfId, Map<String, String> members) throws Exception {
    java.util.Properties props = new java.util.Properties();
    props.setProperty("node.id", selfId);
    props.setProperty("node.port", "9091");
    props.setProperty("data.dir", "/tmp/raft-readindex-unused/" + selfId);
    props.setProperty("snapshot.threshold", "100000");
    members.forEach((id, addr) -> props.setProperty("peer." + id, addr));

    java.nio.file.Path tmp = java.nio.file.Files.createTempFile("raft-ri-", ".properties");
    try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }

  /**
   * A peer that always grants votes — so the node under test reliably becomes leader — but
   * acknowledges AppendEntries only when the test says so.
   *
   * <p>Withholding an acknowledgement is modelled as a future that never completes, not as a
   * failure: a silent peer must leave the leader in office (it only steps down for a higher term),
   * so the barrier is genuinely waiting on a quorum rather than reacting to an error.
   */
  private static final class ScriptedPeer implements RaftTransport {

    private final String id;
    private final AtomicBoolean acking = new AtomicBoolean(true);

    /** Acks withheld so far — completed as soon as the test lets this peer speak. */
    private final java.util.List<CompletableFuture<AppendEntriesResponse>> withheld =
        java.util.Collections.synchronizedList(new java.util.ArrayList<>());

    private volatile long lastTermSeen;

    ScriptedPeer(String id) {
      this.id = id;
    }

    void goSilent() {
      acking.set(false);
    }

    /** Let this peer answer — including the requests it is currently sitting on. */
    void acknowledge() {
      acking.set(true);
      // Take the batch and clear it under the lock, then complete OUTSIDE both the lock and
      // the iteration.
      //
      // complete() is not a passive hand-off: it runs the node's continuations inline, on
      // this very thread, and those continuations call straight back into this peer
      // (replicateTo -> appendEntries -> withheld.add). synchronized is reentrant, so the
      // mutex does not stop that re-entry — it lets it through, and the list mutates under
      // a live iterator. Hence the ConcurrentModificationException.
      //
      // Snapshotting first makes the batch immutable for the duration of the completions,
      // and re-entrant adds simply land in the (now empty) list for a later acknowledge().
      java.util.List<CompletableFuture<AppendEntriesResponse>> batch;
      synchronized (withheld) {
        batch = new java.util.ArrayList<>(withheld);
        withheld.clear();
      }
      long term = lastTermSeen;
      for (CompletableFuture<AppendEntriesResponse> f : batch) {
        f.complete(ok(term));
      }
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest request) {
      lastTermSeen = request.getTerm();
      if (acking.get()) {
        return CompletableFuture.completedFuture(ok(request.getTerm()));
      }
      CompletableFuture<AppendEntriesResponse> pending = new CompletableFuture<>();
      withheld.add(pending);
      return pending; // silence: never completes until acknowledge()
    }

    private static AppendEntriesResponse ok(long term) {
      return AppendEntriesResponse.newBuilder().setTerm(term).setSuccess(true).build();
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(RequestVoteRequest request) {
      // Echo the candidate's term: equal, never greater, so the vote cannot depose it.
      return CompletableFuture.completedFuture(
          RequestVoteResponse.newBuilder().setTerm(request.getTerm()).setVoteGranted(true).build());
    }

    @Override
    public CompletableFuture<PreVoteResponse> preVote(PreVoteRequest request) {
      // A pre-vote request carries currentTerm + 1. Echoing THAT back would look like a
      // higher term and send the candidate straight back to follower, so report 0.
      return CompletableFuture.completedFuture(
          PreVoteResponse.newBuilder().setTerm(0).setVoteGranted(true).build());
    }

    @Override
    public CompletableFuture<InstallSnapshotResponse> installSnapshot(InstallSnapshotRequest r) {
      return new CompletableFuture<>();
    }

    @Override
    public CompletableFuture<TimeoutNowResponse> timeoutNow(TimeoutNowRequest r) {
      return new CompletableFuture<>();
    }

    @Override
    public void close() {
      synchronized (withheld) {
        withheld.forEach(f -> f.cancel(false));
        withheld.clear();
      }
    }

    @Override
    public String toString() {
      return "ScriptedPeer(" + id + ")";
    }
  }
}

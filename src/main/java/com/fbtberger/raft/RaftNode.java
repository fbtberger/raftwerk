/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.ClusterConfiguration;
import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.fbtberger.raft.proto.InstallSnapshotResponse;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.NamedCommand;
import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.proto.PreVoteResponse;
import com.fbtberger.raft.proto.ReadIndexRequest;
import com.fbtberger.raft.proto.ReadIndexResponse;
import com.fbtberger.raft.proto.RequestVoteRequest;
import com.fbtberger.raft.proto.RequestVoteResponse;
import com.fbtberger.raft.proto.TimeoutNowRequest;
import com.fbtberger.raft.proto.TimeoutNowResponse;
import com.fbtberger.raft.transport.RaftTransport;
import com.fbtberger.raft.transport.RaftTransportFactory;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.random.RandomGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The core Raft algorithm: leader election, log replication, cluster membership changes, and the
 * safety rules that tie them together, following Ongaro and Ousterhout's "In Search of an
 * Understandable Consensus Algorithm" (2014) -- mainly Section 5 (elections and replication) and
 * Section 6 (membership changes).
 *
 * <p>This class owns all in-memory decision making. It asks {@link RaftStorage} to durably store
 * anything that must survive a crash, talks to peers through gRPC stubs it creates on demand via a
 * supplied factory (so it can connect to newly added members on its own), and hands committed
 * commands to a {@link StateMachine}.
 *
 * <p>The role-dependent behaviour follows the State pattern: this class is the context and holds
 * what every role shares and keeps across roles -- the persistent state (via {@link RaftStorage}),
 * commit and apply indexes, the cluster configuration, the peer connections, the client sessions
 * and the state machines -- and delegates everything that depends on the role to the {@link
 * RoleState} in {@link #state}: {@link FollowerState}, {@link CandidateState} or {@link
 * LeaderState}. The leader's volatile state of Figure 2 (nextIndex, matchIndex) and everything else
 * that exists only while this server leads lives in its {@link LeaderState}, a new one for every
 * term won. The role classes are package-private and reach into this class's package-private
 * fields; they are part of this class in all but the file.
 */
public final class RaftNode implements com.fbtberger.raft.transport.RaftRpcHandler {

  private static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);

  /** How much longer than a data node a witness waits before it stands for election. */
  static final int WITNESS_ELECTION_FACTOR = 3;

  /**
   * How many ordinary election timeouts a node waits before its <em>first</em> campaign after
   * {@link #start()}. Only the first timer is scaled; once anything resets the timer -- which any
   * heartbeat does -- the node is on the normal 150-300 ms schedule.
   *
   * <p>Six, because a restarting node campaigned before the incumbent's transport had reconnected
   * to it and took the leadership away from a leader that was perfectly healthy (issue #2, the
   * requester side of it). Measured: the gap between "starting as FOLLOWER" and the first PreVote
   * was 498-802 ms, so an ordinary timeout expired long before the first heartbeat arrived. Scaling
   * only this one timer buys that window back without slowing down a real failover.
   *
   * <p>This was a configurable switch until 2026-11-16, so that a talk could set it to 1 and show
   * the defect happening. The talk is over; what is left is the fix.
   */
  private static final int BOOT_DELAY_FACTOR = 6;

  // §10.2.2: cap each AppendEntries batch so heartbeats aren't starved.
  static final int MAX_BATCH_BYTES = 1_048_576; // 1 MB
  // §10.2.2: maximum pipelined AppendEntries RPCs in flight per peer.
  static final int MAX_INFLIGHT_APPENDS = 2;

  final RaftConfig config;
  final RaftStorage store;

  /**
   * The state machines this node drives. On a witness this is a registry that holds nothing but a
   * {@link WitnessStateMachine}, whatever the node was given.
   */
  private final StateMachineRegistry stateMachines;

  /**
   * A witness: a voting member with a log and no state machine. See {@link #isWitness()}. Fixed for
   * the life of the node; it comes from {@code node.witness}.
   */
  final boolean witness;

  /**
   * Peers that answered a TimeoutNow with "I am a witness". Learned, not configured: the cluster
   * configuration does not say who is one. Only used to choose whom to hand the lead to, so a wrong
   * or missing entry costs one refused transfer and nothing else.
   */
  final java.util.Set<String> knownWitnesses = ConcurrentHashMap.newKeySet();

  private final RaftTransportFactory transportFactory;
  final RaftMetrics metrics;
  final Map<String, RaftTransport> peerTransports = new ConcurrentHashMap<>(); // excludes self
  final ScheduledExecutorService scheduler;

  /** Snapshot work only; see the constructor for why it is not the scheduler. */
  private final ExecutorService snapshotExecutor;

  final ReentrantLock lock = new ReentrantLock();

  /**
   * The role this server plays now (§5.1) -- the State of the State pattern; see {@link RoleState}.
   * Replaced only under {@code lock}, by {@link #transitionTo} and {@link #becomeFollowerLocked};
   * volatile so a health probe can ask it without the lock.
   */
  volatile RoleState state = new FollowerState(this);

  volatile String currentLeaderId = null;

  // Volatile state on all servers (Figure 2).
  final AtomicLong commitIndex = new AtomicLong(0);
  // Moved by the apply thread only, and only after the state machine holds the entry's effect.
  final AppliedIndex lastApplied = new AppliedIndex(0);

  // v101 — replication diagnostics. Until now BOTH ways a peer can fall out of
  // replication were silent: a missing transport made replicateTo() return without a
  // word, and a failed AppendEntries future was swallowed in whenComplete(). A follower
  // could therefore sit at a stale index for hours with nothing in any log to show for
  // it (seen on kwatro-1: log stuck at 336, state machine empty, leader silent).
  private final Map<String, Long> peerLastFailureLogMs = new ConcurrentHashMap<>();
  final Map<String, String> peerLastFailure = new ConcurrentHashMap<>();
  // v117 — consecutive replication transport failures per peer. A plain gRPC channel that has
  // gone into a persistent io-failure against a peer which was recreated (new container / new
  // IP) does not reliably re-resolve and reconnect on its own — it can hammer the dead
  // connection indefinitely while the peer sits at a stale index (the "learner stuck at 0,
  // leader silent" signature). After MAX_CONSECUTIVE_FAILURES_BEFORE_REBUILD in a row we discard
  // the cached transport and build a fresh one; reset to 0 on any success or after a rebuild.
  final Map<String, Integer> peerConsecutiveFailures = new ConcurrentHashMap<>();
  static final int MAX_CONSECUTIVE_FAILURES_BEFORE_REBUILD = 3;
  // Bound the churn: the common case is ONE dead peer under a healthy leader, which would
  // otherwise rebuild every few heartbeats until the peer returns. Rebuild at most this often
  // per peer; the first rebuild after an outage still fires immediately (lastRebuild defaults 0).
  final Map<String, Long> peerLastRebuildMs = new ConcurrentHashMap<>();
  static final long REBUILD_COOLDOWN_MS = 2_000;
  volatile long lastReplicationStatusLogMs = 0;

  /**
   * Highest commitIndex the leader has told us about — lets a follower know it is behind (v105).
   */
  volatile long leaderCommitSeen = 0;

  private static final long FAILURE_LOG_THROTTLE_MS = 5_000;
  static final long REPLICATION_STATUS_INTERVAL_MS = 10_000;

  final Map<Long, CompletableFuture<byte[]>> pendingClientRequests = new ConcurrentHashMap<>();

  /**
   * Client sessions (§8): which tagged commands have been applied, and with what result. Replicated
   * state -- changed only in {@link #applyCommittedEntries}, saved in every snapshot, replaced
   * whenever one is restored. Guarded by {@code lock}.
   */
  final ClientSessions clientSessions = new ClientSessions();

  // The cluster membership currently in effect (§6): id -> "host:port",
  // including self. Always reflects the *latest* configuration entry in
  // our own log, whether or not that entry has committed yet -- exactly
  // as the paper specifies for both vote-counting and commit-majority
  // decisions, so a pending (uncommitted) reconfiguration takes effect
  // immediately rather than waiting to commit. currentConfigurationIndex
  // is the log index that configuration came from, or 0 if there is no
  // configuration entry yet and we're still running on the bootstrap
  // configuration from the .properties file.
  volatile Map<String, String> currentConfiguration;
  volatile long currentConfigurationIndex;

  // §4.2.1 Non-voting learners: id -> "host:port" of every learner in the
  // effective configuration. The leader replicates to these exactly like
  // followers (they live in {@link #peerTransports} too), but they are
  // excluded from every majority decision -- election vote solicitation,
  // commit counting, ReadIndex confirmation and the leader lease -- and are
  // never counted in {@link #majority()}. A learner is promoted to a voting
  // member via {@link #promoteLearner} once it has caught up. Always kept
  // disjoint from {@link #currentConfiguration}.
  volatile Map<String, String> currentLearners = Map.of();

  // Guards against overlapping background snapshots (§5.1 COW).
  /** How long {@link #shutdown()} waits for a snapshot that is already being written. */
  private static final long SNAPSHOT_SHUTDOWN_WAIT_SECONDS = 60;

  private volatile boolean snapshotInProgress = false;

  /**
   * The apply thread: the one thread that hands committed entries to the state machines, restores
   * them from an installed snapshot and captures them for a snapshot of our own. Everything that
   * touches state machine state for writing runs here, in log order, and none of it under {@link
   * #lock}: a state machine that takes its time in {@code apply} (a database transaction, say) no
   * longer holds up heartbeats, votes and AppendEntries answers. See {@link #signalApply()}.
   */
  private final ExecutorService applyExecutor;

  /** Whether a drain of the apply thread is queued and not yet started; coalesces signals. */
  private final java.util.concurrent.atomic.AtomicBoolean applyQueued =
      new java.util.concurrent.atomic.AtomicBoolean();

  /** Set by {@link #shutdown()}: the apply thread stops after the entry it is on. */
  private volatile boolean stopping = false;

  /** The thread behind {@link #applyExecutor}, once it has been started. */
  private volatile Thread applyThread;

  /** Entries the apply thread takes from the log under one hold of {@link #lock}. */
  static final int APPLY_BATCH = 256;

  /** The index whose apply last failed, so the failure is logged once and not on every retry. */
  private long lastApplyFailureIndex = 0;

  private static final long APPLY_SHUTDOWN_WAIT_SECONDS = 60;

  // §4.2.3 PreVote: timestamp of the last valid leader contact (heartbeat
  // or AppendEntries). A server only grants a PreVote if it hasn't heard
  // from a leader within the election timeout window.
  //
  // On the monotonic clock ({@link #nowMs()}), like every interval this class measures for
  // an election or a lease: the wall clock can be set, and a step backwards would stretch
  // "recently" by the size of the step. NEVER stands for "no contact yet".
  volatile long lastLeaderContactMs = NEVER;

  /** Far enough in the past for any window, and far enough from the edge not to overflow. */
  private static final long NEVER = Long.MIN_VALUE / 2;

  /**
   * Milliseconds on {@link #clock}: what every protocol interval of this node is measured on. Good
   * for differences only; it is not a time of day.
   */
  long nowMs() {
    return clock.millis();
  }

  /** The heartbeat interval and election timeout range this node runs on. */
  ElectionTiming timing() {
    return config.electionTiming();
  }

  // Joint consensus (§6): the old configuration during a C_old,new
  // transition, or null when not in joint mode.
  volatile Map<String, String> oldConfiguration;

  /** Draws the randomized election timeouts (§5.2). Injectable, so a test can fix them. */
  private final RandomGenerator random;

  /** The monotonic clock behind {@link #nowMs()}. Injectable, so a test can move it by hand. */
  final MonotonicClock clock;

  private ScheduledFuture<?> electionTimer;

  // v119 -- staleness guard for the election timer.
  //
  // ScheduledFuture.cancel(false) does NOT stop a task that has already begun
  // running, and a scheduled startElection() that is blocked on lock.lock() has
  // already begun. Every cancel() below is therefore best-effort only: the task
  // it "cancelled" may still be sitting on the lock, and will proceed the moment
  // whoever holds the lock lets go -- by which point the node may have already
  // become CANDIDATE, LEADER, or heard from a live leader.
  //
  // The epoch closes that window. resetElectionTimer() bumps it and hands the new
  // value to the task it schedules; a task whose captured epoch no longer matches
  // is by definition stale and aborts. Anything that legitimately invalidates a
  // pending election -- a timer reset, a step-down, winning an election -- moves
  // the epoch, so no separate bookkeeping is needed at each site.
  private final AtomicLong electionEpoch = new AtomicLong();
  // Guards resetElectionTimer: a node that has not been formally started
  // (i.e. start() has not been called) must not schedule election timers,
  // because it may be receiving RPCs from a leader before being officially
  // admitted to the cluster (e.g. during a §6 addServer sequence in tests
  // where the gRPC server is brought up ahead of start()). Scheduling the
  // timer in that state would cause spurious term inflation that disrupts
  // the ongoing cluster.
  private volatile boolean started = false;
  // Set by start(), consumed by the single resetElectionTimer() call that follows it: the very
  // first election timer of a node's life is scaled by BOOT_DELAY_FACTOR, every later one is an
  // ordinary timeout. A restarting node has to outwait the leader's transport reconnecting to
  // it, not just the leader's heartbeat interval.
  private volatile boolean bootGracePending = false;

  public RaftNode(
      RaftConfig config,
      RaftStorage store,
      StateMachine stateMachine,
      RaftTransportFactory transportFactory,
      RaftMetrics metrics) {
    this(config, store, StateMachineRegistry.of(stateMachine), transportFactory, metrics);
  }

  /**
   * A node that drives the application state machine and the named ones beside it (see {@link
   * StateMachineRegistry}). Every server of a cluster must be given the same names.
   */
  public RaftNode(
      RaftConfig config,
      RaftStorage store,
      StateMachineRegistry stateMachines,
      RaftTransportFactory transportFactory,
      RaftMetrics metrics) {
    this(
        config,
        store,
        stateMachines,
        transportFactory,
        metrics,
        MonotonicClock.system(),
        new Random());
  }

  /**
   * A node on the given clock and random source: the two things besides the configuration that
   * decide when it campaigns and how long it trusts a leader. Production wiring passes {@link
   * MonotonicClock#system()} and a fresh {@link Random}; a test passes ones it controls.
   */
  public RaftNode(
      RaftConfig config,
      RaftStorage store,
      StateMachineRegistry stateMachines,
      RaftTransportFactory transportFactory,
      RaftMetrics metrics,
      MonotonicClock clock,
      RandomGenerator random) {
    this.clock = java.util.Objects.requireNonNull(clock, "clock");
    this.random = java.util.Objects.requireNonNull(random, "random");
    this.config = config;
    this.store = store;
    this.witness = config.isWitness();
    // A witness is handed state machines like any node -- the wiring does not know
    // the difference -- and uses none of them: the whole registry is replaced, so a
    // committed entry for any name is accepted and forgotten.
    this.stateMachines =
        witness ? StateMachineRegistry.forWitness(new WitnessStateMachine()) : stateMachines;
    this.transportFactory = transportFactory;
    this.metrics = metrics;
    this.scheduler =
        Executors.newScheduledThreadPool(
            2,
            r -> {
              Thread t = new Thread(r, "raft-" + config.selfId());
              t.setDaemon(true);
              return t;
            });
    // Snapshots get a thread of their own, and it is not a preference.
    //
    // The scheduler above has two threads and four other users: the election timer,
    // the heartbeat, the read barrier and the leadership-transfer timeout. Every one
    // of those is short and bounded. Taking a snapshot is the only work in this class
    // with no bound at all -- it serialises whatever the state machine holds and
    // writes it to disk -- and it used to run there too.
    //
    // The copy-on-write path (see takeSnapshotAsync) already keeps serialisation off
    // the Raft lock, which makes it easy to believe the cost was contained. It is not
    // the lock that decides elections; it is the timers, and they were sharing two
    // threads with the one task that can occupy them indefinitely. On this repo's
    // demo cluster a snapshot costs 5 ms and nothing is visible -- which is precisely
    // the shape of a fault that waits for a bigger state machine to appear.
    //
    // Single-threaded, not a pool: snapshotInProgress already permits only one at a
    // time, so a second thread could never have work.
    this.snapshotExecutor =
        Executors.newSingleThreadExecutor(
            r -> {
              Thread t = new Thread(r, "raft-snapshot-" + config.selfId());
              t.setDaemon(true);
              return t;
            });
    this.applyExecutor =
        Executors.newSingleThreadExecutor(
            r -> {
              Thread t = new Thread(r, "raft-apply-" + config.selfId());
              t.setDaemon(true);
              applyThread = t;
              return t;
            });
    // Still single-threaded at this point (inside the constructor), so
    // it's safe to seed our view of the cluster without holding `lock`.
    // If a previous run already took (or installed) a snapshot, restore
    // the state machine from it and fast-forward past everything it
    // covers (§7) before working out our effective configuration --
    // recomputeEffectiveConfiguration() needs the snapshot to already
    // be in place if the configuration entry it would otherwise scan
    // for has since been compacted away.
    RaftStorage.SnapshotMeta existingSnapshot = store.getSnapshotMeta();
    if (existingSnapshot != null) {
      refuseToStartFromAWitnessSnapshot(existingSnapshot);
      restoreStateMachineFromStoredSnapshot();
      clientSessions.restore(existingSnapshot.sessionData);
      lastApplied.advanceTo(existingSnapshot.lastIncludedIndex);
      commitIndex.set(Math.max(commitIndex.get(), existingSnapshot.lastIncludedIndex));
    }
    recomputeEffectiveConfiguration();
    metrics.registerGauges(
        store::getCurrentTerm,
        commitIndex::get,
        lastApplied::get,
        () -> state.role().ordinal(),
        () -> currentConfiguration.size(),
        store::getLastLogIndex,
        store::getSnapshotIndex);
    metrics.registerWitnessGauge(() -> witness ? 1 : 0);
    metrics.registerPendingGauges(pendingClientRequests::size, this::pendingReadCount);
  }

  /** Every server starts out as a follower (§5.1). */
  public void start() {
    started = true;
    bootGracePending = true;
    log(
        "starting as FOLLOWER, currentTerm="
            + store.getCurrentTerm()
            + ", lastLogIndex="
            + store.getLastLogIndex()
            + ", snapshotIndex="
            + store.getSnapshotIndex()
            + ", configuration="
            + currentConfiguration.keySet());
    // v122: treat startup as leader contact for stickiness purposes. The field initialises to
    // NEVER, i.e. "never heard from a leader", so a node that had only just come up granted
    // (pre-)votes to anyone before it had any chance to hear from the incumbent. During a
    // rolling restart that is the second grant. This does NOT delay our own campaign -- the
    // election timer is driven by resetElectionTimer() below, not by this field -- it only
    // stops us from unseating a leader we have not even listened for yet.
    lastLeaderContactMs = nowMs();
    resetElectionTimer();
  }

  /**
   * Stops this node. When this returns, the node no longer writes to its storage.
   *
   * <p>That includes a snapshot that was already running: it is not cut off in the middle of its
   * write, it is waited for. Without the wait it finishes some time after this method has returned
   * and compacts the log then -- under whoever opened the same storage in the meantime. A node
   * restarted on that storage had restored the older snapshot and found the entries after it gone.
   */
  public void shutdown() {
    scheduler.shutdownNow();
    // The apply thread first: it is the one that hands work to the snapshot thread. Not
    // interrupted -- a state machine in the middle of a transaction finishes it -- but
    // told to stop after the entry it is on.
    stopping = true;
    applyExecutor.shutdown();
    awaitTermination(applyExecutor, APPLY_SHUTDOWN_WAIT_SECONDS, "an entry is still being applied");
    snapshotExecutor.shutdownNow();
    awaitTermination(
        snapshotExecutor, SNAPSHOT_SHUTDOWN_WAIT_SECONDS, "a snapshot is still running");
    lastApplied.close(new FollowerReadException("this server is shutting down"));
    for (RaftTransport transport : peerTransports.values()) {
      transport.close();
    }
  }

  private void awaitTermination(ExecutorService executor, long seconds, String what) {
    boolean interrupted = false;
    try {
      while (true) {
        try {
          if (!executor.awaitTermination(seconds, TimeUnit.SECONDS)) {
            log("shutdown: " + what + " after " + seconds + " s; not waiting any longer");
          }
          return;
        } catch (InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  // ------------------------------------------------------------------
  // Election timer / heartbeats
  // ------------------------------------------------------------------

  /**
   * A follower (or candidate) that hears nothing valid for a randomized interval gives up waiting
   * and starts an election of its own. The randomization is what keeps split votes rare and lets
   * them resolve quickly when they do happen (§5.2).
   *
   * <p>Does nothing if {@link #start()} has not yet been called: a node that is receiving RPCs
   * before being formally admitted to the cluster (e.g. while a §6 AddServer change is propagating)
   * must not start timing out and kicking off elections prematurely, as that would inflate terms
   * and disrupt the current leader.
   */
  void resetElectionTimer() {
    if (!started) return;
    // Only a voter of a one-voter group elects itself at once. A node outside the configuration
    // -- a learner joining a one-node group, or the old node after it removed itself -- arms the
    // timer like any other: startElection() would hand straight back here and recurse until the
    // stack overflows (found moving the one-node Aufwandserfassung server from the Pi to Hetzner).
    if (majority() == 1 && currentConfiguration.containsKey(config.selfId())) {
      startElection();
      return;
    }
    if (electionTimer != null) electionTimer.cancel(false);
    // Invalidate any previously scheduled task, including one that cancel(false)
    // could not stop because it was already running (blocked on `lock`).
    long epoch = electionEpoch.incrementAndGet();
    int timeoutMs = drawElectionTimeoutMs();
    // Issue #2, requester side: the first timer after start() is the one that decides whether
    // a restarting node campaigns before the incumbent's transport has reconnected to it. The
    // measured gap between "starting as FOLLOWER" and the first PreVote was 498-802 ms, i.e.
    // an ordinary timeout expired long before the first heartbeat arrived. Scaling only this
    // one timer buys that window back without slowing down a real failover: from the first
    // reset onwards -- which any heartbeat performs -- the node is on the normal schedule.
    if (witness) {
      // A witness that wins has to hand the lead straight on, which costs a second
      // election. Waiting longer lets a data node that can win do so first; the
      // witness only gets there when none can -- the case it stands for election for.
      timeoutMs *= WITNESS_ELECTION_FACTOR;
    }
    if (bootGracePending) {
      bootGracePending = false;
      timeoutMs *= BOOT_DELAY_FACTOR;
      log(
          "boot grace: first election timer extended to "
              + timeoutMs
              + " ms (factor "
              + BOOT_DELAY_FACTOR
              + ")");
    }
    lastArmedElectionTimeoutMs = timeoutMs;
    electionTimer =
        scheduler.schedule(() -> startElectionIfCurrent(epoch), timeoutMs, TimeUnit.MILLISECONDS);
  }

  /**
   * One randomized election timeout (§5.2), uniformly from the configured range, both ends
   * included.
   */
  int drawElectionTimeoutMs() {
    ElectionTiming timing = timing();
    return timing.electionTimeoutMinMs()
        + random.nextInt(timing.electionTimeoutMaxMs() - timing.electionTimeoutMinMs() + 1);
  }

  /**
   * Entry point for a <em>scheduled</em> election attempt. Re-validates, after acquiring the lock,
   * that the timer that scheduled this task is still the current one -- see {@link #electionEpoch}.
   * A stale task returns silently: it must not reset the timer either, because a live one already
   * exists.
   */
  // Package-private (not private) so the election tests can drive this seam directly:
  // the scheduler is node-internal, so a stale timer task cannot otherwise be reproduced
  // without a probabilistic race.
  void startElectionIfCurrent(long scheduledEpoch) {
    lock.lock();
    try {
      if (scheduledEpoch != electionEpoch.get()) return;
      startElection();
    } finally {
      lock.unlock();
    }
  }

  /**
   * The election timer has expired: what happens now is the role's business ({@link
   * RoleState#onElectionTimeout()}) -- a follower or candidate runs a PreVote round (§4.2.3) and,
   * if it wins it, an election (§5.2); a leader does nothing.
   */
  // Package-private for the election tests -- see startElectionIfCurrent.
  void startElection() {
    lock.lock();
    try {
      state.onElectionTimeout();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Becomes a candidate for {@code newTerm} (§5.2): see {@link CandidateState}.
   *
   * @param leadershipTransfer true only when the incumbent leader told us to campaign via
   *     TimeoutNow (§3.10). Marks the outgoing RequestVote RPCs so voters skip their stickiness
   *     check -- see {@link #handleRequestVote}.
   */
  void startRealElection(long newTerm, boolean leadershipTransfer) {
    // v119: two independent ways in, both of which can arrive late.
    //
    //  * a leader may not campaign (RoleState#mayCampaign) -- it already won a term;
    //    bumping it now would discard its own no-op and every client entry accepted
    //    since, all uncommitted, for nothing.
    //  * newTerm <= currentTerm -- a grant from a PreVote round that has already
    //    been decided (or superseded). Since proposedTerm is always
    //    currentTerm + 1 at the time the round starts, this single comparison
    //    marks the round consumed: the first grant to cross the threshold moves
    //    currentTerm to newTerm, and every later grant of that round fails here.
    //    No separate round-ID bookkeeping is needed.
    if (!state.mayCampaign() || newTerm <= store.getCurrentTerm()) return;
    transitionTo(
        new CandidateState(this, newTerm, leadershipTransfer), () -> currentLeaderId = null);
  }

  /**
   * Takes office for the current term (§5.2). What a leader does from here on is {@link
   * LeaderState}'s; this only swaps the role and stops the election timer.
   */
  void becomeLeaderLocked() {
    LeaderState leader = new LeaderState(this);
    transitionTo(
        leader,
        () -> {
          currentLeaderId = config.selfId();
          metrics.electionWon();
          log("elected LEADER for term " + store.getCurrentTerm());
          // v119: cancel(false) cannot stop an election task that is already running
          // and merely waiting for this lock. Moving the epoch makes such a task abort
          // when it finally gets in. Without this, a task scheduled a moment before we
          // won would proceed to run a full PreVote round for term+1 and unseat us.
          electionEpoch.incrementAndGet();
          if (electionTimer != null) electionTimer.cancel(false);
        });
  }

  /**
   * Makes {@code next} this server's role: the old role's {@link RoleState#exit()}, then {@code
   * between} (may be {@code null}), then the new role's {@link RoleState#enter()}. The new role is
   * in place before it enters, so whatever {@code enter()} triggers -- a storage callback that runs
   * at once, say -- already finds it. Caller must hold {@code lock}.
   */
  void transitionTo(RoleState next, Runnable between) {
    RoleState previous = state;
    if (previous != next) {
      previous.exit();
    }
    state = next;
    if (between != null) {
      between.run();
    }
    if (previous != next) {
      next.enter();
    }
  }

  /** One line per peer per {@value #FAILURE_LOG_THROTTLE_MS} ms — enough to see it, not a flood. */
  void logThrottled(String peerId, String message) {
    long now = System.currentTimeMillis();
    Long last = peerLastFailureLogMs.get(peerId);
    if (last != null && now - last < FAILURE_LOG_THROTTLE_MS) return;
    peerLastFailureLogMs.put(peerId, now);
    logWarn(peerId + ": " + message);
  }

  /**
   * Steps down to follower, whether because we just learned of a higher term, some other server has
   * already established itself as leader for our current term (§5.2), or we just finished
   * committing a configuration that removed us from the cluster (§6). What a leader gives up on the
   * way is in {@link LeaderState#exit()}. A follower that only learns a higher term stays the same
   * {@link FollowerState}.
   *
   * @return the follower this server now is
   */
  FollowerState becomeFollowerLocked(long newTerm) {
    RoleState previous = state;
    ServerRole previousRole = previous.role();
    long previousTerm = store.getCurrentTerm();
    if (newTerm > store.getCurrentTerm()) {
      store.setTermAndVote(newTerm, null);
    }
    FollowerState follower = previous.asFollower();
    if (follower == null) {
      follower = new FollowerState(this);
      // The leader's exit runs here, while it is still the role -- as before the split, the
      // state machines hear of the lost leadership before anybody can see this node as a
      // follower.
      previous.exit();
    }
    // oldConfiguration is NOT cleared here. It mirrors the latest configuration entry in the
    // log, and stepping down does not change the log: a server that is in C_old,new stays in
    // it, as a follower and as a candidate, until an entry says otherwise. Clearing it here
    // let a node that had merely seen a higher term campaign on a majority of C_new alone.
    metrics.stepDown();
    // v119: this used to be entirely silent -- only metrics.stepDown() recorded it.
    // A step-down is the single most load-bearing event when reading an election
    // trace, and its absence from the log was read (in issue B) as proof that no
    // step-down had happened. Absence of a log line was never evidence of absence.
    if (previousRole != ServerRole.FOLLOWER || newTerm > previousTerm) {
      log(
          "stepping down: "
              + previousRole
              + " term "
              + previousTerm
              + " -> FOLLOWER term "
              + store.getCurrentTerm());
    }
    state = follower;
    if (follower != previous) {
      follower.enter();
    }
    resetElectionTimer();
    return follower;
  }

  /**
   * Fails every client request whose entry has not committed. Called when this node stops leading.
   * Caller must hold {@code lock}.
   *
   * <p>The requests are keyed by log index, and after a step-down the index no longer identifies
   * the entry: the next leader may overwrite ours with one of its own, and when that one is applied
   * here the waiting client would be handed its result -- told that a write succeeded which no
   * longer exists. So the answer from here is the honest one, "not the leader any more, outcome
   * unknown": the entry may still commit under the next leader, and a client that needs to know
   * resubmits with its session (§8), which tells a repeat from a first application.
   *
   * <p>Entries at or below commitIndex are left alone. They are committed, they are ours, and the
   * apply loop that may be running further up this very call stack answers them.
   */
  void failUncommittedClientRequestsLocked() {
    if (pendingClientRequests.isEmpty()) return;
    long committed = commitIndex.get();
    pendingClientRequests
        .entrySet()
        .removeIf(
            pending -> {
              if (pending.getKey() <= committed) return false;
              pending.getValue().completeExceptionally(new NotLeaderException(null));
              return true;
            });
  }

  // ------------------------------------------------------------------
  // RequestVote RPC (Figure 2)
  // ------------------------------------------------------------------

  /**
   * RequestVote receiver logic: grants at most one vote per term, and only to a candidate whose log
   * is at least as up to date as our own (§5.2, §5.4.1).
   */
  public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
    lock.lock();
    try {
      long currentTerm = store.getCurrentTerm();

      // v125 (§4.2.3): while we still hear from a leader, ignore the request outright --
      // BEFORE adopting its term. Denying the vote but adopting the term would be no
      // protection at all: the term bump alone deposes our leader and forces a fresh
      // election, which is the disruption stickiness exists to prevent. The PreVote handler
      // has had this guard since the beginning; RequestVote never did, so a candidate that
      // skips PreVote (or an old/hostile peer) could still unseat a healthy leader.
      //
      // The exception is a leadership transfer: there the incumbent itself asked the
      // candidate to campaign, so every voter's "I still hear a leader" is true and
      // irrelevant. Without this carve-out, adding the guard would break transferLeadership.
      if (!request.getLeadershipTransfer() && hasLeaderStickiness()) {
        log(
            "denied vote to "
                + request.getCandidateId()
                + " for term "
                + request.getTerm()
                + " (stickiness: leader "
                + currentLeaderId
                + " still active"
                + ", sinceLeaderContact="
                + state.sinceLeaderContact()
                + "), term not adopted");
        return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
      }

      if (request.getTerm() > currentTerm) {
        becomeFollowerLocked(request.getTerm());
        currentTerm = request.getTerm();
      }

      if (request.getTerm() < currentTerm) {
        return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
      }

      String votedFor = store.getVotedFor();
      boolean canVote = (votedFor == null || votedFor.equals(request.getCandidateId()));
      boolean logOk = isLogAtLeastAsUpToDate(request.getLastLogIndex(), request.getLastLogTerm());

      if (canVote && logOk) {
        store.setTermAndVote(currentTerm, request.getCandidateId());
        resetElectionTimer();
        metrics.voteGranted();
        log("granted vote to " + request.getCandidateId() + " for term " + currentTerm);
        return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(true).build();
      }
      // Say why. This return was silent, and on 2026-11-25 that silence cost an hour on
      // a cluster where a leadership transfer kept failing: the target campaigned, every
      // voter adopted its term, nobody granted it anything, and no node anywhere recorded
      // a reason. The PreVote handler learned this in v122 (issue #2) -- "the one side
      // that knows the reason was the silent one" -- and RequestVote never did.
      log(
          "denied vote to "
              + request.getCandidateId()
              + " for term "
              + currentTerm
              + " (canVote="
              + canVote
              + ", logOk="
              + logOk
              + ", votedFor="
              + votedFor
              + ", mine="
              + store.getLastLogTerm()
              + "/"
              + store.getLastLogIndex()
              + ", theirs="
              + request.getLastLogTerm()
              + "/"
              + request.getLastLogIndex()
              + ", transfer="
              + request.getLeadershipTransfer()
              + ")");
      return RequestVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
    } finally {
      lock.unlock();
    }
  }

  /**
   * §5.4.1: compares the (term, index) of each log's last entry -- the log with the later term
   * wins; if the terms tie, the longer log wins.
   */
  private boolean isLogAtLeastAsUpToDate(long otherLastIndex, long otherLastTerm) {
    long myLastTerm = store.getLastLogTerm();
    long myLastIndex = store.getLastLogIndex();
    if (otherLastTerm != myLastTerm) return otherLastTerm > myLastTerm;
    return otherLastIndex >= myLastIndex;
  }

  // ------------------------------------------------------------------
  // PreVote RPC (§4.2.3 / §9.6) + Leader Stickiness
  // ------------------------------------------------------------------

  /**
   * Leader stickiness: returns true if this server has heard from a valid leader recently enough
   * that it should refuse to grant (Pre)Votes. This prevents a candidate from disrupting a
   * functioning cluster -- especially a partitioned node whose term inflated while isolated. The
   * answer is the role's ({@link RoleState#hasLeaderContact()}): a leader has contact with itself.
   *
   * <p>v122: before a leader counted as having contact, {@code lastLeaderContactMs} -- only ever
   * written by {@link #handleAppendEntries}, which a leader never receives -- read as frozen on the
   * leader, stickiness was permanently false on exactly the one node whose refusal matters most,
   * and the leader's grant alone was enough to unseat it (issue #2).
   */
  private boolean hasLeaderStickiness() {
    return state.hasLeaderContact();
  }

  @Override
  public PreVoteResponse handlePreVote(PreVoteRequest request) {
    lock.lock();
    try {
      long currentTerm = store.getCurrentTerm();

      if (request.getTerm() < currentTerm) {
        return PreVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(false).build();
      }

      boolean logOk = isLogAtLeastAsUpToDate(request.getLastLogIndex(), request.getLastLogTerm());
      boolean sticky = hasLeaderStickiness();
      boolean grant = logOk && !sticky;
      // v122: say who asked, what we answered, and why. Issue #2 could name the granting
      // peer only by elimination, because the responder logged nothing at all -- the one
      // side that knows the reason was the silent one.
      log(
          (grant ? "granted" : "denied")
              + " pre-vote to "
              + request.getCandidateId()
              + " for term "
              + request.getTerm()
              + " (logOk="
              + logOk
              + ", stickiness="
              + sticky
              + ", role="
              + state.role()
              + ", sinceLeaderContact="
              + state.sinceLeaderContact()
              + ")");
      return PreVoteResponse.newBuilder().setTerm(currentTerm).setVoteGranted(grant).build();
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // AppendEntries RPC (Figure 2)
  // ------------------------------------------------------------------

  /**
   * AppendEntries receiver logic (§5.3): rejects requests of a stale leader, makes this server a
   * follower of the sender if it is not one already, and hands the request to {@link
   * FollowerState#handleAppendEntries}.
   */
  public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
    lock.lock();
    try {
      long currentTerm = store.getCurrentTerm();

      // Rule 1: a leader from an earlier term is stale; reject it.
      if (request.getTerm() < currentTerm) {
        return AppendEntriesResponse.newBuilder()
            .setTerm(currentTerm)
            .setSuccess(false)
            .setConflictLastLogIndex(store.getLastLogIndex())
            .build();
      }

      // A request with term >= currentTerm proves a legitimate leader
      // is active, so we recognize it and become/stay a follower,
      // resetting our own timer either way.
      FollowerState follower = state.asFollower();
      if (request.getTerm() > currentTerm || follower == null) {
        follower = becomeFollowerLocked(request.getTerm());
      }
      return follower.handleAppendEntries(request);
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // InstallSnapshot RPC (§7)
  // ------------------------------------------------------------------

  /**
   * InstallSnapshot receiver logic (§7, Figure 13): rejects a stale leader, makes this server a
   * follower of the sender if it is not one already, and hands the chunk to {@link
   * FollowerState#handleInstallSnapshot}.
   */
  public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
    lock.lock();
    try {
      long currentTerm = store.getCurrentTerm();

      if (request.getTerm() < currentTerm) {
        return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).build();
      }
      FollowerState follower = state.asFollower();
      if (request.getTerm() > currentTerm || follower == null) {
        follower = becomeFollowerLocked(request.getTerm());
      }
      return follower.handleInstallSnapshot(request);
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // Leader: replication
  // ------------------------------------------------------------------

  /**
   * Discards a peer's cached transport and builds a fresh one (§v117). A new channel performs a
   * fresh DNS resolution and a fresh connection, healing a channel stuck against a peer that has
   * been recreated. Caller must hold {@code lock}. No-op if the peer is no longer a replication
   * target (its address is gone from every configuration map).
   */
  void rebuildTransportLocked(String peerId) {
    String address = addressOf(peerId);
    if (address == null) return;
    RaftTransport old = peerTransports.remove(peerId);
    if (old != null) {
      try {
        old.close();
      } catch (RuntimeException ignored) {
        /* best effort */
      }
    }
    peerTransports.put(peerId, transportFactory.connect(address));
    peerConsecutiveFailures.put(peerId, 0);
    log(
        "Peer-Transport zu "
            + peerId
            + " ("
            + address
            + ") nach "
            + MAX_CONSECUTIVE_FAILURES_BEFORE_REBUILD
            + " Fehlern in Folge neu aufgebaut");
  }

  /** The current "host:port" for a peer, looked up across every configuration map. */
  private String addressOf(String peerId) {
    String a = currentConfiguration.get(peerId);
    if (a == null) a = currentLearners.get(peerId);
    if (a == null && oldConfiguration != null) a = oldConfiguration.get(peerId);
    if (a == null) a = config.peerAddresses().get(peerId);
    return a;
  }

  // ------------------------------------------------------------------
  // Applying committed entries
  // ------------------------------------------------------------------

  /**
   * Tells the apply thread that there may be something to do: newly committed entries (§5.3), or a
   * snapshot installed from the leader that the state machines have yet to be restored from (§7).
   * Returns at once; the work happens on the apply thread, without {@link #lock}. Any thread may
   * call it, with or without the lock. Signals that arrive while a drain is queued are folded into
   * it.
   */
  void signalApply() {
    if (stopping || !applyQueued.compareAndSet(false, true)) {
      return;
    }
    try {
      applyExecutor.execute(this::drainApplyQueue);
    } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
      applyQueued.set(false);
    }
  }

  /**
   * Kept for the callers that commit entries: the leader moving its commit index, the follower
   * taking the leader's. Applying itself is no longer done in their stack, see {@link
   * #signalApply()}.
   */
  void applyCommittedEntries() {
    signalApply();
  }

  /**
   * The apply thread's loop: applies everything committed, batch by batch, then checks whether a
   * snapshot is due (§7). Runs on the apply thread only.
   *
   * <p>A batch is taken from the log under {@link #lock} and applied without it. That is safe
   * because nothing at or below the commit index is ever taken out of the log again except by a
   * snapshot: our own, which only ever covers what this thread has applied, or one installed from
   * the leader, which this thread notices under the same hold of the lock in which it takes the
   * next batch ({@link #restoreInstalledSnapshotLocked}).
   */
  private void drainApplyQueue() {
    applyQueued.set(false);
    try {
      while (!stopping) {
        List<LogEntry> batch = new ArrayList<>();
        long first;
        lock.lock();
        try {
          restoreInstalledSnapshotLocked();
          first = lastApplied.get() + 1;
          long last = Math.min(commitIndex.get(), first + APPLY_BATCH - 1);
          for (long index = first; index <= last; index++) {
            batch.add(store.getLogEntry(index));
          }
        } finally {
          lock.unlock();
        }
        if (batch.isEmpty()) {
          break;
        }
        for (int i = 0; i < batch.size() && !stopping; i++) {
          applyEntry(first + i, batch.get(i));
        }
      }
      if (!stopping) {
        maybeTakeSnapshot();
      }
    } catch (RuntimeException | Error e) {
      // Nothing was applied past the entry that failed; lastApplied still stands before it,
      // and the next signal tries it again. Logged once per entry -- the retries come with
      // every heartbeat.
      long failed = lastApplied.get() + 1;
      if (failed != lastApplyFailureIndex) {
        lastApplyFailureIndex = failed;
        LOG.error(
            "[{}] applying entry {} failed; applying stops here until it succeeds",
            config.selfId(),
            failed,
            e);
      }
    }
  }

  /**
   * Returns once the apply thread has applied every entry committed when this was called, and done
   * what follows a drain (a snapshot that has come due). For tests that drive the RPC handlers by
   * hand and then look at the state machine.
   */
  void awaitApplyIdle() {
    try {
      applyExecutor.submit(this::drainApplyQueue).get(10, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while waiting for the apply thread", e);
    } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException e) {
      throw new IllegalStateException("the apply thread did not get through", e);
    }
  }

  /**
   * Restores the state machines from the stored snapshot if it lies beyond what they hold: the
   * follower has installed one from the leader (§7, {@link FollowerState#handleInstallSnapshot}).
   * The RPC handler only stores it; the state machines belong to this thread. On the apply thread,
   * under {@link #lock}, so the log cannot change while the state jumps.
   */
  private void restoreInstalledSnapshotLocked() {
    RaftStorage.SnapshotMeta snapshot = store.getSnapshotMeta();
    if (snapshot == null || snapshot.lastIncludedIndex <= lastApplied.get()) {
      return;
    }
    restoreStateMachineFromStoredSnapshot();
    // The table belongs to the same index as the state it sits beside. Keeping our own
    // would pair the leader's state with our older idea of which commands produced it.
    clientSessions.restore(snapshot.sessionData);
    lastApplied.advanceTo(snapshot.lastIncludedIndex);
    log("state machines restored from the snapshot through index " + snapshot.lastIncludedIndex);
  }

  /**
   * Applies one committed entry: feeds a command to its state machine (§5.3, §8 for a tagged
   * command), or acts on a configuration entry -- whose membership change already took effect when
   * it was appended (§6); commitment only additionally lets the leader propose C_new or step down
   * if it removed itself. Then moves {@link #lastApplied} and wakes the waiting client. On the
   * apply thread; takes {@link #lock} only for the configuration steps.
   */
  private void applyEntry(long index, LogEntry entry) {
    byte[] result;
    RuntimeException refusal = null;
    if (entry.hasConfiguration()) {
      result = new byte[0];
      ClusterConfiguration cfg = entry.getConfiguration();
      boolean isJoint = cfg.getOldMembersCount() > 0;
      boolean stillAMember =
          cfg.getMembersList().stream().anyMatch(member -> member.getId().equals(config.selfId()));
      lock.lock();
      try {
        proposeFinalConfigurationLocked(index);
        if (state.asLeader() != null && !stillAMember && !isJoint) {
          log("stepping down: committed configuration no longer includes us");
          becomeFollowerLocked(store.getCurrentTerm());
        }
      } finally {
        lock.unlock();
      }
    } else if (entry.getClientId().isEmpty()) {
      try {
        result = applyToItsStateMachine(index, entry);
      } catch (StateMachineClosedException closed) {
        // The catalog closed the name before this entry: every server refuses it
        // here alike, and nothing changed.
        result = null;
        refusal = closed;
        metrics.clientRejected();
      }
      if (index == state.noOpIndex()) {
        // A leader that inherited C_old,new from its predecessor: with its no-op
        // committed, the joint entry before it is committed too.
        lock.lock();
        try {
          proposeFinalConfigurationLocked(index);
        } finally {
          lock.unlock();
        }
      }
    } else {
      // §8: a tagged command reaches its state machine once. The entry itself
      // stays in the log either way -- it was committed, and every server has to
      // reach this same verdict from the same table at the same index. The
      // verdict comes before the routing: whether a command is a repeat does not
      // depend on which state machine it is for.
      ClientSessions.Lookup seen =
          clientSessions.begin(entry.getClientId(), entry.getSequence(), entry.getAckedSequence());
      switch (seen.kind()) {
        case DUPLICATE -> {
          result = seen.result();
          metrics.clientDuplicate();
        }
        case STALE -> {
          result = null;
          refusal = new StaleClientRequestException(entry.getClientId(), entry.getSequence());
          metrics.clientDuplicate();
        }
        default -> {
          byte[] applied = null;
          try {
            applied = applyToItsStateMachine(index, entry);
            clientSessions.record(entry.getClientId(), entry.getSequence(), applied);
          } catch (StateMachineClosedException closed) {
            // Not recorded in the session: the command was not applied.
            refusal = closed;
            metrics.clientRejected();
          }
          result = applied;
        }
      }
    }
    // Only now: whoever reads lastApplied finds the entry's effect in the state machine.
    lastApplied.advanceTo(index);
    metrics.entryApplied();
    CompletableFuture<byte[]> pending = pendingClientRequests.remove(index);
    if (pending != null) {
      if (refusal != null) {
        pending.completeExceptionally(refusal);
      } else {
        pending.complete(result);
      }
    }
  }

  /**
   * Second phase of joint consensus (§6): once C_old,new is committed, the leader proposes C_new.
   * Called while applying the entry at {@code appliedIndex}; does nothing unless this node leads,
   * the configuration in effect is a joint one, and that entry has been reached. Caller must hold
   * {@code lock}.
   *
   * <p>Asked from two places, because C_old,new can commit under two leaders: the one that proposed
   * it, when the joint entry itself is applied, and a successor that found it in its log, when its
   * own no-op is applied. Without the second the cluster stays in the joint configuration for good
   * -- still correct, and dependent on a majority of servers that were on their way out.
   */
  private void proposeFinalConfigurationLocked(long appliedIndex) {
    LeaderState leader = state.asLeader();
    if (leader == null || oldConfiguration == null || currentConfigurationIndex > appliedIndex) {
      return;
    }
    log("joint config C_old,new committed; proposing final C_new");
    leader.appendAndReplicateLocked(
        LogEntry.newBuilder().setConfiguration(configProto(currentConfiguration, currentLearners)));
  }

  // ------------------------------------------------------------------
  // Log compaction / COW snapshot isolation (§7, §5.1)
  // ------------------------------------------------------------------

  /**
   * Takes a new snapshot if enough newly applied entries have piled up since the last one. On the
   * apply thread, without {@code lock}.
   */
  private void maybeTakeSnapshot() {
    if (witness) {
      lock.lock();
      try {
        compactWitnessLogLocked(false);
      } finally {
        lock.unlock();
      }
      return;
    }
    if (snapshotInProgress) return;
    if (lastApplied.get() - store.getSnapshotIndex() < config.snapshotThreshold()) {
      return;
    }
    // v116: never compact while still catching up. The apply thread gets here after every
    // batch, including the partial batches a lagging follower/learner receives during catch-up
    // (commitIndex is capped at the last entry actually stored). The threshold can therefore be
    // crossed at an intermediate index while the leader has committed far beyond it -- and
    // snapshotting there would fold a mid-catch-up state and discard the log up to it before
    // the remaining entries are even applied. Only snapshot once level with what the leader
    // says is committed: the caught-up predicate from isCaughtUp() (v105) minus the lease
    // clause. A lagging lease must not stop a learner from compacting; a lagging apply must.
    // On the leader leaderCommitSeen() collapses to commitIndex, which lastApplied has just
    // been driven up to, so this is transparent there.
    if (appliedIndex() < leaderCommitSeen()) {
      return;
    }
    takeSnapshotAsync();
  }

  /**
   * Copy-on-write snapshot isolation (§5.1): the expensive work (serialization + disk I/O) runs on
   * the snapshot thread. Only {@link #captureCowSnapshot} runs here, on the apply thread, where no
   * entry is applied meanwhile -- it must be fast (shallow copy, not serialization). The Raft lock
   * is held only to read the term and the configuration that go with the index.
   */
  private void takeSnapshotAsync() {
    long applied = lastApplied.get();
    long includedTerm;
    byte[] configurationData;
    lock.lock();
    try {
      if (applied <= store.getSnapshotIndex()) {
        return;
      }
      includedTerm = store.getTermAt(applied);
      configurationData = configProto(currentConfiguration, currentLearners).toByteArray();
    } finally {
      lock.unlock();
    }
    // Timed separately from the body below, and it is the more dangerous half: this
    // runs on the apply thread, so whatever the state machine does here delays every
    // entry after it (it no longer delays heartbeats and votes: the Raft lock is not
    // held). The SPI asks implementations to be cheap here, and permits them not to be --
    // a state machine backed by a database table may read it whole, because deferring a
    // read of a mutating table is the worse mistake.
    long captureStartNanos = System.nanoTime();
    StateMachine.SnapshotWriter cowSnapshot = captureCowSnapshot();
    metrics
        .captureSnapshotTimer()
        .record(System.nanoTime() - captureStartNanos, TimeUnit.NANOSECONDS);
    // Serialised here, on the apply thread, and not in the background task below: the
    // table has to be the one that belongs to `applied`, and the next entry this thread
    // applies changes it. It is small -- one entry per client and only the results not
    // yet acknowledged.
    byte[] sessionData = clientSessions.toBytes();

    snapshotInProgress = true;
    snapshotExecutor.execute(
        () -> {
          // Timed, because this body occupies one of the scheduler's two threads, and the
          // other four users of that pool are the heartbeat, the election timer, the read
          // barrier and the transfer timeout. How long a snapshot takes is therefore a
          // statement about availability, and until this timer existed nothing measured
          // it: raft.snapshot.taken counts them, and a count cannot tell a 5 ms snapshot
          // from a 2 s one. See raft.snapshot.duration.
          long startNanos = System.nanoTime();
          try {
            if (applied <= store.getSnapshotIndex()) {
              return;
            }
            // Written straight into the backend's file; the sink leaves the stored
            // snapshot and the log alone until commit, and drops this one there if a
            // newer snapshot was installed while it was being written.
            try (RaftStorage.SnapshotSink sink = store.beginSnapshot(applied, includedTerm)) {
              cowSnapshot.writeTo(sink.stream());
              sink.commit(configurationData, sessionData);
            } catch (IOException e) {
              logWarn("snapshot through index " + applied + " failed and was discarded: " + e);
              return;
            }
            metrics.snapshotTaken();
            metrics
                .takeSnapshotTimer()
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            log(
                "snapshotted through index "
                    + applied
                    + " (term "
                    + includedTerm
                    + "); log entries at or before it have been discarded");
          } finally {
            snapshotInProgress = false;
          }
        });
  }

  /**
   * COW snapshot capture (§5.1): called on the apply thread, between two entries, to obtain a
   * lightweight, immutable reference to the state machine's current state. The returned supplier
   * serializes the snapshot lazily when invoked on a background thread — keeping serialization and
   * disk I/O out of the critical path. Implementations like {@code KeyValueStateMachine} do a fast
   * {@code new HashMap<>(data)} here instead of serializing.
   */
  private StateMachine.SnapshotWriter captureCowSnapshot() {
    return stateMachines.prepareSnapshotWriter();
  }

  /**
   * Synchronous snapshot for {@link #snapshotNow()} — blocks until complete. On the apply thread,
   * which applies nothing meanwhile.
   */
  private void takeSnapshotSync() {
    long applied = lastApplied.get();
    long includedTerm;
    byte[] configurationData;
    lock.lock();
    try {
      if (applied <= store.getSnapshotIndex()) {
        return;
      }
      includedTerm = store.getTermAt(applied);
      configurationData = configProto(currentConfiguration, currentLearners).toByteArray();
    } finally {
      lock.unlock();
    }
    // Timed like the async path, and this one is the worse of the two: it holds the
    // apply thread throughout. A measurement that only covered the background path would
    // report the cheaper case.
    long startNanos = System.nanoTime();
    try (RaftStorage.SnapshotSink sink = store.beginSnapshot(applied, includedTerm)) {
      stateMachines.writeSnapshot(sink.stream());
      sink.commit(configurationData, clientSessions.toBytes());
    } catch (IOException e) {
      throw new UncheckedIOException("snapshot through index " + applied + " failed", e);
    }
    metrics.snapshotTaken();
    metrics.takeSnapshotTimer().record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    log(
        "snapshotted through index "
            + applied
            + " (term "
            + includedTerm
            + "); log entries at or before it have been discarded");
  }

  /**
   * Forces an immediate snapshot regardless of the configured threshold -- mainly useful for
   * demos/manual testing via the {@code SNAPSHOT} CLI command; normal operation triggers this on
   * its own via {@link #maybeTakeSnapshot}.
   *
   * <p>Runs on the apply thread, after every entry committed so far has been applied, and returns
   * when the snapshot is stored.
   */
  public void snapshotNow() {
    if (witness) {
      lock.lock();
      try {
        compactWitnessLogLocked(true);
      } finally {
        lock.unlock();
      }
      return;
    }
    if (Thread.currentThread() == applyThread) {
      takeSnapshotSync();
      return;
    }
    try {
      applyExecutor
          .submit(
              () -> {
                drainApplyQueue();
                takeSnapshotSync();
              })
          .get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while waiting for the snapshot", e);
    } catch (java.util.concurrent.ExecutionException e) {
      if (e.getCause() instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw new IllegalStateException("snapshot failed", e.getCause());
    }
  }

  /** This server's current snapshot boundary (§7), or 0 if it has never taken or installed one. */
  public long snapshotIndex() {
    return store.getSnapshotIndex();
  }

  /**
   * The highest commit index the LEADER has reported to this node (v105). A follower compares it
   * with its own {@link #appliedIndex()} to answer "am I actually up to date?" — the question
   * nobody could answer during the outage, when three nodes had an empty state machine and
   * nonetheless reported healthy.
   */
  public long leaderCommitSeen() {
    return Math.max(leaderCommitSeen, commitIndex.get());
  }

  /**
   * Is this node caught up enough to serve reads? A leader always is. A follower must have heard
   * from the leader recently AND have applied everything the leader said was committed.
   */
  public boolean isCaughtUp() {
    return state.isCaughtUp();
  }

  /**
   * The current commit index — the highest log index known to be committed on this node. A direct
   * read; for a linearizable, leader-confirmed value use {@link #readIndex()}.
   */
  public long commitIndex() {
    return commitIndex.get();
  }

  /** The current applied index — the highest log index applied to the state machine. */
  public long appliedIndex() {
    return lastApplied.get();
  }

  /**
   * The leader this node last heard of in its term, itself if it leads; empty while it knows none.
   * A hint, as in {@link NotLeaderException}: an application passes it on to a caller that needs
   * the leader.
   */
  public java.util.Optional<String> knownLeaderId() {
    return java.util.Optional.ofNullable(currentLeaderId);
  }

  /**
   * What this node's catalog holds for a name, as far as this node has applied its log; empty for
   * an unknown name and on a node without catalog. For any thread. An application asks it where a
   * state machine that it no longer serves has gone.
   */
  public java.util.Optional<CatalogEntry> catalogEntry(String name) {
    return stateMachines.catalog().flatMap(catalog -> catalog.entry(name));
  }

  // ------------------------------------------------------------------
  // Client interaction (§8). A command submitted with a client id and a
  // sequence number is applied exactly once; one submitted without is
  // applied on every arrival, as it always was.
  // ------------------------------------------------------------------

  /**
   * Appends a client command to the leader's log and kicks off replication. A non-leader fails fast
   * with a hint about who the leader is, mirroring how §8 describes clients being redirected.
   */
  public CompletableFuture<byte[]> submitCommand(byte[] command) {
    return submitCommand(StateMachineRegistry.APPLICATION, command);
  }

  /**
   * Like {@link #submitCommand(byte[])}, for the state machine registered under {@code
   * stateMachine}; the empty name is the application state machine. The command is applied by that
   * state machine alone, on every server.
   *
   * <p>Fails with {@link UnknownStateMachineException} and appends nothing if this server has no
   * state machine of that name.
   */
  public CompletableFuture<byte[]> submitCommand(String stateMachine, byte[] command) {
    lock.lock();
    try {
      if (witness) {
        metrics.clientRejected();
        return failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = state.asLeader();
      if (leader == null) {
        metrics.clientRejected();
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (leader.transferTarget() != null) {
        metrics.clientRejected();
        return failedFuture(new NotLeaderException(leader.transferTarget()));
      }
      if (overloadedWithWritesLocked()) {
        return failedFuture(new OverloadedException("commands", pendingClientRequests.size()));
      }
      LogEntry.Builder entry;
      try {
        entry = entryForLocked(stateMachine, command);
      } catch (RuntimeException e) {
        metrics.clientRejected();
        return failedFuture(e);
      }
      return appendPreparedLocked(leader, entry);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Submits a command that takes effect exactly once however often it is submitted (§8). {@code
   * (clientId, sequence)} names the command; a caller that did not get an answer submits the same
   * pair again -- to this node or, after a leader change, to the next one -- and receives the
   * result of the first application.
   *
   * <p>Every submission is appended and committed, duplicates included: whether a command is a
   * duplicate is only known for certain at apply time, when everything before it has been applied.
   * Rejecting it earlier from the leader's current view would miss the copy that is still in flight
   * in the log.
   *
   * @param clientId unique per client instance; must not be empty
   * @param sequence this command's number, from 1, growing by one per new command
   * @param ackedSequence the highest sequence up to which the client has received every response;
   *     results at or below it are dropped, and a command at or below it fails with {@link
   *     StaleClientRequestException}
   */
  public CompletableFuture<byte[]> submitCommand(
      byte[] command, String clientId, long sequence, long ackedSequence) {
    return submitCommand(
        StateMachineRegistry.APPLICATION, command, clientId, sequence, ackedSequence);
  }

  /**
   * Like {@link #submitCommand(byte[], String, long, long)}, for the state machine registered under
   * {@code stateMachine}. A state machine that implements {@link LeaderPreparation} sees every
   * submission, a repeat included: the repeat is prepared and appended again and then answered with
   * the first result, so what its {@code prepare} put into the repeat is never applied.
   */
  public CompletableFuture<byte[]> submitCommand(
      String stateMachine, byte[] command, String clientId, long sequence, long ackedSequence) {
    if (clientId == null || clientId.isEmpty()) {
      return failedFuture(new IllegalArgumentException("clientId must not be empty"));
    }
    if (sequence < 1 || ackedSequence >= sequence) {
      return failedFuture(
          new IllegalArgumentException(
              "sequence must be >= 1 and above ackedSequence (sequence="
                  + sequence
                  + ", ackedSequence="
                  + ackedSequence
                  + ")"));
    }
    lock.lock();
    try {
      if (witness) {
        metrics.clientRejected();
        return failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = state.asLeader();
      if (leader == null) {
        metrics.clientRejected();
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (leader.transferTarget() != null) {
        metrics.clientRejected();
        return failedFuture(new NotLeaderException(leader.transferTarget()));
      }
      if (overloadedWithWritesLocked()) {
        return failedFuture(new OverloadedException("commands", pendingClientRequests.size()));
      }
      LogEntry.Builder entry;
      try {
        entry = entryForLocked(stateMachine, command);
      } catch (RuntimeException e) {
        metrics.clientRejected();
        return failedFuture(e);
      }
      return appendPreparedLocked(
          leader,
          entry.setClientId(clientId).setSequence(sequence).setAckedSequence(ackedSequence));
    } finally {
      lock.unlock();
    }
  }

  /**
   * The node's half of the double dispatch with {@link StateMachine#beforeAppend}. Called under
   * {@code lock} only, from {@link #entryForLocked}.
   */
  private final LeaderAppend leaderAppend =
      new LeaderAppend() {
        @Override
        public byte[] asSubmitted(StateMachine stateMachine, byte[] command) {
          return command;
        }

        @Override
        public byte[] prepared(LeaderPreparation stateMachine, byte[] command) {
          // Under the lock: true for exactly the position this command is appended at.
          // And under the state machine's own monitor: the apply thread applies to it
          // without the Raft lock, and holds that monitor while it does (see
          // applyToItsStateMachine), so prepare never sees an apply half done.
          LeaderPreparation.Leadership leadership =
              new LeaderPreparation.Leadership(
                  store.getCurrentTerm(), lastApplied.get() >= state.noOpIndex());
          byte[] prepared;
          synchronized (stateMachine) {
            prepared = stateMachine.prepare(leadership, command);
          }
          if (prepared == null) {
            throw new IllegalStateException(
                stateMachine.getClass().getSimpleName() + ".prepare returned null");
          }
          preparedUnderThisLeadership.add(stateMachine);
          justPrepared = stateMachine;
          return prepared;
        }
      };

  /**
   * The state machines that prepared a command since this node last became leader: the ones to tell
   * when the leadership is lost. Guarded by {@code lock}.
   */
  private final java.util.Set<LeaderPreparation> preparedUnderThisLeadership =
      java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());

  /**
   * The state machine that prepared the command {@link #entryForLocked} has just built an entry
   * for, {@code null} if it needed no preparation. Taken by the submission that appends the entry.
   * Guarded by {@code lock}.
   */
  private LeaderPreparation justPrepared;

  /**
   * Appends a client's entry and tells the state machine that prepared it, at the one point where
   * the entry is in this leader's log and nothing has been done with it yet: before it is
   * replicated and before it can be committed and applied (on a single node that happens within
   * this call). Caller must hold {@code lock}.
   */
  private CompletableFuture<byte[]> appendPreparedLocked(
      LeaderState leader, LogEntry.Builder entry) {
    LeaderPreparation preparedBy = justPrepared;
    justPrepared = null;
    if (preparedBy == null) {
      return leader.appendAndReplicateLocked(entry, null);
    }
    byte[] command =
        (entry.hasNamedCommand() ? entry.getNamedCommand().getCommand() : entry.getCommand())
            .toByteArray();
    return leader.appendAndReplicateLocked(
        entry,
        () -> {
          synchronized (preparedBy) {
            preparedBy.appended(command);
          }
        });
  }

  /** Tells every state machine that prepared under the leadership just lost. Holds {@code lock}. */
  void tellLeadershipLostLocked() {
    for (LeaderPreparation stateMachine : preparedUnderThisLeadership) {
      try {
        synchronized (stateMachine) {
          stateMachine.leadershipLost();
        }
      } catch (RuntimeException e) {
        LOG.warn("{}.leadershipLost failed", stateMachine.getClass().getSimpleName(), e);
      }
    }
    preparedUnderThisLeadership.clear();
    justPrepared = null;
  }

  /**
   * Builds the log entry for a client's command: chooses the state machine it is for and, if that
   * one asks for it, lets it prepare the command. Both ways of submitting a command come through
   * here, so neither can route or prepare differently.
   *
   * <p>Leader only, and before the append: the one point at which a state machine may fix a
   * non-deterministic value into the command (see {@link LeaderPreparation}). What it returns is
   * what every server applies. Caller must hold {@code lock}.
   *
   * @throws UnknownStateMachineException if nothing is registered under the name
   * @throws RuntimeException whatever {@code prepare} threw; nothing is appended
   */
  private LogEntry.Builder entryForLocked(String stateMachine, byte[] command) {
    StateMachine target = stateMachines.require(stateMachine);
    justPrepared = null;
    // The state machine says which kind it is by the method of leaderAppend it calls.
    byte[] prepared = target.beforeAppend(leaderAppend, command);
    LogEntry.Builder entry = LogEntry.newBuilder();
    if (target == stateMachines.application()) {
      entry.setCommand(ByteString.copyFrom(prepared));
    } else {
      entry.setNamedCommand(
          NamedCommand.newBuilder()
              .setStateMachine(stateMachine)
              .setCommand(ByteString.copyFrom(prepared)));
    }
    return entry;
  }

  /**
   * Hands a committed command to the one state machine it is for. A name this server does not have
   * fails here on purpose: skipping a committed entry would let this server's state diverge without
   * a word.
   *
   * @throws StateMachineClosedException if the catalog has closed the name; that is the same on
   *     every server and the caller refuses the entry
   */
  private byte[] applyToItsStateMachine(long index, LogEntry entry) {
    StateMachine target;
    byte[] command;
    if (entry.hasNamedCommand()) {
      NamedCommand namedCommand = entry.getNamedCommand();
      target = stateMachines.require(namedCommand.getStateMachine());
      command = namedCommand.getCommand().toByteArray();
    } else {
      target = stateMachines.application();
      command = entry.getCommand().toByteArray();
    }
    if (target instanceof LeaderPreparation) {
      // The leader prepares commands for this one under the Raft lock while this
      // thread applies without it; the state machine's monitor keeps the two apart
      // (see LeaderPreparation).
      synchronized (target) {
        return target.apply(index, command);
      }
    }
    // With the index: a state machine with durable storage cannot tell a first
    // application from a replay without it (see StateMachine#apply).
    return target.apply(index, command);
  }

  /** How many client sessions this server currently remembers. */
  public int clientSessionCount() {
    return clientSessions.size();
  }

  // ------------------------------------------------------------------
  // Linearizable reads (ReadIndex protocol)
  // ------------------------------------------------------------------

  /**
   * Confirms that this server is still the leader and that all entries up to the current commit
   * index have been applied, so a subsequent read from the state machine is linearizable. The
   * returned future completes with the leader-confirmed <em>read index</em> (the commit index
   * captured at the time of the call) once a majority of peers have confirmed leadership via a
   * heartbeat round and {@code lastApplied >=} that index. Clients use this index as a linearizable
   * read barrier.
   */
  public CompletableFuture<Long> readIndex() {
    lock.lock();
    try {
      if (witness) {
        // Covers reads asked of this node and ReadIndex asked by a follower: a
        // witness leads for the moment it takes to hand the lead on, and there
        // is nothing to gain from serving a read barrier in that moment.
        return CompletableFuture.failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return CompletableFuture.failedFuture(new NotLeaderException(currentLeaderId));
      }
      return leader.readIndex();
    } finally {
      lock.unlock();
    }
  }

  /**
   * Serves a linearizable read (§6.4): confirms leadership with a ReadIndex barrier, waits until
   * the state machine has caught up to the index that barrier captured, and only then reads.
   *
   * <p>The read itself never enters the log. What makes it linearizable is the barrier: when the
   * returned future runs, this server has proof from a majority that it was still the leader when
   * the query arrived, and every command committed before then has been applied.
   *
   * <p>Fails with {@link NotLeaderException} on a follower, carrying the leader hint, exactly as
   * {@link #submitCommand} does -- a client that can find the leader for writes needs no second
   * mechanism for reads.
   */
  public CompletableFuture<byte[]> query(byte[] query) {
    return query(StateMachineRegistry.APPLICATION, query);
  }

  /**
   * Like {@link #query(byte[])}, answered by the state machine registered under {@code
   * stateMachine}; the empty name is the application state machine.
   */
  public CompletableFuture<byte[]> query(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return failedFuture(e);
    }
    return readIndex().thenApply(readIndex -> target.read(query));
  }

  /**
   * Serves a read through the leader lease (§6.4's second option) rather than a ReadIndex barrier:
   * no heartbeat round-trip, the answer comes straight out of the state machine.
   *
   * <p>What this buys and what it costs is on {@link #leaseRead()}. What is worth saying
   * <em>here</em>, because it is the thing people expect and do not get: this is not a switch that
   * serves stale data. {@link #leaseRead()} falls back to {@link #readIndex()} whenever the lease
   * is not currently held, and the lease is held only while a quorum has acknowledged a heartbeat
   * inside the shortest election timeout ({@code election.timeout.min.ms}). A leader cut off from
   * its majority loses the lease within that window and this method then blocks exactly as {@link
   * #query} would.
   *
   * <p>So the exposure is not partition, it is <em>time</em>: the window between the last quorum
   * acknowledgement and the moment the lease is reconsidered. A leader whose clock jumps, or whose
   * process is paused past that window and resumes believing no time passed, can answer from a
   * lease it no longer holds. That is the assumption slide 22 asks you to accept knowingly -- it is
   * about clocks, not about cables.
   */
  public CompletableFuture<byte[]> queryWithLease(byte[] query) {
    return queryWithLease(StateMachineRegistry.APPLICATION, query);
  }

  /** Like {@link #queryWithLease(byte[])}, answered by the named state machine. */
  public CompletableFuture<byte[]> queryWithLease(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return failedFuture(e);
    }
    return leaseRead().thenApply(ignored -> target.read(query));
  }

  /** The names of the state machines registered beside the application's. */
  public java.util.Set<String> stateMachineNames() {
    return stateMachines.names();
  }

  /**
   * Lease-based linearizable read: serves the read immediately (no heartbeat round-trip) if a
   * majority of peers have acknowledged a heartbeat within the election timeout window, proving no
   * other leader could have been elected. Falls back to {@link #readIndex()} if the lease has
   * expired.
   *
   * <p>Assumes bounded clock skew across the cluster. If clocks can diverge by more than {@code
   * election.timeout.min.ms}, use {@link #readIndex()} instead for safety.
   */
  public CompletableFuture<Void> leaseRead() {
    lock.lock();
    try {
      if (witness) {
        return CompletableFuture.failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return CompletableFuture.failedFuture(new NotLeaderException(currentLeaderId));
      }
      CompletableFuture<Void> served = leader.leaseReadOrNull();
      if (served != null) {
        return served;
      }
      return readIndex().thenApply(ignored -> null);
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // Follower reads (§6.4): the leader names the index, the follower reads
  // ------------------------------------------------------------------

  /** How long a follower waits to apply up to the read index before it gives the read up. */
  private static final long FOLLOWER_READ_APPLY_TIMEOUT_MS = 2_000;

  /**
   * Leader side of a follower read: confirms leadership exactly as for a read of its own and hands
   * the requester the index. The requester must be a member or learner of the current
   * configuration; a heartbeat round is not owed to anyone else.
   */
  @Override
  public CompletableFuture<ReadIndexResponse> handleReadIndex(ReadIndexRequest request) {
    String requester = request.getRequesterId();
    long term;
    lock.lock();
    try {
      term = store.getCurrentTerm();
      if (state.asLeader() == null) {
        ReadIndexResponse.Builder refusal = ReadIndexResponse.newBuilder().setTerm(term);
        if (currentLeaderId != null) refusal.setLeaderHint(currentLeaderId);
        return CompletableFuture.completedFuture(refusal.build());
      }
      if (!votingMembers().contains(requester) && !currentLearners.containsKey(requester)) {
        logWarn("refusing ReadIndex from " + requester + ": not a member or learner");
        return CompletableFuture.completedFuture(
            ReadIndexResponse.newBuilder().setTerm(term).build());
      }
    } finally {
      lock.unlock();
    }
    metrics.readIndexServed();
    return readIndex()
        .handle(
            (index, failure) -> {
              ReadIndexResponse.Builder response = ReadIndexResponse.newBuilder().setTerm(term);
              if (failure == null) {
                return response.setSuccess(true).setReadIndex(index).build();
              }
              // Lost the leadership while confirming it: that is the case the round exists
              // to catch, and the answer is "not me", with whoever it is now if known.
              String hint = currentLeaderId;
              if (hint != null && !hint.equals(config.selfId())) response.setLeaderHint(hint);
              return response.build();
            });
  }

  /**
   * A read index this server may read at, whatever its role (§6.4).
   *
   * <p>On the leader this is {@link #readIndex()}. On a follower or learner it asks the leader for
   * the index with the ReadIndex RPC and completes once this server has applied that far -- so a
   * state machine read after it sees every command committed before the call was made, which is
   * linearizability, on a server that is not the leader.
   *
   * <p>Fails with {@link NotLeaderException} if no leader is known or the server asked turned out
   * not to be it, and with {@link FollowerReadException} if this server does not catch up to the
   * index in time. A partitioned follower therefore fails the read; it cannot serve a stale one,
   * because it cannot obtain an index.
   */
  public CompletableFuture<Long> readIndexAnyRole() {
    String leaderId;
    RaftTransport toLeader;
    lock.lock();
    try {
      if (witness) {
        return CompletableFuture.failedFuture(witnessRefusalLocked());
      }
      if (state.asLeader() != null) {
        return readIndex();
      }
      leaderId = currentLeaderId;
      toLeader = leaderId == null ? null : peerTransports.get(leaderId);
    } finally {
      lock.unlock();
    }
    if (toLeader == null) {
      return CompletableFuture.failedFuture(new NotLeaderException(leaderId));
    }
    // Sent without the lock: the answer arrives on a transport thread, and the leader
    // will be sending this server a heartbeat in the meantime that needs the lock.
    return toLeader
        .readIndex(ReadIndexRequest.newBuilder().setRequesterId(config.selfId()).build())
        .thenCompose(
            response -> {
              if (!response.getSuccess()) {
                String hint = response.getLeaderHint().isEmpty() ? null : response.getLeaderHint();
                return CompletableFuture.<Long>failedFuture(new NotLeaderException(hint));
              }
              long index = response.getReadIndex();
              long deadline =
                  System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(FOLLOWER_READ_APPLY_TIMEOUT_MS);
              return awaitAppliedBy(index, deadline).thenApply(ignored -> index);
            });
  }

  /**
   * A linearizable read answered by this server whatever its role: the leader names the index
   * ({@link #readIndexAnyRole()}), this server's own state machine answers.
   */
  public CompletableFuture<byte[]> queryAnyRole(byte[] query) {
    return queryAnyRole(StateMachineRegistry.APPLICATION, query);
  }

  /** Like {@link #queryAnyRole(byte[])}, answered by the named state machine. */
  public CompletableFuture<byte[]> queryAnyRole(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return failedFuture(e);
    }
    boolean follower = state.asLeader() == null;
    return readIndexAnyRole()
        .thenApply(
            index -> {
              if (follower) metrics.followerReadServed();
              return target.read(query);
            });
  }

  /**
   * As {@link #awaitApplied}, but gives up at {@code deadlineNanos} with a {@link
   * FollowerReadException}: this server is too far behind to answer, another one can.
   */
  private CompletableFuture<Void> awaitAppliedBy(long targetIndex, long deadlineNanos) {
    CompletableFuture<Void> reached = lastApplied.await(targetIndex);
    if (reached.isDone()) {
      return reached;
    }
    CompletableFuture<Void> done = new CompletableFuture<>();
    reached.whenComplete(
        (ignored, failure) -> {
          if (failure != null) {
            done.completeExceptionally(failure);
          } else {
            done.complete(null);
          }
        });
    try {
      ScheduledFuture<?> timeout =
          scheduler.schedule(
              () -> {
                lastApplied.forget(targetIndex, reached);
                done.completeExceptionally(
                    new FollowerReadException(
                        "this server has applied "
                            + lastApplied.get()
                            + " and the read needs "
                            + targetIndex
                            + "; it is too far behind"));
              },
              Math.max(0, deadlineNanos - System.nanoTime()),
              TimeUnit.NANOSECONDS);
      done.whenComplete((ignored, failure) -> timeout.cancel(false));
    } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
      done.completeExceptionally(new FollowerReadException("this server is shutting down"));
    }
    return done;
  }

  /** Every voting member, across both configurations while a change is in flight. */
  java.util.Set<String> votingMembers() {
    java.util.Set<String> ids = new java.util.HashSet<>(currentConfiguration.keySet());
    Map<String, String> old = oldConfiguration;
    if (old != null) ids.addAll(old.keySet());
    return ids;
  }

  /**
   * A future that completes once this server's state machines hold the effect of every entry up to
   * {@code targetIndex}. Completed by the apply thread the moment it gets there; nobody polls.
   */
  CompletableFuture<Void> awaitApplied(long targetIndex) {
    return lastApplied.await(targetIndex);
  }

  // ------------------------------------------------------------------
  // Leadership transfer (§3.10)
  // ------------------------------------------------------------------

  /**
   * Transfers leadership to {@code targetId}. The leader stops accepting new client requests,
   * ensures the target's log is fully caught up, then sends a {@code TimeoutNow} RPC so the target
   * starts an election immediately. If the transfer doesn't complete within an election timeout,
   * the leader aborts and resumes normal operation.
   */
  public CompletableFuture<Void> transferLeadership(String targetId) {
    lock.lock();
    try {
      if (witness) {
        // A witness hands the lead on by itself, to whoever can take it first.
        return CompletableFuture.failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return CompletableFuture.failedFuture(new NotLeaderException(currentLeaderId));
      }
      return leader.startLeadershipTransferLocked(targetId);
    } finally {
      lock.unlock();
    }
  }

  @Override
  public TimeoutNowResponse handleTimeoutNow(TimeoutNowRequest request) {
    lock.lock();
    try {
      // Only the leader this node follows may hand it the lead. The transport has already
      // established, under mTLS, that the sender is who it says it is; this is the other
      // half -- that who it is, is the leader. Without it a truthful non-leader (a learner
      // with a perfectly valid certificate) could still make this node campaign.
      //
      // An empty id is a peer from before the field existed. It is let through here so a
      // plaintext cluster can be upgraded node by node; on an mTLS cluster it never gets
      // this far, because an empty claim does not match any certificate.
      String claimed = request.getLeaderId();
      if (!claimed.isEmpty() && !claimed.equals(currentLeaderId)) {
        log(
            "ignoring TimeoutNow from "
                + claimed
                + ": it is not the leader this node "
                + "follows ("
                + currentLeaderId
                + ")");
        return TimeoutNowResponse.newBuilder().setDeclined(true).build();
      }
      if (witness) {
        log(
            "declining TimeoutNow"
                + (claimed.isEmpty() ? "" : " from " + claimed)
                + ": this node is a witness and does not take the lead on request");
        return TimeoutNowResponse.newBuilder().setWitness(true).build();
      }
      log(
          "received TimeoutNow"
              + (claimed.isEmpty() ? "" : " from " + claimed)
              + ", starting immediate election");
      // The incumbent asked us to take over, so our RequestVotes must carry the transfer
      // flag -- every other voter still hears from that (very much alive) leader and would
      // otherwise refuse us on stickiness grounds.
      startRealElection(store.getCurrentTerm() + 1, true);
      return TimeoutNowResponse.getDefaultInstance();
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // Cluster reconfiguration (§6). Two mechanisms coexist here:
  //
  //  * Single-server changes (addServer / removeServer / addLearner /
  //    promoteLearner / removeLearner): changing only one member per step
  //    guarantees the old and new configurations' majorities always share
  //    at least one server, so such a change is just one more log entry,
  //    replicated and committed like a normal command — no joint phase
  //    needed. A second change has to wait for the first to commit
  //    (enforced in rejectIfConfigurationChangePending).
  //
  //  * Arbitrary changes (setConfiguration): full joint consensus
  //    C_old,new. While the joint entry is in effect, every majority
  //    decision (votes, commits, ReadIndex, lease — see Quorum) requires
  //    separate majorities in BOTH configurations; once C_old,new commits,
  //    the leader automatically proposes the final C_new (see
  //    applyCommittedEntries).
  // ------------------------------------------------------------------

  /** Adds a new voting member. Only the leader can do this (§6). */
  public CompletableFuture<byte[]> addServer(String id, String address) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (currentConfiguration.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is already a member"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updated = new LinkedHashMap<>(currentConfiguration);
      updated.put(id, address);
      // If the id is currently a learner, adding it as a voter also
      // removes it from the learner set (that is exactly what
      // promoteLearner does; addServer of a known learner is treated the
      // same, since a member is never simultaneously a learner).
      Map<String, String> updatedLearners = withoutKey(currentLearners, id);
      log("proposing to add " + id + " (" + address + ")");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updated, updatedLearners)));
    } finally {
      lock.unlock();
    }
  }

  /** Removes an existing voting member. Only the leader can do this (§6). */
  public CompletableFuture<byte[]> removeServer(String id) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (!currentConfiguration.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is not a current member"));
      }
      if (currentConfiguration.size() <= 1) {
        return failedFuture(
            new ConfigurationChangeException("refusing to remove the last member of the cluster"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updated = new LinkedHashMap<>(currentConfiguration);
      updated.remove(id);
      log("proposing to remove " + id);
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updated, currentLearners)));
    } finally {
      lock.unlock();
    }
  }

  // ------------------------------------------------------------------
  // Non-voting learners (§4.2.1 of Ongaro's dissertation)
  // ------------------------------------------------------------------

  /**
   * Adds a non-voting learner: the leader begins replicating the log to {@code id} immediately, but
   * it takes no part in elections or commit majorities. This is the safe way to introduce a server
   * that starts far behind -- it catches up as a learner and is only later promoted to a voting
   * member with {@link #promoteLearner}, so the voting majority is never enlarged to include a
   * server that has yet to receive the log. Only the leader can do this.
   */
  public CompletableFuture<byte[]> addLearner(String id, String address) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (currentConfiguration.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is already a voting member"));
      }
      if (currentLearners.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is already a learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updatedLearners = new LinkedHashMap<>(currentLearners);
      updatedLearners.put(id, address);
      log("proposing to add learner " + id + " (" + address + ")");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder()
              .setConfiguration(configProto(currentConfiguration, updatedLearners)));
    } finally {
      lock.unlock();
    }
  }

  /**
   * Removes a non-voting learner (e.g. one that will not be promoted). Only the leader can do this.
   */
  public CompletableFuture<byte[]> removeLearner(String id) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (!currentLearners.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is not a current learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updatedLearners = new LinkedHashMap<>(currentLearners);
      updatedLearners.remove(id);
      log("proposing to remove learner " + id);
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder()
              .setConfiguration(configProto(currentConfiguration, updatedLearners)));
    } finally {
      lock.unlock();
    }
  }

  /**
   * Promotes a caught-up learner to a voting member (§4.2.1): a single-server membership change
   * moving {@code id} from the learner set into the voting configuration. Rejected unless the
   * learner's {@code matchIndex} has reached the leader's commit index, so the enlarged majority
   * never includes a server that is still missing committed entries (which could otherwise stall
   * commits until it catches up). Only the leader can do this.
   */
  public CompletableFuture<byte[]> promoteLearner(String id) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (currentConfiguration.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is already a voting member"));
      }
      if (!currentLearners.containsKey(id)) {
        return failedFuture(new ConfigurationChangeException(id + " is not a learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }
      long match = leader.matchIndexOf(id);
      long target = commitIndex.get();
      if (match < target) {
        return failedFuture(
            new ConfigurationChangeException(
                "learner "
                    + id
                    + " has not caught up yet (matchIndex "
                    + match
                    + " < commitIndex "
                    + target
                    + "); retry once it has"));
      }

      String address = currentLearners.get(id);
      Map<String, String> updatedMembers = new LinkedHashMap<>(currentConfiguration);
      updatedMembers.put(id, address);
      Map<String, String> updatedLearners = withoutKey(currentLearners, id);
      log("promoting learner " + id + " to voting member");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updatedMembers, updatedLearners)));
    } finally {
      lock.unlock();
    }
  }

  private static Map<String, String> withoutKey(Map<String, String> map, String key) {
    if (!map.containsKey(key)) return map;
    Map<String, String> copy = new LinkedHashMap<>(map);
    copy.remove(key);
    return copy;
  }

  /**
   * Joint consensus (§6): atomically replaces the entire cluster membership. This two-phase
   * approach is safe for arbitrary changes (adding and removing multiple servers at once). Phase 1
   * appends C_old,new (requiring majorities from both old and new configs); phase 2 is triggered
   * automatically when C_old,new commits, appending C_new (the final configuration).
   */
  public CompletableFuture<byte[]> setConfiguration(Map<String, String> newMembers) {
    lock.lock();
    try {
      LeaderState leader = state.asLeader();
      if (leader == null) {
        return failedFuture(new NotLeaderException(currentLeaderId));
      }
      if (newMembers.isEmpty()) {
        return failedFuture(
            new ConfigurationChangeException("new configuration must not be empty"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }
      if (newMembers.equals(currentConfiguration)) {
        return CompletableFuture.completedFuture(new byte[0]);
      }

      log("proposing joint configuration C_old,new -> " + newMembers.keySet());
      ClusterConfiguration joint = toJointProto(currentConfiguration, newMembers, currentLearners);
      return leader.appendAndReplicateLocked(LogEntry.newBuilder().setConfiguration(joint));
    } finally {
      lock.unlock();
    }
  }

  /**
   * Returns a failed future if a config change isn't safe right now, or null if it's fine to
   * proceed.
   */
  private CompletableFuture<byte[]> rejectIfConfigurationChangePending() {
    if (witness) {
      // Reached only while a witness leads. It is on its way out; the change
      // belongs to the data node it hands the lead to.
      return failedFuture(witnessRefusalLocked());
    }
    // §4 errata: a leader must commit an entry from its own term
    // before accepting config changes, so it knows the latest
    // committed configuration. The no-op serves this purpose.
    if (commitIndex.get() < state.noOpIndex()) {
      return failedFuture(
          new ConfigurationChangeException(
              "leader has not yet committed an entry in its current term; retry shortly"));
    }
    if (currentConfigurationIndex > commitIndex.get()) {
      return failedFuture(
          new ConfigurationChangeException(
              "a previous configuration change has not committed yet; retry once it has"));
    }
    return null;
  }

  private static CompletableFuture<byte[]> failedFuture(RuntimeException e) {
    CompletableFuture<byte[]> failed = new CompletableFuture<>();
    failed.completeExceptionally(e);
    return failed;
  }

  public RaftMetrics metrics() {
    return metrics;
  }

  public ServerRole role() {
    return state.role();
  }

  /** Current election epoch -- see {@link #electionEpoch}. Package-private, for tests. */
  long electionEpoch() {
    return electionEpoch.get();
  }

  /**
   * The timeout, in milliseconds, that the currently armed election timer was scheduled with; 0
   * before the first one is armed. Package-private, for tests: the boot delay ({@link
   * #BOOT_DELAY_FACTOR}) is otherwise only observable by waiting out a real timer, and a test that
   * sleeps for a second to assert a delay is a test that will one day fail on a loaded build
   * machine for reasons unrelated to the delay.
   */
  volatile int lastArmedElectionTimeoutMs = 0;

  public String currentLeaderId() {
    return currentLeaderId;
  }

  public boolean isTransferInProgress() {
    return state.transferTarget() != null;
  }

  /**
   * Health/readiness signal: can this node currently make progress on client work?
   *
   * <p>Quorum-aware, unlike a bare {@code role}/{@code currentLeaderId} check:
   *
   * <ul>
   *   <li>a {@code LEADER} is ready only while it holds a fresh lease — a majority of the
   *       configuration (counting itself) acknowledged within the election-timeout window ({@link
   *       LeaderState#isReadyToServe()}); a leader that has lost quorum is <em>not</em> ready even
   *       though it still reports {@code role=LEADER};
   *   <li>a follower/candidate is ready only if it has heard from a valid leader within the
   *       election-timeout window ({@link #hasLeaderStickiness()}); a node that still remembers a
   *       now-unreachable leader ({@code currentLeaderId != null}) is <em>not</em> ready;
   *   <li>a single-node cluster ({@code majority() == 1}) is always ready while leader.
   * </ul>
   *
   * <p>Reads volatile/concurrent state without taking the node lock, so a health probe never
   * contends with consensus work; the result may be momentarily stale, which is acceptable for a
   * readiness signal.
   */
  public boolean isReadyToServe() {
    return state.isReadyToServe();
  }

  /**
   * This server's current view of the cluster's <em>voting</em> membership ("id" -> "host:port"),
   * including itself if it is a voter.
   */
  public Map<String, String> currentConfiguration() {
    return currentConfiguration;
  }

  /** This server's current view of the non-voting learner set ("id" -> "host:port"), §4.2.1. */
  public Map<String, String> currentLearners() {
    return currentLearners;
  }

  /** True if this node is itself currently a non-voting learner (§4.2.1). */
  public boolean isLearner() {
    return currentLearners.containsKey(config.selfId());
  }

  /**
   * True if this node is a witness: it votes, stores the log and counts toward every majority like
   * any member, and it has no state machine. It answers no client, takes no snapshot of anything
   * and is not a place to read from.
   *
   * <p>What it is for: two data nodes and a witness tolerate the loss of any one of the three, as
   * three data nodes do, with the state stored twice instead of three times.
   *
   * <p>It does stand for election, later than a data node would ({@link #WITNESS_ELECTION_FACTOR}),
   * and that is not an oversight. An entry is committed when two of three hold it, and those two
   * are as often the leader and the witness as the leader and the other data node. If the leader
   * then fails, the surviving data node lacks an entry the witness has, the witness rightly refuses
   * it its vote, and without a leader nothing would ever bring that entry across. So the witness
   * wins, replicates its log to the data node, and hands the lead over the moment that node has
   * caught up ({@link LeaderState}). While it leads it refuses every client request.
   */
  public boolean isWitness() {
    return witness;
  }

  /** The refusal a witness gives every client-facing call: not here, and where instead if known. */
  private NotLeaderException witnessRefusalLocked() {
    String leader = currentLeaderId;
    return new NotLeaderException(config.selfId().equals(leader) ? state.transferTarget() : leader);
  }

  /**
   * What a witness stores in place of a session table: the mark that its snapshots hold no state.
   */
  static final byte[] WITNESS_SNAPSHOT_MARK =
      com.fbtberger.raft.proto.ClientSessionTable.newBuilder()
          .setWitness(true)
          .build()
          .toByteArray();

  /**
   * A data directory that a witness has compacted holds the tail of the log and no state for what
   * came before. A node with a state machine that started from it would come up with part of the
   * state and report itself healthy.
   */
  private void refuseToStartFromAWitnessSnapshot(RaftStorage.SnapshotMeta snapshot) {
    if (witness || snapshot.sessionData.length == 0) {
      return;
    }
    boolean writtenByWitness;
    try {
      writtenByWitness =
          com.fbtberger.raft.proto.ClientSessionTable.parseFrom(snapshot.sessionData).getWitness();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException("corrupt client session table in snapshot", e);
    }
    if (writtenByWitness) {
      throw new IllegalStateException(
          "the data directory of "
              + config.selfId()
              + " was written by a witness: its log is compacted through index "
              + snapshot.lastIncludedIndex
              + " and there is no state for those entries. "
              + "Start this node as a witness (node.witness=true), or empty the directory "
              + "and let it rejoin and catch up from the leader.");
    }
  }

  /**
   * Log compaction on a witness. There is no state to snapshot, so this only moves the point the
   * log starts at -- and it keeps {@link RaftConfig#witnessLogRetain()} committed entries behind,
   * because those entries are everything a witness can give a data node that has fallen behind.
   *
   * @param force compact as far as the retained tail allows, whatever the threshold
   */
  private void compactWitnessLogLocked(boolean force) {
    long snapshotIndex = store.getSnapshotIndex();
    long target = lastApplied.get() - config.witnessLogRetain();
    if (target <= snapshotIndex
        || (!force && target - snapshotIndex < config.snapshotThreshold())) {
      return;
    }
    long targetTerm = store.getTermAt(target);
    // The configuration as of `target`, not the current one: entries after it stay in
    // the log, and one of them may be a configuration change that has yet to commit.
    byte[] configurationData = null;
    for (long i = target; i > snapshotIndex; i--) {
      LogEntry entry = store.getLogEntry(i);
      if (entry != null && entry.hasConfiguration()) {
        configurationData = entry.getConfiguration().toByteArray();
        break;
      }
    }
    if (configurationData == null) {
      RaftStorage.SnapshotMeta previous = store.getSnapshotMeta();
      configurationData =
          previous != null && previous.configurationData.length > 0
              ? previous.configurationData
              : toProto(config.peerAddresses()).toByteArray();
    }
    try (RaftStorage.SnapshotSink sink = store.beginSnapshot(target, targetTerm)) {
      sink.commit(configurationData, WITNESS_SNAPSHOT_MARK);
    } catch (IOException e) {
      logWarn("witness: could not compact the log through index " + target + ": " + e);
      return;
    }
    log(
        "witness: log compacted through index "
            + target
            + "; "
            + config.witnessLogRetain()
            + " committed entries kept");
  }

  /**
   * This server is the leader and will not take the request now: more are already waiting than
   * {@code overload.max.pending.writes} / {@code .reads} allow. Nothing was appended. Unlike {@link
   * NotLeaderException} this is not a reason to try another node -- the others are followers -- but
   * to wait {@link #retryAfterMs} and ask again.
   *
   * <p>Why refuse at all: a command accepted here occupies memory and log until a majority has
   * stored it. When followers or the disk are slower than the clients, accepting everything only
   * moves the queue into this process, where it grows until every client has timed out on a command
   * that is still going to be applied. Refusing at the door keeps the latency of what was accepted
   * bounded and tells the client the truth while it can still act on it.
   */
  public static final class OverloadedException extends RuntimeException {
    /** A first guess; the client stretches it on every further refusal. */
    public static final long RETRY_AFTER_MS = 50;

    public final long retryAfterMs = RETRY_AFTER_MS;

    public OverloadedException(String what, int waiting) {
      super(
          "overloaded: "
              + waiting
              + " "
              + what
              + " already waiting; retry in "
              + RETRY_AFTER_MS
              + " ms");
    }
  }

  /**
   * Whether the leader has as many commands waiting for their commit as it accepts. Counts the
   * refusal.
   */
  private boolean overloadedWithWritesLocked() {
    int max = config.maxPendingWrites();
    if (max > 0 && pendingClientRequests.size() >= max) {
      metrics.clientOverloaded(true);
      return true;
    }
    return false;
  }

  private int pendingReadCount() {
    lock.lock();
    try {
      return state.pendingReadCount();
    } finally {
      lock.unlock();
    }
  }

  public static final class NotLeaderException extends RuntimeException {
    public final String leaderHint;

    public NotLeaderException(String leaderHint) {
      super("not the leader" + (leaderHint != null ? "; try " + leaderHint : ""));
      this.leaderHint = leaderHint;
    }
  }

  /**
   * Thrown by the configuration-change entry points ({@link #addServer}, {@link #removeServer},
   * {@link #addLearner}, {@link #removeLearner}, {@link #promoteLearner}, {@link
   * #setConfiguration}) for requests that are invalid regardless of who the leader is.
   */
  /**
   * A tagged command at or below what its client already acknowledged. The client said it has that
   * answer, so the result is no longer held -- and applying the command again is the one thing a
   * session exists to prevent. Only a client that reuses a sequence number sees this.
   */
  public static final class StaleClientRequestException extends RuntimeException {
    public StaleClientRequestException(String clientId, long sequence) {
      super(
          "sequence "
              + sequence
              + " of client "
              + clientId
              + " was already acknowledged; its result is no longer held");
    }
  }

  /** A follower read this server could not serve in time; another node can. */
  public static final class FollowerReadException extends RuntimeException {
    public FollowerReadException(String message) {
      super(message);
    }
  }

  public static final class ConfigurationChangeException extends RuntimeException {
    public ConfigurationChangeException(String message) {
      super(message);
    }
  }

  // ------------------------------------------------------------------
  // Cluster configuration bookkeeping (§6)
  // ------------------------------------------------------------------

  /**
   * Finds the latest configuration entry in our own log -- scanning backwards, since we only ever
   * need the most recent one -- and installs it as the effective configuration. The scan stops at
   * the current snapshot boundary (§7), since anything at or before it has been compacted out of
   * the log; if nothing newer turns up there, falls back to the configuration bundled inside the
   * snapshot itself (also persisted by {@code saveSnapshotAndCompact}, precisely so a §6
   * configuration entry can be compacted away without this getting lost). Only with no snapshot and
   * no configuration entry at all does this fall back to the bootstrap configuration from the
   * .properties file, which is how every cluster starts out. Called once at startup, and again
   * after any log truncation that might have invalidated the currently cached configuration.
   */
  void recomputeEffectiveConfiguration() {
    long snapshotIndex = store.getSnapshotIndex();
    for (long i = store.getLastLogIndex(); i > snapshotIndex; i--) {
      LogEntry entry = store.getLogEntry(i);
      if (entry != null && entry.hasConfiguration()) {
        applyConfigurationLocked(i, entry.getConfiguration());
        return;
      }
    }
    RaftStorage.SnapshotMeta snapshot = store.getSnapshotMeta();
    if (snapshot != null && snapshot.configurationData.length > 0) {
      try {
        applyConfigurationLocked(
            snapshotIndex, ClusterConfiguration.parseFrom(snapshot.configurationData));
        return;
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalStateException("corrupt configuration in snapshot", e);
      }
    }
    // No configuration entry and no snapshot: fall back to the bootstrap
    // membership from the .properties file. A node started with
    // node.learner=true bootstraps itself as a non-voting learner (§4.2.1)
    // -- every other peer is a voting member and this node stays out of
    // the voting configuration until a committed entry promotes it, so it
    // never stands for election on its own.
    if (config.isLearner()) {
      Map<String, String> members = new LinkedHashMap<>(config.peerAddresses());
      String selfAddress = members.remove(config.selfId());
      Map<String, String> learners = new LinkedHashMap<>();
      if (selfAddress != null) learners.put(config.selfId(), selfAddress);
      applyConfigurationLocked(0, configProto(members, learners));
    } else {
      applyConfigurationLocked(0, toProto(config.peerAddresses()));
    }
  }

  /**
   * Installs {@code configuration} as the effective one and reconciles our peer connections to
   * match it: opens a stub for any newly added member, and closes/drops the stub for any member
   * that's no longer present. Per §6, this happens the moment the entry exists in our log -- not
   * when it commits.
   */
  void applyConfigurationLocked(long index, ClusterConfiguration configuration) {
    Map<String, String> members = new LinkedHashMap<>();
    for (ClusterConfiguration.Member member : configuration.getMembersList()) {
      members.put(member.getId(), member.getAddress());
    }
    if (configuration.getOldMembersCount() > 0) {
      Map<String, String> old = new LinkedHashMap<>();
      for (ClusterConfiguration.Member m : configuration.getOldMembersList()) {
        old.put(m.getId(), m.getAddress());
      }
      this.oldConfiguration = Map.copyOf(old);
    } else {
      this.oldConfiguration = null;
    }
    // §4.2.1: parse the non-voting learner set carried by this entry.
    Map<String, String> learners = new LinkedHashMap<>();
    for (ClusterConfiguration.Member m : configuration.getLearnersList()) {
      // Defensive: a server that is a voting member is never also a
      // learner, so drop any such overlap in favour of the voting role.
      if (!members.containsKey(m.getId())) {
        learners.put(m.getId(), m.getAddress());
      }
    }
    this.currentLearners = Map.copyOf(learners);
    this.currentConfiguration = Map.copyOf(members);
    this.currentConfigurationIndex = index;

    // The leader replicates to voters, joint-mode old voters AND learners
    // alike, so a transport must exist for every one of them.
    Map<String, String> allMembers = new LinkedHashMap<>(members);
    if (oldConfiguration != null) allMembers.putAll(oldConfiguration);
    allMembers.putAll(learners);

    for (Map.Entry<String, String> member : allMembers.entrySet()) {
      if (member.getKey().equals(config.selfId())) continue;
      peerTransports.computeIfAbsent(
          member.getKey(), id -> transportFactory.connect(member.getValue()));
    }

    List<String> noLongerMembers = new ArrayList<>();
    for (String peerId : peerTransports.keySet()) {
      if (!allMembers.containsKey(peerId)) {
        noLongerMembers.add(peerId);
      }
    }
    for (String peerId : noLongerMembers) {
      RaftTransport removed = peerTransports.remove(peerId);
      if (removed != null) removed.close();
      state.forgetPeer(peerId);
    }
  }

  private static ClusterConfiguration toProto(Map<String, String> members) {
    return configProto(members, Map.of());
  }

  /**
   * Builds a (non-joint) configuration entry carrying both the voting {@code members} and the
   * non-voting {@code learners} (§4.2.1). Every leader-initiated configuration change routes
   * through here so the learner set is preserved across membership changes and log compaction
   * rather than being silently dropped.
   */
  private static ClusterConfiguration configProto(
      Map<String, String> members, Map<String, String> learners) {
    ClusterConfiguration.Builder builder = ClusterConfiguration.newBuilder();
    addMembers(builder::addMembers, members);
    addMembers(builder::addLearners, learners);
    return builder.build();
  }

  private static ClusterConfiguration toJointProto(
      Map<String, String> oldMembers,
      Map<String, String> newMembers,
      Map<String, String> learners) {
    ClusterConfiguration.Builder builder = ClusterConfiguration.newBuilder();
    addMembers(builder::addMembers, newMembers);
    addMembers(builder::addOldMembers, oldMembers);
    addMembers(builder::addLearners, learners);
    return builder.build();
  }

  private static void addMembers(
      java.util.function.Consumer<ClusterConfiguration.Member> sink, Map<String, String> members) {
    for (Map.Entry<String, String> m : members.entrySet()) {
      sink.accept(
          ClusterConfiguration.Member.newBuilder()
              .setId(m.getKey())
              .setAddress(m.getValue())
              .build());
    }
  }

  /**
   * True if {@code peerId} is a voting member of the effective configuration (including the old
   * configuration during a joint-consensus transition). Learners return false. Used to keep
   * learners out of every majority decision.
   */
  boolean isVotingMember(String peerId) {
    if (currentConfiguration.containsKey(peerId)) return true;
    Map<String, String> old = oldConfiguration;
    return old != null && old.containsKey(peerId);
  }

  /** The voting peers (current + joint old configuration), excluding self and learners. */
  List<String> votingPeerIdsExcludingSelf() {
    java.util.LinkedHashSet<String> ids =
        new java.util.LinkedHashSet<>(currentConfiguration.keySet());
    Map<String, String> old = oldConfiguration;
    if (old != null) ids.addAll(old.keySet());
    ids.remove(config.selfId());
    return new ArrayList<>(ids);
  }

  /**
   * Majority size for the current configuration. During joint consensus (C_old,new), returns the
   * larger of the two majorities so that any check using {@code count >= majority()} implicitly
   * requires majorities from both old and new configurations.
   */
  int majority() {
    int newMajority = currentConfiguration.size() / 2 + 1;
    Map<String, String> old = oldConfiguration;
    if (old == null) return newMajority;
    int oldMajority = old.size() / 2 + 1;
    return Math.max(oldMajority, newMajority);
  }

  void log(String msg) {
    LOG.info("[{}] {}", config.selfId(), msg);
  }

  /** v101: replication problems belong at WARN — they used to be logged nowhere at all. */
  void logWarn(String msg) {
    LOG.warn("[{}] {}", config.selfId(), msg);
  }

  /**
   * Like {@link #log(String)}, but for a Throwable — logs the full cause chain (SLF4J's
   * trailing-Throwable convention prints the complete stack trace, not just {@code t.toString()}).
   * Change 78/79: a bare {@code log("... " + t)} only ever showed gRPC's generic wrapper (e.g.
   * "UNAVAILABLE: io exception"), never the actual underlying cause (a TLS handshake failure,
   * hostname mismatch, etc.) buried in {@code t.getCause()} — which made a real live TLS
   * misconfiguration on a 3-node cluster look like an opaque, undiagnosable network error for an
   * extended live debugging session.
   */
  void log(String msg, Throwable t) {
    LOG.warn("[{}] {}", config.selfId(), msg, t);
  }

  // ------------------------------------------------------------------
  // Snapshot chunking helpers (§7, Figure 13)
  // ------------------------------------------------------------------

  /**
   * One snapshot on its way to one follower. Holds where the transfer stands and the few bytes that
   * frame the payload -- never the payload, which stays in the storage backend and is read a chunk
   * at a time.
   *
   * <p>What goes over the wire is the stream {@link #packSnapshotData} describes: {@code header |
   * payload | trailer}.
   */
  static final class SnapshotTransfer {
    final long lastIncludedIndex;
    final long lastIncludedTerm;
    final byte[] header;
    final long payloadLength;
    final byte[] trailer;
    final long totalLength;
    long nextOffset;
    boolean inFlight;

    SnapshotTransfer(RaftStorage.SnapshotMeta snapshot) {
      this.lastIncludedIndex = snapshot.lastIncludedIndex;
      this.lastIncludedTerm = snapshot.lastIncludedTerm;
      this.payloadLength = snapshot.dataLength;
      this.header = snapshotHeader((int) snapshot.dataLength, snapshot.sessionData.length > 0);
      this.trailer = snapshotTrailer(snapshot.configurationData, snapshot.sessionData);
      this.totalLength = header.length + payloadLength + trailer.length;
    }

    /**
     * The {@code length} bytes of the stream starting at {@code offset}, or null if the stored
     * snapshot is no longer this one.
     */
    byte[] read(RaftStorage store, long offset, int length) throws IOException {
      byte[] chunk = new byte[length];
      int filled = 0;
      while (filled < length) {
        long at = offset + filled;
        int want = length - filled;
        if (at < header.length) {
          int n = (int) Math.min(want, header.length - at);
          System.arraycopy(header, (int) at, chunk, filled, n);
          filled += n;
        } else if (at < header.length + payloadLength) {
          long payloadAt = at - header.length;
          int n = (int) Math.min(want, payloadLength - payloadAt);
          int read = store.readSnapshotData(lastIncludedIndex, payloadAt, chunk, filled, n);
          if (read < 0) {
            return null;
          }
          if (read != n) {
            throw new IOException(
                "snapshot "
                    + lastIncludedIndex
                    + " is shorter than recorded: "
                    + read
                    + " of "
                    + n
                    + " bytes at offset "
                    + payloadAt);
          }
          filled += n;
        } else {
          long trailerAt = at - header.length - payloadLength;
          int n = (int) Math.min(want, trailer.length - trailerAt);
          System.arraycopy(trailer, (int) trailerAt, chunk, filled, n);
          filled += n;
        }
      }
      return chunk;
    }
  }

  /** Replaces the state machine's state with the stored snapshot's, read as a stream. */
  void restoreStateMachineFromStoredSnapshot() {
    try (java.io.InputStream in = store.openSnapshotData()) {
      if (in == null) {
        throw new IllegalStateException(
            "the storage backend reports a snapshot and has no data for it");
      }
      stateMachines.restoreSnapshot(in);
    } catch (IOException e) {
      throw new UncheckedIOException("could not read the stored snapshot", e);
    }
  }

  /**
   * The four bytes that open the stream: payload length, top bit set if a session table follows.
   */
  static byte[] snapshotHeader(int payloadLength, boolean withSessions) {
    byte[] header = new byte[Integer.BYTES];
    writeInt(header, 0, withSessions ? payloadLength | SNAPSHOT_HAS_SESSIONS : payloadLength);
    return header;
  }

  /**
   * What follows the payload: the configuration, length-prefixed and followed by the table if there
   * is one.
   */
  static byte[] snapshotTrailer(byte[] configurationData, byte[] sessionData) {
    if (sessionData.length == 0) {
      return configurationData;
    }
    byte[] trailer = new byte[Integer.BYTES + configurationData.length + sessionData.length];
    writeInt(trailer, 0, configurationData.length);
    System.arraycopy(configurationData, 0, trailer, Integer.BYTES, configurationData.length);
    System.arraycopy(
        sessionData, 0, trailer, Integer.BYTES + configurationData.length, sessionData.length);
    return trailer;
  }

  /**
   * Packs stateMachineData and configurationData into a single byte stream for chunked transfer:
   * {@code [4-byte big-endian smLen][smData][cfgData]}.
   */
  static byte[] packSnapshotData(byte[] stateMachineData, byte[] configurationData) {
    return packSnapshotData(stateMachineData, configurationData, new byte[0]);
  }

  /** Top bit of the leading length word: a session table follows the configuration. */
  static final int SNAPSHOT_HAS_SESSIONS = 0x8000_0000;

  /**
   * As above, plus the client session table. With an empty table the bytes are exactly the
   * two-payload format, so a cluster in which nobody uses sessions keeps exchanging snapshots with
   * nodes that predate them. With a table the layout is {@code [smLen | top bit][smData][4-byte
   * cfgLen][cfgData][sessionData]}; the top bit is free because a length is never negative.
   */
  static byte[] packSnapshotData(
      byte[] stateMachineData, byte[] configurationData, byte[] sessionData) {
    byte[] header = snapshotHeader(stateMachineData.length, sessionData.length > 0);
    byte[] trailer = snapshotTrailer(configurationData, sessionData);
    byte[] packed = new byte[header.length + stateMachineData.length + trailer.length];
    System.arraycopy(header, 0, packed, 0, header.length);
    System.arraycopy(stateMachineData, 0, packed, header.length, stateMachineData.length);
    System.arraycopy(trailer, 0, packed, header.length + stateMachineData.length, trailer.length);
    return packed;
  }

  private static void writeInt(byte[] target, int at, int value) {
    target[at] = (byte) (value >>> 24);
    target[at + 1] = (byte) (value >>> 16);
    target[at + 2] = (byte) (value >>> 8);
    target[at + 3] = (byte) value;
  }

  static int readInt(byte[] source, int at) {
    return ((source[at] & 0xFF) << 24)
        | ((source[at + 1] & 0xFF) << 16)
        | ((source[at + 2] & 0xFF) << 8)
        | (source[at + 3] & 0xFF);
  }

  /**
   * Inverse of {@link #packSnapshotData}: splits a reassembled byte stream back into the two
   * original payloads and wraps them in a {@link RaftStorage.Snapshot}.
   */
  static RaftStorage.Snapshot unpackSnapshotData(
      long lastIncludedIndex, long lastIncludedTerm, byte[] packed) {
    int head = readInt(packed, 0);
    int smLen = head & ~SNAPSHOT_HAS_SESSIONS;
    byte[] smData = Arrays.copyOfRange(packed, 4, 4 + smLen);
    if ((head & SNAPSHOT_HAS_SESSIONS) == 0) {
      byte[] cfgData = Arrays.copyOfRange(packed, 4 + smLen, packed.length);
      return new RaftStorage.Snapshot(lastIncludedIndex, lastIncludedTerm, smData, cfgData);
    }
    int cfgStart = 4 + smLen + 4;
    int cfgLen = readInt(packed, 4 + smLen);
    byte[] cfgData = Arrays.copyOfRange(packed, cfgStart, cfgStart + cfgLen);
    byte[] sessionData = Arrays.copyOfRange(packed, cfgStart + cfgLen, packed.length);
    return new RaftStorage.Snapshot(
        lastIncludedIndex, lastIncludedTerm, smData, cfgData, sessionData);
  }
}

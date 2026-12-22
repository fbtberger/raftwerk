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
import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.proto.PreVoteResponse;
import com.fbtberger.raft.proto.ReadIndexRequest;
import com.fbtberger.raft.proto.ReadIndexResponse;
import com.fbtberger.raft.proto.RequestVoteRequest;
import com.fbtberger.raft.proto.RequestVoteResponse;
import com.fbtberger.raft.proto.TimeoutNowRequest;
import com.fbtberger.raft.proto.TimeoutNowResponse;
import com.fbtberger.raft.transport.RaftRpcHandler;
import com.fbtberger.raft.transport.RaftTransport;
import com.fbtberger.raft.transport.RaftTransportFactory;
import java.io.IOException;
import java.util.Arrays;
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
public final class RaftNode implements RaftRpcHandler {

  static final Logger LOG = LoggerFactory.getLogger(RaftNode.class);

  // The node's building blocks. Each holds the behaviour of one concern and reaches the shared
  // state through the node, like a role state; the node keeps the state and the public API.
  final Membership membership = new Membership(this);
  final CommandIntake commandIntake = new CommandIntake(this);
  final ReadPath readPath = new ReadPath(this);
  final Applier applier;
  final SnapshotKeeper snapshotKeeper;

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
  final StateMachineRegistry stateMachines;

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

  final RaftTransportFactory transportFactory;
  final RaftMetrics metrics;
  final Map<String, RaftTransport> peerTransports = new ConcurrentHashMap<>(); // excludes self
  final ScheduledExecutorService scheduler;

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
    this.snapshotKeeper = new SnapshotKeeper(this, config.selfId());
    this.applier = new Applier(this, config.selfId());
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
    // The apply thread first: it is the one that hands work to the snapshot thread.
    applier.shutdown();
    snapshotKeeper.shutdown();
    lastApplied.close(new FollowerReadException("this server is shutting down"));
    for (RaftTransport transport : peerTransports.values()) {
      transport.close();
    }
  }

  static void awaitTermination(RaftNode node, ExecutorService executor, long seconds, String what) {
    boolean interrupted = false;
    try {
      while (true) {
        try {
          if (!executor.awaitTermination(seconds, TimeUnit.SECONDS)) {
            node.log("shutdown: " + what + " after " + seconds + " s; not waiting any longer");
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
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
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

  /**
   * Peer RPC.
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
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
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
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
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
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

  /** See {@link Membership#addressOf}. */
  String addressOf(String peerId) {
    return membership.addressOf(peerId);
  }

  // ------------------------------------------------------------------
  // Applying committed entries
  // ------------------------------------------------------------------

  /** See {@link Applier#signalApply}. */
  void signalApply() {
    applier.signalApply();
  }

  /** See {@link Applier#applyCommittedEntries}. */
  void applyCommittedEntries() {
    applier.applyCommittedEntries();
  }

  /** See {@link Applier#drainApplyQueue}. */
  void drainApplyQueue() {
    applier.drainApplyQueue();
  }

  /** See {@link Applier#awaitApplyIdle}. */
  void awaitApplyIdle() {
    applier.awaitApplyIdle();
  }

  /** See {@link Applier#restoreInstalledSnapshotLocked}. */
  void restoreInstalledSnapshotLocked() {
    applier.restoreInstalledSnapshotLocked();
  }

  /** See {@link Applier#applyEntry}. */
  void applyEntry(long index, LogEntry entry) {
    applier.applyEntry(index, entry);
  }

  /** See {@link Membership#proposeFinalConfigurationLocked}. */
  void proposeFinalConfigurationLocked(long appliedIndex) {
    membership.proposeFinalConfigurationLocked(appliedIndex);
  }

  // ------------------------------------------------------------------
  // Log compaction / COW snapshot isolation (§7, §5.1)
  // ------------------------------------------------------------------

  /** See {@link SnapshotKeeper#maybeTakeSnapshot}. */
  void maybeTakeSnapshot() {
    snapshotKeeper.maybeTakeSnapshot();
  }

  /** See {@link SnapshotKeeper#takeSnapshotAsync}. */
  void takeSnapshotAsync() {
    snapshotKeeper.takeSnapshotAsync();
  }

  /** See {@link SnapshotKeeper#captureCowSnapshot}. */
  StateMachine.SnapshotWriter captureCowSnapshot() {
    return snapshotKeeper.captureCowSnapshot();
  }

  /** See {@link SnapshotKeeper#takeSnapshotSync}. */
  void takeSnapshotSync() {
    snapshotKeeper.takeSnapshotSync();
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
    snapshotKeeper.snapshotNow();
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
    return commandIntake.submitCommand(command);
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
    return commandIntake.submitCommand(stateMachine, command);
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
    return commandIntake.submitCommand(command, clientId, sequence, ackedSequence);
  }

  /**
   * Like {@link #submitCommand(byte[], String, long, long)}, for the state machine registered under
   * {@code stateMachine}. A state machine that implements {@link LeaderPreparation} sees every
   * submission, a repeat included: the repeat is prepared and appended again and then answered with
   * the first result, so what its {@code prepare} put into the repeat is never applied.
   */
  public CompletableFuture<byte[]> submitCommand(
      String stateMachine, byte[] command, String clientId, long sequence, long ackedSequence) {
    return commandIntake.submitCommand(stateMachine, command, clientId, sequence, ackedSequence);
  }

  /** See {@link CommandIntake#tellLeadershipLostLocked}. */
  void tellLeadershipLostLocked() {
    commandIntake.tellLeadershipLostLocked();
  }

  /** See {@link Applier#applyToItsStateMachine}. */
  byte[] applyToItsStateMachine(long index, LogEntry entry) {
    return applier.applyToItsStateMachine(index, entry);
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
    return readPath.readIndex();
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
    return readPath.query(query);
  }

  /**
   * Like {@link #query(byte[])}, answered by the state machine registered under {@code
   * stateMachine}; the empty name is the application state machine.
   */
  public CompletableFuture<byte[]> query(String stateMachine, byte[] query) {
    return readPath.query(stateMachine, query);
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
    return readPath.queryWithLease(query);
  }

  /** Like {@link #queryWithLease(byte[])}, answered by the named state machine. */
  public CompletableFuture<byte[]> queryWithLease(String stateMachine, byte[] query) {
    return readPath.queryWithLease(stateMachine, query);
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
    return readPath.leaseRead();
  }

  // ------------------------------------------------------------------
  // Follower reads (§6.4): the leader names the index, the follower reads
  // ------------------------------------------------------------------

  /**
   * Leader side of a follower read: confirms leadership exactly as for a read of its own and hands
   * the requester the index. The requester must be a member or learner of the current
   * configuration; a heartbeat round is not owed to anyone else.
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
  @Override
  public CompletableFuture<ReadIndexResponse> handleReadIndex(ReadIndexRequest request) {
    return readPath.handleReadIndex(request);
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
    return readPath.readIndexAnyRole();
  }

  /**
   * A linearizable read answered by this server whatever its role: the leader names the index
   * ({@link #readIndexAnyRole()}), this server's own state machine answers.
   */
  public CompletableFuture<byte[]> queryAnyRole(byte[] query) {
    return readPath.queryAnyRole(query);
  }

  /** Like {@link #queryAnyRole(byte[])}, answered by the named state machine. */
  public CompletableFuture<byte[]> queryAnyRole(String stateMachine, byte[] query) {
    return readPath.queryAnyRole(stateMachine, query);
  }

  /** See {@link ReadPath#awaitAppliedBy}. */
  CompletableFuture<Void> awaitAppliedBy(long targetIndex, long deadlineNanos) {
    return readPath.awaitAppliedBy(targetIndex, deadlineNanos);
  }

  /** See {@link Membership#votingMembers}. */
  java.util.Set<String> votingMembers() {
    return membership.votingMembers();
  }

  /** See {@link ReadPath#awaitApplied}. */
  CompletableFuture<Void> awaitApplied(long targetIndex) {
    return readPath.awaitApplied(targetIndex);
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

  /**
   * Peer RPC.
   *
   * @deprecated peers reach the node through {@link #peerRpcHandler()}; this method leaves the
   *     public API of {@code RaftNode}
   */
  @Deprecated(forRemoval = true)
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
    return membership.addServer(id, address);
  }

  /** Removes an existing voting member. Only the leader can do this (§6). */
  public CompletableFuture<byte[]> removeServer(String id) {
    return membership.removeServer(id);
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
    return membership.addLearner(id, address);
  }

  /**
   * Removes a non-voting learner (e.g. one that will not be promoted). Only the leader can do this.
   */
  public CompletableFuture<byte[]> removeLearner(String id) {
    return membership.removeLearner(id);
  }

  /**
   * Promotes a caught-up learner to a voting member (§4.2.1): a single-server membership change
   * moving {@code id} from the learner set into the voting configuration. Rejected unless the
   * learner's {@code matchIndex} has reached the leader's commit index, so the enlarged majority
   * never includes a server that is still missing committed entries (which could otherwise stall
   * commits until it catches up). Only the leader can do this.
   */
  public CompletableFuture<byte[]> promoteLearner(String id) {
    return membership.promoteLearner(id);
  }

  /** See {@link Membership#withoutKey}. */
  static Map<String, String> withoutKey(Map<String, String> map, String key) {
    return Membership.withoutKey(map, key);
  }

  /**
   * Joint consensus (§6): atomically replaces the entire cluster membership. This two-phase
   * approach is safe for arbitrary changes (adding and removing multiple servers at once). Phase 1
   * appends C_old,new (requiring majorities from both old and new configs); phase 2 is triggered
   * automatically when C_old,new commits, appending C_new (the final configuration).
   */
  public CompletableFuture<byte[]> setConfiguration(Map<String, String> newMembers) {
    return membership.setConfiguration(newMembers);
  }

  /** See {@link Membership#rejectIfConfigurationChangePending}. */
  CompletableFuture<byte[]> rejectIfConfigurationChangePending() {
    return membership.rejectIfConfigurationChangePending();
  }

  static CompletableFuture<byte[]> failedFuture(RuntimeException e) {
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

  /**
   * What the transport server calls when a peer sends this node an RPC: RequestVote, PreVote,
   * AppendEntries, InstallSnapshot, TimeoutNow and ReadIndex. Hand it to the transport server;
   * applications have no use for it. The node itself is no {@code RaftRpcHandler} on its client API
   * (decision D20; until the deprecated {@code handle...} methods are removed it still is one, so
   * that code passing the node keeps working).
   */
  public RaftRpcHandler peerRpcHandler() {
    return peerRpcHandler;
  }

  @SuppressWarnings("removal") // the methods it calls are this handler's implementation
  private final RaftRpcHandler peerRpcHandler =
      new RaftRpcHandler() {
        @Override
        public RequestVoteResponse handleRequestVote(RequestVoteRequest request) {
          return RaftNode.this.handleRequestVote(request);
        }

        @Override
        public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
          return RaftNode.this.handleAppendEntries(request);
        }

        @Override
        public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
          return RaftNode.this.handleInstallSnapshot(request);
        }

        @Override
        public PreVoteResponse handlePreVote(PreVoteRequest request) {
          return RaftNode.this.handlePreVote(request);
        }

        @Override
        public TimeoutNowResponse handleTimeoutNow(TimeoutNowRequest request) {
          return RaftNode.this.handleTimeoutNow(request);
        }

        @Override
        public CompletableFuture<ReadIndexResponse> handleReadIndex(ReadIndexRequest request) {
          return RaftNode.this.handleReadIndex(request);
        }
      };

  /** See {@link CommandIntake#witnessRefusalLocked}. */
  com.fbtberger.raft.NotLeaderException witnessRefusalLocked() {
    return commandIntake.witnessRefusalLocked();
  }

  /**
   * What a witness stores in place of a session table: the mark that its snapshots hold no state.
   */
  static final byte[] WITNESS_SNAPSHOT_MARK =
      com.fbtberger.raft.proto.ClientSessionTable.newBuilder()
          .setWitness(true)
          .build()
          .toByteArray();

  /** See {@link SnapshotKeeper#refuseToStartFromAWitnessSnapshot}. */
  void refuseToStartFromAWitnessSnapshot(RaftStorage.SnapshotMeta snapshot) {
    snapshotKeeper.refuseToStartFromAWitnessSnapshot(snapshot);
  }

  /** See {@link SnapshotKeeper#compactWitnessLogLocked}. */
  void compactWitnessLogLocked(boolean force) {
    snapshotKeeper.compactWitnessLogLocked(force);
  }

  // ---- the exceptions, by their old names ------------------------------------------
  //
  // The exceptions are top-level classes of this package. These aliases keep code that
  // catches RaftNode.NotLeaderException & co. working, and the node throws them, so a
  // catch of either name sees every refusal. They go once the applications use the
  // top-level names.

  /**
   * Use {@link com.fbtberger.raft.OverloadedException}.
   *
   * @deprecated the exception is a top-level class now
   */
  @Deprecated(forRemoval = true)
  public static final class OverloadedException extends com.fbtberger.raft.OverloadedException {
    public OverloadedException(String what, int waiting) {
      super(what, waiting);
    }
  }

  /**
   * Use {@link com.fbtberger.raft.NotLeaderException}.
   *
   * @deprecated the exception is a top-level class now
   */
  @Deprecated(forRemoval = true)
  public static final class NotLeaderException extends com.fbtberger.raft.NotLeaderException {
    public NotLeaderException(String leaderHint) {
      super(leaderHint);
    }
  }

  /**
   * Use {@link com.fbtberger.raft.StaleClientRequestException}.
   *
   * @deprecated the exception is a top-level class now
   */
  @Deprecated(forRemoval = true)
  public static final class StaleClientRequestException
      extends com.fbtberger.raft.StaleClientRequestException {
    public StaleClientRequestException(String clientId, long sequence) {
      super(clientId, sequence);
    }
  }

  /**
   * Use {@link com.fbtberger.raft.FollowerReadException}.
   *
   * @deprecated the exception is a top-level class now
   */
  @Deprecated(forRemoval = true)
  public static final class FollowerReadException extends com.fbtberger.raft.FollowerReadException {
    public FollowerReadException(String message) {
      super(message);
    }
  }

  /**
   * Use {@link com.fbtberger.raft.ConfigurationChangeException}.
   *
   * @deprecated the exception is a top-level class now
   */
  @Deprecated(forRemoval = true)
  public static final class ConfigurationChangeException
      extends com.fbtberger.raft.ConfigurationChangeException {
    public ConfigurationChangeException(String message) {
      super(message);
    }
  }

  /** The refusal of a server that is not the leader; see the aliases above for the type. */
  static com.fbtberger.raft.NotLeaderException notLeader(String leaderHint) {
    return new NotLeaderException(leaderHint);
  }

  static com.fbtberger.raft.OverloadedException overloaded(String what, int waiting) {
    return new OverloadedException(what, waiting);
  }

  static com.fbtberger.raft.StaleClientRequestException staleClientRequest(
      String clientId, long sequence) {
    return new StaleClientRequestException(clientId, sequence);
  }

  static com.fbtberger.raft.FollowerReadException followerReadFailed(String message) {
    return new FollowerReadException(message);
  }

  static com.fbtberger.raft.ConfigurationChangeException configurationChangeRefused(
      String message) {
    return new ConfigurationChangeException(message);
  }

  /** See {@link CommandIntake#overloadedWithWritesLocked}. */
  boolean overloadedWithWritesLocked() {
    return commandIntake.overloadedWithWritesLocked();
  }

  /** See {@link ReadPath#pendingReadCount}. */
  int pendingReadCount() {
    return readPath.pendingReadCount();
  }

  // ------------------------------------------------------------------
  // Cluster configuration bookkeeping (§6)
  // ------------------------------------------------------------------

  /** See {@link Membership#recomputeEffectiveConfiguration}. */
  void recomputeEffectiveConfiguration() {
    membership.recomputeEffectiveConfiguration();
  }

  /** See {@link Membership#applyConfigurationLocked}. */
  void applyConfigurationLocked(long index, ClusterConfiguration configuration) {
    membership.applyConfigurationLocked(index, configuration);
  }

  /** See {@link Membership#toProto}. */
  static ClusterConfiguration toProto(Map<String, String> members) {
    return Membership.toProto(members);
  }

  /** See {@link Membership#configProto}. */
  static ClusterConfiguration configProto(
      Map<String, String> members, Map<String, String> learners) {
    return Membership.configProto(members, learners);
  }

  /** See {@link Membership#toJointProto}. */
  static ClusterConfiguration toJointProto(
      Map<String, String> oldMembers,
      Map<String, String> newMembers,
      Map<String, String> learners) {
    return Membership.toJointProto(oldMembers, newMembers, learners);
  }

  /** See {@link Membership#addMembers}. */
  static void addMembers(
      java.util.function.Consumer<ClusterConfiguration.Member> sink, Map<String, String> members) {
    Membership.addMembers(sink, members);
  }

  /** See {@link Membership#isVotingMember}. */
  boolean isVotingMember(String peerId) {
    return membership.isVotingMember(peerId);
  }

  /** See {@link Membership#votingPeerIdsExcludingSelf}. */
  List<String> votingPeerIdsExcludingSelf() {
    return membership.votingPeerIdsExcludingSelf();
  }

  /** See {@link Membership#majority}. */
  int majority() {
    return membership.majority();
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
    final int format;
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
      this.format = snapshotFormat(snapshot.dataLength);
      this.header = snapshotHeader(snapshot.dataLength, snapshot.sessionData.length > 0);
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

  /** See {@link SnapshotKeeper#restoreStateMachineFromStoredSnapshot}. */
  void restoreStateMachineFromStoredSnapshot() {
    snapshotKeeper.restoreStateMachineFromStoredSnapshot();
  }

  /**
   * The stream layout of the original format: a 4-byte header, payload length with the top bit set
   * if a session table follows. Every version of Raftwerk reads it; it describes a payload of at
   * most {@link Integer#MAX_VALUE} bytes.
   */
  static final int SNAPSHOT_FORMAT_INT_LENGTH = 0;

  /**
   * The stream layout for larger payloads: a flags byte ({@link #SNAPSHOT_FLAG_SESSIONS}) and an
   * 8-byte payload length. Sent only when the payload does not fit the original layout, so that a
   * cluster in the middle of a rolling upgrade keeps exchanging every snapshot it could exchange
   * before (decision D19).
   */
  static final int SNAPSHOT_FORMAT_LONG_LENGTH = 2;

  /** Flags byte of {@link #SNAPSHOT_FORMAT_LONG_LENGTH}: a session table follows. */
  static final int SNAPSHOT_FLAG_SESSIONS = 0x01;

  /** The layout a payload of this length is sent in: the original one whenever it fits. */
  static int snapshotFormat(long payloadLength) {
    return payloadLength <= Integer.MAX_VALUE
        ? SNAPSHOT_FORMAT_INT_LENGTH
        : SNAPSHOT_FORMAT_LONG_LENGTH;
  }

  /**
   * How many bytes open the stream in the given layout; -1 for a layout this node does not know.
   */
  static int snapshotHeaderLength(int format) {
    return switch (format) {
      case SNAPSHOT_FORMAT_INT_LENGTH -> Integer.BYTES;
      case SNAPSHOT_FORMAT_LONG_LENGTH -> 1 + Long.BYTES;
      default -> -1;
    };
  }

  /**
   * The bytes that open the stream, in the layout {@link #snapshotFormat} chooses for the length.
   */
  static byte[] snapshotHeader(long payloadLength, boolean withSessions) {
    if (snapshotFormat(payloadLength) == SNAPSHOT_FORMAT_INT_LENGTH) {
      byte[] header = new byte[Integer.BYTES];
      int length = (int) payloadLength;
      writeInt(header, 0, withSessions ? length | SNAPSHOT_HAS_SESSIONS : length);
      return header;
    }
    byte[] header = new byte[1 + Long.BYTES];
    header[0] = (byte) (withSessions ? SNAPSHOT_FLAG_SESSIONS : 0);
    writeInt(header, 1, (int) (payloadLength >>> 32));
    writeInt(header, 1 + Integer.BYTES, (int) payloadLength);
    return header;
  }

  /** What a stream header says: the payload length and whether a session table follows. */
  record SnapshotHeader(long payloadLength, boolean withSessions) {

    /** Reads a header of the given layout; the array holds exactly its bytes. */
    static SnapshotHeader parse(int format, byte[] header) {
      if (format == SNAPSHOT_FORMAT_INT_LENGTH) {
        int head = readInt(header, 0);
        return new SnapshotHeader(
            head & ~SNAPSHOT_HAS_SESSIONS, (head & SNAPSHOT_HAS_SESSIONS) != 0);
      }
      long length =
          ((long) readInt(header, 1) << 32) | (readInt(header, 1 + Integer.BYTES) & 0xFFFF_FFFFL);
      if (length < 0) {
        throw new IllegalArgumentException("snapshot header gives a negative length");
      }
      return new SnapshotHeader(length, (header[0] & SNAPSHOT_FLAG_SESSIONS) != 0);
    }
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

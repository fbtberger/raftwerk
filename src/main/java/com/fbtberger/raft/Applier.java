/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.ClusterConfiguration;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.NamedCommand;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * The apply thread of a {@link RaftNode} (§5.3): hands committed entries to their state machines in
 * log order, on one thread of its own and without the Raft lock, restores the state machines from a
 * snapshot installed from the leader, and moves the applied index only once the state machine holds
 * an entry (decision D16).
 *
 * <p>Part of the node like a role state: it holds the behaviour of one concern and reaches the
 * node's shared state through {@link #node}. Methods that say {@code Locked} expect {@link
 * RaftNode#lock} to be held.
 */
final class Applier {

  /** The node this belongs to. */
  final RaftNode node;

  /**
   * The apply thread: the one thread that hands committed entries to the state machines, restores
   * them from an installed snapshot and captures them for a snapshot of our own. Everything that
   * touches state machine state for writing runs here, in log order, and none of it under {@link
   * #lock}: a state machine that takes its time in {@code apply} (a database transaction, say) no
   * longer holds up heartbeats, votes and AppendEntries answers. See {@link #signalApply()}.
   */
  final ExecutorService applyExecutor;

  /** Whether a drain of the apply thread is queued and not yet started; coalesces signals. */
  final java.util.concurrent.atomic.AtomicBoolean applyQueued =
      new java.util.concurrent.atomic.AtomicBoolean();

  /** Set by {@link #shutdown()}: the apply thread stops after the entry it is on. */
  volatile boolean stopping = false;

  /** The thread behind {@link #applyExecutor}, once it has been started. */
  volatile Thread applyThread;

  /** Entries the apply thread takes from the log under one hold of {@link #lock}. */
  static final int APPLY_BATCH = 256;

  /** The index whose apply last failed, so the failure is logged once and not on every retry. */
  long lastApplyFailureIndex = 0;

  static final long APPLY_SHUTDOWN_WAIT_SECONDS = 60;

  Applier(RaftNode node, String selfId) {
    this.node = node;
    this.applyExecutor =
        Executors.newSingleThreadExecutor(
            r -> {
              Thread t = new Thread(r, "raft-apply-" + selfId);
              t.setDaemon(true);
              applyThread = t;
              return t;
            });
  }

  /**
   * Stops the apply thread after the entry it is on. Not interrupted -- a state machine in the
   * middle of a transaction finishes it.
   */
  void shutdown() {
    stopping = true;
    applyExecutor.shutdown();
    RaftNode.awaitTermination(
        node, applyExecutor, APPLY_SHUTDOWN_WAIT_SECONDS, "an entry is still being applied");
  }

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
  void drainApplyQueue() {
    applyQueued.set(false);
    try {
      while (!stopping) {
        List<LogEntry> batch = new ArrayList<>();
        long first;
        node.lock.lock();
        try {
          restoreInstalledSnapshotLocked();
          first = node.lastApplied.get() + 1;
          long last = Math.min(node.commitIndex.get(), first + APPLY_BATCH - 1);
          for (long index = first; index <= last; index++) {
            batch.add(node.store.getLogEntry(index));
          }
        } finally {
          node.lock.unlock();
        }
        if (batch.isEmpty()) {
          break;
        }
        for (int i = 0; i < batch.size() && !stopping; i++) {
          applyEntry(first + i, batch.get(i));
        }
      }
      if (!stopping) {
        node.maybeTakeSnapshot();
      }
    } catch (RuntimeException | Error e) {
      // Nothing was applied past the entry that failed; lastApplied still stands before it,
      // and the next signal tries it again. Logged once per entry -- the retries come with
      // every heartbeat.
      long failed = node.lastApplied.get() + 1;
      if (failed != lastApplyFailureIndex) {
        lastApplyFailureIndex = failed;
        RaftNode.LOG.error(
            "[{}] applying entry {} failed; applying stops here until it succeeds",
            node.config.selfId(),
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
  void restoreInstalledSnapshotLocked() {
    RaftStorage.SnapshotMeta snapshot = node.store.getSnapshotMeta();
    if (snapshot == null || snapshot.lastIncludedIndex <= node.lastApplied.get()) {
      return;
    }
    node.restoreStateMachineFromStoredSnapshot();
    // The table belongs to the same index as the state it sits beside. Keeping our own
    // would pair the leader's state with our older idea of which commands produced it.
    node.clientSessions.restore(snapshot.sessionData);
    node.lastApplied.advanceTo(snapshot.lastIncludedIndex);
    node.log(
        "state machines restored from the snapshot through index " + snapshot.lastIncludedIndex);
  }

  /**
   * Applies one committed entry: feeds a command to its state machine (§5.3, §8 for a tagged
   * command), or acts on a configuration entry -- whose membership change already took effect when
   * it was appended (§6); commitment only additionally lets the leader propose C_new or step down
   * if it removed itself. Then moves {@link #lastApplied} and wakes the waiting client. On the
   * apply thread; takes {@link #lock} only for the configuration steps.
   */
  void applyEntry(long index, LogEntry entry) {
    byte[] result;
    RuntimeException refusal = null;
    if (entry.hasConfiguration()) {
      result = new byte[0];
      ClusterConfiguration cfg = entry.getConfiguration();
      boolean isJoint = cfg.getOldMembersCount() > 0;
      boolean stillAMember =
          cfg.getMembersList().stream()
              .anyMatch(member -> member.getId().equals(node.config.selfId()));
      node.lock.lock();
      try {
        node.proposeFinalConfigurationLocked(index);
        if (node.state.asLeader() != null && !stillAMember && !isJoint) {
          node.log("stepping down: committed configuration no longer includes us");
          node.becomeFollowerLocked(node.store.getCurrentTerm());
        }
      } finally {
        node.lock.unlock();
      }
    } else if (entry.getClientId().isEmpty()) {
      try {
        result = applyToItsStateMachine(index, entry);
      } catch (StateMachineClosedException closed) {
        // The catalog closed the name before this entry: every server refuses it
        // here alike, and nothing changed.
        result = null;
        refusal = closed;
        node.metrics.clientRejected();
      }
      if (index == node.state.noOpIndex()) {
        // A leader that inherited C_old,new from its predecessor: with its no-op
        // committed, the joint entry before it is committed too.
        node.lock.lock();
        try {
          node.proposeFinalConfigurationLocked(index);
        } finally {
          node.lock.unlock();
        }
      }
    } else {
      // §8: a tagged command reaches its state machine once. The entry itself
      // stays in the log either way -- it was committed, and every server has to
      // reach this same verdict from the same table at the same index. The
      // verdict comes before the routing: whether a command is a repeat does not
      // depend on which state machine it is for.
      ClientSessions.Lookup seen =
          node.clientSessions.begin(
              entry.getClientId(), entry.getSequence(), entry.getAckedSequence());
      switch (seen.kind()) {
        case DUPLICATE -> {
          result = seen.result();
          node.metrics.clientDuplicate();
        }
        case STALE -> {
          result = null;
          refusal =
              new RaftNode.StaleClientRequestException(entry.getClientId(), entry.getSequence());
          node.metrics.clientDuplicate();
        }
        default -> {
          byte[] applied = null;
          try {
            applied = applyToItsStateMachine(index, entry);
            node.clientSessions.record(entry.getClientId(), entry.getSequence(), applied);
          } catch (StateMachineClosedException closed) {
            // Not recorded in the session: the command was not applied.
            refusal = closed;
            node.metrics.clientRejected();
          }
          result = applied;
        }
      }
    }
    // Only now: whoever reads lastApplied finds the entry's effect in the state machine.
    node.lastApplied.advanceTo(index);
    node.metrics.entryApplied();
    CompletableFuture<byte[]> pending = node.pendingClientRequests.remove(index);
    if (pending != null) {
      if (refusal != null) {
        pending.completeExceptionally(refusal);
      } else {
        pending.complete(result);
      }
    }
  }

  /**
   * Hands a committed command to the one state machine it is for. A name this server does not have
   * fails here on purpose: skipping a committed entry would let this server's state diverge without
   * a word.
   *
   * @throws StateMachineClosedException if the catalog has closed the name; that is the same on
   *     every server and the caller refuses the entry
   */
  byte[] applyToItsStateMachine(long index, LogEntry entry) {
    StateMachine target;
    byte[] command;
    if (entry.hasNamedCommand()) {
      NamedCommand namedCommand = entry.getNamedCommand();
      target = node.stateMachines.require(namedCommand.getStateMachine());
      command = namedCommand.getCommand().toByteArray();
    } else {
      target = node.stateMachines.application();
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
}

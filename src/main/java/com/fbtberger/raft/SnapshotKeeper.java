/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.LogEntry;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Snapshots of a {@link RaftNode} (§7): decides when one is due, captures the state machines on the
 * apply thread (copy-on-write) and writes them on the snapshot thread, compacts a witness's log,
 * and restores the state machines from the stored snapshot.
 *
 * <p>Part of the node like a role state: it holds the behaviour of one concern and reaches the
 * node's shared state through {@link #node}. Methods that say {@code Locked} expect {@link
 * RaftNode#lock} to be held.
 */
final class SnapshotKeeper {

  /** The node this belongs to. */
  final RaftNode node;

  /** Snapshot work only; see the constructor for why it is not the scheduler. */
  final ExecutorService snapshotExecutor;

  // Guards against overlapping background snapshots (§5.1 COW).
  /** How long {@link #shutdown()} waits for a snapshot that is already being written. */
  static final long SNAPSHOT_SHUTDOWN_WAIT_SECONDS = 60;

  volatile boolean snapshotInProgress = false;

  SnapshotKeeper(RaftNode node, String selfId) {
    this.node = node;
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
              Thread t = new Thread(r, "raft-snapshot-" + selfId);
              t.setDaemon(true);
              return t;
            });
  }

  /** Stops the snapshot thread and waits for a snapshot that is being written. */
  void shutdown() {
    snapshotExecutor.shutdownNow();
    RaftNode.awaitTermination(
        node, snapshotExecutor, SNAPSHOT_SHUTDOWN_WAIT_SECONDS, "a snapshot is still running");
  }

  /**
   * Takes a new snapshot if enough newly applied entries have piled up since the last one. On the
   * apply thread, without {@code lock}.
   */
  void maybeTakeSnapshot() {
    if (node.witness) {
      node.lock.lock();
      try {
        compactWitnessLogLocked(false);
      } finally {
        node.lock.unlock();
      }
      return;
    }
    if (snapshotInProgress) return;
    if (node.lastApplied.get() - node.store.getSnapshotIndex() < node.config.snapshotThreshold()) {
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
    if (node.appliedIndex() < node.leaderCommitSeen()) {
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
  void takeSnapshotAsync() {
    long applied = node.lastApplied.get();
    long includedTerm;
    byte[] configurationData;
    node.lock.lock();
    try {
      if (applied <= node.store.getSnapshotIndex()) {
        return;
      }
      includedTerm = node.store.getTermAt(applied);
      configurationData =
          node.configProto(node.currentConfiguration, node.currentLearners).toByteArray();
    } finally {
      node.lock.unlock();
    }
    // Timed separately from the body below, and it is the more dangerous half: this
    // runs on the apply thread, so whatever the state machine does here delays every
    // entry after it (it no longer delays heartbeats and votes: the Raft lock is not
    // held). The SPI asks implementations to be cheap here, and permits them not to be --
    // a state machine backed by a database table may read it whole, because deferring a
    // read of a mutating table is the worse mistake.
    long captureStartNanos = System.nanoTime();
    StateMachine.SnapshotWriter cowSnapshot = captureCowSnapshot();
    node.metrics
        .captureSnapshotTimer()
        .record(System.nanoTime() - captureStartNanos, TimeUnit.NANOSECONDS);
    // Serialised here, on the apply thread, and not in the background task below: the
    // table has to be the one that belongs to `applied`, and the next entry this thread
    // applies changes it. It is small -- one entry per client and only the results not
    // yet acknowledged.
    byte[] sessionData = node.clientSessions.toBytes();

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
            if (applied <= node.store.getSnapshotIndex()) {
              return;
            }
            // Written straight into the backend's file; the sink leaves the stored
            // snapshot and the log alone until commit, and drops this one there if a
            // newer snapshot was installed while it was being written.
            try (RaftStorage.SnapshotSink sink = node.store.beginSnapshot(applied, includedTerm)) {
              cowSnapshot.writeTo(sink.stream());
              sink.commit(configurationData, sessionData);
            } catch (IOException e) {
              node.logWarn("snapshot through index " + applied + " failed and was discarded: " + e);
              return;
            }
            node.metrics.snapshotTaken();
            node.metrics
                .takeSnapshotTimer()
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
            node.log(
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
  StateMachine.SnapshotWriter captureCowSnapshot() {
    return node.stateMachines.prepareSnapshotWriter();
  }

  /**
   * Synchronous snapshot for {@link #snapshotNow()} — blocks until complete. On the apply thread,
   * which applies nothing meanwhile.
   */
  void takeSnapshotSync() {
    long applied = node.lastApplied.get();
    long includedTerm;
    byte[] configurationData;
    node.lock.lock();
    try {
      if (applied <= node.store.getSnapshotIndex()) {
        return;
      }
      includedTerm = node.store.getTermAt(applied);
      configurationData =
          node.configProto(node.currentConfiguration, node.currentLearners).toByteArray();
    } finally {
      node.lock.unlock();
    }
    // Timed like the async path, and this one is the worse of the two: it holds the
    // apply thread throughout. A measurement that only covered the background path would
    // report the cheaper case.
    long startNanos = System.nanoTime();
    try (RaftStorage.SnapshotSink sink = node.store.beginSnapshot(applied, includedTerm)) {
      node.stateMachines.writeSnapshot(sink.stream());
      sink.commit(configurationData, node.clientSessions.toBytes());
    } catch (IOException e) {
      throw new UncheckedIOException("snapshot through index " + applied + " failed", e);
    }
    node.metrics.snapshotTaken();
    node.metrics.takeSnapshotTimer().record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
    node.log(
        "snapshotted through index "
            + applied
            + " (term "
            + includedTerm
            + "); log entries at or before it have been discarded");
  }

  void snapshotNow() {
    if (node.witness) {
      node.lock.lock();
      try {
        compactWitnessLogLocked(true);
      } finally {
        node.lock.unlock();
      }
      return;
    }
    if (Thread.currentThread() == node.applier.applyThread) {
      takeSnapshotSync();
      return;
    }
    try {
      node.applier
          .applyExecutor
          .submit(
              () -> {
                node.drainApplyQueue();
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

  /**
   * A data directory that a witness has compacted holds the tail of the log and no state for what
   * came before. A node with a state machine that started from it would come up with part of the
   * state and report itself healthy.
   */
  void refuseToStartFromAWitnessSnapshot(RaftStorage.SnapshotMeta snapshot) {
    if (node.witness || snapshot.sessionData.length == 0) {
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
              + node.config.selfId()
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
  void compactWitnessLogLocked(boolean force) {
    long snapshotIndex = node.store.getSnapshotIndex();
    long target = node.lastApplied.get() - node.config.witnessLogRetain();
    if (target <= snapshotIndex
        || (!force && target - snapshotIndex < node.config.snapshotThreshold())) {
      return;
    }
    long targetTerm = node.store.getTermAt(target);
    // The configuration as of `target`, not the current one: entries after it stay in
    // the log, and one of them may be a configuration change that has yet to commit.
    byte[] configurationData = null;
    for (long i = target; i > snapshotIndex; i--) {
      LogEntry entry = node.store.getLogEntry(i);
      if (entry != null && entry.hasConfiguration()) {
        configurationData = entry.getConfiguration().toByteArray();
        break;
      }
    }
    if (configurationData == null) {
      RaftStorage.SnapshotMeta previous = node.store.getSnapshotMeta();
      configurationData =
          previous != null && previous.configurationData.length > 0
              ? previous.configurationData
              : node.toProto(node.config.peerAddresses()).toByteArray();
    }
    try (RaftStorage.SnapshotSink sink = node.store.beginSnapshot(target, targetTerm)) {
      sink.commit(configurationData, RaftNode.WITNESS_SNAPSHOT_MARK);
    } catch (IOException e) {
      node.logWarn("witness: could not compact the log through index " + target + ": " + e);
      return;
    }
    node.log(
        "witness: log compacted through index "
            + target
            + "; "
            + node.config.witnessLogRetain()
            + " committed entries kept");
  }

  /** Replaces the state machine's state with the stored snapshot's, read as a stream. */
  void restoreStateMachineFromStoredSnapshot() {
    try (java.io.InputStream in = node.store.openSnapshotData()) {
      if (in == null) {
        throw new IllegalStateException(
            "the storage backend reports a snapshot and has no data for it");
      }
      node.stateMachines.restoreSnapshot(in);
    } catch (IOException e) {
      throw new UncheckedIOException("could not read the stored snapshot", e);
    }
  }
}

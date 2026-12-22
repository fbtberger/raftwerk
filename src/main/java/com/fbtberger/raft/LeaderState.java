/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.fbtberger.raft.proto.InstallSnapshotResponse;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.TimeoutNowRequest;
import com.fbtberger.raft.transport.RaftTransport;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The leader (§5.2-§5.4, §6, §6.4, §3.10): everything a server does only while it leads one term.
 *
 * <p>One instance per term won. It holds the volatile state Figure 2 lists "on leaders,
 * reinitialized after election" -- nextIndex and matchIndex -- together with everything else that
 * only means something while this server leads: the pipelining counters, the leader's own disk
 * match, the no-op index, the heartbeat task, the lease acknowledgements, pending ReadIndex
 * barriers, a leadership transfer in flight and the snapshot transfers to lagging followers.
 * Because the object is thrown away when the term ends, none of that can leak into the next
 * leadership; the reinitialisation Figure 2 asks for is the constructor.
 *
 * <p>Every callback this class registers -- AppendEntries and InstallSnapshot answers, the disk
 * sync, the heartbeat and transfer timers -- first asks {@link #leads(long)}: is this object still
 * the node's role, for the term the request was sent in? A callback of a leadership that has ended
 * finds that it is not and does nothing, which replaces the {@code role == LEADER && term == sent}
 * comparisons that used to be repeated at every one of those places.
 *
 * <p>All methods run under {@link RaftNode#lock} unless they say otherwise.
 */
final class LeaderState extends RoleState {

  // Volatile state on leaders, reinitialized after every election (Figure 2).
  private final Map<String, Long> nextIndex = new ConcurrentHashMap<>();
  private final Map<String, Long> matchIndex = new ConcurrentHashMap<>();

  // §10.2.2: in-flight AppendEntries RPCs per peer for pipelining.
  private final Map<String, Integer> peerInflight = new ConcurrentHashMap<>();

  // §10.2.1: tracks how far the leader's own disk writes have been
  // durably synced, so the leader can replicate to followers in
  // parallel with writing to its own disk.
  private final AtomicLong leaderDiskMatchIndex = new AtomicLong(0);

  // §4 errata: index of the no-op appended when this leader took office.
  // Config changes are rejected until commitIndex >= this value.
  private volatile long leaderNoOpIndex = Long.MAX_VALUE;

  // Leader-side: in-progress chunked snapshot transfers per peer (§7).
  private final Map<String, RaftNode.SnapshotTransfer> snapshotTransfers =
      new ConcurrentHashMap<>();

  /**
   * Counts the AppendEntries requests this leader has sent. A ReadIndex barrier notes the count
   * when it is created and is confirmed only by answers to requests sent after it.
   */
  private long appendEntriesSent = 0;

  // §3.10: ongoing leadership transfer target, or null if none.
  private volatile String leaderTransferTarget = null;
  private volatile CompletableFuture<Void> leaderTransferResult = null;
  private volatile ScheduledFuture<?> leaderTransferTimeout = null;

  /**
   * Whether TimeoutNow has already gone out for the transfer in flight.
   *
   * <p>checkTransferReadyLocked() runs from every AppendEntries response for the target, and the
   * state it used to test -- leaderTransferTarget -- is only cleared in the outbound call's
   * asynchronous callback. Under load several responses arrive before that callback returns, so
   * each of them sent another TimeoutNow.
   *
   * <p>The target then defeats itself: every TimeoutNow abandons the campaign the previous one
   * started. Measured on the cluster, in four milliseconds -- three sends, three elections, terms
   * 81, 82, 83, none of them finished, and the target ended up a follower voting for the leader it
   * was supposed to replace. It explains why the transfer worked when the cluster was idle and
   * never worked under load: idle means one response.
   */
  private volatile boolean leaderTransferSent = false;

  // Linearizable reads (ReadIndex / Lease): pending read barriers awaiting
  // leadership confirmation from a majority of peers.
  private final List<ReadBarrier> pendingReadBarriers = new ArrayList<>();

  // Lease-based reads: per peer, when the latest AppendEntries it acknowledged was SENT
  // (monotonic clock). Not when the answer arrived: the follower restarted its election
  // timer no later than it answered, and nothing bounds how long the answer then travelled.
  // Counting from the send is the one instant that is certainly not after the follower's.
  // A fresh map per term: acknowledgements from an earlier term of ours say nothing about
  // this one.
  private final Map<String, Long> peerLastAckMs = new ConcurrentHashMap<>();

  private ScheduledFuture<?> heartbeatTask;

  LeaderState(RaftNode node) {
    super(node);
  }

  @Override
  ServerRole role() {
    return ServerRole.LEADER;
  }

  @Override
  LeaderState asLeader() {
    return this;
  }

  /** True while this object is the node's role and the node is still in {@code term}. */
  boolean leads(long term) {
    return isCurrent() && node.store.getCurrentTerm() == term;
  }

  /**
   * Taking office right away sends an empty AppendEntries (heartbeat) to every server, before any
   * of them can time out and start a competing election (§5.2).
   */
  @Override
  void enter() {
    // §10.2.1: everything already in our log was written durably as a
    // follower/candidate, so our own disk match starts there.
    leaderDiskMatchIndex.set(node.store.getLastLogIndex());

    // §8: commit a blank no-op entry for our new term right away. Until
    // an entry from our own term has committed, we can't be sure which
    // older entries are actually committed yet, even though Leader
    // Completeness guarantees we already have them in our log.
    long noOpIndex = node.store.getLastLogIndex() + 1;
    leaderNoOpIndex = noOpIndex;
    long leaderTerm = node.store.getCurrentTerm();
    LogEntry noOp =
        LogEntry.newBuilder()
            .setIndex(noOpIndex)
            .setTerm(leaderTerm)
            .setCommand(ByteString.EMPTY)
            .build();
    node.store
        .appendEntriesDeferSync(List.of(noOp))
        .thenRun(() -> onLeaderDiskSyncComplete(noOpIndex, leaderTerm));

    long lastLogIndex = node.store.getLastLogIndex();
    for (String peerId : node.peerTransports.keySet()) {
      nextIndex.put(peerId, lastLogIndex + 1);
      matchIndex.put(peerId, 0L);
    }

    heartbeatTask =
        node.scheduler.scheduleWithFixedDelay(
            this::sendHeartbeats, 0, node.timing().heartbeatIntervalMs(), TimeUnit.MILLISECONDS);
  }

  /**
   * Leaving office: the heartbeat stops, a transfer in flight is forgotten, every pending read
   * barrier fails (we can no longer confirm the leadership it waits for), every client request
   * whose entry has not committed fails, and the state machines that prepared commands under this
   * leadership are told it is over.
   */
  @Override
  void exit() {
    if (heartbeatTask != null) {
      heartbeatTask.cancel(false);
    }
    leaderTransferTarget = null;
    leaderTransferResult = null;
    leaderTransferSent = false;
    if (leaderTransferTimeout != null) {
      leaderTransferTimeout.cancel(false);
      leaderTransferTimeout = null;
    }
    for (ReadBarrier rb : pendingReadBarriers) {
      rb.future.completeExceptionally(RaftNode.notLeader(null));
    }
    pendingReadBarriers.clear();
    node.failUncommittedClientRequestsLocked();
    node.tellLeadershipLostLocked();
  }

  /** A leader has nothing to elect. */
  @Override
  void onElectionTimeout() {}

  /** We already won a term; campaigning now would discard our own uncommitted entries. */
  @Override
  boolean mayCampaign() {
    return false;
  }

  /**
   * A LEADER counts as having contact -- with itself. Without this a LEADER fell through to the
   * timestamp the followers use -- which handleAppendEntries never writes on a leader, so it read
   * as "no leader contact since 1970" and the incumbent granted the vote that unseated it. That was
   * issue #2, and it was the half of the defect that decided whether the restarting node won.
   */
  @Override
  boolean hasLeaderContact() {
    return true;
  }

  @Override
  String sinceLeaderContact() {
    return "self";
  }

  /**
   * Ready only while holding a fresh lease -- a majority of the configuration (counting itself)
   * acknowledged within the election-timeout window; a leader that has lost quorum is not ready
   * even though it still reports {@code role=LEADER}. A single-node cluster always is.
   */
  @Override
  boolean isReadyToServe() {
    return node.majority() == 1 || hasValidLease();
  }

  @Override
  boolean isCaughtUp() {
    return isReadyToServe();
  }

  @Override
  String transferTarget() {
    return leaderTransferTarget;
  }

  @Override
  int pendingReadCount() {
    return pendingReadBarriers.size();
  }

  @Override
  long noOpIndex() {
    return leaderNoOpIndex;
  }

  /** How far {@code peerId} is known to hold this leader's log (§5.3); 0 if not known. */
  long matchIndexOf(String peerId) {
    return matchIndex.getOrDefault(peerId, 0L);
  }

  /** Forgets a peer that has left the configuration. */
  @Override
  void forgetPeer(String peerId) {
    nextIndex.remove(peerId);
    matchIndex.remove(peerId);
    peerInflight.remove(peerId);
    snapshotTransfers.remove(peerId);
  }

  /**
   * The leader's half of a ReadIndex (§6.4): captures the read index and, unless this server alone
   * is the majority, confirms the leadership with a heartbeat round before the read may run.
   */
  CompletableFuture<Long> readIndex() {
    long ri = readIndexLocked();
    if (node.majority() == 1) {
      return node.lastApplied.get() >= ri
          ? CompletableFuture.completedFuture(ri)
          : node.awaitApplied(ri).thenApply(v -> ri);
    }
    int maxReads = node.config.maxPendingReads();
    if (maxReads > 0 && pendingReadBarriers.size() >= maxReads) {
      node.metrics.clientOverloaded(false);
      return CompletableFuture.failedFuture(
          RaftNode.overloaded("reads", pendingReadBarriers.size()));
    }
    ReadBarrier barrier = new ReadBarrier(ri, appendEntriesSent);
    pendingReadBarriers.add(barrier);
    for (String peerId : node.peerTransports.keySet()) {
      replicateTo(peerId);
    }
    return barrier.future;
  }

  /**
   * The leader's half of a lease read: served at once while the lease holds, otherwise through a
   * ReadIndex barrier. {@code null} means "fall back to {@link RaftNode#readIndex()}".
   */
  CompletableFuture<Void> leaseReadOrNull() {
    if (node.majority() == 1 || hasValidLease()) {
      long ri = readIndexLocked();
      return node.lastApplied.get() >= ri
          ? CompletableFuture.completedFuture(null)
          : node.awaitApplied(ri);
    }
    return null;
  }

  private void sendHeartbeats() {
    node.lock.lock();
    try {
      if (!isCurrent()) return;
      for (String peerId : node.peerTransports.keySet()) {
        replicateTo(peerId);
      }
      handWitnessLeadershipOnLocked();
      logReplicationStatus();
    } finally {
      node.lock.unlock();
    }
  }

  /**
   * Every {@value RaftNode#REPLICATION_STATUS_INTERVAL_MS} ms the leader states, for each member it
   * is responsible for, how far it has actually got. This is the line that was missing when a
   * follower sat at a stale index for hours: from the outside the cluster looked healthy (writes
   * committed on the remaining majority) while a third of the nodes silently received nothing.
   *
   * <p>Members with a transport are listed with match/next index; members of the configuration
   * WITHOUT a transport are called out separately — that is a defect, not a lag. A peer whose
   * matchIndex trails the leader's last log index is flagged.
   */
  private void logReplicationStatus() {
    long now = System.currentTimeMillis();
    if (now - node.lastReplicationStatusLogMs < RaftNode.REPLICATION_STATUS_INTERVAL_MS) return;
    node.lastReplicationStatusLogMs = now;

    long lastLogIndex = node.store.getLastLogIndex();
    StringBuilder sb =
        new StringBuilder("replication: lastLogIndex=")
            .append(lastLogIndex)
            .append(" commitIndex=")
            .append(node.commitIndex.get());

    java.util.Set<String> published = new java.util.LinkedHashSet<>();
    for (Map.Entry<String, String> member : node.currentConfiguration.entrySet()) {
      String id = member.getKey();
      if (id.equals(node.config.selfId())) continue;
      appendPeerStatus(sb, id, lastLogIndex, "voter");
      publishPeerMetrics(id, "voter");
      published.add(id);
    }
    for (Map.Entry<String, String> learner : node.currentLearners.entrySet()) {
      appendPeerStatus(sb, learner.getKey(), lastLogIndex, "learner");
      publishPeerMetrics(learner.getKey(), "learner");
      published.add(learner.getKey());
    }
    // Everything not just published has left the configuration. Done here rather than
    // where nodes are removed, so no removal path can forget it and leave a series
    // claiming the leader still replicates to a node it does not.
    node.metrics.forgetPeersExcept(published);
    node.log(sb.toString());
  }

  /**
   * The same per-peer facts the line above prints, as metrics.
   *
   * <p>The log line has been the only way to see the live configuration from outside, and a log
   * line is not an interface -- reading it means an SSH session and a parser coupled to a format
   * nobody declared stable. The series carry the peer id and its role, so on a leader the set of
   * series is the configuration itself.
   */
  private void publishPeerMetrics(String peerId, String role) {
    if (!node.peerTransports.containsKey(peerId)) {
      // No transport means this node has never been replicated to -- a defect the
      // line above calls out. Publishing a match index for it would dress that up
      // as mere lag.
      return;
    }
    Long lastAck = peerLastAckMs.get(peerId);
    node.metrics.peerReplication(
        peerId,
        role,
        matchIndex.getOrDefault(peerId, 0L),
        lastAck == null ? -1L : node.nowMs() - lastAck);
  }

  private void appendPeerStatus(StringBuilder sb, String id, long lastLogIndex, String role) {
    sb.append(" | ").append(id).append('(').append(role).append(')');
    if (!node.peerTransports.containsKey(id)) {
      sb.append(" NO-TRANSPORT!"); // never replicated to — a defect
      return;
    }
    long match = matchIndex.getOrDefault(id, 0L);
    long next = nextIndex.getOrDefault(id, 1L);
    int inflight = peerInflight.getOrDefault(id, 0);
    Long lastAck = peerLastAckMs.get(id);
    sb.append(" match=")
        .append(match)
        .append(" next=")
        .append(next)
        .append(" inflight=")
        .append(inflight)
        .append(" lastAck=")
        .append(lastAck == null ? "never" : (node.nowMs() - lastAck) + "ms");
    if (match < lastLogIndex) sb.append(" LAGGING");
    String failure = node.peerLastFailure.get(id);
    if (failure != null) sb.append(" lastError=").append(failure);
  }

  /**
   * Sends a follower whatever log entries it's missing, or an empty AppendEntries as a plain
   * heartbeat if it's already caught up (§5.3). This is also how a brand-new member added via
   * {@link RaftNode#addServer} catches up: it starts with an empty log, so the very first
   * AppendEntries it receives offers it the entire log from index 1.
   */
  private void replicateTo(String peerId) {
    RaftTransport transport = node.peerTransports.get(peerId);
    if (transport == null) {
      // A configured member with no transport is replicated to by NOBODY — it will
      // never receive an entry again. That must not be silent.
      node.logThrottled(peerId, "no transport for this peer — it is NOT being replicated to");
      return;
    }
    long peerNextIndex = nextIndex.getOrDefault(peerId, 1L);
    long snapshotIndex = node.store.getSnapshotIndex();
    if (peerNextIndex <= snapshotIndex) {
      sendInstallSnapshot(peerId, transport);
      return;
    }

    // §10.2.2: skip if we've already hit the pipelining limit.
    int inflight = peerInflight.getOrDefault(peerId, 0);
    if (inflight >= RaftNode.MAX_INFLIGHT_APPENDS) {
      return;
    }

    long currentTerm = node.store.getCurrentTerm();
    long sentAtMs = node.nowMs();
    long sequence = ++appendEntriesSent;
    long prevLogIndex = peerNextIndex - 1;
    long prevLogTerm = Math.max(0, node.store.getTermAt(prevLogIndex));

    // §10.2.2: collect entries up to MAX_BATCH_BYTES so a single
    // large batch doesn't starve heartbeats.
    long lastLogIndex = node.store.getLastLogIndex();
    List<LogEntry> entries = new ArrayList<>();
    int batchBytes = 0;
    for (long i = peerNextIndex; i <= lastLogIndex; i++) {
      LogEntry entry = node.store.getLogEntry(i);
      int entrySize = entry.getSerializedSize();
      if (!entries.isEmpty() && batchBytes + entrySize > RaftNode.MAX_BATCH_BYTES) {
        break;
      }
      entries.add(entry);
      batchBytes += entrySize;
    }
    if (!entries.isEmpty()) {
      node.metrics.replicationSent(entries.size());
    }

    AppendEntriesRequest request =
        AppendEntriesRequest.newBuilder()
            .setTerm(currentTerm)
            .setLeaderId(node.config.selfId())
            .setPrevLogIndex(prevLogIndex)
            .setPrevLogTerm(prevLogTerm)
            .addAllEntries(entries)
            .setLeaderCommit(node.commitIndex.get())
            .build();

    long lastSentIndex =
        entries.isEmpty() ? prevLogIndex : entries.get(entries.size() - 1).getIndex();

    // §10.2.2: optimistically advance nextIndex for pipelining so
    // the next replicateTo call can send subsequent entries without
    // waiting for this RPC's acknowledgment.
    if (!entries.isEmpty()) {
      nextIndex.put(peerId, lastSentIndex + 1);
    }
    peerInflight.merge(peerId, 1, Integer::sum);

    transport
        .appendEntries(request)
        .whenComplete(
            (response, t) -> {
              if (t != null) {
                node.lock.lock();
                try {
                  peerInflight.merge(peerId, -1, Integer::sum);
                  long confirmed = matchIndex.getOrDefault(peerId, 0L);
                  nextIndex.put(peerId, Math.max(1, confirmed + 1));
                  countTransportFailureLocked(peerId);
                } finally {
                  node.lock.unlock();
                }
                node.metrics.replicationFailure();
                // A replication failure used to vanish here without a trace.
                node.peerLastFailure.put(peerId, String.valueOf(t));
                node.logThrottled(
                    peerId,
                    "AppendEntries fehlgeschlagen (prevLogIndex="
                        + prevLogIndex
                        + ", entries="
                        + entries.size()
                        + "): "
                        + t);
              } else {
                transportAnswered(peerId);
                handleAppendEntriesResponse(
                    peerId, currentTerm, prevLogIndex, lastSentIndex, sentAtMs, sequence, response);
              }
            });
  }

  /**
   * After enough consecutive transport failures, the cached channel is presumed stuck (peer
   * recreated, connection dead but not self-healing). Discard it and build a fresh one: a new
   * channel re-resolves DNS and connects at once, while the old one waits up to two minutes between
   * its attempts. Counts every RPC that carries the log to the peer, entries and snapshot chunks
   * alike. Caller must hold the lock.
   */
  private void countTransportFailureLocked(String peerId) {
    int fails = node.peerConsecutiveFailures.merge(peerId, 1, Integer::sum);
    if (fails >= RaftNode.MAX_CONSECUTIVE_FAILURES_BEFORE_REBUILD
        && System.currentTimeMillis() - node.peerLastRebuildMs.getOrDefault(peerId, 0L)
            >= RaftNode.REBUILD_COOLDOWN_MS) {
      node.peerLastRebuildMs.put(peerId, System.currentTimeMillis());
      node.rebuildTransportLocked(peerId);
    }
  }

  private void transportAnswered(String peerId) {
    node.peerConsecutiveFailures.put(peerId, 0);
    node.peerLastRebuildMs.remove(peerId);
  }

  /**
   * Sends the next chunk of this server's snapshot to a follower that needs entries we've already
   * compacted away (§7, Figure 13). The snapshot is split into fixed-size chunks; one chunk is sent
   * per heartbeat cycle. The transfer is tracked in {@link #snapshotTransfers} and progresses as
   * each chunk is acknowledged by the follower.
   */
  private void sendInstallSnapshot(String peerId, RaftTransport transport) {
    if (node.witness) {
      // What a witness stores under the name of a snapshot is a compaction marker
      // with no state in it. Installed on a data node it would replace that node's
      // state with nothing. The peer needs a data node to catch up from.
      node.logThrottled(
          peerId,
          peerId
              + " is behind this witness's log (next index "
              + nextIndex.getOrDefault(peerId, 1L)
              + ", log starts after "
              + node.store.getSnapshotIndex()
              + "): a witness has no snapshot to send, "
              + "the peer must catch up from a data node");
      return;
    }
    RaftNode.SnapshotTransfer transfer = snapshotTransfers.get(peerId);

    if (transfer != null && transfer.lastIncludedIndex < node.store.getSnapshotIndex()) {
      snapshotTransfers.remove(peerId);
      transfer = null;
    }

    if (transfer == null) {
      RaftStorage.SnapshotMeta snapshot = node.store.getSnapshotMeta();
      if (snapshot == null) {
        return;
      }
      // A payload beyond 2 GiB goes out with the 8-byte length (D19); a follower
      // that predates it refuses the chunks and stays where it is until upgraded.
      transfer = new RaftNode.SnapshotTransfer(snapshot);
      snapshotTransfers.put(peerId, transfer);
    }

    if (transfer.inFlight) {
      return;
    }

    long offset = transfer.nextOffset;
    int len = (int) Math.min(node.config.snapshotChunkSize(), transfer.totalLength - offset);
    boolean done = (offset + len >= transfer.totalLength);
    byte[] chunk;
    try {
      // One chunk in memory at a time, read from the backend's file at the offset
      // it belongs to. The snapshot as a whole is never assembled.
      chunk = transfer.read(node.store, offset, len);
    } catch (IOException e) {
      node.logThrottled(
          peerId,
          "could not read snapshot " + transfer.lastIncludedIndex + " for " + peerId + ": " + e);
      snapshotTransfers.remove(peerId);
      return;
    }
    if (chunk == null) {
      // A newer snapshot replaced the one being sent. Start over with it next round.
      snapshotTransfers.remove(peerId);
      return;
    }

    long currentTerm = node.store.getCurrentTerm();
    InstallSnapshotRequest request =
        InstallSnapshotRequest.newBuilder()
            .setTerm(currentTerm)
            .setLeaderId(node.config.selfId())
            .setLastIncludedIndex(transfer.lastIncludedIndex)
            .setLastIncludedTerm(transfer.lastIncludedTerm)
            .setOffset(offset)
            .setData(com.google.protobuf.UnsafeByteOperations.unsafeWrap(chunk))
            .setDone(done)
            .setFormat(transfer.format)
            .build();

    transfer.inFlight = true;
    node.metrics.snapshotChunkSent();
    RaftNode.SnapshotTransfer transferRef = transfer;
    long newOffset = offset + len;

    transport
        .installSnapshot(request)
        .whenComplete(
            (response, t) -> {
              if (t != null) {
                node.lock.lock();
                try {
                  transferRef.inFlight = false;
                  countTransportFailureLocked(peerId);
                } finally {
                  node.lock.unlock();
                }
                node.metrics.replicationFailure();
                node.peerLastFailure.put(peerId, String.valueOf(t));
                node.logThrottled(
                    peerId,
                    "InstallSnapshot fehlgeschlagen (lastIncludedIndex="
                        + transferRef.lastIncludedIndex
                        + ", offset="
                        + offset
                        + "): "
                        + t);
              } else {
                transportAnswered(peerId);
                handleSnapshotChunkResponse(
                    peerId, currentTerm, transferRef, newOffset, done, response);
              }
            });
  }

  private void handleSnapshotChunkResponse(
      String peerId,
      long sentTerm,
      RaftNode.SnapshotTransfer transfer,
      long newOffset,
      boolean wasFinal,
      InstallSnapshotResponse response) {
    node.lock.lock();
    try {
      transfer.inFlight = false;
      if (response.getTerm() > node.store.getCurrentTerm()) {
        node.becomeFollowerLocked(response.getTerm());
        snapshotTransfers.remove(peerId);
        return;
      }
      if (!leads(sentTerm)) {
        snapshotTransfers.remove(peerId);
        return;
      }
      if (wasFinal) {
        snapshotTransfers.remove(peerId);
        matchIndex.put(peerId, transfer.lastIncludedIndex);
        nextIndex.put(peerId, transfer.lastIncludedIndex + 1);
        advanceCommitIndex();
      } else {
        transfer.nextOffset = newOffset;
      }
    } finally {
      node.lock.unlock();
    }
  }

  private void handleAppendEntriesResponse(
      String peerId,
      long sentTerm,
      long prevLogIndex,
      long lastSentIndex,
      long sentAtMs,
      long sequence,
      AppendEntriesResponse response) {
    node.lock.lock();
    try {
      peerInflight.merge(peerId, -1, Integer::sum);
      if (response.getTerm() > node.store.getCurrentTerm()) {
        node.becomeFollowerLocked(response.getTerm());
        return;
      }
      if (!leads(sentTerm)) {
        return;
      }
      if (response.getSuccess()) {
        node.metrics.replicationSuccess();
        // The last error must not outlive the failure. It was still being printed
        // in the replication status line for a peer that had long since recovered
        // (match=348 lastAck=49ms lastError=UNAVAILABLE) — a diagnostic that lies is
        // worse than none.
        node.peerLastFailure.remove(peerId);
        // §10.2.2: don't regress matchIndex if an older pipelined
        // response arrives after a newer one already succeeded.
        long currentMatch = matchIndex.getOrDefault(peerId, 0L);
        if (lastSentIndex > currentMatch) {
          matchIndex.put(peerId, lastSentIndex);
        }
        advanceCommitIndex();
        peerLastAckMs.merge(peerId, sentAtMs, Math::max);
        // §4.2.1: only a voting member's acknowledgement counts toward
        // the leadership-confirmation majority behind a ReadIndex; a
        // learner's ack must never help satisfy a read barrier.
        if (node.isVotingMember(peerId)) {
          // And only an answer to a request sent after the read arrived. An answer
          // to an earlier heartbeat shows we led when the follower handled it, which
          // was before the read; a successor may have been elected and committed a
          // write in between, and the read would miss it (§6.4).
          for (ReadBarrier rb : pendingReadBarriers) {
            if (sequence > rb.sentBefore) rb.confirm(peerId);
          }
        }
        checkReadBarriers();
        if (peerId.equals(leaderTransferTarget)) {
          checkTransferReadyLocked();
        }
        handWitnessLeadershipOnLocked();
      } else {
        node.metrics.replicationFailure();
        // §10.2.2: a rejection proves the follower does NOT hold the entry at the
        // prevLogIndex we sent, so any matchIndex we recorded at/above it is a lie. Normally
        // impossible — but a wiped/rebuilt peer truncates its log back to 0 while the leader
        // still holds its pre-wipe (high) matchIndex. Clamping nextIndex to matchIndex+1 then
        // pins it above snapshotIndex forever and replicateTo never switches to InstallSnapshot
        // (the "learner stuck at 0, leader silent" tail that outlives the transport rebuild).
        // Use the follower's reported last index to pull BOTH pointers down — monotonically,
        // since a rejection can only ever reveal the follower has less than we assumed.
        //
        // Capped at prevLogIndex, the index the follower actually refused, so nextIndex
        // always ends up below the one that just failed. The cap used to be lastSentIndex,
        // which is the same thing only for an empty heartbeat. With entries in the request
        // it lies at or above the old nextIndex, and a follower whose log is LONGER than
        // ours and differs at prevLogIndex -- a deposed leader with a tail nobody else has
        // -- reports a hint above it: nextIndex then never moved again and that follower
        // was never repaired.
        long hint = response.getConflictLastLogIndex();
        matchIndex.merge(peerId, hint, (cur, h) -> Math.min(cur, h));
        nextIndex.put(peerId, Math.max(1, Math.min(hint + 1, prevLogIndex)));
        // Try the next index now rather than at the next heartbeat: each refusal moves
        // one entry back, and at one step per heartbeat a long tail takes seconds. Handed
        // to the scheduler so that a transport which answers on the calling thread cannot
        // turn the walk back into recursion.
        if (prevLogIndex > 0) {
          try {
            node.scheduler.execute(() -> retryReplicationTo(peerId, sentTerm));
          } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
            // nothing left to replicate to
          }
        }
      }
    } finally {
      node.lock.unlock();
    }
  }

  /** Replicates to {@code peerId} again, if this node still leads the term it was leading. */
  private void retryReplicationTo(String peerId, long term) {
    node.lock.lock();
    try {
      if (leads(term)) {
        replicateTo(peerId);
      }
    } finally {
      node.lock.unlock();
    }
  }

  /**
   * §10.2.1: called (possibly from the storage sync thread) when the leader's own disk write has
   * been durably fsynced. Advances the leader's match index and tries to commit.
   */
  private void onLeaderDiskSyncComplete(long syncedIndex, long expectedTerm) {
    node.lock.lock();
    try {
      if (!leads(expectedTerm)) {
        return;
      }
      leaderDiskMatchIndex.updateAndGet(prev -> Math.max(prev, syncedIndex));
      advanceCommitIndex();
    } finally {
      node.lock.unlock();
    }
  }

  /**
   * Looks for the highest index that is both replicated on a majority of the *current*
   * configuration's servers and was created in our own current term, and moves commitIndex up to
   * it. Entries from earlier terms only become committed indirectly, once a later entry that covers
   * them commits -- never by counting their own replica count directly (§5.4.2). The majority
   * required is recomputed from {@link RaftNode#currentConfiguration} every time, since a
   * reconfiguration can change it while entries are still being committed (§6).
   */
  private void advanceCommitIndex() {
    long currentTerm = node.store.getCurrentTerm();
    long lastLogIndex = node.store.getLastLogIndex();
    for (long n = lastLogIndex; n > node.commitIndex.get(); n--) {
      LogEntry entry = node.store.getLogEntry(n);
      if (entry == null || entry.getTerm() != currentTerm) {
        continue;
      }
      if (hasSeparateMajorities(id -> matchIndex.getOrDefault(id, 0L), n)) {
        node.commitIndex.set(n);
        node.applyCommittedEntries();
        break;
      }
    }
  }

  /**
   * Checks whether {@code count} satisfies separate majorities in both the old and new
   * configurations during joint consensus, or just the current majority when not in joint mode.
   * Used by {@link #advanceCommitIndex()} for accurate commit decisions.
   */
  private boolean hasSeparateMajorities(java.util.function.ToLongFunction<String> matchFn, long n) {
    Map<String, String> old = node.oldConfiguration;
    int newCount = countMatches(node.currentConfiguration, matchFn, n);
    if (old == null) {
      return newCount >= node.currentConfiguration.size() / 2 + 1;
    }
    int oldCount = countMatches(old, matchFn, n);
    return newCount >= node.currentConfiguration.size() / 2 + 1 && oldCount >= old.size() / 2 + 1;
  }

  private int countMatches(
      Map<String, String> members, java.util.function.ToLongFunction<String> matchFn, long n) {
    int count = 0;
    for (String id : members.keySet()) {
      if (id.equals(node.config.selfId())) {
        if (leaderDiskMatchIndex.get() >= n) count++;
      } else {
        if (matchFn.applyAsLong(id) >= n) count++;
      }
    }
    return count;
  }

  /**
   * The index a read arriving now must see. Caller must hold {@code lock} and be leader.
   *
   * <p>Not simply {@code commitIndex}. A leader that has just been elected holds every committed
   * entry (Leader Completeness) but does not yet know which of them are committed: its commit index
   * is whatever it had heard as a follower, and can lie behind a write its predecessor already
   * acknowledged to a client. §6.4 step 1 therefore requires an entry of the leader's own term to
   * commit first. Taking the no-op's index as the floor does that without a special case: the read
   * cannot be served until the no-op, and so everything before it, has been applied.
   */
  private long readIndexLocked() {
    return Math.max(node.commitIndex.get(), leaderNoOpIndex);
  }

  /**
   * Do we still hold a lease — i.e. has a quorum acknowledged us within the election-timeout
   * window?
   *
   * <p>This used to count acknowledgements only within {@code currentConfiguration} and compare
   * them against a single {@code majority()}. During a configuration change that ignores C_old
   * entirely: a leader that had lost contact with a majority of the servers it is being replaced by
   * (or replacing) still reported a healthy lease — and therefore {@code isReadyToServe()}, a
   * {@code leaseRead()}, and an UP health check.
   */
  private boolean hasValidLease() {
    long now = node.nowMs();
    long window = node.timing().electionTimeoutMinMs();

    java.util.Set<String> fresh = new java.util.HashSet<>();
    fresh.add(node.config.selfId());
    for (String peerId : node.votingMembers()) {
      if (peerId.equals(node.config.selfId())) continue;
      Long lastAck = peerLastAckMs.get(peerId);
      if (lastAck != null && now - lastAck < window) {
        fresh.add(peerId);
      }
    }
    return Quorum.reached(fresh, node.currentConfiguration, node.oldConfiguration);
  }

  private void checkReadBarriers() {
    pendingReadBarriers.removeIf(
        barrier -> {
          if (!confirmsLeadership(barrier)) {
            return false;
          }
          // Confirmed: what is left is local, the state machine catching up to the read
          // index. The apply thread completes it the moment it gets there -- at once,
          // here, if it already has -- instead of the next heartbeat answer finding out.
          node.awaitApplied(barrier.readIndex)
              .whenComplete(
                  (ignored, failure) -> {
                    if (failure != null) {
                      barrier.future.completeExceptionally(failure);
                    } else {
                      barrier.future.complete(barrier.readIndex);
                    }
                  });
          return true;
        });
  }

  /**
   * Has a quorum confirmed that we are still the leader (§6.4)? Correct across a configuration
   * change: a majority of C_old AND of C_new, not a count over the union — see {@link Quorum}.
   */
  private boolean confirmsLeadership(ReadBarrier barrier) {
    java.util.Set<String> acks = new java.util.HashSet<>(barrier.confirmed);
    acks.add(node.config.selfId()); // the leader's own confirmation
    return Quorum.reached(acks, node.currentConfiguration, node.oldConfiguration);
  }

  /**
   * A pending ReadIndex (§6.4): the index a read must see, and who has confirmed our leadership so
   * far.
   *
   * <p>It used to carry a single {@code needed} count and answer {@code confirmed.size() + 1 >=
   * needed}. That is wrong during a configuration change: joint consensus requires a majority in
   * C<sub>old</sub> AND in C<sub>new</sub>, which no count over the union can express (see {@link
   * Quorum}). The barrier now just records WHO confirmed, and the node decides whether that is a
   * quorum — using the same predicate as every other quorum decision.
   */
  private static final class ReadBarrier {
    final long readIndex;

    /** How many AppendEntries had been sent when the read arrived; their answers do not count. */
    final long sentBefore;

    final CompletableFuture<Long> future = new CompletableFuture<>();
    final java.util.Set<String> confirmed = ConcurrentHashMap.newKeySet();

    ReadBarrier(long readIndex, long sentBefore) {
      this.readIndex = readIndex;
      this.sentBefore = sentBefore;
    }

    void confirm(String peerId) {
      confirmed.add(peerId);
    }
  }

  CompletableFuture<Void> startLeadershipTransferLocked(String targetId) {
    CompletableFuture<Void> result = new CompletableFuture<>();
    node.lock.lock();
    try {
      if (!isCurrent()) {
        result.completeExceptionally(RaftNode.notLeader(node.currentLeaderId));
        return result;
      }
      if (!node.currentConfiguration.containsKey(targetId)) {
        result.completeExceptionally(
            new IllegalArgumentException(targetId + " is not a current cluster member"));
        return result;
      }
      if (targetId.equals(node.config.selfId())) {
        result.complete(null);
        return result;
      }
      // A second transfer while one is in flight used to overwrite the target and
      // the future of the first: the pending timeout then completed the NEW request
      // exceptionally and the old caller waited forever. Unreachable while the only
      // way in was a human at a JMX console; a client that retries -- which is what
      // TransferLeadership over RaftClientService made possible -- walks straight
      // into it. Refuse, in the words the caller is meant to act on.
      if (leaderTransferTarget != null) {
        result.completeExceptionally(
            new IllegalStateException(
                "a leadership transfer to "
                    + leaderTransferTarget
                    + " is already in flight; retry once it has finished"));
        return result;
      }

      leaderTransferTarget = targetId;
      leaderTransferResult = result;
      leaderTransferSent = false;
      node.log("starting leadership transfer to " + targetId);

      leaderTransferTimeout =
          node.scheduler.schedule(
              () -> {
                node.lock.lock();
                try {
                  if (leaderTransferTarget != null) {
                    node.log(
                        "leadership transfer to " + leaderTransferTarget + " timed out, aborting");
                    clearTransferLocked();
                    // Ends in "retry" on purpose: that word is how this class marks
                    // every rejection a caller is meant to repeat, and a transfer that
                    // ran out of time is one -- the leader has aborted and resumed
                    // normal service, so asking again is both safe and usually enough.
                    // The target was most likely still catching up.
                    result.completeExceptionally(
                        new RuntimeException(
                            "leadership transfer timed out; retry once the target has caught up"));
                  }
                } finally {
                  node.lock.unlock();
                }
              },
              node.timing().electionTimeoutMaxMs(),
              TimeUnit.MILLISECONDS);

      replicateTo(targetId);
      checkTransferReadyLocked();
    } finally {
      node.lock.unlock();
    }
    return result;
  }

  /** Forget the transfer in flight: writes are accepted again and the abort timer is off. */
  private void clearTransferLocked() {
    leaderTransferTarget = null;
    leaderTransferResult = null;
    leaderTransferSent = false;
    if (leaderTransferTimeout != null) {
      leaderTransferTimeout.cancel(false);
      leaderTransferTimeout = null;
    }
  }

  private void checkTransferReadyLocked() {
    String targetId = leaderTransferTarget;
    CompletableFuture<Void> result = leaderTransferResult;
    if (targetId == null || result == null) return;
    // One TimeoutNow per transfer. See leaderTransferSent: without this, every
    // AppendEntries response that arrives before the first call's callback sends another,
    // and each one restarts the target's election instead of letting it finish.
    if (leaderTransferSent) return;

    long targetMatch = matchIndex.getOrDefault(targetId, 0L);
    if (targetMatch < node.store.getLastLogIndex()) return;

    RaftTransport transport = node.peerTransports.get(targetId);
    if (transport == null) return;

    leaderTransferSent = true;
    node.log("target " + targetId + " is caught up, sending TimeoutNow");
    long currentTerm = node.store.getCurrentTerm();
    transport
        .timeoutNow(
            TimeoutNowRequest.newBuilder()
                .setTerm(currentTerm)
                .setLeaderId(node.config.selfId())
                .build())
        .whenComplete(
            (resp, t) -> {
              node.lock.lock();
              try {
                // The block on new commands stays up until the transfer is decided, not until
                // this RPC is answered. TimeoutNow is acknowledged in about a millisecond; the
                // target's election takes longer, and this node remains leader meanwhile. Every
                // command accepted in that window appends an entry the candidate does not have,
                // which makes its log stale -- and §5.4.1 then tells every voter to refuse it.
                //
                // Measured on the Pi cluster on 2026-11-25 under 200 writes/s: TimeoutNow out
                // at 22:00:05.832, this node still leading until 22:00:05.844, and in those
                // twelve milliseconds the target's campaign became unwinnable. It got no vote
                // from anyone, the cluster went 0.30 s without a commit, 92 writes were refused,
                // and the leadership ended up on a third node -- the one demo that needed the
                // target to lead was skipped as a result. Transfers "worked" whenever the gap
                // happened to be empty, which is why an idle cluster never showed this.
                //
                // So: on the way out, only the failure case clears the state. Success leaves it
                // standing for becomeFollowerLocked (the transfer worked) or for the abort
                // timer (it did not), both of which already clear it.
                //
                // A failed TimeoutNow response is not a failed transfer, and the case where
                // it lies is the case where everything went right. The target campaigns the
                // instant it receives the message, wins, and this node steps down -- which
                // tears down the very call whose answer we are waiting for. gRPC reports
                // CANCELLED. Measured in a rehearsal against the Pi cluster: the operator
                // command printed "the cluster refused (CANCELLED: io.grpc.Context was
                // cancelled without error)" while the run's own leader log recorded
                // "node3 -> node1 (gap 0.00 s)". The faster the transfer works, the more
                // reliably it used to report failure.
                //
                // So the outcome is read from the thing that is actually observable here:
                // whether this node is still the leader. If it is not, the transfer did what
                // it was asked to do, whatever became of the response. If it still is,
                // nothing happened and the error stands.
                if (t == null && resp != null && resp.getWitness()) {
                  // The one answer that settles it at once: the target will not campaign.
                  node.knownWitnesses.add(targetId);
                  if (targetId.equals(leaderTransferTarget)) {
                    clearTransferLocked();
                  }
                  result.completeExceptionally(
                      new IllegalStateException(
                          targetId + " is a witness and cannot lead; choose a data node"));
                } else if (t == null && resp != null && resp.getDeclined()) {
                  // The target will not campaign: it does not follow this node. Without this
                  // the answer looked like any other and the caller was told the target had
                  // been asked to stand, while this node went on leading.
                  if (targetId.equals(leaderTransferTarget)) {
                    clearTransferLocked();
                  }
                  result.completeExceptionally(
                      new IllegalStateException(
                          targetId
                              + " declined the transfer: it does not follow this node as its "
                              + "leader yet; retry"));
                } else if (t != null && isCurrent()) {
                  // Nothing happened: release the block and let writes through again.
                  clearTransferLocked();
                  result.completeExceptionally(t);
                } else {
                  result.complete(null);
                }
              } finally {
                node.lock.unlock();
              }
            });
  }

  /**
   * A leading witness passes the lead to the first data node that holds its whole log. Called on
   * every heartbeat and every acknowledged append; does nothing on any other node. Caller must hold
   * {@code lock}.
   */
  private void handWitnessLeadershipOnLocked() {
    if (!node.witness || !isCurrent() || leaderTransferTarget != null) {
      return;
    }
    long lastLogIndex = node.store.getLastLogIndex();
    for (String peerId : node.currentConfiguration.keySet()) {
      if (peerId.equals(node.config.selfId()) || node.knownWitnesses.contains(peerId)) {
        continue;
      }
      if (matchIndex.getOrDefault(peerId, 0L) >= lastLogIndex
          && node.peerTransports.containsKey(peerId)) {
        node.log("witness: " + peerId + " holds the whole log, handing the lead to it");
        // The outcome needs no handling here: success ends this leadership, and
        // after a failure or a timeout the next heartbeat tries again.
        startLeadershipTransferLocked(peerId).exceptionally(failure -> null);
        return;
      }
    }
  }

  /**
   * Appends entryBuilder as the next log entry and replicates it to every current peer. Caller must
   * hold {@code lock}.
   */
  CompletableFuture<byte[]> appendAndReplicateLocked(LogEntry.Builder entryBuilder) {
    return appendAndReplicateLocked(entryBuilder, null);
  }

  /**
   * @param onAppended run once the entry is in this leader's log, before it is replicated or can be
   *     applied; not run if the append fails. May be {@code null}.
   */
  CompletableFuture<byte[]> appendAndReplicateLocked(
      LogEntry.Builder entryBuilder, Runnable onAppended) {
    long index = node.store.getLastLogIndex() + 1;
    long appendTerm = node.store.getCurrentTerm();
    LogEntry entry = entryBuilder.setIndex(index).setTerm(appendTerm).build();

    CompletableFuture<byte[]> future = new CompletableFuture<>();
    node.pendingClientRequests.put(index, future);

    // §10.2.1: write the entry so it's readable for replication but
    // defer the fsync — replication starts in parallel with the disk
    // sync, and leaderDiskMatchIndex advances when the sync completes.
    CompletableFuture<Void> synced = node.store.appendEntriesDeferSync(List.of(entry));
    if (onAppended != null) {
      // Before the sync is acted on: with a storage that syncs at once, a single node
      // commits and applies the entry in the very next statement.
      onAppended.run();
    }
    synced.thenRun(() -> onLeaderDiskSyncComplete(index, appendTerm));

    if (entry.hasConfiguration()) {
      // §6: the latest configuration in our log governs immediately,
      // even before it commits -- including which peers we replicate
      // this very entry to below.
      node.applyConfigurationLocked(entry.getIndex(), entry.getConfiguration());
    }

    for (String peerId : node.peerTransports.keySet()) {
      replicateTo(peerId);
    }
    advanceCommitIndex(); // handles the single-node-cluster case immediately
    return future;
  }
}

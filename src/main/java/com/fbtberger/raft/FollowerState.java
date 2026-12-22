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
import com.google.protobuf.ByteString;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A follower (§5.1): the role every server starts in and returns to. It answers the leader's
 * AppendEntries and InstallSnapshot, and when it stops hearing from one it stands for election
 * (inherited from {@link NonLeaderState}).
 *
 * <p>{@link RaftNode} makes sure that only a follower handles AppendEntries and InstallSnapshot: a
 * request from a leader of a current or newer term turns any other role into a follower first. What
 * is left here is the receiver side of Figure 2 and Figure 13.
 *
 * <p>Unlike a leader or a candidate, a follower is not replaced when only its term changes: it
 * stays the same object, so a snapshot half received from the leader survives a term change that
 * did not change who leads.
 */
final class FollowerState extends NonLeaderState {

  /** The snapshot this follower is currently receiving, chunk by chunk; null between transfers. */
  private SnapshotReceiver snapshotReceiver;

  FollowerState(RaftNode node) {
    super(node);
  }

  @Override
  ServerRole role() {
    return ServerRole.FOLLOWER;
  }

  @Override
  FollowerState asFollower() {
    return this;
  }

  /** A half-received snapshot is of no use to a candidate: its sender's term is over. */
  @Override
  void exit() {
    discardSnapshotReceiverLocked();
  }

  /**
   * AppendEntries receiver logic (§5.3) once the sender is known to be the leader of our term:
   * rejects mismatched requests, resolves conflicts in favor of the leader's log, appends
   * whatever's new (tracking configuration entries as it goes, §6), and advances commitIndex when
   * the leader says it's safe to.
   */
  AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request) {
    long currentTerm = node.store.getCurrentTerm();
    node.currentLeaderId = request.getLeaderId();
    node.resetElectionTimer();
    // NOTE (v105): lastLeaderContactMs is deliberately NOT set here. It used to be — and
    // that made "leader contact" mean "bytes arrived", not "AppendEntries was actually
    // processed". A node that threw an exception on every AppendEntries (the truncateFrom
    // bug, v104) therefore reported healthy readiness while replicating nothing at all,
    // for hours. Contact is now recorded only on the paths that produce a response — the
    // consistency-check rejection below, and the successful append at the end.

    // Rule 2: our log must actually have an entry at prevLogIndex
    // whose term matches, or we can't safely accept what follows it.
    // getTermAt also resolves correctly if prevLogIndex happens to
    // be exactly our snapshot boundary (§7), where the entry itself
    // no longer physically exists but its term is still known.
    //
    // A prevLogIndex BEFORE that boundary is not checked at all, and must not be: the
    // entry is inside our snapshot, so it was applied and therefore committed, and a
    // leader holds every committed entry (Leader Completeness) -- what it has there is
    // what we folded in. Asking the store instead finds no term, and that refusal sent
    // the leader back to its own snapshot, which we acknowledge without installing
    // because ours is newer, which brought the same prevLogIndex again: a follower
    // whose snapshot ended one entry after the leader's gained nothing for four
    // minutes (Pi rack, 2026-11-30). The loop below already skips such entries.
    if (request.getPrevLogIndex() > 0
        && request.getPrevLogIndex() >= node.store.getSnapshotIndex()) {
      long prevTerm = node.store.getTermAt(request.getPrevLogIndex());
      if (prevTerm < 0 || prevTerm != request.getPrevLogTerm()) {
        // A rejection IS healthy contact: we answered, and the leader will back off
        // and retry from further back (§5.3).
        node.lastLeaderContactMs = node.nowMs();
        // v118: tell the leader how far our log actually reaches. A wiped peer reports 0,
        // so the leader can drop nextIndex to 1 (<= snapshotIndex) and switch to
        // InstallSnapshot in a single round instead of pinning at a stale matchIndex.
        return AppendEntriesResponse.newBuilder()
            .setTerm(currentTerm)
            .setSuccess(false)
            .setConflictLastLogIndex(node.store.getLastLogIndex())
            .build();
      }
    }

    // Rules 3 & 4: overwrite anything that conflicts with the
    // leader's version, then append whatever we don't already have.
    // If a truncation reaches back far enough to discard the entry
    // our cached configuration came from, we'll need to recompute
    // it afterwards -- unless one of the newly appended entries
    // supersedes it directly first.
    long snapshotIndex = node.store.getSnapshotIndex();
    long lastNewIndex = request.getPrevLogIndex();
    List<LogEntry> toAppend = new ArrayList<>();
    boolean configurationMayBeStale = false;
    for (LogEntry entry : request.getEntriesList()) {
      if (entry.getIndex() <= snapshotIndex) {
        // Already folded into our snapshot and therefore
        // already committed -- by the log matching property
        // this must agree with what the leader is offering, so
        // there's nothing left to check or store here.
        lastNewIndex = entry.getIndex();
        continue;
      }
      LogEntry existing = node.store.getLogEntry(entry.getIndex());
      if (existing != null && existing.getTerm() != entry.getTerm()) {
        node.store.truncateFrom(entry.getIndex());
        existing = null;
        if (entry.getIndex() <= node.currentConfigurationIndex) {
          configurationMayBeStale = true;
        }
      }
      if (existing == null) {
        toAppend.add(entry);
      }
      lastNewIndex = entry.getIndex();
    }
    if (!toAppend.isEmpty()) {
      node.store.appendEntries(toAppend);
      for (LogEntry entry : toAppend) {
        if (entry.hasConfiguration()) {
          node.applyConfigurationLocked(entry.getIndex(), entry.getConfiguration());
          configurationMayBeStale = false; // superseded directly, no rescan needed
        }
      }
    }
    if (configurationMayBeStale) {
      node.recomputeEffectiveConfiguration();
    }

    // Rule 5: pull commitIndex forward to whatever the leader says
    // is safe, capped at the last entry we actually just stored.
    //
    // v116: record what the leader says is committed BEFORE applying. During a chunked
    // catch-up this batch may carry only part of what the leader has committed, so
    // commitIndex below is capped at lastNewIndex while leaderCommit runs ahead.
    // maybeTakeSnapshotLocked() (reached from applyCommittedEntries) gates on
    // appliedIndex() >= leaderCommitSeen() to refuse compaction mid-catch-up -- but only
    // if leaderCommitSeen already reflects the leader's true commit. Left below the apply
    // call, leaderCommitSeen() would still read the capped commitIndex during a partial
    // batch and the gate would be blind. This assignment is monotonic (max), so recording
    // it a few statements earlier changes nothing an outside observer can see.
    node.leaderCommitSeen = Math.max(node.leaderCommitSeen, request.getLeaderCommit());
    //
    // Only ever forwards. lastNewIndex is where THIS request ends, and a request can
    // end below what we have already committed: a leader that lost track of us starts
    // again from the beginning of its log, and its first batch then stops short of our
    // commitIndex while its leaderCommit lies beyond it.
    long newCommitIndex = Math.min(request.getLeaderCommit(), lastNewIndex);
    if (newCommitIndex > node.commitIndex.get()) {
      node.commitIndex.set(newCommitIndex);
      node.applyCommittedEntries();
    }

    node.lastLeaderContactMs = node.nowMs();
    return AppendEntriesResponse.newBuilder().setTerm(currentTerm).setSuccess(true).build();
  }

  /**
   * InstallSnapshot receiver logic (§7, Figure 13) once the sender is known to be the leader of our
   * term: the leader splits its snapshot into chunks and sends one per RPC. Each chunk carries an
   * {@code offset} and a {@code done} flag. The follower buffers incoming chunks; when the final
   * chunk arrives ({@code done=true}) it reassembles the full snapshot, restores the state machine,
   * and discards every log entry at or before {@code lastIncludedIndex}.
   */
  InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest request) {
    long currentTerm = node.store.getCurrentTerm();
    node.currentLeaderId = request.getLeaderId();
    node.lastLeaderContactMs = node.nowMs();
    node.resetElectionTimer();

    if (request.getLastIncludedIndex() <= node.store.getSnapshotIndex()) {
      return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).build();
    }
    // A snapshot that ends at or below what we have applied has nothing for us, and
    // installing it would be worse than useless: the state machine would be replaced by
    // the state as of lastIncludedIndex while lastApplied stayed where it is, so the
    // entries in between would be gone from the state and never applied again. Being
    // behind our own snapshot (the check above) is not the only way to be covered --
    // a leader sends a snapshot whenever its nextIndex for us falls to its snapshot
    // boundary, which one failed AppendEntries right after its election is enough for
    // (matchIndex is still 0 then), however current we are. Everything up to
    // lastApplied is committed, so by Log Matching we hold what the snapshot holds;
    // acknowledging lets the leader move on to the entries after it.
    if (request.getLastIncludedIndex() <= node.lastApplied.get()) {
      discardSnapshotReceiverLocked();
      return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).build();
    }

    // Start afresh on offset 0 or when the snapshot identity changes.
    if (request.getOffset() == 0
        || snapshotReceiver == null
        || snapshotReceiver.lastIncludedIndex != request.getLastIncludedIndex()) {
      discardSnapshotReceiverLocked();
      if (RaftNode.snapshotHeaderLength(request.getFormat()) < 0) {
        // A newer leader's layout. Refusing every chunk keeps the stored snapshot and the
        // log as they are; the leader keeps trying until this server is upgraded too.
        throw new IllegalArgumentException(
            "snapshot "
                + request.getLastIncludedIndex()
                + " comes in stream format "
                + request.getFormat()
                + ", which this version does not read");
      }
      snapshotReceiver =
          new SnapshotReceiver(
              request.getLastIncludedIndex(), request.getLastIncludedTerm(), request.getFormat());
    }

    if (request.getOffset() != snapshotReceiver.expectedOffset) {
      discardSnapshotReceiverLocked();
      return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).build();
    }

    SnapshotReceiver receiver = snapshotReceiver;
    try {
      // Straight to the storage backend's file. The only thing buffered is the
      // few bytes of configuration and session table that follow the payload.
      receiver.accept(request.getData());
      node.metrics.snapshotChunkReceived();

      if (request.getDone()) {
        snapshotReceiver = null;
        receiver.commit();
        if (receiver.lastIncludedIndex > node.commitIndex.get()) {
          node.commitIndex.set(receiver.lastIncludedIndex);
        }
        node.recomputeEffectiveConfiguration();
        // The state machines and the session table that goes with them are restored by
        // the apply thread, which owns them: it finds the stored snapshot beyond what it
        // has applied before it takes the next entry from the log.
        node.signalApply();

        node.metrics.snapshotInstalled();
        node.log(
            "installed snapshot through index "
                + receiver.lastIncludedIndex
                + " (term "
                + receiver.lastIncludedTerm
                + ") from "
                + request.getLeaderId());
      }
    } catch (IOException e) {
      // Nothing was committed: the stored snapshot and the log are as they were.
      // Failing the RPC makes the leader send this chunk again, which no longer
      // matches and so restarts the transfer from the beginning.
      discardSnapshotReceiverLocked();
      receiver.close();
      throw new UncheckedIOException(
          "could not store snapshot chunk at offset "
              + request.getOffset()
              + " of snapshot "
              + request.getLastIncludedIndex(),
          e);
    }

    return InstallSnapshotResponse.newBuilder().setTerm(currentTerm).build();
  }

  /**
   * Drops a half-received snapshot and the temporary file behind it. Caller must hold {@code lock}.
   */
  private void discardSnapshotReceiverLocked() {
    if (snapshotReceiver != null) {
      snapshotReceiver.close();
      snapshotReceiver = null;
    }
  }

  /**
   * The receiving end of {@link SnapshotTransfer}: takes the stream apart as it arrives. The
   * payload goes to the storage backend's sink as it comes; only the header and the trailer, a few
   * bytes of configuration and session table, are held here.
   */
  private final class SnapshotReceiver implements AutoCloseable {
    final long lastIncludedIndex;
    final long lastIncludedTerm;
    long expectedOffset;

    private final int format;
    private final byte[] header;
    private int headerFilled;
    private boolean hasSessions;
    private long payloadLength;
    private long payloadWritten;
    private RaftStorage.SnapshotSink sink;
    private final ByteArrayOutputStream trailer = new ByteArrayOutputStream();

    SnapshotReceiver(long lastIncludedIndex, long lastIncludedTerm, int format) {
      this.lastIncludedIndex = lastIncludedIndex;
      this.lastIncludedTerm = lastIncludedTerm;
      this.format = format;
      this.header = new byte[RaftNode.snapshotHeaderLength(format)];
    }

    void accept(ByteString data) throws IOException {
      int position = 0;
      int size = data.size();
      while (position < size && headerFilled < header.length) {
        header[headerFilled++] = data.byteAt(position++);
      }
      if (headerFilled == header.length && sink == null) {
        RaftNode.SnapshotHeader parsed;
        try {
          parsed = RaftNode.SnapshotHeader.parse(format, header);
        } catch (IllegalArgumentException e) {
          throw new IOException(e.getMessage(), e);
        }
        hasSessions = parsed.withSessions();
        payloadLength = parsed.payloadLength();
        sink = node.store.beginSnapshot(lastIncludedIndex, lastIncludedTerm);
      }
      if (sink != null && position < size) {
        int toPayload = (int) Math.min(size - position, payloadLength - payloadWritten);
        if (toPayload > 0 && node.witness) {
          // Counted and dropped. A witness keeps the boundary the snapshot
          // sets -- index, term, configuration -- and none of the state.
          payloadWritten += toPayload;
          position += toPayload;
        } else if (toPayload > 0) {
          data.substring(position, position + toPayload).writeTo(sink.stream());
          payloadWritten += toPayload;
          position += toPayload;
        }
        if (position < size) {
          data.substring(position).writeTo(trailer);
        }
      }
      expectedOffset += size;
    }

    /** Makes the received snapshot the stored one and returns its session table. */
    byte[] commit() throws IOException {
      if (sink == null || payloadWritten != payloadLength) {
        throw new IOException(
            "snapshot "
                + lastIncludedIndex
                + " ended after "
                + payloadWritten
                + " of "
                + payloadLength
                + " payload bytes");
      }
      byte[] rest = trailer.toByteArray();
      byte[] configurationData;
      byte[] sessionData;
      if (hasSessions) {
        int configLength = RaftNode.readInt(rest, 0);
        configurationData = Arrays.copyOfRange(rest, Integer.BYTES, Integer.BYTES + configLength);
        sessionData = Arrays.copyOfRange(rest, Integer.BYTES + configLength, rest.length);
      } else {
        configurationData = rest;
        sessionData = new byte[0];
      }
      try (RaftStorage.SnapshotSink committing = sink) {
        committing.commit(
            configurationData, node.witness ? RaftNode.WITNESS_SNAPSHOT_MARK : sessionData);
      }
      return node.witness ? new byte[0] : sessionData;
    }

    @Override
    public void close() {
      if (sink != null) {
        sink.close();
      }
    }
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.fbtberger.raft.proto.LogEntry;
import com.google.protobuf.ByteString;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A follower whose own snapshot ends beyond the leader's must still be able to follow.
 *
 * <h2>The defect this pins down</h2>
 *
 * Every node compacts on its own schedule, so a follower's snapshot can end one entry -- or a
 * thousand -- after the leader's. Seen on the Pi rack on 2026-11-30: node1 had led, was restarted,
 * and came back with a snapshot through 6031022 and a log 1712 entries short; the new leader's
 * snapshot ended at 6031021. For four minutes node1 did not gain an entry:
 *
 * <ol>
 *   <li>the leader's nextIndex for node1 fell to its snapshot boundary, so it sent its snapshot;
 *   <li>node1 acknowledged it without installing it -- correctly, it already holds more;
 *   <li>the leader then took node1 to hold 6031021 and sent AppendEntries with that as
 *       prevLogIndex;
 *   <li>node1 no longer has that entry -- it is inside its snapshot, one before the boundary whose
 *       term it still knows -- so the consistency check found no term and refused;
 *   <li>the refusal pulled nextIndex back to 6031021, which is the leader's snapshot boundary: step
 *       1.
 * </ol>
 *
 * About nineteen snapshots a second went back and forth until the lead was handed to another node.
 *
 * <h2>Why the refusal was wrong</h2>
 *
 * A snapshot covers only applied, and so committed, entries. A leader holds every committed entry
 * (Leader Completeness), so whatever it has at an index inside our snapshot is what we folded into
 * it. There is nothing to check at such a prevLogIndex, exactly as there is nothing to store for an
 * entry at or below the boundary -- which the append loop already knew.
 */
class FollowerAheadOfLeaderSnapshotTest {

  @TempDir Path tempDir;

  private RaftNode follower;
  private RaftStorage store;

  @AfterEach
  void tearDown() {
    if (follower != null) follower.shutdown();
    if (store != null) store.close();
  }

  @Test
  void entriesAreAcceptedWhenPrevLogIndexLiesInsideTheFollowersSnapshot() throws Exception {
    KeyValueStateMachine state = followerWithSnapshotThrough(10);

    // The leader's snapshot ends one entry earlier. It is acknowledged and not installed.
    follower
        .peerRpcHandler()
        .handleInstallSnapshot(
            InstallSnapshotRequest.newBuilder()
                .setTerm(1)
                .setLeaderId("leader")
                .setLastIncludedIndex(9)
                .setLastIncludedTerm(1)
                .setOffset(0)
                .setData(ByteString.EMPTY)
                .setDone(true)
                .build());
    assertEquals(10, follower.snapshotIndex(), "the older snapshot must not replace the newer one");

    // So the leader continues after ITS snapshot: prevLogIndex 9, inside ours.
    AppendEntriesResponse response =
        follower.peerRpcHandler().handleAppendEntries(batch(10, 12, 9, 12));
    follower.awaitApplyIdle();

    assertTrue(
        response.getSuccess(),
        "prevLogIndex 9 is covered by the follower's snapshot through 10 and must not be refused");
    assertEquals(12, follower.appliedIndex());
    assertEquals("12", state.get("k12"));
    assertEquals(
        "10", state.get("k10"), "the entry already in the snapshot is not applied a second time");
  }

  @Test
  void aHeartbeatFromBehindTheFollowersSnapshotIsAcknowledgedAndMovesNothingBack()
      throws Exception {
    followerWithSnapshotThrough(10);

    AppendEntriesResponse response =
        follower.peerRpcHandler().handleAppendEntries(batch(1, 0, 4, 10));
    follower.awaitApplyIdle();

    assertTrue(response.getSuccess());
    assertEquals(10, follower.commitIndex());
    assertEquals(10, follower.appliedIndex());
    assertEquals(10, follower.snapshotIndex());
  }

  @Test
  void aLeaderFarBehindTheFollowersSnapshotCatchesItUpInOneBatch() throws Exception {
    KeyValueStateMachine state = followerWithSnapshotThrough(10);

    // Entries 4..10 are inside the snapshot and skipped; 11..13 are new.
    AppendEntriesResponse response =
        follower.peerRpcHandler().handleAppendEntries(batch(4, 13, 3, 13));
    follower.awaitApplyIdle();

    assertTrue(response.getSuccess());
    assertEquals(13, follower.appliedIndex());
    assertEquals("13", state.get("k13"));
  }

  @Test
  void theTermIsStillComparedAtTheSnapshotBoundaryAndAfterIt() throws Exception {
    followerWithSnapshotThrough(10);
    assertTrue(follower.peerRpcHandler().handleAppendEntries(batch(11, 12, 10, 10)).getSuccess());
    follower.awaitApplyIdle();

    assertFalse(
        follower.peerRpcHandler().handleAppendEntries(wrongTermAt(10)).getSuccess(),
        "at the boundary");
    follower.awaitApplyIdle();
    assertFalse(
        follower.peerRpcHandler().handleAppendEntries(wrongTermAt(12)).getSuccess(),
        "in the log after it");
    follower.awaitApplyIdle();
    assertFalse(
        follower.peerRpcHandler().handleAppendEntries(wrongTermAt(13)).getSuccess(),
        "beyond the log");
    follower.awaitApplyIdle();
  }

  private static AppendEntriesRequest wrongTermAt(long prevIdx) {
    return AppendEntriesRequest.newBuilder()
        .setTerm(1)
        .setLeaderId("leader")
        .setPrevLogIndex(prevIdx)
        .setPrevLogTerm(999)
        .setLeaderCommit(0)
        .build();
  }

  private KeyValueStateMachine followerWithSnapshotThrough(int index) throws Exception {
    KeyValueStateMachine state = new KeyValueStateMachine();
    store = new WalStorage(tempDir.resolve("follower").toFile());
    follower = new RaftNode(config(), store, state, addr -> null, RaftMetrics.noop());
    assertTrue(
        follower.peerRpcHandler().handleAppendEntries(batch(1, index, 0, index)).getSuccess());
    follower.awaitApplyIdle();
    follower.snapshotNow();
    assertEquals(index, follower.snapshotIndex());
    return state;
  }

  /** Entries from..to (none when to &lt; from) of term 1, following prevIdx. */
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

  private RaftConfig config() throws Exception {
    Properties props = new Properties();
    props.setProperty("node.id", "follower");
    props.setProperty("node.port", "9291");
    props.setProperty("data.dir", tempDir.resolve("unused").toString());
    props.setProperty("peer.follower", "localhost:9291");
    props.setProperty("peer.leader", "localhost:9292");
    props.setProperty("peer.other", "localhost:9293");
    props.setProperty("snapshot.threshold", "1000");
    Path file = Files.createTempFile(tempDir, "raft-ahead-", ".properties");
    try (OutputStream out = Files.newOutputStream(file)) {
      props.store(out, null);
    }
    return RaftConfig.load(file);
  }
}

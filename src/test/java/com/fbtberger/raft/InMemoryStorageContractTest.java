/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fbtberger.raft.RaftStorage.Snapshot;
import com.fbtberger.raft.proto.LogEntry;
import com.google.protobuf.ByteString;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * {@link RaftStorageContract} against {@link InMemoryStorage}.
 *
 * <p>The only implementation allowed to answer {@code false} to {@link #isDurable()}: it keeps
 * everything in a map and forgets it on shutdown, by design. The durability invariants in the
 * contract are therefore skipped here rather than silently asserted -- which is the honest version
 * of the claim this class's predecessor used to make, that its invariants "apply equally to
 * BerkeleyDbStorage". They did not, and a truncate bug lived in the gap for months.
 */
class InMemoryStorageContractTest extends RaftStorageContract {

  @Override
  protected RaftStorage create(Path dir) {
    return new InMemoryStorage();
  }

  @Override
  protected boolean isDurable() {
    return false;
  }

  // ── InMemoryStorage on its own ──────────────────────────────────────────────

  /** The term of an index the log never had is -1, not the 0 that means "before the log". */
  @Test
  void theTermOfAnIndexBeyondTheLogIsMinusOne() {
    try (InMemoryStorage store = new InMemoryStorage()) {
      store.appendEntries(java.util.List.of(entry(1, 3), entry(2, 3)));

      assertEquals(3, store.getTermAt(2));
      assertEquals(-1, store.getTermAt(3));
      assertEquals(0, store.getTermAt(0));
    }
  }

  /**
   * A snapshot at the SAME boundary as the stored one is a stale save, not a newer one: it is
   * dropped, so the boundary's term stays what the first snapshot said.
   */
  @Test
  void aSnapshotAtTheSameBoundaryDoesNotReplaceTheStoredOne() {
    try (InMemoryStorage store = new InMemoryStorage()) {
      store.saveSnapshotAndCompact(new Snapshot(5, 2, new byte[] {1}, new byte[0]));
      store.saveSnapshotAndCompact(new Snapshot(5, 9, new byte[] {2}, new byte[0]));

      assertEquals(2, store.getSnapshotTerm());
      assertEquals(2, store.getTermAt(5));
      assertEquals(1, store.getSnapshot().stateMachineData[0]);
    }
  }

  private static LogEntry entry(long index, long term) {
    return LogEntry.newBuilder()
        .setIndex(index)
        .setTerm(term)
        .setCommand(ByteString.copyFromUtf8("cmd-" + index))
        .build();
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.LogEntry;
import com.google.protobuf.ByteString;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The parts of {@link WalStorage} that are genuinely its own -- segment rollover, truncating across
 * a segment boundary, recovering over several segment files, dropping segments that compaction has
 * emptied. The behaviour it shares with every other {@link RaftStorage} is asserted once, in {@link
 * RaftStorageContract}, via {@link WalStorageContractTest}.
 *
 * <p>A tiny {@code maxSegmentBytes} is used so the log rolls over after a handful of entries rather
 * than 64 MB of them.
 */
class WalStorageSegmentTest {

  private static final long TINY_SEGMENT = 128;

  @TempDir File tempDir;

  private WalStorage store;

  @BeforeEach
  void setUp() {
    store = new WalStorage(tempDir, TINY_SEGMENT);
  }

  @AfterEach
  void tearDown() {
    if (store != null) store.close();
  }

  @Test
  void theLogRollsOverIntoSeveralSegments() {
    store.appendEntries(range(1, 40, 1));

    assertTrue(segmentCount() > 1, "40 entries at " + TINY_SEGMENT + "B/segment must roll over");
    assertEquals(40, store.getLastLogIndex());
    assertNotNull(store.getLogEntry(1), "the first entry, in the first segment");
    assertNotNull(store.getLogEntry(40), "the last entry, in the active segment");
  }

  @Test
  void everyEntryIsStillReadableAfterRecoveringOverSeveralSegments() {
    store.appendEntries(range(1, 40, 3));
    store.close();

    store = new WalStorage(tempDir, TINY_SEGMENT);

    assertEquals(40, store.getLastLogIndex());
    assertEquals(3, store.getLastLogTerm());
    for (int i = 1; i <= 40; i++) {
      assertEquals("cmd-" + i, store.getLogEntry(i).getCommand().toStringUtf8(), "entry " + i);
    }
  }

  @Test
  void truncatingAcrossASegmentBoundaryDropsTheSegmentsAfterIt() {
    store.appendEntries(range(1, 40, 1));
    int before = segmentCount();

    store.truncateFrom(10);

    assertEquals(9, store.getLastLogIndex());
    assertNotNull(store.getLogEntry(9));
    assertNull(store.getLogEntry(10));
    assertNull(store.getLogEntry(40));
    assertTrue(segmentCount() < before, "segments past the truncation point must be deleted");
  }

  @Test
  void theWalKeepsWorkingAfterTruncatingAcrossASegmentBoundary() {
    // The follower catch-up sequence, but forced to cross a segment: truncate mid-file, then
    // take the leader's entries -- which must land in a segment that is open and writable.
    store.appendEntries(range(1, 40, 1));
    store.truncateFrom(10);

    store.appendEntries(range(10, 30, 7));

    assertEquals(30, store.getLastLogIndex());
    assertEquals(7, store.getLastLogTerm());
    assertEquals(1, store.getLogEntry(9).getTerm(), "kept from before the truncation");
    assertEquals(7, store.getLogEntry(10).getTerm(), "the leader's version");

    store.close();
    store = new WalStorage(tempDir, TINY_SEGMENT);

    assertEquals(30, store.getLastLogIndex(), "and it all survives a reopen");
    assertEquals(7, store.getLogEntry(30).getTerm());
  }

  @Test
  void compactionDeletesSegmentsItHasEmptied() {
    store.appendEntries(range(1, 40, 1));
    int before = segmentCount();

    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(35, 1, new byte[0], new byte[0]));

    assertTrue(segmentCount() < before, "segments with no live entries left must be deleted");
    assertNull(store.getLogEntry(35), "compacted away");
    assertNotNull(store.getLogEntry(36), "past the boundary -- kept");
    assertEquals(40, store.getLastLogIndex());
  }

  @Test
  void compactionLeavesNothingOfTheCompactedEntriesInTheActiveSegment() throws Exception {
    store.close();
    store = new WalStorage(tempDir); // one segment of 64 MB, far from full
    store.appendEntries(range(1, 40, 2));

    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(39, 2, new byte[0], new byte[0]));
    assertFalse(filesContain("cmd-39"), "entry 40 is still needed, but not those before it");
    assertEquals("cmd-40", store.getLogEntry(40).getCommand().toStringUtf8());

    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(40, 2, new byte[0], new byte[0]));
    assertFalse(filesContain("cmd-"), "every entry is in the snapshot");
    assertEquals(1, segmentCount());

    store.close();
    store = new WalStorage(tempDir);
    assertEquals(40, store.getLastLogIndex());
    assertEquals(2, store.getLastLogTerm());
    store.appendEntries(range(41, 42, 3));
    store.close();
    store = new WalStorage(tempDir);
    assertEquals("cmd-41", store.getLogEntry(41).getCommand().toStringUtf8());
    assertEquals(42, store.getLastLogIndex());
  }

  @Test
  void entriesMovedByACompactionSurviveARestartAndATruncation() {
    store.close();
    store = new WalStorage(tempDir);
    store.appendEntries(range(1, 40, 2));
    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(30, 2, new byte[0], new byte[0]));
    store.appendEntries(range(41, 45, 2));
    store.truncateFrom(38);
    store.appendEntries(range(38, 50, 3));

    for (int restart = 0; restart < 2; restart++) {
      assertEquals(50, store.getLastLogIndex());
      for (int i = 31; i <= 50; i++) {
        assertEquals("cmd-" + i, store.getLogEntry(i).getCommand().toStringUtf8());
        assertEquals(i < 38 ? 2 : 3, store.getLogEntry(i).getTerm());
      }
      assertEquals(1, segmentCount());
      store.close();
      store = new WalStorage(tempDir);
    }
  }

  @Test
  void aCrashInTheMiddleOfACompactionLeavesOneLog() throws Exception {
    store.close();
    store = new WalStorage(tempDir);
    store.appendEntries(range(1, 40, 2));
    byte[] before = Files.readAllBytes(tempDir.toPath().resolve("wal-000001.log"));
    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(30, 2, new byte[0], new byte[0]));
    store.close();

    // The old segment was not deleted yet, and another move had only begun.
    Files.write(tempDir.toPath().resolve("wal-000001.log"), before);
    Files.write(tempDir.toPath().resolve("wal-moving.tmp"), new byte[5]);
    store = new WalStorage(tempDir);
    assertEquals(1, segmentCount(), "the old one goes, or a truncated entry would come back");
    assertFalse(tempDir.toPath().resolve("wal-moving.tmp").toFile().exists());
    store.truncateFrom(35);
    store.close();

    store = new WalStorage(tempDir);
    assertEquals(34, store.getLastLogIndex());
    assertEquals("cmd-31", store.getLogEntry(31).getCommand().toStringUtf8());
  }

  @Test
  void aLongTailStaysAndTheNextCompactionTakesItsSegment() throws Exception {
    store.close();
    store = new WalStorage(tempDir);
    byte[] big = new byte[WalStorage.MAX_MOVED_BYTES / 2];
    List<LogEntry> entries = range(1, 1, 1);
    for (int i = 2; i <= 5; i++) {
      entries.add(
          LogEntry.newBuilder()
              .setIndex(i)
              .setTerm(1)
              .setCommand(ByteString.copyFrom(big))
              .build());
    }
    store.appendEntries(entries);

    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(1, 1, new byte[0], new byte[0]));
    assertEquals(2, segmentCount(), "writing goes on in a new one");
    store.appendEntries(range(6, 6, 1));
    store.saveSnapshotAndCompact(new RaftStorage.Snapshot(5, 1, new byte[0], new byte[0]));
    assertEquals(1, segmentCount());
    assertFalse(filesContain("cmd-1"));
    assertEquals("cmd-6", store.getLogEntry(6).getCommand().toStringUtf8());
  }

  private boolean filesContain(String text) throws IOException {
    for (File file : tempDir.listFiles()) {
      if (Files.readString(file.toPath(), StandardCharsets.ISO_8859_1).contains(text)) {
        return true;
      }
    }
    return false;
  }

  private int segmentCount() {
    File[] segments = tempDir.listFiles((dir, name) -> name.matches("wal-\\d{6}\\.log"));
    return segments == null ? 0 : segments.length;
  }

  private static List<LogEntry> range(int fromInclusive, int toInclusive, long term) {
    List<LogEntry> entries = new ArrayList<>();
    for (int i = fromInclusive; i <= toInclusive; i++) {
      entries.add(
          LogEntry.newBuilder()
              .setIndex(i)
              .setTerm(term)
              .setCommand(ByteString.copyFromUtf8("cmd-" + i))
              .build());
    }
    return entries;
  }
}

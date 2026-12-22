/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.RaftStorageFactory.StorageType;
import com.fbtberger.raft.proto.LogEntry;
import com.google.protobuf.ByteString;
import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Moving the log between storage backends.
 *
 * <p>This decides whether changing the backend is a config change or a data-loss incident. The
 * on-disk log plus the latest snapshot ARE the persistence. A node that starts on an empty or stale
 * log comes up with the wrong state machine and reports {@code UP}, because the surviving voters
 * still form a majority. That is July, self-inflicted.
 */
class StorageMigrationTest {

  @TempDir Path dataDir;

  // ── the copy itself ──────────────────────────────────────────────────────

  @Test
  void everythingFigure2SaysMustSurviveARestartIsCopied() {
    try (RaftStorage bdb = new BerkeleyDbStorage(new File(dataDir.toFile(), "src"))) {
      bdb.appendEntries(entries(1, 3, 1));
      bdb.setTermAndVote(7, "kwatro2");
    }

    try (RaftStorage source = new BerkeleyDbStorage(new File(dataDir.toFile(), "src"));
        RaftStorage target = new WalStorage(new File(dataDir.toFile(), "dst"))) {

      assertEquals(3, StorageMigration.copy(source, target));

      assertEquals(3, target.getLastLogIndex());
      assertEquals("cmd-2", target.getLogEntry(2).getCommand().toStringUtf8());
      // §5.2: a server that forgets its vote can vote twice in the same term. One line — and
      // exactly the line a hand-rolled migration leaves out.
      assertEquals(7, target.getCurrentTerm());
      assertEquals("kwatro2", target.getVotedFor());
    }
  }

  @Test
  void aSnapshotAndTheEntriesAboveItAreBothCarriedOver() {
    try (RaftStorage bdb = new BerkeleyDbStorage(new File(dataDir.toFile(), "src"))) {
      bdb.appendEntries(entries(1, 5, 2));
      bdb.saveSnapshotAndCompact(
          new RaftStorage.Snapshot(3, 2, "state".getBytes(), "cfg".getBytes()));
    }

    try (RaftStorage source = new BerkeleyDbStorage(new File(dataDir.toFile(), "src"));
        RaftStorage target = new WalStorage(new File(dataDir.toFile(), "dst"))) {

      StorageMigration.copy(source, target);

      assertEquals(3, target.getSnapshotIndex());
      assertArrayEquals("state".getBytes(), target.getSnapshot().stateMachineData);
      assertNull(target.getLogEntry(3), "compacted in the source, not resurrected here");
      assertNotNull(target.getLogEntry(4), "the entries above the boundary must come across");
      assertEquals(5, target.getLastLogIndex());
    }
  }

  /** A migration is not a merge: one log written over another existed on no server. */
  @Test
  void aTargetThatAlreadyHasALogIsRefused() {
    try (RaftStorage source = new BerkeleyDbStorage(new File(dataDir.toFile(), "src"));
        RaftStorage target = new WalStorage(new File(dataDir.toFile(), "dst"))) {

      source.appendEntries(entries(1, 2, 1));
      target.appendEntries(entries(1, 1, 9));

      assertThrows(IllegalStateException.class, () -> StorageMigration.copy(source, target));
    }
  }

  // ── reconcile: whichever log is further ahead wins ───────────────────────

  @Test
  void openingTheWalWhenOnlyABerkeleyDbLogExistsMigratesIt() {
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 4, 3));
      bdb.setTermAndVote(5, "kwatro1");
    }

    assertTrue(StorageMigration.reconcile(StorageType.WAL, dataDir));

    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      assertEquals(4, wal.getLastLogIndex());
      assertEquals(5, wal.getCurrentTerm());
      assertEquals("kwatro1", wal.getVotedFor());
    }
    assertTrue(hasFile(n -> n.endsWith(".jdb")), "the source log stays as the fallback");
  }

  /**
   * THE TRAP that making the backend a property set, and the reason for the migration rule.
   *
   * <p>Once a node has run on the WAL, the {@code .jdb} files are frozen at the moment of the first
   * migration. A naive "switch back to bdb" would load that stale log — <b>on all five nodes at
   * once</b>. No majority would hold the current state, so Raft would have nothing to heal from,
   * and everything written since would be gone. The cluster would look perfectly healthy
   * throughout.
   */
  @Test
  void switchingBackDoesNotResurrectTheStaleLog() {
    // A node that migrated to the WAL long ago...
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 4, 1)); // the frozen .jdb log
    }
    StorageMigration.reconcile(StorageType.WAL, dataDir);

    // ...and has been running on it since.
    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      wal.appendEntries(entries(5, 20, 2)); // everything since the migration
      wal.setTermAndVote(9, "kwatro3");
    }

    assertTrue(
        StorageMigration.reconcile(StorageType.BDB, dataDir),
        "the WAL is ahead — Berkeley DB must be rebuilt from it, not loaded as it stands");

    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      assertEquals(20, bdb.getLastLogIndex(), "the 16 entries written on the WAL must survive");
      assertEquals(2, bdb.getLastLogTerm());
      assertEquals(9, bdb.getCurrentTerm());
      assertEquals("kwatro3", bdb.getVotedFor());
    }
  }

  @Test
  void theSupersededLogIsMovedAsideAndNotDeleted() {
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 4, 1));
    }
    StorageMigration.reconcile(StorageType.WAL, dataDir);
    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      wal.appendEntries(entries(5, 10, 2));
    }

    StorageMigration.reconcile(StorageType.BDB, dataDir);

    // Deleting the stale log would destroy the only other copy if this migration is itself the
    // mistake. It gets moved, not removed.
    File[] archives = dataDir.toFile().listFiles((dir, name) -> name.startsWith("superseded-bdb-"));
    assertNotNull(archives);
    assertEquals(1, archives.length, "the stale Berkeley DB files must be archived");
    assertTrue(archives[0].isDirectory());
  }

  /**
   * The check runs on every boot, also on a node that has been on the WAL for months and still has
   * the Berkeley DB files of the day it was carried over. Looking at them to see which log is ahead
   * must leave them as they are: no log file of Berkeley DB's own, no statistics, no new lock
   * holder, nothing written. Seen on the Pi cluster, where every start rewrote {@code je.info.0},
   * {@code je.config.csv} and {@code je.stat.csv} beside the WAL.
   */
  @Test
  void aStartOnTheWalLeavesTheOldBerkeleyDbFilesUntouched() throws Exception {
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 5, 1));
    }
    RaftStorageFactory.open("wal", dataDir).close(); // the migration itself
    java.util.Map<String, String> before = everythingButTheWal();
    assertTrue(before.keySet().stream().anyMatch(name -> name.endsWith(".jdb")), before.toString());
    Thread.sleep(1100); // a rewritten file gets a later time even on a coarse clock

    try (RaftStorage wal = RaftStorageFactory.open("wal", dataDir)) {
      assertInstanceOf(WalStorage.class, wal);
      assertEquals(5, wal.getLastLogIndex());
    }
    assertFalse(StorageMigration.reconcile(StorageType.WAL, dataDir));

    assertEquals(
        before, everythingButTheWal(), "a start on the WAL wrote into the Berkeley DB files");
  }

  /** Name, size and time of every file in the data directory that is not the WAL's. */
  private java.util.Map<String, String> everythingButTheWal() throws java.io.IOException {
    java.util.Map<String, String> files = new java.util.TreeMap<>();
    try (java.util.stream.Stream<Path> all = java.nio.file.Files.walk(dataDir)) {
      for (Path file : (Iterable<Path>) all.filter(java.nio.file.Files::isRegularFile)::iterator) {
        String name = dataDir.relativize(file).toString();
        if (name.startsWith("wal-") || name.equals("meta") || name.startsWith("meta.")) continue;
        files.put(
            name,
            java.nio.file.Files.size(file)
                + " bytes, "
                + java.nio.file.Files.getLastModifiedTime(file));
      }
    }
    return files;
  }

  /** Idempotent, because it runs on every boot. It must not copy back and forth for ever. */
  @Test
  void reconcilingTwiceDoesNothingTheSecondTime() {
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 2, 1));
    }

    assertTrue(StorageMigration.reconcile(StorageType.WAL, dataDir));
    assertFalse(
        StorageMigration.reconcile(StorageType.WAL, dataDir),
        "the WAL now holds the same log — a second run must not touch it");

    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      assertEquals(2, wal.getLastLogIndex(), "and certainly must not duplicate the log");
    }
  }

  @Test
  void aHigherTermWinsEvenWithAShorterLog() {
    // §5.4.1: up-to-dateness is (lastTerm, lastIndex), not length. A short log from a later
    // term beats a long one from an earlier term.
    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      wal.appendEntries(entries(1, 10, 1)); // long, old
    }
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 3, 5)); // short, new
    }

    assertTrue(StorageMigration.reconcile(StorageType.WAL, dataDir));

    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      assertEquals(3, wal.getLastLogIndex());
      assertEquals(5, wal.getLastLogTerm());
    }
  }

  @Test
  void aFreshNodeHasNothingToReconcile() {
    assertFalse(StorageMigration.reconcile(StorageType.BDB, dataDir));
    assertFalse(StorageMigration.reconcile(StorageType.WAL, dataDir));
  }

  // ── the factory ──────────────────────────────────────────────────────────

  @Test
  void theDefaultIsTheWal() {
    assertEquals(StorageType.WAL, StorageType.parse(null));
    assertEquals(StorageType.WAL, StorageType.parse(""));
    assertEquals(StorageType.WAL, StorageType.parse("  "));
    assertEquals(StorageType.WAL, StorageType.parse("wal"));
    assertEquals(StorageType.BDB, StorageType.parse("BDB"));
    assertEquals(StorageType.MEMORY, StorageType.parse(" memory "));
  }

  /**
   * The node that ran on the old default: {@code .jdb} files, no WAL, and no {@code
   * raft.storage.type} set. After the default changed it must come up on the WAL with everything it
   * had, and its Berkeley DB files must still be there.
   */
  @Test
  void aNodeLeftOnTheOldDefaultIsCarriedOverToTheWal() {
    try (RaftStorage bdb = new BerkeleyDbStorage(dataDir.toFile())) {
      bdb.appendEntries(entries(1, 25, 3));
      bdb.setTermAndVote(4, "node2");
    }

    try (RaftStorage opened = RaftStorageFactory.open((String) null, dataDir)) {
      assertInstanceOf(WalStorage.class, opened);
      assertEquals(25, opened.getLastLogIndex());
      assertEquals(3, opened.getLastLogTerm());
      assertEquals(4, opened.getCurrentTerm());
      assertEquals("node2", opened.getVotedFor());
    }
    assertTrue(hasFile(name -> name.endsWith(".jdb")), "the Berkeley DB log stays as a fallback");

    // The second start finds the WAL current and copies nothing.
    assertFalse(StorageMigration.reconcile(StorageType.WAL, dataDir));
  }

  /** Berkeley DB is still there for whoever asks for it by name. */
  @Test
  void berkeleyDbRemainsSelectable() {
    try (RaftStorage opened = RaftStorageFactory.open("bdb", dataDir)) {
      assertInstanceOf(BerkeleyDbStorage.class, opened);
    }
  }

  @Test
  void anUnknownStorageTypeIsRejectedLoudly() {
    // Falling back to a default silently would be the worst behaviour available: a typo in one
    // node's config would put it on a different backend from its peers, and nothing would say so.
    assertThrows(IllegalArgumentException.class, () -> StorageType.parse("berkleydb"));
  }

  @Test
  void theFactoryNeverHandsBackAnEmptyLogNextToAFullOne() {
    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      wal.appendEntries(entries(1, 3, 1));
    }

    try (RaftStorage opened = RaftStorageFactory.open("bdb", dataDir)) {
      assertEquals(3, opened.getLastLogIndex());
    }
  }

  // ── helpers ──────────────────────────────────────────────────────────────

  private boolean hasFile(java.util.function.Predicate<String> match) {
    String[] names = dataDir.toFile().list();
    if (names == null) return false;
    for (String name : names) {
      if (match.test(name)) return true;
    }
    return false;
  }

  // ── which log is further ahead ───────────────────────────────────────────
  //
  // Raft's own comparison (§5.4.1), applied here to STORAGE rather than to votes: when both
  // a WAL and a BerkeleyDB directory hold entries, this decides which one the node keeps.
  // Getting it wrong discards committed entries silently.
  //
  // Found by mutation testing: the term line could be turned into `>=`, or made to return
  // true outright, and nothing went red. Only the index comparison was pinned.

  @Test
  void aHigherTermWins_evenAgainstALongerLog() {
    var shortButNewer = new StorageMigration.LogPosition(3, 1);
    var longButOlder = new StorageMigration.LogPosition(2, 50);

    assertTrue(shortButNewer.isMoreUpToDateThan(longButOlder));
    assertFalse(longButOlder.isMoreUpToDateThan(shortButNewer));
  }

  /** Equal terms are NOT ahead of each other — the boundary `>` rather than `>=`. */
  @Test
  void anEqualTermFallsThroughToTheIndex() {
    var a = new StorageMigration.LogPosition(4, 10);
    var b = new StorageMigration.LogPosition(4, 10);

    assertFalse(a.isMoreUpToDateThan(b));
    assertTrue(new StorageMigration.LogPosition(4, 11).isMoreUpToDateThan(b));
  }

  /** An empty log is never ahead of anything, whatever term it claims. */
  @Test
  void anEmptyLogIsNeverAhead() {
    var empty = new StorageMigration.LogPosition(99, 0);

    assertFalse(empty.isMoreUpToDateThan(new StorageMigration.LogPosition(1, 1)));
  }

  /** The position appears in the migration's log line; it must say which log is which. */
  @Test
  void aPositionPrintsItsTermAndIndex() {
    assertEquals("term=4,index=10", new StorageMigration.LogPosition(4, 10).toString());
  }

  // ── batching and the edges of reconcile ──────────────────────────────────

  /** More entries than one batch: every full batch and the remainder all arrive, in order. */
  @Test
  void aLogLongerThanOneBatchIsCopiedWhole() {
    int total = 1_234; // two full batches of 500 and a remainder
    try (RaftStorage source = new InMemoryStorage();
        RaftStorage target = new WalStorage(new File(dataDir.toFile(), "dst"))) {
      source.appendEntries(entries(1, total, 2));

      assertEquals(total, StorageMigration.copy(source, target));

      assertEquals(total, target.getLastLogIndex());
      for (int i = 1; i <= total; i++) {
        assertEquals("cmd-" + i, target.getLogEntry(i).getCommand().toStringUtf8(), "index " + i);
      }
    }
  }

  /** The in-memory backend has nothing on disk to reconcile with, whatever lies in the dir. */
  @Test
  void theMemoryBackendIsNeverReconciled() {
    try (RaftStorage wal = new WalStorage(dataDir.toFile())) {
      wal.appendEntries(entries(1, 3, 1));
    }

    assertFalse(StorageMigration.reconcile(StorageType.MEMORY, dataDir));
    assertTrue(StorageMigration.hasFilesFor(StorageType.WAL, dataDir));
    assertFalse(StorageMigration.hasFilesFor(StorageType.MEMORY, dataDir));
  }

  /** A data dir that does not exist yet holds no files of any backend. */
  @Test
  void aMissingDataDirHasNoFiles() {
    Path missing = dataDir.resolve("not-there");

    assertFalse(StorageMigration.hasFilesFor(StorageType.WAL, missing));
    assertFalse(StorageMigration.hasFilesFor(StorageType.BDB, missing));
  }

  private static List<LogEntry> entries(int fromInclusive, int toInclusive, long term) {
    List<LogEntry> list = new ArrayList<>();
    for (int i = fromInclusive; i <= toInclusive; i++) {
      list.add(
          LogEntry.newBuilder()
              .setIndex(i)
              .setTerm(term)
              .setCommand(ByteString.copyFromUtf8("cmd-" + i))
              .build());
    }
    return list;
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import java.io.File;
import java.nio.file.Path;
import java.util.Locale;

/**
 * Chooses the storage backend — which used to be a hard-coded {@code new BerkeleyDbStorage(...)} in
 * two different Spring configurations.
 *
 * <p>Making it configurable matters more than which one is the default: a choice that can only be
 * changed by editing two source files in two repositories is not really a choice.
 *
 * <h2>The default is {@link StorageType#WAL}</h2>
 *
 * The segmented write-ahead log is the standard Raft log: a node that sets no {@code
 * raft.storage.type} runs on it. Berkeley DB stays available as {@code bdb}.
 *
 * <p>The default has moved before. It was the WAL first, and the JMH benchmarks, run on the machine
 * the cluster runs on, then moved it back to Berkeley DB:
 *
 * <pre>
 *   recovery @ 50k entries   WAL 378 ms   BDB  49 ms    BDB 7.8x   (WAL is linear; BDB is not)
 *   append, blocking fsync   WAL 737 ms   BDB 337 ms    BDB 2.2x
 *   append, deferred fsync   WAL 356 ms   BDB 303 ms    BDB 1.2x
 * </pre>
 *
 * Those numbers still stand, and they are the reason {@code bdb} remains selectable. The WAL is the
 * default by project decision (November 2026). It keeps the log in plain segment files with
 * CRC-checked frames and needs no embedded database. Its recovery scan is linear in the entries
 * kept, and snapshots (§7) bound that number; deferred fsync (§10.2.1) halves its write cost.
 *
 * <h2>An existing Berkeley DB node moves over by itself</h2>
 *
 * A node that ran on the old default has {@code .jdb} files and no WAL. Started without {@code
 * raft.storage.type}, it now opens the WAL, and {@link StorageMigration#reconcile} copies log,
 * term, vote and snapshot across first. The {@code .jdb} files are left where they are. To keep
 * such a node on Berkeley DB, set {@code raft.storage.type=bdb} explicitly.
 *
 * <h2>Changing the backend is a data migration</h2>
 *
 * Selecting a backend runs {@link StorageMigration#reconcile} first, in EITHER direction. The
 * on-disk log plus the latest snapshot ARE the persistence (the migration carries the snapshot over
 * too), so a node that starts on a stale or empty log comes up with the wrong state machine and
 * reports itself healthy. Whichever log on disk is further ahead wins; the other is moved aside,
 * never deleted.
 */
public final class RaftStorageFactory {

  private RaftStorageFactory() {}

  public enum StorageType {
    /** Segmented write-ahead log. The default. */
    WAL,
    /** Berkeley DB JE — see the class javadoc for the numbers. */
    BDB,
    /** No disk at all — tests and demos only; a cluster on this loses everything on restart. */
    MEMORY;

    public static StorageType parse(String raw) {
      if (raw == null || raw.isBlank()) return WAL;
      try {
        return valueOf(raw.trim().toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "unknown storage type '" + raw + "'; expected one of: wal, bdb, memory", e);
      }
    }
  }

  /**
   * Opens the storage for {@code dataDir}, migrating from the other backend if its log is ahead.
   */
  public static RaftStorage open(StorageType type, Path dataDir) {
    File dir = dataDir.toFile();
    //noinspection ResultOfMethodCallIgnored
    dir.mkdirs();

    // Idempotent, and deliberately automatic: a migration that each of five nodes has to be
    // told to run separately is a migration one of them will not run. Symmetric, so switching
    // BACK is as safe as switching forward -- which the first version was not.
    StorageMigration.reconcile(type, dataDir);

    return switch (type) {
      case MEMORY -> new InMemoryStorage();
      case BDB -> new BerkeleyDbStorage(dir);
      case WAL -> new WalStorage(dir);
    };
  }

  /** Convenience for Spring properties and {@code .properties} files. */
  public static RaftStorage open(String type, Path dataDir) {
    return open(StorageType.parse(type), dataDir);
  }
}

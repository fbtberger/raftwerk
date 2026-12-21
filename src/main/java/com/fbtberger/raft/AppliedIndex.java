/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;

/**
 * The index of the last entry whose effect the state machines hold (Figure 2, {@code lastApplied}),
 * and the callers waiting for it to reach an index.
 *
 * <p>Only the apply thread moves it, and only after the state machine has applied the entry: a
 * reader that sees index {@code n} here finds the effect of entry {@code n} in the state machine.
 * The counter is never ahead of the state.
 *
 * <p>A caller that needs the state at an index ({@link #await}) is handed a future that the apply
 * thread completes the moment it gets there. Nobody polls. The futures are completed on the thread
 * that moved the index, outside the monitor of this class; whatever a caller chains onto them
 * without an executor runs there, so it should be short.
 */
final class AppliedIndex {

  private static final CompletableFuture<Void> DONE = CompletableFuture.completedFuture(null);

  private volatile long applied;

  /** Waiters by the index they wait for. Guarded by {@code this}. */
  private final TreeMap<Long, List<CompletableFuture<Void>>> waiters = new TreeMap<>();

  /** Set by {@link #close}: from then on every waiter fails with it. Guarded by {@code this}. */
  private RuntimeException closed;

  AppliedIndex(long applied) {
    this.applied = applied;
  }

  /** The index of the last applied entry. */
  long get() {
    return applied;
  }

  /**
   * Moves the index to {@code index} and completes every waiter at or below it. Does nothing if the
   * index is already there or beyond: the index never moves back.
   */
  void advanceTo(long index) {
    List<CompletableFuture<Void>> reached;
    synchronized (this) {
      if (index <= applied) {
        return;
      }
      applied = index;
      Map<Long, List<CompletableFuture<Void>>> due = waiters.headMap(index, true);
      if (due.isEmpty()) {
        return;
      }
      reached = new ArrayList<>();
      for (List<CompletableFuture<Void>> futures : due.values()) {
        reached.addAll(futures);
      }
      due.clear();
    }
    for (CompletableFuture<Void> future : reached) {
      future.complete(null);
    }
  }

  /**
   * A future that completes once entry {@code index} has been applied; completed already if it has
   * been.
   */
  CompletableFuture<Void> await(long index) {
    if (index <= applied) {
      return DONE;
    }
    synchronized (this) {
      if (closed != null) {
        return CompletableFuture.failedFuture(closed);
      }
      // Asked again under the monitor: advanceTo moves the index under it too, so a waiter
      // added here is either already satisfied or will be found by the next advance.
      if (index <= applied) {
        return DONE;
      }
      CompletableFuture<Void> future = new CompletableFuture<>();
      waiters.computeIfAbsent(index, ignored -> new ArrayList<>(1)).add(future);
      return future;
    }
  }

  /** Forgets a waiter that gave up (a timeout), so it does not stay until its index is reached. */
  synchronized void forget(long index, CompletableFuture<Void> future) {
    List<CompletableFuture<Void>> futures = waiters.get(index);
    if (futures != null && futures.remove(future) && futures.isEmpty()) {
      waiters.remove(index);
    }
  }

  /** How many callers are waiting. */
  synchronized int waiting() {
    int count = 0;
    for (List<CompletableFuture<Void>> futures : waiters.values()) {
      count += futures.size();
    }
    return count;
  }

  /** Fails every present and future waiter with {@code reason}; the server is going away. */
  void close(RuntimeException reason) {
    List<CompletableFuture<Void>> left = new ArrayList<>();
    synchronized (this) {
      closed = reason;
      for (List<CompletableFuture<Void>> futures : waiters.values()) {
        left.addAll(futures);
      }
      waiters.clear();
    }
    for (CompletableFuture<Void> future : left) {
      future.completeExceptionally(reason);
    }
  }
}

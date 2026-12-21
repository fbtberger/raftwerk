/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * The clock {@link RaftNode} measures its protocol intervals on: when it last heard a leader, how
 * long a leader lease still holds, when a follower may grant a (pre-)vote again. Monotonic, never
 * the wall clock: the wall clock can be set, and a step backwards would stretch "recently" by the
 * size of the step.
 *
 * <p>An extension point for tests: a test hands the node a clock it moves by hand and so decides
 * when a lease runs out, without sleeping. Production uses {@link #system()}. Timers (heartbeat,
 * election timeout) still run on the node's scheduler in real time.
 */
@FunctionalInterface
public interface MonotonicClock {

  /** Nanoseconds since an arbitrary origin; only differences mean anything. */
  long nanoTime();

  /** Milliseconds on this clock. */
  default long millis() {
    return nanoTime() / 1_000_000;
  }

  /** {@link System#nanoTime()}. */
  static MonotonicClock system() {
    return System::nanoTime;
  }
}

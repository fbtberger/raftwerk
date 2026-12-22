/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * This server is the leader and will not take the request now: more are already waiting than {@code
 * overload.max.pending.writes} / {@code .reads} allow. Nothing was appended. Unlike {@link
 * NotLeaderException} this is not a reason to try another node -- the others are followers -- but
 * to wait {@link #retryAfterMs} and ask again.
 *
 * <p>Why refuse at all: a command accepted here occupies memory and log until a majority has stored
 * it. When followers or the disk are slower than the clients, accepting everything only moves the
 * queue into this process, where it grows until every client has timed out on a command that is
 * still going to be applied. Refusing at the door keeps the latency of what was accepted bounded
 * and tells the client the truth while it can still act on it.
 *
 * <p>Not final only so that the deprecated alias {@code RaftNode.OverloadedException} can extend it
 * while applications move over; it becomes final when the alias is removed.
 */
public class OverloadedException extends RuntimeException {
  /** A first guess; the client stretches it on every further refusal. */
  public static final long RETRY_AFTER_MS = 50;

  public final long retryAfterMs = RETRY_AFTER_MS;

  public OverloadedException(String what, int waiting) {
    super(
        "overloaded: "
            + waiting
            + " "
            + what
            + " already waiting; retry in "
            + RETRY_AFTER_MS
            + " ms");
  }
}

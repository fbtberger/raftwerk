/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * This server will not take the request because it is not the leader (or is handing the leadership
 * over, or is a witness). Try the server named in {@link #leaderHint}; {@code null} if no leader is
 * known yet.
 *
 * <p>Not final only so that the deprecated alias {@code RaftNode.NotLeaderException} can extend it
 * while applications move over; it becomes final when the alias is removed.
 */
public class NotLeaderException extends RuntimeException {
  /** The server to try instead, {@code null} if none is known. */
  public final String leaderHint;

  public NotLeaderException(String leaderHint) {
    super("not the leader" + (leaderHint != null ? "; try " + leaderHint : ""));
    this.leaderHint = leaderHint;
  }
}

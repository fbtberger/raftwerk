/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * A follower read this server could not serve in time; another node can.
 *
 * <p>Not final only so that the deprecated alias {@code RaftNode.FollowerReadException} can extend
 * it while applications move over; it becomes final when the alias is removed.
 */
public class FollowerReadException extends RuntimeException {
  public FollowerReadException(String message) {
    super(message);
  }
}

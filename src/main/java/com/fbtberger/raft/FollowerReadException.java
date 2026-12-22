/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/** A follower read this server could not serve in time; another node can. */
public final class FollowerReadException extends RuntimeException {
  public FollowerReadException(String message) {
    super(message);
  }
}

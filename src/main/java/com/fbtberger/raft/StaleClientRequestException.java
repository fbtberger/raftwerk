/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * A tagged command at or below what its client already acknowledged. The client said it has that
 * answer, so the result is no longer held -- and applying the command again is the one thing a
 * session exists to prevent. Only a client that reuses a sequence number sees this.
 *
 * <p>Not final only so that the deprecated alias {@code RaftNode.StaleClientRequestException} can
 * extend it while applications move over; it becomes final when the alias is removed.
 */
public class StaleClientRequestException extends RuntimeException {
  public StaleClientRequestException(String clientId, long sequence) {
    super(
        "sequence "
            + sequence
            + " of client "
            + clientId
            + " was already acknowledged; its result is no longer held");
  }
}

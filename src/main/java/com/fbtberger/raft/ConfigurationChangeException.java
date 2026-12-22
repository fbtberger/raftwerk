/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * A membership change ({@code addServer}, {@code removeServer}, {@code addLearner}, {@code
 * removeLearner}, {@code promoteLearner}, {@code setConfiguration}) that is invalid regardless of
 * who the leader is.
 *
 * <p>Not final only so that the deprecated alias {@code RaftNode.ConfigurationChangeException} can
 * extend it while applications move over; it becomes final when the alias is removed.
 */
public class ConfigurationChangeException extends RuntimeException {
  public ConfigurationChangeException(String message) {
    super(message);
  }
}

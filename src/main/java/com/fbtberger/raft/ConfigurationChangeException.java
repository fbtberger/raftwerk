/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * A membership change ({@code addServer}, {@code removeServer}, {@code addLearner}, {@code
 * removeLearner}, {@code promoteLearner}, {@code setConfiguration}) that is invalid regardless of
 * who the leader is.
 */
public final class ConfigurationChangeException extends RuntimeException {
  public ConfigurationChangeException(String message) {
    super(message);
  }
}

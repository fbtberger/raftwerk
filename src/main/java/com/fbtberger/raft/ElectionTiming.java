/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import java.util.Properties;

/**
 * The three intervals the Raft protocol runs on (§5.2, §9.3): how often a leader sends heartbeats
 * and the range the randomized election timeout is drawn from. The defaults (50 ms, 150 to 300 ms)
 * are the paper's and fit a LAN. A group whose round trips are longer -- servers in different data
 * centres, a WireGuard tunnel, a slow Raspberry Pi -- needs larger values, or it holds elections
 * that nobody needs.
 *
 * <p>The rule the paper gives (§5.6) is {@code broadcastTime << electionTimeout << MTBF}. Enforced
 * here is what a typo would break: the heartbeat must fit into the shortest election timeout at
 * least twice, so that one lost heartbeat does not end a leadership, and the range must not be
 * empty. The shortest timeout is also the length of the leader lease and of the window in which a
 * follower refuses (pre-)votes because it still hears its leader.
 *
 * <p>Properties: {@code heartbeat.interval.ms}, {@code election.timeout.min.ms}, {@code
 * election.timeout.max.ms}. Every server of a group should use the same values.
 */
public record ElectionTiming(
    int heartbeatIntervalMs, int electionTimeoutMinMs, int electionTimeoutMaxMs) {

  /** The paper's heartbeat interval. */
  public static final int DEFAULT_HEARTBEAT_INTERVAL_MS = 50;

  /** The paper's shortest election timeout. */
  public static final int DEFAULT_ELECTION_TIMEOUT_MIN_MS = 150;

  /** The paper's longest election timeout. */
  public static final int DEFAULT_ELECTION_TIMEOUT_MAX_MS = 300;

  /** Checks the rules in the class comment. */
  public ElectionTiming {
    if (heartbeatIntervalMs <= 0) {
      throw new IllegalArgumentException(
          "heartbeat.interval.ms must be positive: " + heartbeatIntervalMs);
    }
    if (electionTimeoutMinMs < 2 * heartbeatIntervalMs) {
      throw new IllegalArgumentException(
          "election.timeout.min.ms ("
              + electionTimeoutMinMs
              + ") must be at least twice heartbeat.interval.ms ("
              + heartbeatIntervalMs
              + "), or one lost heartbeat ends a leadership");
    }
    if (electionTimeoutMaxMs < electionTimeoutMinMs) {
      throw new IllegalArgumentException(
          "election.timeout.max.ms ("
              + electionTimeoutMaxMs
              + ") must not be below election.timeout.min.ms ("
              + electionTimeoutMinMs
              + ")");
    }
  }

  /** The paper's values: 50 ms heartbeat, election timeout between 150 and 300 ms. */
  public static ElectionTiming defaults() {
    return new ElectionTiming(
        DEFAULT_HEARTBEAT_INTERVAL_MS,
        DEFAULT_ELECTION_TIMEOUT_MIN_MS,
        DEFAULT_ELECTION_TIMEOUT_MAX_MS);
  }

  /** Reads the three properties; each one that is missing keeps its default. */
  public static ElectionTiming fromProperties(Properties props) {
    return new ElectionTiming(
        intProperty(props, "heartbeat.interval.ms", DEFAULT_HEARTBEAT_INTERVAL_MS),
        intProperty(props, "election.timeout.min.ms", DEFAULT_ELECTION_TIMEOUT_MIN_MS),
        intProperty(props, "election.timeout.max.ms", DEFAULT_ELECTION_TIMEOUT_MAX_MS));
  }

  private static int intProperty(Properties props, String key, int defaultValue) {
    String value = props.getProperty(key);
    if (value == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(key + " is not a number: '" + value + "'", e);
    }
  }
}

/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

/**
 * The role a server currently plays in the Raft protocol (§5.1) -- the <em>State</em> of the State
 * pattern, with {@link RaftNode} as its context.
 *
 * <p>Raft knows three roles: {@link FollowerState}, {@link CandidateState} and {@link LeaderState}.
 * Each answers, for its role, the questions whose answer used to be an {@code if (role ==
 * ServerRole.LEADER)} somewhere in {@code RaftNode}: what happens when the election timer fires,
 * whether this server still hears a leader, whether it may serve reads, which leader-only
 * bookkeeping exists at all. {@link RaftNode} keeps what every role shares and persists across
 * roles -- the log, the term, the configuration, the state machines, the peer connections -- and
 * swaps the role object on every transition ({@link RaftNode#transitionTo}).
 *
 * <p>Transitions (§5.2, Figure 4):
 *
 * <pre>
 *   Follower  --election timeout, PreVote won--> Candidate
 *   Candidate --majority of votes------------->  Leader
 *   Candidate --election timeout, PreVote won--> Candidate (next term)
 *   any       --higher term / current leader-->  Follower
 * </pre>
 *
 * <p>Every method runs under {@link RaftNode#lock} unless it says otherwise. The node's {@code
 * state} field is volatile, so the read-only queries that a health check asks without the lock
 * ({@link #role()}, {@link #isReadyToServe()}, {@link #transferTarget()}) see a consistent role
 * object, if possibly a moment stale.
 */
abstract sealed class RoleState permits NonLeaderState, LeaderState {

  /** The context: the server this role belongs to. */
  final RaftNode node;

  RoleState(RaftNode node) {
    this.node = node;
  }

  /** The role as the public API reports it. */
  abstract ServerRole role();

  /** Whether this object is still the node's role. A role that was left never comes back. */
  final boolean isCurrent() {
    return node.state == this;
  }

  /** Runs once, right after the node has made this its role. */
  void enter() {}

  /** Runs once, right before the node replaces this role by another. */
  void exit() {}

  /** The randomized election timer has expired without word from a leader (§5.2). */
  abstract void onElectionTimeout();

  /**
   * Whether this server may start a campaign for a new term now. Only a leader may not: it has
   * already won a term, and bumping it would discard its own no-op and every client entry accepted
   * since, all uncommitted, for nothing.
   */
  abstract boolean mayCampaign();

  /**
   * Leader stickiness (§4.2.3): has this server heard from a valid leader recently enough that it
   * should refuse to grant (Pre)Votes?
   */
  abstract boolean hasLeaderContact();

  /** For the vote logs: how long ago this server heard from its leader. */
  abstract String sinceLeaderContact();

  /** Readiness, see {@link RaftNode#isReadyToServe()}. May be called without the lock. */
  abstract boolean isReadyToServe();

  /** See {@link RaftNode#isCaughtUp()}. May be called without the lock. */
  abstract boolean isCaughtUp();

  /** This role as a leader, or {@code null} if it is not one. */
  LeaderState asLeader() {
    return null;
  }

  /** This role as a follower, or {@code null} if it is not one. */
  FollowerState asFollower() {
    return null;
  }

  /** The target of a leadership transfer in flight; {@code null} on every role but a leader's. */
  String transferTarget() {
    return null;
  }

  /** ReadIndex barriers waiting for a leadership confirmation; only a leader has any. */
  int pendingReadCount() {
    return 0;
  }

  /**
   * The index of the no-op this server appended when it took office, {@link Long#MAX_VALUE} if it
   * does not lead.
   */
  long noOpIndex() {
    return Long.MAX_VALUE;
  }

  /** A peer has left the configuration; forget whatever this role holds about it. */
  void forgetPeer(String peerId) {}
}

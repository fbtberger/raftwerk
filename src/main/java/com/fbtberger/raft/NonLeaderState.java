/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.proto.PreVoteResponse;
import com.fbtberger.raft.transport.RaftTransport;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * What a follower and a candidate have in common: neither leads, so when the election timer expires
 * either one stands for election (§5.2), first through a PreVote round (§4.2.3); and either one
 * decides whether it still hears a leader by the time of the last valid contact.
 */
abstract sealed class NonLeaderState extends RoleState permits FollowerState, CandidateState {

  NonLeaderState(RaftNode node) {
    super(node);
  }

  /**
   * §4.2.3 PreVote + §5.2: before bumping the term, first check with a majority that they'd grant a
   * vote and haven't heard from a leader recently. Only if the PreVote succeeds does the real
   * election start. Single-node clusters skip PreVote and elect immediately.
   */
  @Override
  void onElectionTimeout() {
    if (!node.currentConfiguration.containsKey(node.config.selfId())) {
      node.resetElectionTimer();
      return;
    }
    if (node.majority() == 1) {
      node.currentLeaderId = null;
      long newTerm = node.store.getCurrentTerm() + 1;
      node.store.setTermAndVote(newTerm, node.config.selfId());
      node.metrics.electionStarted();
      node.becomeLeaderLocked();
      return;
    }

    long proposedTerm = node.store.getCurrentTerm() + 1;
    PreVoteRequest preVoteRequest =
        PreVoteRequest.newBuilder()
            .setTerm(proposedTerm)
            .setCandidateId(node.config.selfId())
            .setLastLogIndex(node.store.getLastLogIndex())
            .setLastLogTerm(node.store.getLastLogTerm())
            .build();

    // Who granted, not how many: during a configuration change the question is
    // whether a majority of C_old AND a majority of C_new did (see Quorum), and no
    // count over the union can answer that.
    java.util.Set<String> preVotesGranted = ConcurrentHashMap.newKeySet();
    preVotesGranted.add(node.config.selfId());
    // Issue #3: one latch per round, so the quorum threshold converts into an election
    // exactly once no matter how many grants cross it. Scoped to the round rather than
    // to the node -- a later round must be free to decide again.
    AtomicBoolean roundDecided = new AtomicBoolean(false);
    try {
      // §4.2.1: solicit (Pre)Votes only from voting members -- never
      // from learners, which do not participate in elections.
      for (String peerId : node.votingPeerIdsExcludingSelf()) {
        RaftTransport peer = node.peerTransports.get(peerId);
        if (peer == null) continue;
        peer.preVote(preVoteRequest)
            .whenComplete(
                (response, t) -> {
                  if (t == null) {
                    handlePreVoteResponse(
                        proposedTerm, peerId, response, preVotesGranted, roundDecided);
                  } else {
                    node.log("PreVote RPC failed", t);
                  }
                });
      }
    } catch (RuntimeException e) {
      // A SYNCHRONOUS failure here (e.g. lazy peer-channel/TLS-context construction
      // throwing, rather than the RPC itself failing asynchronously above) used to
      // propagate straight out of this method — which is the Runnable passed to
      // scheduler.schedule(). ScheduledExecutorService swallows an uncaught exception
      // from a scheduled task completely silently: no log, no retry, nothing. The
      // node would log its one "starting as FOLLOWER" line and then go dark forever,
      // since resetElectionTimer() below — the only thing that schedules the NEXT
      // election attempt — would never run either. Confirmed the hard way: a live
      // 3-node cluster went silent immediately after boot with zero further raft
      // logging, even at DEBUG, until this was found by reading the source directly.
      node.log("startElection() failed to reach peers, will retry: " + e);
    }
    node.resetElectionTimer();
  }

  @Override
  boolean mayCampaign() {
    return true;
  }

  /**
   * Heard from a valid leader within the shortest election timeout. On the monotonic clock: the
   * wall clock can be set, and a step backwards would stretch "recently" by the size of the step.
   */
  @Override
  boolean hasLeaderContact() {
    return RaftNode.nowMs() - node.lastLeaderContactMs < RaftNode.ELECTION_TIMEOUT_MIN_MS;
  }

  @Override
  String sinceLeaderContact() {
    return (RaftNode.nowMs() - node.lastLeaderContactMs) + "ms";
  }

  /**
   * A follower or candidate is ready only if it has heard from a valid leader within the
   * election-timeout window; a node that still remembers a now-unreachable leader is not.
   */
  @Override
  boolean isReadyToServe() {
    return hasLeaderContact();
  }

  /** Heard from the leader recently AND applied everything the leader said was committed. */
  @Override
  boolean isCaughtUp() {
    return isReadyToServe() && node.appliedIndex() >= node.leaderCommitSeen();
  }

  /**
   * Counts one PreVote reply and, when the round reaches quorum, converts it into a real election
   * -- exactly once per round (issue #3).
   *
   * <p>The latch is what makes "exactly once" true by construction rather than by consequence. The
   * two term comparisons here and in {@link RaftNode#startRealElection} also happen to swallow a
   * late second grant, but only because the first one moved {@code currentTerm}: that is a side
   * effect of another guard, not a statement of this rule, and it stops holding the moment a caller
   * reaches quorum without bumping the term. Without the latch the node reproduced the
   * two-elections-in-52-ms shape from the issue -- a check-then-act with no atomic transition,
   * where every grant that crossed the threshold campaigned for whatever term was next when it
   * happened to arrive.
   */
  private void handlePreVoteResponse(
      long proposedTerm,
      String peerId,
      PreVoteResponse response,
      java.util.Set<String> preVotesGranted,
      AtomicBoolean roundDecided) {
    node.lock.lock();
    try {
      if (node.store.getCurrentTerm() + 1 != proposedTerm) {
        return;
      }
      if (!response.getVoteGranted()) {
        return;
      }
      preVotesGranted.add(peerId);
      if (!Quorum.reached(preVotesGranted, node.currentConfiguration, node.oldConfiguration)) {
        return;
      }
      // The round is consumed here, not by whatever startRealElection does with it.
      if (!roundDecided.compareAndSet(false, true)) return;
      node.startRealElection(proposedTerm, false);
    } finally {
      node.lock.unlock();
    }
  }
}

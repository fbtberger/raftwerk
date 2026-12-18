/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.RequestVoteRequest;
import com.fbtberger.raft.proto.RequestVoteResponse;
import com.fbtberger.raft.transport.RaftTransport;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A candidate (§5.2): a server that has won a PreVote round, voted for itself in a new term and is
 * asking the others for their votes. One instance per term campaigned for; it holds who has granted
 * so far.
 *
 * <p>It wins with a majority of C_new and, while a configuration change is in flight, of C_old as
 * well ({@link Quorum}); it steps down when it learns of a higher term or of a leader of its own
 * term; and when its timer runs out with neither, it campaigns again through a fresh PreVote round
 * (inherited from {@link NonLeaderState}).
 */
final class CandidateState extends NonLeaderState {

  /** The term this candidate campaigns for. */
  private final long electionTerm;

  /**
   * True only when the incumbent leader told us to campaign via TimeoutNow (§3.10). Marks the
   * outgoing RequestVote RPCs so voters skip their stickiness check -- see {@link
   * RaftNode#handleRequestVote}.
   */
  private final boolean leadershipTransfer;

  /** Who granted, ourselves included. */
  private final Set<String> votesGranted = ConcurrentHashMap.newKeySet();

  CandidateState(RaftNode node, long electionTerm, boolean leadershipTransfer) {
    super(node);
    this.electionTerm = electionTerm;
    this.leadershipTransfer = leadershipTransfer;
  }

  @Override
  ServerRole role() {
    return ServerRole.CANDIDATE;
  }

  /** The term this candidate campaigns for. */
  long electionTerm() {
    return electionTerm;
  }

  /** Votes for itself in the new term and asks every voting member for theirs (§5.2). */
  @Override
  void enter() {
    node.store.setTermAndVote(electionTerm, node.config.selfId());
    node.metrics.electionStarted();
    node.log("PreVote succeeded -> starting election for term " + electionTerm);

    node.resetElectionTimer();

    RequestVoteRequest request =
        RequestVoteRequest.newBuilder()
            .setTerm(electionTerm)
            .setCandidateId(node.config.selfId())
            .setLastLogIndex(node.store.getLastLogIndex())
            .setLastLogTerm(node.store.getLastLogTerm())
            .setLeadershipTransfer(leadershipTransfer)
            .build();

    votesGranted.add(node.config.selfId());
    // §4.2.1: request votes only from voting members, never from learners.
    for (String peerId : node.votingPeerIdsExcludingSelf()) {
      RaftTransport peer = node.peerTransports.get(peerId);
      if (peer == null) continue;
      peer.requestVote(request)
          .whenComplete(
              (response, t) -> {
                if (t == null) handleRequestVoteResponse(peerId, response);
              });
    }
  }

  private void handleRequestVoteResponse(String peerId, RequestVoteResponse response) {
    node.lock.lock();
    try {
      if (response.getTerm() > node.store.getCurrentTerm()) {
        node.becomeFollowerLocked(response.getTerm());
        return;
      }
      if (!isCurrent() || node.store.getCurrentTerm() != electionTerm) {
        return; // stale response from an election we've since left
      }
      if (response.getVoteGranted()) {
        votesGranted.add(peerId);
        // §6: a majority of C_new and, while a change is in flight, of C_old as well.
        // This compared a count over the union against the larger of the two
        // majorities, which three servers of C_new satisfy with no vote from C_old.
        if (Quorum.reached(votesGranted, node.currentConfiguration, node.oldConfiguration)) {
          node.becomeLeaderLocked();
        }
      }
    } finally {
      node.lock.unlock();
    }
  }
}

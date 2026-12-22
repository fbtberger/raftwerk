/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.fbtberger.raft.proto.InstallSnapshotResponse;
import com.fbtberger.raft.proto.PreVoteRequest;
import com.fbtberger.raft.proto.PreVoteResponse;
import com.fbtberger.raft.proto.RequestVoteRequest;
import com.fbtberger.raft.proto.RequestVoteResponse;
import com.fbtberger.raft.proto.TimeoutNowRequest;
import com.fbtberger.raft.proto.TimeoutNowResponse;
import com.fbtberger.raft.transport.RaftTransport;
import com.fbtberger.raft.transport.RaftTransportFactory;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The State pattern behind {@link RaftNode}: which {@link RoleState} object the node holds after
 * each transition of §5.2, and what each role answers on its own.
 *
 * <p>Like {@link ElectionGuardTest}, these tests drive the election seam ({@code startElection()})
 * instead of the timer and never call {@link RaftNode#start()}, so no background election can
 * interfere. The peers grant every PreVote; RequestVote answers are held back until the test
 * releases them, so the node can be observed as a candidate. AppendEntries are never answered.
 */
class RoleStateTest {

  private static final Map<String, String> ADDRESS_OF =
      Map.of("n1", "localhost:7301", "n2", "localhost:7302", "n3", "localhost:7303");

  private RaftNode node;
  private InMemoryStorage store;
  private HeldVotes peers;

  @BeforeEach
  void boot() {
    peers = new HeldVotes();
    store = new InMemoryStorage();
    node =
        new RaftNode(configFor("n1"), store, new KeyValueStateMachine(), peers, RaftMetrics.noop());
  }

  @AfterEach
  void tearDown() {
    if (node != null) node.shutdown();
  }

  @Test
  void everyServerStartsAsAFollower() {
    RoleState role = node.state;

    assertInstanceOf(FollowerState.class, role);
    assertEquals(ServerRole.FOLLOWER, node.role());
    assertSame(role, role.asFollower());
    assertNull(role.asLeader());
    assertNull(role.transferTarget());
    assertEquals(0, role.pendingReadCount());
    assertEquals(Long.MAX_VALUE, role.noOpIndex());
    assertTrue(role.mayCampaign());
  }

  @Test
  void anElectionTimeoutWithAWonPreVoteMakesACandidateForTheNextTerm() {
    node.startElection();

    CandidateState candidate = assertInstanceOf(CandidateState.class, node.state);
    assertEquals(ServerRole.CANDIDATE, node.role());
    assertEquals(1, candidate.electionTerm());
    assertEquals(1, store.getCurrentTerm());
    assertEquals("n1", store.getVotedFor(), "a candidate votes for itself");
    assertNull(node.currentLeaderId());
    assertNull(candidate.asFollower());
    assertNull(candidate.asLeader());
  }

  @Test
  void aCandidateWithAMajorityBecomesLeaderAndAppendsItsNoOp() {
    node.startElection();

    peers.grantAll();

    LeaderState leader = assertInstanceOf(LeaderState.class, node.state);
    assertEquals(ServerRole.LEADER, node.role());
    assertEquals("n1", node.currentLeaderId());
    assertSame(leader, leader.asLeader());
    assertEquals(1, leader.noOpIndex(), "the no-op opens the term's first index");
    assertTrue(leader.leads(1));
    assertFalse(leader.mayCampaign());
    assertTrue(leader.hasLeaderContact(), "a leader hears itself");
  }

  @Test
  void aVoteThatArrivesAfterTheCandidateLeftIsIgnored() {
    node.startElection();
    RoleState candidate = node.state;
    // The leader of the same term shows up before the votes do.
    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n2", 1));
    assertInstanceOf(FollowerState.class, node.state);

    peers.grantAll();

    assertInstanceOf(FollowerState.class, node.state, "the old candidate must not take office");
    assertFalse(candidate.isCurrent());
    assertEquals("n2", node.currentLeaderId());
  }

  @Test
  void everyTermWonGetsAFreshLeaderObject() {
    LeaderState first = winElection();
    long firstTerm = store.getCurrentTerm();

    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n2", firstTerm + 1));
    assertInstanceOf(FollowerState.class, node.state);
    assertFalse(first.isCurrent());
    assertFalse(first.leads(firstTerm), "callbacks of the old term must find it over");

    LeaderState second = winElection();

    assertNotSame(first, second);
    assertTrue(second.leads(store.getCurrentTerm()));
    assertFalse(first.leads(store.getCurrentTerm()));
  }

  @Test
  void aFollowerThatOnlyLearnsAHigherTermStaysTheSameObject() {
    RoleState follower = node.state;

    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n2", 5));
    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n3", 6));

    assertSame(follower, node.state);
    assertEquals(6, store.getCurrentTerm());
    assertEquals("n3", node.currentLeaderId());
  }

  @Test
  void steppingDownFailsTheReadsThatWaitedForALeadershipConfirmation() {
    winElection();
    CompletableFuture<Long> read = node.readIndex();
    assertFalse(read.isDone(), "no peer has confirmed the leadership yet");
    assertEquals(1, node.state.pendingReadCount());

    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n2", store.getCurrentTerm() + 1));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
    assertInstanceOf(NotLeaderException.class, failure.getCause());
    assertEquals(0, node.state.pendingReadCount());
  }

  @Test
  void leaderOnlyCallsAreRefusedByEveryOtherRoleWithTheLeaderHint() {
    node.peerRpcHandler().handleAppendEntries(heartbeatFrom("n2", 3));

    assertRefusedWithHint("n2", node.submitCommand("x".getBytes()));
    assertRefusedWithHint("n2", node.readIndex());
    assertRefusedWithHint("n2", node.leaseRead());
    assertRefusedWithHint("n2", node.addServer("n4", "localhost:7304"));
    assertRefusedWithHint("n2", node.transferLeadership("n3"));
  }

  // ------------------------------------------------------------------

  private LeaderState winElection() {
    node.startElection();
    peers.grantAll();
    return assertInstanceOf(LeaderState.class, node.state);
  }

  private static AppendEntriesRequest heartbeatFrom(String leaderId, long term) {
    return AppendEntriesRequest.newBuilder().setTerm(term).setLeaderId(leaderId).build();
  }

  private static void assertRefusedWithHint(String hint, CompletableFuture<?> call) {
    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> call.get(5, TimeUnit.SECONDS));
    NotLeaderException notLeader = assertInstanceOf(NotLeaderException.class, failure.getCause());
    assertEquals(hint, notLeader.leaderHint);
  }

  private static RaftConfig configFor(String selfId) {
    try {
      java.util.Properties props = new java.util.Properties();
      props.setProperty("node.id", selfId);
      props.setProperty("node.port", "7301");
      props.setProperty("data.dir", "/tmp/raft-rolestate-unused/" + selfId);
      ADDRESS_OF.forEach((id, addr) -> props.setProperty("peer." + id, addr));
      java.nio.file.Path tmp = java.nio.file.Files.createTempFile("raft-rolestate-", ".properties");
      try (java.io.OutputStream out = java.nio.file.Files.newOutputStream(tmp)) {
        props.store(out, null);
      }
      return RaftConfig.load(tmp);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  /** Peers that grant every PreVote and hold their RequestVote answers until released. */
  private static final class HeldVotes implements RaftTransportFactory {

    private final List<Held> held = new CopyOnWriteArrayList<>();

    /** Every RequestVote sent so far is answered with a grant. */
    void grantAll() {
      for (Held h : held) {
        held.remove(h);
        h.answer.complete(
            RequestVoteResponse.newBuilder().setTerm(h.term).setVoteGranted(true).build());
      }
    }

    @Override
    public RaftTransport connect(String address) {
      return new RaftTransport() {
        @Override
        public CompletableFuture<PreVoteResponse> preVote(PreVoteRequest r) {
          return CompletableFuture.completedFuture(
              PreVoteResponse.newBuilder().setTerm(0).setVoteGranted(true).build());
        }

        @Override
        public CompletableFuture<RequestVoteResponse> requestVote(RequestVoteRequest r) {
          Held h = new Held(r.getTerm());
          held.add(h);
          return h.answer;
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(AppendEntriesRequest r) {
          return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<InstallSnapshotResponse> installSnapshot(
            InstallSnapshotRequest r) {
          return new CompletableFuture<>();
        }

        @Override
        public CompletableFuture<TimeoutNowResponse> timeoutNow(TimeoutNowRequest r) {
          return new CompletableFuture<>();
        }

        @Override
        public void close() {}
      };
    }

    private static final class Held {
      final long term;
      final CompletableFuture<RequestVoteResponse> answer = new CompletableFuture<>();

      Held(long term) {
        this.term = term;
      }
    }
  }
}

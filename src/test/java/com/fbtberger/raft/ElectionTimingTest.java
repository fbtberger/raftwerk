/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.auth.ClientAuthConfig;
import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.PreVoteRequest;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Heartbeat interval and election timeout range come from the configuration, and the clock and
 * random source the node decides with are the ones it was given.
 */
class ElectionTimingTest {

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  // ---- the values -------------------------------------------------------------------

  @Test
  void theDefaultsAreThePapers() {
    ElectionTiming timing = ElectionTiming.defaults();

    assertEquals(50, timing.heartbeatIntervalMs());
    assertEquals(150, timing.electionTimeoutMinMs());
    assertEquals(300, timing.electionTimeoutMaxMs());
    assertEquals(timing, ElectionTiming.fromProperties(new Properties()));
  }

  @Test
  void eachPropertyThatIsSetReplacesItsDefault() {
    Properties props = new Properties();
    props.setProperty("heartbeat.interval.ms", "200");
    props.setProperty("election.timeout.max.ms", " 1500 ");
    props.setProperty("election.timeout.min.ms", "1000");

    assertEquals(new ElectionTiming(200, 1000, 1500), ElectionTiming.fromProperties(props));
  }

  @Test
  void aHeartbeatThatDoesNotFitTwiceIntoTheShortestTimeoutIsRefused() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> new ElectionTiming(100, 199, 300));
    assertTrue(e.getMessage().contains("twice"), e.getMessage());
    // Exactly twice is enough.
    assertEquals(200, new ElectionTiming(100, 200, 300).electionTimeoutMinMs());
  }

  @Test
  void anEmptyRangeOrANonPositiveHeartbeatIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> new ElectionTiming(50, 300, 299));
    assertEquals(300, new ElectionTiming(50, 300, 300).electionTimeoutMaxMs(), "one value is fine");
    assertThrows(IllegalArgumentException.class, () -> new ElectionTiming(0, 150, 300));
    assertThrows(IllegalArgumentException.class, () -> new ElectionTiming(-50, 150, 300));
  }

  @Test
  void aValueThatIsNoNumberNamesItsKey() {
    Properties props = new Properties();
    props.setProperty("election.timeout.min.ms", "1s");

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> ElectionTiming.fromProperties(props));
    assertTrue(e.getMessage().contains("election.timeout.min.ms"), e.getMessage());
  }

  // ---- the node ---------------------------------------------------------------------

  @Test
  void theElectionTimeoutIsDrawnFromTheConfiguredRangeWithTheGivenRandomSource() throws Exception {
    RaftConfig config = config().withElectionTiming(new ElectionTiming(100, 400, 900));

    node = node(config, MonotonicClock.system(), fixed(0));
    assertEquals(400, node.drawElectionTimeoutMs(), "lowest draw = election.timeout.min.ms");
    node.shutdown();

    node = node(config, MonotonicClock.system(), fixed(Integer.MAX_VALUE));
    assertEquals(900, node.drawElectionTimeoutMs(), "highest draw = election.timeout.max.ms");
  }

  @Test
  void aFollowerHearsItsLeaderForExactlyTheShortestElectionTimeoutOnItsOwnClock() throws Exception {
    AtomicLong nanos = new AtomicLong(1_000_000_000L);
    RaftConfig config = config().withElectionTiming(new ElectionTiming(250, 1_000, 2_000));
    node = node(config, nanos::get, new Random());

    assertTrue(
        node.peerRpcHandler()
            .handleAppendEntries(
                AppendEntriesRequest.newBuilder()
                    .setTerm(1)
                    .setLeaderId("n2")
                    .setPrevLogIndex(0)
                    .setPrevLogTerm(0)
                    .setLeaderCommit(0)
                    .build())
            .getSuccess());

    nanos.addAndGet(999_000_000L);
    assertFalse(preVoteFromN3(), "999 ms after the leader: still sticky, no pre-vote");

    nanos.addAndGet(1_000_000L);
    assertTrue(preVoteFromN3(), "1000 ms = election.timeout.min.ms: the leader counts as gone");
  }

  @Test
  void theConfigurationCarriesTheTimingThroughEveryCopy() {
    ElectionTiming timing = new ElectionTiming(80, 400, 800);
    RaftConfig cfg = config().withElectionTiming(timing);

    assertEquals(timing, cfg.withOverloadLimits(1, 2).electionTiming());
    assertEquals(timing, cfg.asWitness(7).electionTiming());
    assertEquals(
        timing,
        cfg.withClientAuth(ClientAuthConfig.keycloak("https://issuer.example/realms/r"))
            .electionTiming());
    assertEquals(ElectionTiming.defaults(), config().electionTiming());
  }

  // ---- helpers ----------------------------------------------------------------------

  private boolean preVoteFromN3() {
    return node.peerRpcHandler()
        .handlePreVote(
            PreVoteRequest.newBuilder()
                .setCandidateId("n3")
                .setTerm(2)
                .setLastLogIndex(0)
                .setLastLogTerm(0)
                .build())
        .getVoteGranted();
  }

  /** A random source whose every bounded draw is {@code 0} or, for MAX_VALUE, its upper bound. */
  private static Random fixed(int draw) {
    return new Random() {
      @Override
      public int nextInt(int bound) {
        return Math.min(draw, bound - 1);
      }
    };
  }

  private static RaftNode node(RaftConfig config, MonotonicClock clock, Random random) {
    return new RaftNode(
        config,
        new InMemoryStorage(),
        StateMachineRegistry.of(new KeyValueStateMachine()),
        addr -> null,
        RaftMetrics.noop(),
        clock,
        random);
  }

  private static RaftConfig config() {
    return RaftConfig.of(
        "n1",
        9091,
        Path.of("/tmp/raft-timing-unused"),
        Map.of("n1", "localhost:9091", "n2", "localhost:9092", "n3", "localhost:9093"));
  }
}

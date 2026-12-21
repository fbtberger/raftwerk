/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.auth.ClientAuthConfig;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The witness flag, the admission limits and the copy methods of {@link RaftConfig}: what {@link
 * RaftConfig#load} reads for them, which values it refuses, and that {@code withClientAuth}, {@code
 * withOverloadLimits} and {@code asWitness} change exactly one thing and carry the rest over.
 */
class RaftConfigCopyTest {

  private static final Map<String, String> THREE_NODES =
      Map.of(
          "n1", "localhost:9091",
          "n2", "localhost:9092",
          "n3", "localhost:9093");

  @TempDir Path dir;

  // ── load ──────────────────────────────────────────────────────────────────

  @Test
  void load_withoutOptionalKeys_usesTheDefaults() throws IOException {
    RaftConfig cfg = RaftConfig.load(write(base()));

    assertEquals(100, cfg.snapshotThreshold());
    assertFalse(cfg.isWitness());
    assertFalse(cfg.isLearner());
    assertEquals(RaftConfig.DEFAULT_WITNESS_LOG_RETAIN, cfg.witnessLogRetain());
    assertEquals(RaftConfig.DEFAULT_MAX_PENDING, cfg.maxPendingWrites());
    assertEquals(RaftConfig.DEFAULT_MAX_PENDING, cfg.maxPendingReads());
    assertEquals(ElectionTiming.defaults(), cfg.electionTiming());
  }

  @Test
  void load_readsTheOptionalKeys() throws IOException {
    Properties p = base();
    p.setProperty("snapshot.threshold", "7");
    p.setProperty("node.witness", "true");
    p.setProperty("witness.log.retain", "42");
    p.setProperty("overload.max.pending.writes", "11");
    p.setProperty("overload.max.pending.reads", "13");
    p.setProperty("heartbeat.interval.ms", "100");
    p.setProperty("election.timeout.min.ms", "600");
    p.setProperty("election.timeout.max.ms", "1200");

    RaftConfig cfg = RaftConfig.load(write(p));

    assertEquals(7, cfg.snapshotThreshold());
    assertTrue(cfg.isWitness());
    assertEquals(42, cfg.witnessLogRetain());
    assertEquals(11, cfg.maxPendingWrites());
    assertEquals(13, cfg.maxPendingReads());
    assertEquals(new ElectionTiming(100, 600, 1200), cfg.electionTiming());
  }

  @Test
  void load_refusesAWitnessThatIsAlsoALearner() throws IOException {
    Properties p = base();
    p.setProperty("node.witness", "true");
    p.setProperty("node.learner", "true");
    Path file = write(p);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> RaftConfig.load(file));
    assertTrue(e.getMessage().contains("exclude each other"), e.getMessage());
  }

  @Test
  void load_acceptsALearnerThatIsNoWitness() throws IOException {
    Properties p = base();
    p.setProperty("node.learner", "true");

    RaftConfig cfg = RaftConfig.load(write(p));

    assertTrue(cfg.isLearner());
    assertFalse(cfg.isWitness());
  }

  @Test
  void load_witnessLogRetainZeroIsAllowed_negativeIsRefused() throws IOException {
    Properties zero = base();
    zero.setProperty("witness.log.retain", "0");
    assertEquals(0, RaftConfig.load(write(zero)).witnessLogRetain());

    Properties negative = base();
    negative.setProperty("witness.log.retain", "-1");
    Path file = write(negative);
    assertThrows(IllegalArgumentException.class, () -> RaftConfig.load(file));
  }

  // ── withOverloadLimits ────────────────────────────────────────────────────

  @Test
  void withOverloadLimits_zeroSwitchesALimitOff_andIsAccepted() {
    RaftConfig cfg = threeNodes().withOverloadLimits(0, 0);

    assertEquals(0, cfg.maxPendingWrites());
    assertEquals(0, cfg.maxPendingReads());
  }

  @Test
  void withOverloadLimits_refusesANegativeWriteLimit() {
    RaftConfig cfg = threeNodes();
    assertThrows(IllegalArgumentException.class, () -> cfg.withOverloadLimits(-1, 0));
  }

  @Test
  void withOverloadLimits_refusesANegativeReadLimit() {
    RaftConfig cfg = threeNodes();
    assertThrows(IllegalArgumentException.class, () -> cfg.withOverloadLimits(0, -1));
  }

  @Test
  void withOverloadLimits_keepsEverythingElse() {
    RaftConfig original = threeNodes().asWitness(5);
    RaftConfig cfg = original.withOverloadLimits(3, 4);

    assertEquals(3, cfg.maxPendingWrites());
    assertEquals(4, cfg.maxPendingReads());
    assertSameNode(original, cfg);
    assertTrue(cfg.isWitness());
    assertEquals(5, cfg.witnessLogRetain());
  }

  // ── withClientAuth ────────────────────────────────────────────────────────

  @Test
  void withClientAuth_setsTheAuth_andKeepsLimitsAndWitness() {
    RaftConfig original = threeNodes().asWitness(9).withOverloadLimits(21, 22);
    ClientAuthConfig auth = ClientAuthConfig.keycloak("https://issuer.example/realms/r");

    RaftConfig cfg = original.withClientAuth(auth);

    assertSame(auth, cfg.clientAuthConfig());
    assertFalse(original.clientAuthConfig().enabled());
    assertEquals(21, cfg.maxPendingWrites());
    assertEquals(22, cfg.maxPendingReads());
    assertTrue(cfg.isWitness());
    assertEquals(9, cfg.witnessLogRetain());
    assertSameNode(original, cfg);
  }

  // ── asWitness ─────────────────────────────────────────────────────────────

  @Test
  void asWitness_turnsADataNodeIntoAWitness_andKeepsTheRest() {
    ClientAuthConfig auth = ClientAuthConfig.keycloak("https://issuer.example/realms/r");
    RaftConfig original = threeNodes().withClientAuth(auth).withOverloadLimits(31, 32);
    assertFalse(original.isWitness());

    RaftConfig cfg = original.asWitness(77);

    assertTrue(cfg.isWitness());
    assertEquals(77, cfg.witnessLogRetain());
    assertSame(auth, cfg.clientAuthConfig());
    assertEquals(31, cfg.maxPendingWrites());
    assertEquals(32, cfg.maxPendingReads());
    assertSameNode(original, cfg);
  }

  @Test
  void asWitness_refusesANegativeRetain() {
    RaftConfig cfg = threeNodes();
    assertThrows(IllegalArgumentException.class, () -> cfg.asWitness(-1));
  }

  // ── helpers ───────────────────────────────────────────────────────────────

  private static RaftConfig threeNodes() {
    return RaftConfig.of("n2", 9092, Path.of("/var/raft/n2"), THREE_NODES);
  }

  private static void assertSameNode(RaftConfig expected, RaftConfig actual) {
    assertEquals(expected.selfId(), actual.selfId());
    assertEquals(expected.selfPort(), actual.selfPort());
    assertEquals(expected.dataDir(), actual.dataDir());
    assertEquals(expected.peerAddresses(), actual.peerAddresses());
    assertEquals(expected.snapshotThreshold(), actual.snapshotThreshold());
    assertEquals(expected.snapshotChunkSize(), actual.snapshotChunkSize());
    assertEquals(expected.metricsPort(), actual.metricsPort());
    assertEquals(expected.isLearner(), actual.isLearner());
    assertSame(expected.rpcTimeouts(), actual.rpcTimeouts());
    assertSame(expected.tlsConfig(), actual.tlsConfig());
    assertEquals(expected.electionTiming(), actual.electionTiming());
  }

  private static Properties base() {
    Properties p = new Properties();
    p.setProperty("node.id", "n1");
    p.setProperty("node.port", "9091");
    p.setProperty("data.dir", "/tmp/raft-test-unused");
    p.setProperty("peer.n1", "localhost:9091");
    p.setProperty("peer.n2", "localhost:9092");
    p.setProperty("peer.n3", "localhost:9093");
    return p;
  }

  private Path write(Properties p) throws IOException {
    Path file = Files.createTempFile(dir, "raft-", ".properties");
    try (OutputStream out = Files.newOutputStream(file)) {
      p.store(out, null);
    }
    return file;
  }
}

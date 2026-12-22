/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.NamedCommand;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * A state machine moves from one group to another: frozen where it is, its snapshot section
 * exported, carried through the other group's log in chunks, and retired where it was.
 */
class StateMachineMoveTest {

  private static final String ALICE = "calendar.alice";

  private final List<RaftNode> nodes = new ArrayList<>();
  private final List<StateMachineCatalog> catalogs = new ArrayList<>();

  @AfterEach
  void tearDown() {
    nodes.forEach(RaftNode::shutdown);
  }

  // ---- freezing ---------------------------------------------------------------

  @Test
  void aFrozenStateMachineRefusesCommandsAndStillAnswersQueries() throws Exception {
    Calendars calendars = new Calendars();
    RaftNode node = startLeader("n1", new InMemoryStorage(), calendars);
    submit(node, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);

    submit(node, StateMachineCatalog.freeze(ALICE, "g2"));

    StateMachineClosedException refused = closed(node.submitCommand(ALICE, utf8("dinner")));
    assertEquals("FROZEN", refused.reason());
    assertEquals("g2", refused.redirect());
    assertEquals(
        "lunch",
        new String(
            node.query(ALICE, new byte[0]).get(2, TimeUnit.SECONDS), StandardCharsets.UTF_8));
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
    assertEquals(CatalogEntry.Status.FROZEN, listed(node).get(0).status());
  }

  @Test
  void anUnfrozenStateMachineTakesCommandsAgain() throws Exception {
    Calendars calendars = new Calendars();
    RaftNode node = startLeader("n1", new InMemoryStorage(), calendars);
    submit(node, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    submit(node, StateMachineCatalog.freeze(ALICE, "g2"));

    submit(node, StateMachineCatalog.unfreeze(ALICE));
    node.submitCommand(ALICE, utf8("dinner")).get(2, TimeUnit.SECONDS);

    assertEquals(List.of("dinner"), calendars.of(ALICE).applied);
    assertEquals(
        new CatalogEntry(
            ALICE,
            "calendar",
            ByteString.EMPTY,
            CatalogEntry.Status.ACTIVE,
            listed(node).get(0).registeredAt(),
            ""),
        listed(node).get(0));
  }

  @Test
  void whatDoesNotFitTheStatusIsRefusedBeforeTheLog() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    RaftNode node = startLeader("n1", store, new Calendars());
    submit(node, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    long before = store.getLastLogIndex();

    assertRefused(node, StateMachineCatalog.unfreeze(ALICE));
    assertRefused(node, StateMachineCatalog.importChunk(ALICE, 0, utf8("x")));
    assertRefused(node, StateMachineCatalog.abortImport(ALICE));
    assertRefused(node, StateMachineCatalog.beginImport(ALICE, "calendar", new byte[0]));
    assertRefused(node, StateMachineCatalog.freeze("calendar.nobody", ""));
    assertRefused(
        node, StateMachineCatalog.beginImport("calendar.bob", "no-such-type", new byte[0]));
    assertThrows(
        ExecutionException.class,
        () ->
            node.query(StateMachineCatalog.NAME, StateMachineCatalog.export(ALICE))
                .get(2, TimeUnit.SECONDS),
        "only a frozen state machine is exported");

    assertEquals(before, store.getLastLogIndex());
  }

  @Test
  void aCommandBehindTheFreezeInTheLogIsRefusedAlikeOnAFollower() throws Exception {
    Calendars calendars = new Calendars();
    RaftNode follower =
        new RaftNode(
            config("f1", true),
            new InMemoryStorage(),
            registry(calendars),
            addr -> null,
            RaftMetrics.noop());
    nodes.add(follower);

    AppendEntriesRequest.Builder batch =
        AppendEntriesRequest.newBuilder()
            .setTerm(1)
            .setLeaderId("leader")
            .setPrevLogIndex(0)
            .setPrevLogTerm(0)
            .setLeaderCommit(5);
    batch.addEntries(
        named(
            1,
            StateMachineCatalog.NAME,
            StateMachineCatalog.register(ALICE, "calendar", new byte[0])));
    batch.addEntries(named(2, ALICE, utf8("lunch")));
    batch.addEntries(named(3, StateMachineCatalog.NAME, StateMachineCatalog.freeze(ALICE, "g2")));
    batch.addEntries(named(4, ALICE, utf8("dinner")));
    batch.addEntries(named(5, StateMachineCatalog.NAME, StateMachineCatalog.retire(ALICE, "g2")));

    assertTrue(follower.peerRpcHandler().handleAppendEntries(batch.build()).getSuccess());
    follower.awaitApplyIdle();
    assertEquals(5, follower.appliedIndex());
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
    assertEquals(List.of(ALICE), calendars.closed);
  }

  // ---- the move ----------------------------------------------------------------

  @Test
  void aStateMachineMovesToAnotherGroupWithItsState() throws Exception {
    Calendars inG1 = new Calendars();
    Calendars inG2 = new Calendars();
    RaftNode g1 = startLeader("g1n1", new InMemoryStorage(), inG1);
    InMemoryStorage g2Store = new InMemoryStorage();
    RaftNode g2 = startLeader("g2n1", g2Store, inG2);
    submit(g1, StateMachineCatalog.register(ALICE, "calendar", utf8("p")));
    g1.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);
    g1.submitCommand(ALICE, utf8("dentist")).get(2, TimeUnit.SECONDS);

    submit(g1, StateMachineCatalog.freeze(ALICE, "g2"));
    byte[] section =
        g1.query(StateMachineCatalog.NAME, StateMachineCatalog.export(ALICE))
            .get(2, TimeUnit.SECONDS);
    submit(g2, StateMachineCatalog.beginImport(ALICE, "calendar", utf8("p")));
    long begunAt = g2Store.getLastLogIndex();
    assertEquals("IMPORTING", closed(g2.submitCommand(ALICE, utf8("too early"))).reason());
    int chunks = 0;
    for (int from = 0; from < section.length; from += 5) {
      submit(
          g2,
          StateMachineCatalog.importChunk(
              ALICE,
              chunks++,
              Arrays.copyOfRange(section, from, Math.min(section.length, from + 5))));
    }
    submit(g2, StateMachineCatalog.finishImport(ALICE, chunks, section));
    long finishedAt = g2Store.getLastLogIndex();
    submit(g1, StateMachineCatalog.retire(ALICE, "g2"));

    assertTrue(chunks > 1, "the section went in several chunks");
    assertEquals(List.of("lunch", "dentist"), inG2.of(ALICE).applied);
    assertEquals(
        new CatalogEntry(
            ALICE,
            "calendar",
            ByteString.copyFromUtf8("p"),
            CatalogEntry.Status.ACTIVE,
            begunAt,
            ""),
        listed(g2).get(0));
    assertEquals(List.of(finishedAt), inG2.importedAt);
    g2.submitCommand(ALICE, utf8("dinner")).get(2, TimeUnit.SECONDS);
    assertEquals(List.of("lunch", "dentist", "dinner"), inG2.of(ALICE).applied);
    StateMachineClosedException gone = closed(g1.submitCommand(ALICE, utf8("dinner")));
    assertEquals("RETIRED", gone.reason());
    assertEquals("g2", gone.redirect());
    assertEquals(List.of("lunch", "dentist"), inG1.of(ALICE).applied);
  }

  @Test
  void theCatalogTellsWhereANameHasGone() throws Exception {
    RaftNode g1 = startLeader("g1n1", new InMemoryStorage(), new Calendars());
    StateMachineCatalog catalog = catalogs.get(0);
    assertEquals("g1n1", g1.knownLeaderId().orElseThrow());
    assertTrue(catalog.entry(ALICE).isEmpty());

    submit(g1, StateMachineCatalog.register(ALICE, "calendar", utf8("p")));
    assertEquals(CatalogEntry.Status.ACTIVE, catalog.entry(ALICE).orElseThrow().status());
    submit(g1, StateMachineCatalog.freeze(ALICE, "g2"));
    assertEquals(CatalogEntry.Status.FROZEN, catalog.entry(ALICE).orElseThrow().status());
    submit(g1, StateMachineCatalog.retire(ALICE, "g2"));

    CatalogEntry gone = catalog.entry(ALICE).orElseThrow();
    assertEquals(CatalogEntry.Status.RETIRED, gone.status());
    assertEquals("g2", gone.redirect());
    assertEquals(gone, g1.catalogEntry(ALICE).orElseThrow());
  }

  @Test
  void chunksOutOfOrderAndAWrongSectionAreRefusedBeforeTheLog() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    RaftNode node = startLeader("n1", store, new Calendars());
    submit(node, StateMachineCatalog.beginImport(ALICE, "calendar", new byte[0]));
    submit(node, StateMachineCatalog.importChunk(ALICE, 0, utf8("lun")));
    long before = store.getLastLogIndex();

    assertRefused(node, StateMachineCatalog.importChunk(ALICE, 0, utf8("lun")));
    assertRefused(node, StateMachineCatalog.importChunk(ALICE, 2, utf8("ch")));
    assertRefused(node, StateMachineCatalog.importChunk(ALICE, 1, new byte[0]));
    assertRefused(node, StateMachineCatalog.finishImport(ALICE, 2, utf8("lun")));
    assertRefused(node, StateMachineCatalog.finishImport(ALICE, 1, utf8("lunch")));
    assertRefused(node, StateMachineCatalog.retire(ALICE, ""));

    assertEquals(before, store.getLastLogIndex());
    assertEquals(CatalogEntry.Status.IMPORTING, listed(node).get(0).status());
  }

  @Test
  void anImportThatWasGivenUpLeavesTheNameFree() throws Exception {
    Calendars calendars = new Calendars();
    RaftNode node = startLeader("n1", new InMemoryStorage(), calendars);
    submit(node, StateMachineCatalog.beginImport(ALICE, "calendar", new byte[0]));
    submit(node, StateMachineCatalog.importChunk(ALICE, 0, utf8("half")));

    submit(node, StateMachineCatalog.abortImport(ALICE));

    assertTrue(listed(node).isEmpty());
    assertTrue(calendars.opened.isEmpty(), "nothing was opened for an import that never finished");
    submit(node, StateMachineCatalog.beginImport(ALICE, "calendar", new byte[0]));
    submit(node, StateMachineCatalog.importChunk(ALICE, 0, utf8("lunch")));
    submit(node, StateMachineCatalog.finishImport(ALICE, 1, utf8("lunch")));
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
  }

  // ---- snapshots and restarts ---------------------------------------------------

  @Test
  void aSnapshotCarriesAFrozenStateMachineWithItsStateAndAnImportWithItsChunks() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    RaftNode node = startLeader("n1", store, new Calendars());
    submit(node, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);
    submit(node, StateMachineCatalog.freeze(ALICE, "g2"));
    submit(node, StateMachineCatalog.beginImport("calendar.bob", "calendar", new byte[0]));
    submit(node, StateMachineCatalog.importChunk("calendar.bob", 0, utf8("den")));

    node.snapshotNow();
    node.shutdown();
    nodes.remove(node);
    Calendars restarted = new Calendars();
    RaftNode again =
        new RaftNode(
            config("n1", false), store, registry(restarted), addr -> null, RaftMetrics.noop());
    nodes.add(again);
    again.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> again.role() == ServerRole.LEADER && again.appliedIndex() >= again.state.noOpIndex());

    assertEquals(List.of("lunch"), restarted.of(ALICE).applied);
    assertEquals("FROZEN", closed(again.submitCommand(ALICE, utf8("dinner"))).reason());
    assertArrayEquals(
        utf8("lunch"),
        again
            .query(StateMachineCatalog.NAME, StateMachineCatalog.export(ALICE))
            .get(2, TimeUnit.SECONDS));
    submit(again, StateMachineCatalog.importChunk("calendar.bob", 1, utf8("tist")));
    submit(again, StateMachineCatalog.finishImport("calendar.bob", 2, utf8("dentist")));
    assertEquals(List.of("dentist"), restarted.of("calendar.bob").applied);
  }

  @Test
  void aListingDoesNotCarryTheChunks() throws Exception {
    RaftNode node = startLeader("n1", new InMemoryStorage(), new Calendars());
    submit(node, StateMachineCatalog.beginImport(ALICE, "calendar", new byte[0]));
    submit(node, StateMachineCatalog.importChunk(ALICE, 0, new byte[10_000]));

    byte[] listing = node.query(StateMachineCatalog.NAME, new byte[0]).get(2, TimeUnit.SECONDS);

    assertTrue(listing.length < 200, "the listing is " + listing.length + " bytes");
    assertFalse(StateMachineCatalog.entries(listing).isEmpty());
  }

  // ---- helpers --------------------------------------------------------------------

  private static byte[] submit(RaftNode node, byte[] command) throws Exception {
    byte[] result = node.submitCommand(StateMachineCatalog.NAME, command).get(2, TimeUnit.SECONDS);
    assertTrue(StateMachineCatalog.result(result).getApplied());
    return result;
  }

  private static void assertRefused(RaftNode node, byte[] command) {
    CompletableFuture<byte[]> refused = node.submitCommand(StateMachineCatalog.NAME, command);
    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> refused.get(2, TimeUnit.SECONDS));
    assertInstanceOf(StateMachineCatalog.CatalogConflictException.class, failure.getCause());
  }

  private static StateMachineClosedException closed(CompletableFuture<byte[]> submitted) {
    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> submitted.get(2, TimeUnit.SECONDS));
    return assertInstanceOf(StateMachineClosedException.class, failure.getCause());
  }

  private static List<CatalogEntry> listed(RaftNode node) throws Exception {
    return StateMachineCatalog.entries(
        node.query(StateMachineCatalog.NAME, new byte[0]).get(2, TimeUnit.SECONDS));
  }

  private RaftNode startLeader(String id, InMemoryStorage store, Calendars calendars)
      throws Exception {
    StateMachineRegistry registry = registry(calendars);
    catalogs.add(registry.catalog().orElseThrow());
    RaftNode node =
        new RaftNode(config(id, false), store, registry, addr -> null, RaftMetrics.noop());
    nodes.add(node);
    node.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> node.role() == ServerRole.LEADER && node.appliedIndex() >= node.state.noOpIndex());
    return node;
  }

  private static StateMachineRegistry registry(Calendars calendars) {
    return StateMachineRegistry.of(new Recorder(), List.of(), List.of(calendars));
  }

  private static LogEntry named(long index, String stateMachine, byte[] command) {
    return LogEntry.newBuilder()
        .setIndex(index)
        .setTerm(1)
        .setNamedCommand(
            NamedCommand.newBuilder()
                .setStateMachine(stateMachine)
                .setCommand(ByteString.copyFrom(command)))
        .build();
  }

  private static RaftConfig config(String selfId, boolean withPeers) throws Exception {
    Properties props = new Properties();
    props.setProperty("node.id", selfId);
    props.setProperty("node.port", "9091");
    props.setProperty("data.dir", "/tmp/raft-test-unused/" + selfId);
    props.setProperty("peer." + selfId, "localhost:9091");
    if (withPeers) {
      props.setProperty("peer.other1", "localhost:9092");
      props.setProperty("peer.other2", "localhost:9093");
    }
    Path tmp = Files.createTempFile("raft-move-test-", ".properties");
    try (java.io.OutputStream out = Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  /** The provider of type "calendar": remembers what it opened, closed and imported. */
  private static final class Calendars implements StateMachineProvider {
    final Map<String, Recorder> machines = new LinkedHashMap<>();
    final List<CatalogEntry> opened = new ArrayList<>();
    final List<String> closed = new ArrayList<>();
    final List<Long> importedAt = new ArrayList<>();

    @Override
    public String type() {
      return "calendar";
    }

    @Override
    public StateMachine open(CatalogEntry entry) {
      opened.add(entry);
      Recorder recorder = new Recorder();
      machines.put(entry.name(), recorder);
      return recorder;
    }

    @Override
    public StateMachine importFrom(CatalogEntry entry, long index, byte[] section) {
      importedAt.add(index);
      return StateMachineProvider.super.importFrom(entry, index, section);
    }

    @Override
    public void close(CatalogEntry entry) {
      closed.add(entry.name());
    }

    Recorder of(String name) {
      return machines.get(name);
    }
  }

  private static final class Recorder implements StateMachine {
    final List<String> applied = new CopyOnWriteArrayList<>();

    @Override
    public byte[] apply(byte[] command) {
      // A new leader commits an empty no-op; it was never submitted.
      if (command.length > 0) {
        applied.add(new String(command, StandardCharsets.UTF_8));
      }
      return command;
    }

    @Override
    public byte[] read(byte[] query) {
      return utf8(String.join("\n", applied));
    }

    @Override
    public byte[] takeSnapshot() {
      return utf8(String.join("\n", applied));
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
      applied.clear();
      if (snapshot.length > 0) {
        applied.addAll(List.of(new String(snapshot, StandardCharsets.UTF_8).split("\n")));
      }
    }
  }
}

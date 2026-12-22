/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.AppendEntriesRequest;
import com.fbtberger.raft.proto.AppendEntriesResponse;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.NamedCommand;
import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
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
 * State machines that are registered and retired by log entries: every server attaches and closes
 * them at the same index, a snapshot carries the list, and what does not fit the list is refused
 * before it reaches the log.
 */
class StateMachineCatalogTest {

  private static final String ALICE = "calendar.alice";
  private static final String BOB = "calendar.bob";

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  // ---- registering ---------------------------------------------------------

  @Test
  void aRegisteredStateMachineTakesTheVeryNextCommand() throws Exception {
    Calendars calendars = new Calendars();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, calendars);

    byte[] registered = submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", utf8("p")));
    long registeredAt = store.getLastLogIndex();
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);

    assertTrue(StateMachineCatalog.result(registered).getApplied());
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
    CatalogEntry opened = calendars.opened.get(0);
    assertEquals(
        new CatalogEntry(
            ALICE,
            "calendar",
            ByteString.copyFromUtf8("p"),
            CatalogEntry.Status.ACTIVE,
            registeredAt,
            ""),
        opened);
    assertEquals(List.of(StateMachineCatalog.NAME, ALICE), List.copyOf(node.stateMachineNames()));
  }

  @Test
  void eachRegisteredStateMachineSeesOnlyItsOwnCommands() throws Exception {
    Calendars calendars = new Calendars();
    startLeader(new InMemoryStorage(), calendars);
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    submitToCatalog(StateMachineCatalog.register(BOB, "calendar", new byte[0]));

    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);
    node.submitCommand(BOB, utf8("dentist")).get(2, TimeUnit.SECONDS);

    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
    assertEquals(List.of("dentist"), calendars.of(BOB).applied);
  }

  @Test
  void aSecondRegistrationOfANameIsRefusedBeforeTheLog() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new Calendars());
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    long lastIndexBefore = store.getLastLogIndex();

    CompletableFuture<byte[]> again =
        node.submitCommand(
            StateMachineCatalog.NAME, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> again.get(2, TimeUnit.SECONDS));
    assertInstanceOf(StateMachineCatalog.CatalogConflictException.class, failure.getCause());
    assertEquals(lastIndexBefore, store.getLastLogIndex());
  }

  @Test
  void aTypeWithoutProviderAndANameFixedAtStartAreRefusedBeforeTheLog() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, new Calendars());
    long lastIndexBefore = store.getLastLogIndex();

    for (byte[] command :
        List.of(
            StateMachineCatalog.register(ALICE, "ledger", new byte[0]),
            StateMachineCatalog.register(StateMachineCatalog.NAME, "calendar", new byte[0]),
            StateMachineCatalog.register("not a name", "calendar", new byte[0]),
            StateMachineCatalog.retire(ALICE, ""))) {
      CompletableFuture<byte[]> refused = node.submitCommand(StateMachineCatalog.NAME, command);
      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> refused.get(2, TimeUnit.SECONDS));
      assertInstanceOf(StateMachineCatalog.CatalogConflictException.class, failure.getCause());
    }
    assertEquals(lastIndexBefore, store.getLastLogIndex());
  }

  // ---- retiring ---------------------------------------------------------------

  @Test
  void aRetiredStateMachineRefusesCommandsAndQueriesAndNothingIsAppended() throws Exception {
    Calendars calendars = new Calendars();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, calendars);
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);

    submitToCatalog(StateMachineCatalog.retire(ALICE, "g2"));
    long lastIndexBefore = store.getLastLogIndex();
    CompletableFuture<byte[]> command = node.submitCommand(ALICE, utf8("dinner"));
    CompletableFuture<byte[]> query = node.query(ALICE, utf8("?"));

    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> command.get(2, TimeUnit.SECONDS));
    StateMachineClosedException closed =
        assertInstanceOf(StateMachineClosedException.class, failure.getCause());
    assertEquals("RETIRED", closed.reason());
    assertEquals("g2", closed.redirect());
    assertThrows(ExecutionException.class, () -> query.get(2, TimeUnit.SECONDS));
    assertEquals(lastIndexBefore, store.getLastLogIndex());
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
    assertEquals(List.of(ALICE), calendars.closed);
  }

  @Test
  void aRetiredNameIsNeverGivenOutAgain() throws Exception {
    startLeader(new InMemoryStorage(), new Calendars());
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    submitToCatalog(StateMachineCatalog.retire(ALICE, ""));

    CompletableFuture<byte[]> again =
        node.submitCommand(
            StateMachineCatalog.NAME, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));

    assertThrows(ExecutionException.class, () -> again.get(2, TimeUnit.SECONDS));
    List<CatalogEntry> listed =
        StateMachineCatalog.entries(
            node.query(StateMachineCatalog.NAME, new byte[0]).get(2, TimeUnit.SECONDS));
    assertEquals(1, listed.size());
    assertEquals(CatalogEntry.Status.RETIRED, listed.get(0).status());
  }

  // ---- a follower: the same list at the same index ------------------------------

  @Test
  void aFollowerAttachesAtTheRegistrationAndRefusesWhatFollowsTheRetirement() throws Exception {
    Calendars calendars = new Calendars();
    node =
        new RaftNode(
            config("f1", true),
            new InMemoryStorage(),
            registry(calendars),
            addr -> null,
            RaftMetrics.noop());

    AppendEntriesRequest.Builder batch =
        AppendEntriesRequest.newBuilder()
            .setTerm(1)
            .setLeaderId("leader")
            .setPrevLogIndex(0)
            .setPrevLogTerm(0)
            .setLeaderCommit(4);
    batch.addEntries(
        named(
            1,
            StateMachineCatalog.NAME,
            StateMachineCatalog.register(ALICE, "calendar", new byte[0])));
    batch.addEntries(named(2, ALICE, utf8("lunch")));
    batch.addEntries(named(3, StateMachineCatalog.NAME, StateMachineCatalog.retire(ALICE, "")));
    // Appended by a leader that had not yet applied the retirement: stays in the log, changes
    // nothing.
    batch.addEntries(named(4, ALICE, utf8("dinner")));
    AppendEntriesResponse response = node.peerRpcHandler().handleAppendEntries(batch.build());
    node.awaitApplyIdle();

    assertTrue(response.getSuccess());
    assertEquals(4, node.appliedIndex());
    assertEquals(1, calendars.opened.get(0).registeredAt());
    assertEquals(List.of("lunch"), calendars.of(ALICE).applied);
  }

  @Test
  void aServerWithoutAProviderForARegisteredTypeDoesNotApplyTheRegistration() {
    StateMachineRegistry stateMachines =
        StateMachineRegistry.of(new Recorder(), List.of(), List.of());
    StateMachineCatalog catalog = stateMachines.catalog().orElseThrow();

    assertThrows(
        IllegalStateException.class,
        () -> catalog.apply(7, StateMachineCatalog.register(ALICE, "calendar", new byte[0])));
    assertFalse(stateMachines.names().contains(ALICE));
  }

  // ---- snapshots and restarts ------------------------------------------------------

  @Test
  void aSnapshotCarriesTheListAndARestartGivesEveryStateMachineItsOwnStateBack() throws Exception {
    Calendars calendars = new Calendars();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, calendars);
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    long aliceRegisteredAt = store.getLastLogIndex();
    submitToCatalog(StateMachineCatalog.register(BOB, "calendar", new byte[0]));
    submitToCatalog(StateMachineCatalog.register("calendar.carol", "calendar", new byte[0]));
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);
    node.submitCommand(BOB, utf8("dentist")).get(2, TimeUnit.SECONDS);
    submitToCatalog(StateMachineCatalog.retire("calendar.carol", ""));

    node.snapshotNow();
    node.shutdown();
    Calendars restarted = new Calendars();
    node =
        new RaftNode(
            config("n1", false), store, registry(restarted), addr -> null, RaftMetrics.noop());

    assertEquals(List.of("lunch"), restarted.of(ALICE).applied);
    assertEquals(List.of("dentist"), restarted.of(BOB).applied);
    assertEquals(aliceRegisteredAt, restarted.opened.get(0).registeredAt());
    assertFalse(restarted.machines.containsKey("calendar.carol"));
    node.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> node.role() == ServerRole.LEADER && node.appliedIndex() >= node.state.noOpIndex());
    CompletableFuture<byte[]> toCarol = node.submitCommand("calendar.carol", utf8("x"));
    ExecutionException failure =
        assertThrows(ExecutionException.class, () -> toCarol.get(2, TimeUnit.SECONDS));
    assertInstanceOf(StateMachineClosedException.class, failure.getCause());
  }

  @Test
  void aRestartFromTheLogAloneOpensEveryStateMachineAtItsRegistrationIndexAgain() throws Exception {
    Calendars calendars = new Calendars();
    InMemoryStorage store = new InMemoryStorage();
    startLeader(store, calendars);
    submitToCatalog(StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    long registeredAt = store.getLastLogIndex();
    node.submitCommand(ALICE, utf8("lunch")).get(2, TimeUnit.SECONDS);
    node.shutdown();

    Calendars restarted = new Calendars();
    node =
        new RaftNode(
            config("n1", false), store, registry(restarted), addr -> null, RaftMetrics.noop());
    node.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> node.role() == ServerRole.LEADER && node.appliedIndex() >= node.state.noOpIndex());
    Await.until(
        "the log is replayed",
        2_000,
        () ->
            restarted.machines.containsKey(ALICE)
                && restarted.of(ALICE).applied.equals(List.of("lunch")));

    assertEquals(registeredAt, restarted.opened.get(0).registeredAt());
  }

  @Test
  void theStreamedSnapshotPutsTheCatalogInFrontOfWhatItAttaches() throws Exception {
    Calendars calendars = new Calendars();
    StateMachineRegistry stateMachines = registry(calendars);
    StateMachineCatalog catalog = stateMachines.catalog().orElseThrow();
    // "a.first" sorts in front of "raft.catalog": the order must not be the alphabet's.
    catalog.apply(1, StateMachineCatalog.register("a.first", "calendar", new byte[0]));
    catalog.apply(2, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    stateMachines.require("a.first").apply(3, utf8("one"));
    stateMachines.require(ALICE).apply(4, utf8("two"));
    ByteArrayOutputStream streamed = new ByteArrayOutputStream();
    stateMachines.writeSnapshot(streamed);
    byte[] whole = stateMachines.takeSnapshot();

    Calendars fromStream = new Calendars();
    registry(fromStream).restoreSnapshot(new ByteArrayInputStream(streamed.toByteArray()));
    Calendars fromBytes = new Calendars();
    registry(fromBytes).restoreSnapshot(whole);

    for (Calendars restored : List.of(fromStream, fromBytes)) {
      assertEquals(List.of("one"), restored.of("a.first").applied);
      assertEquals(List.of("two"), restored.of(ALICE).applied);
    }
  }

  @Test
  void restoringASnapshotReplacesTheListThatWasThere() throws Exception {
    Calendars source = new Calendars();
    StateMachineRegistry from = registry(source);
    from.catalog()
        .orElseThrow()
        .apply(1, StateMachineCatalog.register(ALICE, "calendar", new byte[0]));
    byte[] snapshot = from.takeSnapshot();

    Calendars target = new Calendars();
    StateMachineRegistry to = registry(target);
    to.catalog().orElseThrow().apply(1, StateMachineCatalog.register(BOB, "calendar", new byte[0]));
    to.restoreSnapshot(snapshot);

    assertEquals(List.of(StateMachineCatalog.NAME, ALICE), List.copyOf(to.names()));
    assertEquals(List.of(BOB), target.closed);
    assertThrows(UnknownStateMachineException.class, () -> to.require(BOB));
  }

  // ---- helpers ------------------------------------------------------------------------

  private byte[] submitToCatalog(byte[] command) throws Exception {
    return node.submitCommand(StateMachineCatalog.NAME, command).get(2, TimeUnit.SECONDS);
  }

  private void startLeader(InMemoryStorage store, Calendars calendars) throws Exception {
    node =
        new RaftNode(
            config("n1", false), store, registry(calendars), addr -> null, RaftMetrics.noop());
    node.start();
    Await.until(
        "single node becomes leader and has applied its first entry",
        2_000,
        () -> node.role() == ServerRole.LEADER && node.appliedIndex() >= node.state.noOpIndex());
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
    Path tmp = Files.createTempFile("raft-catalog-test-", ".properties");
    try (java.io.OutputStream out = Files.newOutputStream(tmp)) {
      props.store(out, null);
    }
    return RaftConfig.load(tmp);
  }

  private static byte[] utf8(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }

  /** The provider of type "calendar": remembers what it was asked to open and close. */
  private static final class Calendars implements StateMachineProvider {
    final Map<String, Recorder> machines = new LinkedHashMap<>();
    final List<CatalogEntry> opened = new ArrayList<>();
    final List<String> closed = new ArrayList<>();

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

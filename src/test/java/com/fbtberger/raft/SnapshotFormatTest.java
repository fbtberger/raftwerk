/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.InstallSnapshotRequest;
import com.google.protobuf.ByteString;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Snapshot lengths beyond 2 GiB (decision D19): the stream to a follower, the snapshot file of
 * {@link WalStorage} and the sections of the state machine container each have a layout with an
 * 8-byte length, and each still reads, and where it fits still writes, the layout of earlier
 * versions.
 */
class SnapshotFormatTest {

  private static final long FIVE_GIB = 5L * 1024 * 1024 * 1024;

  @TempDir Path dir;

  private RaftNode node;
  private WalStorage wal;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
    if (wal != null) {
      wal.close();
    }
  }

  // ---- the stream to a follower ---------------------------------------------------

  @Test
  void aPayloadThatFitsIsSentInTheLayoutEveryVersionReads() {
    assertEquals(RaftNode.SNAPSHOT_FORMAT_INT_LENGTH, RaftNode.snapshotFormat(0));
    assertEquals(RaftNode.SNAPSHOT_FORMAT_INT_LENGTH, RaftNode.snapshotFormat(Integer.MAX_VALUE));
    assertEquals(
        RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH, RaftNode.snapshotFormat(Integer.MAX_VALUE + 1L));

    assertArrayEquals(new byte[] {0, 0, 1, 0}, RaftNode.snapshotHeader(256, false));
    assertArrayEquals(new byte[] {(byte) 0x80, 0, 1, 0}, RaftNode.snapshotHeader(256, true));
  }

  @Test
  void aLargerPayloadGetsAnEightByteLength() {
    byte[] header = RaftNode.snapshotHeader(FIVE_GIB, true);

    assertEquals(
        RaftNode.snapshotHeaderLength(RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH), header.length);
    RaftNode.SnapshotHeader parsed =
        RaftNode.SnapshotHeader.parse(RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH, header);
    assertEquals(FIVE_GIB, parsed.payloadLength());
    assertTrue(parsed.withSessions());
    assertFalse(
        RaftNode.SnapshotHeader.parse(
                RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH, RaftNode.snapshotHeader(FIVE_GIB, false))
            .withSessions());
  }

  @Test
  void theOriginalHeaderIsReadAsBefore() {
    RaftNode.SnapshotHeader parsed =
        RaftNode.SnapshotHeader.parse(
            RaftNode.SNAPSHOT_FORMAT_INT_LENGTH, RaftNode.snapshotHeader(Integer.MAX_VALUE, true));

    assertEquals(Integer.MAX_VALUE, parsed.payloadLength());
    assertTrue(parsed.withSessions());
  }

  @Test
  void aNegativeEightByteLengthIsRefused() {
    byte[] header = new byte[9];
    header[1] = (byte) 0x80;

    assertThrows(
        IllegalArgumentException.class,
        () -> RaftNode.SnapshotHeader.parse(RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH, header));
  }

  @Test
  void anUnknownLayoutHasNoHeaderLength() {
    assertEquals(4, RaftNode.snapshotHeaderLength(RaftNode.SNAPSHOT_FORMAT_INT_LENGTH));
    assertEquals(9, RaftNode.snapshotHeaderLength(RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH));
    assertEquals(-1, RaftNode.snapshotHeaderLength(1));
    assertEquals(-1, RaftNode.snapshotHeaderLength(7));
  }

  @Test
  void aFollowerInstallsASnapshotSentWithTheEightByteLength() throws Exception {
    InMemoryStorage store = new InMemoryStorage();
    node = follower(store);
    byte[] payload = new KeyValueStateMachine().takeSnapshot();
    byte[] configuration =
        Membership.toProto(
                Map.of("n1", "localhost:9091", "n2", "localhost:9092", "n3", "localhost:9093"))
            .toByteArray();
    ByteArrayOutputStream stream = new ByteArrayOutputStream();
    DataOutputStream data = new DataOutputStream(stream);
    data.writeByte(0);
    data.writeLong(payload.length);
    data.write(payload);
    data.write(configuration);

    node.peerRpcHandler()
        .handleInstallSnapshot(
            InstallSnapshotRequest.newBuilder()
                .setTerm(1)
                .setLeaderId("n2")
                .setLastIncludedIndex(7)
                .setLastIncludedTerm(1)
                .setOffset(0)
                .setData(ByteString.copyFrom(stream.toByteArray()))
                .setDone(true)
                .setFormat(RaftNode.SNAPSHOT_FORMAT_LONG_LENGTH)
                .build());

    assertEquals(7, store.getSnapshotMeta().lastIncludedIndex);
    assertEquals(payload.length, store.getSnapshotMeta().dataLength);
    assertArrayEquals(configuration, store.getSnapshotMeta().configurationData);
  }

  @Test
  void aFollowerRefusesALayoutItDoesNotKnowAndKeepsItsState() {
    InMemoryStorage store = new InMemoryStorage();
    node = follower(store);

    IllegalArgumentException refused =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                node.peerRpcHandler()
                    .handleInstallSnapshot(
                        InstallSnapshotRequest.newBuilder()
                            .setTerm(1)
                            .setLeaderId("n2")
                            .setLastIncludedIndex(7)
                            .setLastIncludedTerm(1)
                            .setOffset(0)
                            .setData(ByteString.copyFrom(new byte[16]))
                            .setDone(true)
                            .setFormat(7)
                            .build()));

    assertTrue(refused.getMessage().contains("format 7"), refused.getMessage());
    assertEquals(0, store.getSnapshotIndex());
  }

  // ---- the snapshot file of WalStorage ---------------------------------------------

  @Test
  void walStorageWritesVersionTwoAndReadsItBack() throws Exception {
    File walDir = dir.resolve("wal").toFile();
    wal = new WalStorage(walDir);
    try (RaftStorage.SnapshotSink sink = wal.beginSnapshot(5, 2)) {
      sink.stream().write(new byte[] {1, 2, 3});
      sink.commit(new byte[] {9}, new byte[] {8, 8});
    }
    wal.close();

    try (DataInputStream file =
        new DataInputStream(Files.newInputStream(new File(walDir, "snapshot").toPath()))) {
      assertEquals(WalStorage.SNAPSHOT_FILE_V2_MAGIC, file.readLong());
      assertEquals(5, file.readLong());
      assertEquals(2, file.readLong());
      assertEquals(3, file.readLong());
    }

    wal = new WalStorage(walDir);
    assertSnapshot(wal, 5, 2, new byte[] {1, 2, 3}, new byte[] {9}, new byte[] {8, 8});
  }

  @Test
  void walStorageStillReadsAVersionOneFile() throws Exception {
    File walDir = dir.resolve("v1").toFile();
    walDir.mkdirs();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream file = new DataOutputStream(bytes);
    file.writeLong(11);
    file.writeLong(3);
    file.writeInt(4);
    file.write(new byte[] {4, 5, 6, 7});
    file.writeInt(1);
    file.write(new byte[] {9});
    file.writeInt(2);
    file.write(new byte[] {8, 8});
    Files.write(new File(walDir, "snapshot").toPath(), bytes.toByteArray());

    wal = new WalStorage(walDir);

    assertSnapshot(wal, 11, 3, new byte[] {4, 5, 6, 7}, new byte[] {9}, new byte[] {8, 8});
    byte[] chunk = new byte[2];
    assertEquals(2, wal.readSnapshotData(11, 1, chunk, 0, 2));
    assertArrayEquals(new byte[] {5, 6}, chunk);
  }

  @Test
  void walStorageReadsAVersionOneFileWrittenBeforeTheSessionTable() throws Exception {
    File walDir = dir.resolve("v1-old").toFile();
    walDir.mkdirs();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream file = new DataOutputStream(bytes);
    file.writeLong(4);
    file.writeLong(1);
    file.writeInt(1);
    file.write(new byte[] {42});
    file.writeInt(0);
    Files.write(new File(walDir, "snapshot").toPath(), bytes.toByteArray());

    wal = new WalStorage(walDir);

    assertSnapshot(wal, 4, 1, new byte[] {42}, new byte[0], new byte[0]);
  }

  @Test
  void aNewSnapshotReplacesAVersionOneFileWithVersionTwo() throws Exception {
    File walDir = dir.resolve("upgrade").toFile();
    walDir.mkdirs();
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream file = new DataOutputStream(bytes);
    file.writeLong(2);
    file.writeLong(1);
    file.writeInt(1);
    file.write(new byte[] {1});
    file.writeInt(0);
    Files.write(new File(walDir, "snapshot").toPath(), bytes.toByteArray());
    wal = new WalStorage(walDir);

    try (RaftStorage.SnapshotSink sink = wal.beginSnapshot(6, 1)) {
      sink.stream().write(new byte[] {6, 6});
      sink.commit(new byte[0], new byte[0]);
    }

    assertSnapshot(wal, 6, 1, new byte[] {6, 6}, new byte[0], new byte[0]);
  }

  // ---- sections of the state machine container --------------------------------------

  @Test
  void aSectionLengthThatFitsIsWrittenInFourBytesAsBefore() throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    StateMachineRegistry.writeSectionLength(new DataOutputStream(bytes), 300);

    assertArrayEquals(new byte[] {0, 0, 1, 44}, bytes.toByteArray());
    assertEquals(300, StateMachineRegistry.readSectionLength(input(bytes.toByteArray())));
  }

  @Test
  void aLargerSectionLengthIsMarkedAndFollowedByEightBytes() throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    StateMachineRegistry.writeSectionLength(new DataOutputStream(bytes), FIVE_GIB);

    assertEquals(Integer.BYTES + Long.BYTES, bytes.size());
    assertEquals(FIVE_GIB, StateMachineRegistry.readSectionLength(input(bytes.toByteArray())));
  }

  @Test
  void aSectionLengthThatCannotBeRightIsRefused() throws IOException {
    ByteArrayOutputStream negative = new ByteArrayOutputStream();
    new DataOutputStream(negative).writeInt(-5);
    ByteArrayOutputStream smallWide = new ByteArrayOutputStream();
    DataOutputStream wide = new DataOutputStream(smallWide);
    wide.writeInt(StateMachineRegistry.SECTION_LENGTH_FOLLOWS);
    wide.writeLong(12);

    assertThrows(
        IllegalArgumentException.class,
        () -> StateMachineRegistry.readSectionLength(input(negative.toByteArray())));
    assertThrows(
        IllegalArgumentException.class,
        () -> StateMachineRegistry.readSectionLength(input(smallWide.toByteArray())));
  }

  // ---- helpers ----------------------------------------------------------------------

  private static void assertSnapshot(
      WalStorage store,
      long index,
      long term,
      byte[] payload,
      byte[] configuration,
      byte[] sessions)
      throws IOException {
    RaftStorage.SnapshotMeta meta = store.getSnapshotMeta();
    assertEquals(index, meta.lastIncludedIndex);
    assertEquals(term, meta.lastIncludedTerm);
    assertEquals(payload.length, meta.dataLength);
    assertArrayEquals(configuration, meta.configurationData);
    assertArrayEquals(sessions, meta.sessionData);
    try (InputStream in = store.openSnapshotData()) {
      assertArrayEquals(payload, in.readAllBytes());
    }
    assertArrayEquals(payload, store.getSnapshot().stateMachineData);
  }

  private static DataInputStream input(byte[] bytes) {
    return new DataInputStream(new ByteArrayInputStream(bytes));
  }

  private static RaftNode follower(RaftStorage store) {
    return new RaftNode(
        RaftConfig.of(
            "n1",
            9091,
            Path.of("/tmp/raft-format-unused"),
            Map.of("n1", "localhost:9091", "n2", "localhost:9092", "n3", "localhost:9093")),
        store,
        StateMachineRegistry.of(new KeyValueStateMachine()),
        addr -> null,
        RaftMetrics.noop());
  }
}

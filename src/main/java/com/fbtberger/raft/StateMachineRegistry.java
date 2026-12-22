/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PushbackInputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Supplier;

/**
 * The state machines one {@link RaftNode} drives: the application state machine and any number of
 * named ones beside it.
 *
 * <p><b>One state machine, one domain.</b> A state machine that also has to recognise and handle
 * somebody else's commands is two state machines in one class. So Raft does the routing: a log
 * entry either is a plain command, which goes to the application state machine, or carries the name
 * of the state machine it is for. No state machine ever sees a command of another.
 *
 * <p>All servers of a cluster must register the same names. A committed entry for a name a server
 * does not have cannot be applied there, and skipping it would let that server's state diverge
 * silently, so {@link #require} fails.
 *
 * <h2>State machines that come and go</h2>
 *
 * Beside the names fixed at construction, a {@link StateMachineCatalog} attaches and closes state
 * machines while the cluster runs. It does so only while it applies a committed entry or restores a
 * snapshot, so every server has the same set at the same log index. A closed name keeps a {@link
 * ClosedStateMachine} that refuses; it has no snapshot section.
 *
 * <p>In a snapshot the sections stand in this order: the application, the names fixed at
 * construction, then the attached ones. The catalog is one of the fixed names, so on restore its
 * section has attached the others before theirs arrive.
 *
 * <h2>Snapshot layout</h2>
 *
 * Raft stores one opaque byte string per snapshot. Without named state machines it is exactly what
 * the application state machine produced, byte for byte as before named state machines existed.
 * With at least one it is a container:
 *
 * <pre>
 *   8 bytes   magic 00 46 42 54 53 4D 53 01
 *   repeated  2 bytes name length, name (UTF-8), 4 bytes length, snapshot bytes
 * </pre>
 *
 * The application's section has the empty name. Lengths are big-endian.
 *
 * <p>On restore, a byte string that does not start with the magic is the application's own snapshot
 * from before a named state machine was registered. Every registered state machine that has no
 * section is restored from an empty byte string, which a named state machine MUST understand as
 * "initial state". A section for a name that is not registered fails the restore: that state would
 * otherwise be dropped without a word.
 */
public final class StateMachineRegistry {

  /** The name of the application state machine: the empty string. */
  public static final String APPLICATION = "";

  /** Longest allowed name, in characters. */
  public static final int MAX_NAME_LENGTH = 64;

  static final byte[] SNAPSHOT_MAGIC = {0x00, 0x46, 0x42, 0x54, 0x53, 0x4D, 0x53, 0x01};

  private static final byte[] EMPTY = new byte[0];

  private final StateMachine application;

  /** Sorted, so every server writes the sections in the same order. */
  private final Map<String, StateMachine> named;

  /**
   * Attached by the catalog. Sorted for the same reason; read by query threads without the Raft
   * lock.
   */
  private final ConcurrentSkipListMap<String, StateMachine> attached =
      new ConcurrentSkipListMap<>();

  /** Names the catalog closed: each leads to the state machine that refuses for it. */
  private final Map<String, ClosedStateMachine> closed = new ConcurrentHashMap<>();

  /** Set once by the factory that builds a registry with providers; {@code null} otherwise. */
  private StateMachineCatalog catalog;

  /** A witness's registry: every name leads to the one state machine that keeps nothing. */
  private final boolean anyName;

  public StateMachineRegistry(StateMachine application, Map<String, StateMachine> named) {
    this(application, named, false);
  }

  private StateMachineRegistry(
      StateMachine application, Map<String, StateMachine> named, boolean anyName) {
    this.anyName = anyName;
    this.application = Objects.requireNonNull(application, "application");
    TreeMap<String, StateMachine> copy = new TreeMap<>();
    for (Map.Entry<String, StateMachine> entry : named.entrySet()) {
      validateName(entry.getKey());
      copy.put(entry.getKey(), Objects.requireNonNull(entry.getValue(), entry.getKey()));
    }
    this.named = Collections.unmodifiableMap(copy);
  }

  /** A registry with the application state machine only. */
  public static StateMachineRegistry of(StateMachine application) {
    return new StateMachineRegistry(application, Map.of());
  }

  /**
   * The registry of a witness. A witness applies every committed entry like any server and keeps no
   * state, so whatever name an entry carries leads to {@code nothing}, and {@link #names()} is
   * empty: the witness need not be told which names the data nodes registered.
   */
  static StateMachineRegistry forWitness(StateMachine nothing) {
    return new StateMachineRegistry(nothing, Map.of(), true);
  }

  /**
   * A registry whose catalog, registered as {@link StateMachineCatalog#NAME}, attaches state
   * machines of the given providers' types while the cluster runs.
   */
  public static StateMachineRegistry of(
      StateMachine application,
      List<StateMachineRegistration> registrations,
      List<StateMachineProvider> providers) {
    StateMachineCatalog catalog = new StateMachineCatalog(providers);
    List<StateMachineRegistration> all = new ArrayList<>(registrations);
    all.add(new StateMachineRegistration(StateMachineCatalog.NAME, catalog));
    StateMachineRegistry registry = of(application, all);
    catalog.bind(registry);
    registry.catalog = catalog;
    return registry;
  }

  /** Builds a registry from registrations; two registrations with one name are refused. */
  public static StateMachineRegistry of(
      StateMachine application, List<StateMachineRegistration> registrations) {
    Map<String, StateMachine> named = new LinkedHashMap<>();
    for (StateMachineRegistration registration : registrations) {
      if (named.put(registration.name(), registration.stateMachine()) != null) {
        throw new IllegalArgumentException(
            "two state machines are registered as '" + registration.name() + "'");
      }
    }
    return new StateMachineRegistry(application, named);
  }

  /**
   * A name is 1 to {@value #MAX_NAME_LENGTH} characters out of {@code a-z A-Z 0-9 . _ -}. The empty
   * name is the application's and cannot be registered.
   */
  public static void validateName(String name) {
    Objects.requireNonNull(name, "name");
    if (name.isEmpty() || name.length() > MAX_NAME_LENGTH || !name.matches("[A-Za-z0-9._-]+")) {
      throw new IllegalArgumentException(
          "not a state machine name: '"
              + name
              + "' (1 to "
              + MAX_NAME_LENGTH
              + " characters out of a-z A-Z 0-9 . _ -)");
    }
  }

  public StateMachine application() {
    return application;
  }

  /**
   * The registered names, without the application's: the fixed ones, then the attached ones, each
   * sorted.
   */
  public Set<String> names() {
    if (attached.isEmpty()) {
      return named.keySet();
    }
    return Collections.unmodifiableSet(new java.util.LinkedHashSet<>(sections().keySet()));
  }

  /**
   * Every named state machine that has a snapshot section, in the order the sections are written.
   */
  private Map<String, StateMachine> sections() {
    if (attached.isEmpty()) {
      return named;
    }
    Map<String, StateMachine> all = new LinkedHashMap<>(named);
    all.putAll(attached);
    return all;
  }

  /** The catalog, if this registry was built with providers. */
  public java.util.Optional<StateMachineCatalog> catalog() {
    return java.util.Optional.ofNullable(catalog);
  }

  // ---- for the catalog ---------------------------------------------------

  /** Whether the name is taken: fixed, attached or closed. */
  boolean knows(String name) {
    return named.containsKey(name) || attached.containsKey(name) || closed.containsKey(name);
  }

  /** Makes a state machine reachable under the name. Catalog only, while applying or restoring. */
  void attach(String name, StateMachine stateMachine) {
    validateName(name);
    if (knows(name)) {
      throw new IllegalStateException("'" + name + "' is already taken on this server");
    }
    attached.put(name, Objects.requireNonNull(stateMachine, name));
  }

  /** Replaces whatever the name led to by the state machine that refuses for it. Catalog only. */
  void close(String name, ClosedStateMachine refusing) {
    attached.remove(name);
    closed.put(name, Objects.requireNonNull(refusing, name));
  }

  /**
   * Puts the freezing form of an attached state machine in its place: the name keeps its snapshot
   * section and its queries. Catalog only.
   */
  void freeze(String name, FrozenStateMachine freezing) {
    if (attached.replace(name, Objects.requireNonNull(freezing, name)) == null) {
      throw new IllegalStateException("'" + name + "' is not attached on this server");
    }
  }

  /** Takes a freeze back: the name leads to the state machine itself again. Catalog only. */
  void unfreeze(String name, StateMachine stateMachine) {
    if (attached.replace(name, Objects.requireNonNull(stateMachine, name)) == null) {
      throw new IllegalStateException("'" + name + "' is not attached on this server");
    }
  }

  /**
   * Lets go of a name that was closed and never live: an import that was given up. Catalog only.
   */
  void forgetClosed(String name) {
    closed.remove(name);
  }

  /** The attached state machine of a name, frozen or not, or {@code null}. Catalog only. */
  StateMachine attachedAs(String name) {
    return attached.get(name);
  }

  /** Forgets every attached and closed name: the catalog is about to be restored. Catalog only. */
  void forgetAttachedAndClosed() {
    attached.clear();
    closed.clear();
  }

  /**
   * The state machine a name addresses; {@link #APPLICATION} is the application's.
   *
   * @throws UnknownStateMachineException if nothing is registered under the name
   */
  public StateMachine require(String name) {
    if (anyName || name == null || name.isEmpty()) {
      return application;
    }
    StateMachine stateMachine = named.get(name);
    if (stateMachine == null) {
      stateMachine = attached.get(name);
    }
    if (stateMachine == null) {
      stateMachine = closed.get(name);
    }
    if (stateMachine == null) {
      throw new UnknownStateMachineException(
          name,
          "no state machine is registered as '"
              + name
              + "' on this server; registered: "
              + names());
    }
    return stateMachine;
  }

  // ---- snapshots ---------------------------------------------------------

  /** Snapshots every state machine now; see the class comment for the layout. */
  public byte[] takeSnapshot() {
    if (named.isEmpty()) {
      return application.takeSnapshot();
    }
    List<Supplier<byte[]>> sections = new ArrayList<>();
    byte[] applicationData = application.takeSnapshot();
    sections.add(() -> applicationData);
    for (StateMachine stateMachine : sections().values()) {
      byte[] data = stateMachine.takeSnapshot();
      sections.add(() -> data);
    }
    return pack(sectionNames(), sections);
  }

  private List<String> sectionNames() {
    return new ArrayList<>(sections().keySet());
  }

  /**
   * Captures every state machine under the Raft lock and defers the serialization, with the
   * contract of {@link StateMachine#prepareCowSnapshot}.
   */
  public Supplier<byte[]> prepareCowSnapshot() {
    if (named.isEmpty()) {
      return application.prepareCowSnapshot();
    }
    List<Supplier<byte[]>> sections = new ArrayList<>();
    sections.add(application.prepareCowSnapshot());
    for (StateMachine stateMachine : sections().values()) {
      sections.add(stateMachine.prepareCowSnapshot());
    }
    // The names as they are now, with the captures: a state machine attached later is not in this
    // snapshot.
    List<String> sectionNames = sectionNames();
    return () -> pack(sectionNames, sections);
  }

  private byte[] pack(List<String> sectionNames, List<Supplier<byte[]>> sections) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes(SNAPSHOT_MAGIC);
    List<String> names = new ArrayList<>();
    names.add(APPLICATION);
    names.addAll(sectionNames);
    for (int i = 0; i < names.size(); i++) {
      byte[] name = names.get(i).getBytes(StandardCharsets.UTF_8);
      byte[] data = sections.get(i).get();
      out.writeBytes(ByteBuffer.allocate(2).putShort((short) name.length).array());
      out.writeBytes(name);
      out.writeBytes(ByteBuffer.allocate(4).putInt(data.length).array());
      out.writeBytes(data);
    }
    return out.toByteArray();
  }

  /**
   * Replaces the state of every registered state machine with what the snapshot holds; see the
   * class comment for what happens to missing and unknown sections.
   *
   * @throws UnknownStateMachineException if the snapshot has a section for a name that is not
   *     registered
   * @throws IllegalArgumentException if the container is cut off
   */
  public void restoreSnapshot(byte[] snapshot) {
    Map<String, byte[]> sections =
        isContainer(snapshot) ? unpack(snapshot) : Map.of(APPLICATION, snapshot);
    if (catalog == null) {
      // Without a catalog every name is known now: an unknown section fails before anything
      // changes.
      for (String name : sections.keySet()) {
        require(name);
      }
    }
    byte[] applicationData = sections.get(APPLICATION);
    if (applicationData != null) {
      application.restoreSnapshot(applicationData);
    }
    // The fixed names first: the catalog among them attaches the others from its section.
    for (Map.Entry<String, StateMachine> entry : named.entrySet()) {
      entry.getValue().restoreSnapshot(sections.getOrDefault(entry.getKey(), EMPTY));
    }
    for (String name : sections.keySet()) {
      if (!name.isEmpty() && !named.containsKey(name) && !attached.containsKey(name)) {
        throw new UnknownStateMachineException(
            name,
            "the snapshot has a section for '"
                + name
                + "', which is not registered on this server; registered: "
                + names());
      }
    }
    for (Map.Entry<String, StateMachine> entry : attached.entrySet()) {
      entry.getValue().restoreSnapshot(sections.getOrDefault(entry.getKey(), EMPTY));
    }
  }

  // ---- snapshots as streams ----------------------------------------------
  //
  // The same layout as above, written and read without holding a whole snapshot
  // in memory. RaftNode only uses these three.

  /** The streaming form of {@link #takeSnapshot()}. */
  public void writeSnapshot(OutputStream out) throws IOException {
    if (named.isEmpty()) {
      application.writeSnapshot(out);
      return;
    }
    List<StateMachine.SnapshotWriter> sections = new ArrayList<>();
    sections.add(application::writeSnapshot);
    for (StateMachine stateMachine : sections().values()) {
      sections.add(stateMachine::writeSnapshot);
    }
    writeContainer(sectionNames(), sections, out);
  }

  /**
   * The streaming form of {@link #prepareCowSnapshot()}, with the contract of {@link
   * StateMachine#prepareSnapshotWriter()}: every state machine is captured here, under the Raft
   * lock, and written later.
   */
  public StateMachine.SnapshotWriter prepareSnapshotWriter() {
    if (named.isEmpty()) {
      return application.prepareSnapshotWriter();
    }
    List<StateMachine.SnapshotWriter> sections = new ArrayList<>();
    sections.add(application.prepareSnapshotWriter());
    for (StateMachine stateMachine : sections().values()) {
      sections.add(stateMachine.prepareSnapshotWriter());
    }
    List<String> sectionNames = sectionNames();
    return out -> writeContainer(sectionNames, sections, out);
  }

  /**
   * A section's length stands in front of it, and a state machine that streams does not know its
   * length before it has written. So each section goes to a temporary file first and is copied from
   * there: one section on disk twice for a moment, none of them in memory.
   */
  private void writeContainer(
      List<String> sectionNames, List<StateMachine.SnapshotWriter> sections, OutputStream out)
      throws IOException {
    DataOutputStream data = new DataOutputStream(out);
    data.write(SNAPSHOT_MAGIC);
    List<String> names = new ArrayList<>();
    names.add(APPLICATION);
    names.addAll(sectionNames);
    for (int i = 0; i < names.size(); i++) {
      byte[] name = names.get(i).getBytes(StandardCharsets.UTF_8);
      Path spool = Files.createTempFile("raft-snapshot-section", ".tmp");
      try {
        try (OutputStream section = new BufferedOutputStream(Files.newOutputStream(spool))) {
          sections.get(i).writeTo(section);
        }
        long length = Files.size(spool);
        data.writeShort(name.length);
        data.write(name);
        writeSectionLength(data, length);
        Files.copy(spool, data);
      } finally {
        Files.deleteIfExists(spool);
      }
    }
    data.flush();
  }

  /**
   * Marks a section length that does not fit four bytes: an 8-byte length follows (decision D19). A
   * length that fits is written as before, so a container is the same bytes as in earlier versions
   * unless one section is larger than 2 GiB, which those versions could not write at all.
   */
  static final int SECTION_LENGTH_FOLLOWS = -1;

  static void writeSectionLength(DataOutputStream data, long length) throws IOException {
    if (length <= Integer.MAX_VALUE) {
      data.writeInt((int) length);
    } else {
      data.writeInt(SECTION_LENGTH_FOLLOWS);
      data.writeLong(length);
    }
  }

  static long readSectionLength(DataInputStream data) throws IOException {
    int length = data.readInt();
    if (length >= 0) {
      return length;
    }
    if (length == SECTION_LENGTH_FOLLOWS) {
      long wide = data.readLong();
      if (wide > Integer.MAX_VALUE) {
        return wide;
      }
    }
    throw new IllegalArgumentException("snapshot section is cut off");
  }

  /**
   * The streaming form of {@link #restoreSnapshot(byte[])}, with one difference that follows from
   * reading front to back: a section for a name that is not registered is only found when the
   * stream reaches it, after the sections in front of it have been restored. The restore fails all
   * the same, and a server whose restore failed must not go on to serve.
   */
  public void restoreSnapshot(InputStream snapshot) throws IOException {
    if (anyName) {
      application.restoreSnapshot(snapshot);
      return;
    }
    PushbackInputStream in = new PushbackInputStream(snapshot, SNAPSHOT_MAGIC.length);
    byte[] head = in.readNBytes(SNAPSHOT_MAGIC.length);
    if (!isContainer(head)) {
      in.unread(head);
      application.restoreSnapshot(in);
      for (StateMachine stateMachine : named.values()) {
        // The catalog among them: an empty section leaves nothing attached.
        stateMachine.restoreSnapshot(new ByteArrayInputStream(EMPTY));
      }
      return;
    }
    DataInputStream data = new DataInputStream(in);
    Set<String> restored = new HashSet<>();
    boolean fixedDone = false;
    while (true) {
      int first = data.read();
      if (first < 0) {
        break;
      }
      try {
        byte[] name = new byte[(first << 8) | data.readUnsignedByte()];
        data.readFully(name);
        long length = readSectionLength(data);
        String sectionName = new String(name, StandardCharsets.UTF_8);
        if (!fixedDone && !sectionName.isEmpty() && !named.containsKey(sectionName)) {
          // The first attached section: the fixed ones are through. One of them that had
          // no section is emptied now -- the catalog, then, attaches nothing.
          restoreMissing(restored);
          fixedDone = true;
        }
        SectionInputStream section = new SectionInputStream(data, length);
        require(sectionName).restoreSnapshot(section);
        // A state machine need not read its section to the end, and one that
        // read less must not leave the next section's header out of place.
        section.skipToEnd();
        restored.add(sectionName);
      } catch (EOFException e) {
        throw new IllegalArgumentException("snapshot section is cut off", e);
      }
    }
    if (!fixedDone) {
      restoreMissing(restored);
    }
    for (Map.Entry<String, StateMachine> entry : attached.entrySet()) {
      if (!restored.contains(entry.getKey())) {
        entry.getValue().restoreSnapshot(new ByteArrayInputStream(EMPTY));
      }
    }
  }

  /** Empties every fixed state machine the stream had no section for. */
  private void restoreMissing(Set<String> restored) throws IOException {
    for (Map.Entry<String, StateMachine> entry : named.entrySet()) {
      if (restored.add(entry.getKey())) {
        entry.getValue().restoreSnapshot(new ByteArrayInputStream(EMPTY));
      }
    }
  }

  /** One section of a container: ends where the section ends, not where the file does. */
  private static final class SectionInputStream extends InputStream {
    private final InputStream in;
    private long remaining;

    SectionInputStream(InputStream in, long length) {
      this.in = in;
      this.remaining = length;
    }

    @Override
    public int read() throws IOException {
      if (remaining == 0) {
        return -1;
      }
      int b = in.read();
      if (b < 0) {
        throw new EOFException();
      }
      remaining--;
      return b;
    }

    @Override
    public int read(byte[] target, int offset, int length) throws IOException {
      if (length == 0) {
        return 0;
      }
      if (remaining == 0) {
        return -1;
      }
      int read = in.read(target, offset, (int) Math.min(length, remaining));
      if (read < 0) {
        throw new EOFException();
      }
      remaining -= read;
      return read;
    }

    void skipToEnd() throws IOException {
      byte[] scratch = new byte[8192];
      while (read(scratch, 0, scratch.length) >= 0) {
        // discard
      }
    }
  }

  static boolean isContainer(byte[] snapshot) {
    return snapshot.length >= SNAPSHOT_MAGIC.length
        && Arrays.equals(
            snapshot, 0, SNAPSHOT_MAGIC.length, SNAPSHOT_MAGIC, 0, SNAPSHOT_MAGIC.length);
  }

  private static Map<String, byte[]> unpack(byte[] snapshot) {
    Map<String, byte[]> sections = new LinkedHashMap<>();
    ByteBuffer in = ByteBuffer.wrap(snapshot);
    in.position(SNAPSHOT_MAGIC.length);
    try {
      while (in.hasRemaining()) {
        byte[] name = new byte[in.getShort() & 0xFFFF];
        in.get(name);
        int length = in.getInt();
        if (length < 0 || length > in.remaining()) {
          throw new IllegalArgumentException("snapshot section is cut off");
        }
        byte[] data = new byte[length];
        in.get(data);
        sections.put(new String(name, StandardCharsets.UTF_8), data);
      }
    } catch (java.nio.BufferUnderflowException e) {
      throw new IllegalArgumentException("snapshot section is cut off", e);
    }
    return sections;
  }
}

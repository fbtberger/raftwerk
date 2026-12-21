/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.BeginImport;
import com.fbtberger.raft.proto.CatalogCommand;
import com.fbtberger.raft.proto.CatalogEntryData;
import com.fbtberger.raft.proto.CatalogQuery;
import com.fbtberger.raft.proto.CatalogResult;
import com.fbtberger.raft.proto.CatalogSnapshot;
import com.fbtberger.raft.proto.CatalogStatus;
import com.fbtberger.raft.proto.ExportSection;
import com.fbtberger.raft.proto.FinishImport;
import com.fbtberger.raft.proto.FreezeStateMachine;
import com.fbtberger.raft.proto.ImportBuffer;
import com.fbtberger.raft.proto.ImportChunk;
import com.fbtberger.raft.proto.RegisterStateMachine;
import com.fbtberger.raft.proto.RetireStateMachine;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The state machines a group attaches and closes while it runs. Its one domain is that list; it is
 * itself a named state machine, registered as {@value #NAME}.
 *
 * <p>A registration is a log entry. Applying it, every server asks the {@link StateMachineProvider}
 * of the entry's type for the state machine and attaches it to the {@link StateMachineRegistry}.
 * All servers do that at the same log index, so the entry after it can already be a command for the
 * new name. The list is the catalog's snapshot section; restoring it attaches the same state
 * machines again before their own sections are restored.
 *
 * <p>A retired name stays in the list for good and leads to a {@link ClosedStateMachine}. It is
 * never given out again, so a late command for it can not reach another state machine.
 *
 * <h2>Moving a state machine to another group</h2>
 *
 * A state machine leaves a group in three entries of that group's log and arrives in the other
 * group through that group's log, so every server of either group does the same at the same index:
 *
 * <ol>
 *   <li>{@link #freeze} fixes its state. Commands are refused from that entry on, queries are still
 *       answered.
 *   <li>{@link #export} reads its snapshot section from one server of the group.
 *   <li>In the target group {@link #beginImport} reserves the name, {@link #importChunk} carries
 *       the section in pieces and {@link #finishImport} lets the provider open the state machine
 *       with that state.
 *   <li>{@link #retire} with the target as redirect closes it in the group it left.
 * </ol>
 *
 * Until the last step everything can be taken back: {@link #unfreeze} here, {@link #abortImport}
 * there. Nobody retries by himself; the status of the entry shows how far a move got.
 *
 * <h2>Checks come before the log</h2>
 *
 * {@link #prepare(Leadership, byte[])} runs on the leader before the append and refuses a command
 * whose precondition does not hold: against the applied list, and against the commands this leader
 * has appended and not yet applied. So of two registrations of one name only the first reaches the
 * log. Apply still looks, because it must never corrupt the list; what it finds wrong then is a
 * technical error, reported in {@link CatalogResult}.
 *
 * <p>Not thread-safe by itself: {@link #apply(long, byte[])} runs on the apply thread, {@link
 * #prepare(Leadership, byte[])}, {@link #appended} and {@link #leadershipLost} under the Raft lock,
 * and {@code RaftNode} holds this object's monitor around each of them, so they never overlap (see
 * {@link LeaderPreparation}). Snapshot and restore run on the apply thread too. {@link #read} reads
 * only what is published for it.
 */
public final class StateMachineCatalog implements LeaderPreparation {

  /** The name the catalog is registered under. */
  public static final String NAME = "raft.catalog";

  /** Refused before the append: the command does not fit the catalog as it is or will be. */
  public static final class CatalogConflictException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public CatalogConflictException(String message) {
      super(message);
    }
  }

  private static final org.slf4j.Logger LOG =
      org.slf4j.LoggerFactory.getLogger(StateMachineCatalog.class);

  private final Map<String, StateMachineProvider> providers = new HashMap<>();

  /** Sorted, so the snapshot is the same bytes on every server. */
  private final TreeMap<String, CatalogEntry> entries = new TreeMap<>();

  /** Leader only: names with a command appended under this leadership and not yet applied. */
  private final Set<String> pending = new HashSet<>();

  /** The frozen state machines by name; read by query threads for an export. */
  private final Map<String, FrozenStateMachine> frozen = new ConcurrentHashMap<>();

  /** The chunks received so far for every importing entry. Sorted like the entries. */
  private final TreeMap<String, List<ByteString>> imports = new TreeMap<>();

  /** What {@link #read} hands out: replaced, never changed, after every change of the list. */
  private volatile CatalogSnapshot published = CatalogSnapshot.getDefaultInstance();

  /** The entries by name for {@link #entry}: replaced like {@link #published}. */
  private volatile Map<String, CatalogEntry> lookup = Map.of();

  private StateMachineRegistry registry;

  public StateMachineCatalog(List<StateMachineProvider> providers) {
    for (StateMachineProvider provider : providers) {
      if (this.providers.put(provider.type(), provider) != null) {
        throw new IllegalArgumentException(
            "two state machine providers have the type '" + provider.type() + "'");
      }
    }
  }

  /** The registry this catalog attaches to; set once, by the registry's factory. */
  void bind(StateMachineRegistry stateMachines) {
    this.registry = stateMachines;
  }

  // ---- building commands -------------------------------------------------

  /** The command that registers a state machine of {@code type} under {@code name}. */
  public static byte[] register(String name, String type, byte[] parameters) {
    return CatalogCommand.newBuilder()
        .setRegister(
            RegisterStateMachine.newBuilder()
                .setName(name)
                .setType(type)
                .setParameters(com.google.protobuf.ByteString.copyFrom(parameters)))
        .build()
        .toByteArray();
  }

  /** The command that retires {@code name}; {@code redirect} may be empty. */
  public static byte[] retire(String name, String redirect) {
    return CatalogCommand.newBuilder()
        .setRetire(RetireStateMachine.newBuilder().setName(name).setRedirect(redirect))
        .build()
        .toByteArray();
  }

  /**
   * The command that freezes {@code name}; {@code redirect} names where its state is going and may
   * be empty.
   */
  public static byte[] freeze(String name, String redirect) {
    return CatalogCommand.newBuilder()
        .setFreeze(FreezeStateMachine.newBuilder().setName(name).setRedirect(redirect))
        .build()
        .toByteArray();
  }

  /** The command that takes a freeze of {@code name} back. */
  public static byte[] unfreeze(String name) {
    return CatalogCommand.newBuilder()
        .setUnfreeze(com.fbtberger.raft.proto.UnfreezeStateMachine.newBuilder().setName(name))
        .build()
        .toByteArray();
  }

  /**
   * The command that reserves {@code name} for a state machine of {@code type} whose state will be
   * imported.
   */
  public static byte[] beginImport(String name, String type, byte[] parameters) {
    return CatalogCommand.newBuilder()
        .setBeginImport(
            BeginImport.newBuilder()
                .setName(name)
                .setType(type)
                .setParameters(ByteString.copyFrom(parameters)))
        .build()
        .toByteArray();
  }

  /**
   * The command that carries chunk number {@code sequence}, counted from 0, of an exported section.
   */
  public static byte[] importChunk(String name, int sequence, byte[] data) {
    return CatalogCommand.newBuilder()
        .setImportChunk(
            ImportChunk.newBuilder()
                .setName(name)
                .setSequence(sequence)
                .setData(ByteString.copyFrom(data)))
        .build()
        .toByteArray();
  }

  /**
   * The command that ends the import of {@code name}; {@code section} is the whole exported
   * section.
   */
  public static byte[] finishImport(String name, int chunks, byte[] section) {
    return CatalogCommand.newBuilder()
        .setFinishImport(
            FinishImport.newBuilder()
                .setName(name)
                .setChunks(chunks)
                .setSha256(ByteString.copyFrom(sha256().digest(section))))
        .build()
        .toByteArray();
  }

  /** The command that gives up the import of {@code name}. */
  public static byte[] abortImport(String name) {
    return CatalogCommand.newBuilder()
        .setAbortImport(com.fbtberger.raft.proto.AbortImport.newBuilder().setName(name))
        .build()
        .toByteArray();
  }

  /** The query that asks for the snapshot section of the frozen state machine {@code name}. */
  public static byte[] export(String name) {
    return CatalogQuery.newBuilder()
        .setExport(ExportSection.newBuilder().setName(name))
        .build()
        .toByteArray();
  }

  /** Reads what {@link #apply} returned. */
  public static CatalogResult result(byte[] applyResult) {
    try {
      return CatalogResult.parseFrom(applyResult);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("not a catalog result", e);
    }
  }

  /** Reads what {@link #read} returned: every entry, sorted by name. */
  public static List<CatalogEntry> entries(byte[] readResult) {
    try {
      List<CatalogEntry> list = new ArrayList<>();
      for (CatalogEntryData data : CatalogSnapshot.parseFrom(readResult).getEntriesList()) {
        list.add(fromData(data));
      }
      return list;
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("not a catalog listing", e);
    }
  }

  // ---- leader, before the append -----------------------------------------

  @Override
  public byte[] prepare(byte[] command) {
    throw new UnsupportedOperationException(
        "the catalog needs to know whether the leader has caught up");
  }

  @Override
  public byte[] prepare(Leadership leadership, byte[] command) {
    if (!leadership.caughtUp()) {
      // Entries of earlier terms may still be unapplied; the list is not yet what it will be.
      throw new CatalogConflictException(
          "this leader has not applied its first entry yet; try again");
    }
    CatalogCommand parsed = parse(command);
    String name = nameOf(parsed);
    if (pending.contains(name)) {
      throw new CatalogConflictException(
          "another catalog command for '" + name + "' is on its way");
    }
    String problem = problemWith(parsed);
    String type =
        parsed.hasRegister()
            ? parsed.getRegister().getType()
            : parsed.hasBeginImport() ? parsed.getBeginImport().getType() : null;
    if (problem == null && type != null && !providers.containsKey(type)) {
      problem = "no provider for type '" + type + "'; known: " + new TreeMap<>(providers).keySet();
    }
    if (problem != null) {
      throw new CatalogConflictException(problem);
    }
    return command;
  }

  @Override
  public void appended(byte[] command) {
    pending.add(nameOf(parse(command)));
  }

  @Override
  public void leadershipLost() {
    pending.clear();
  }

  /** Why the command does not fit the applied list, or {@code null} if it does. */
  private String problemWith(CatalogCommand command) {
    switch (command.getCommandCase()) {
      case REGISTER -> {
        // Whether this server has a provider for the type is not asked here: the list
        // must come out the same on every server, and a server without one stops.
        return problemWithNewName(command.getRegister().getName());
      }
      case BEGIN_IMPORT -> {
        return problemWithNewName(command.getBeginImport().getName());
      }
      case RETIRE -> {
        return problemWithStatus(
            command.getRetire().getName(), CatalogEntry.Status.ACTIVE, CatalogEntry.Status.FROZEN);
      }
      case FREEZE -> {
        return problemWithStatus(command.getFreeze().getName(), CatalogEntry.Status.ACTIVE);
      }
      case UNFREEZE -> {
        return problemWithStatus(command.getUnfreeze().getName(), CatalogEntry.Status.FROZEN);
      }
      case ABORT_IMPORT -> {
        return problemWithStatus(command.getAbortImport().getName(), CatalogEntry.Status.IMPORTING);
      }
      case IMPORT_CHUNK -> {
        ImportChunk chunk = command.getImportChunk();
        String problem = problemWithStatus(chunk.getName(), CatalogEntry.Status.IMPORTING);
        if (problem != null) {
          return problem;
        }
        int expected = imports.get(chunk.getName()).size();
        if (chunk.getSequence() != expected) {
          return "chunk "
              + chunk.getSequence()
              + " for '"
              + chunk.getName()
              + "' is out of order; the next is "
              + expected;
        }
        return chunk.getData().isEmpty()
            ? "chunk " + expected + " for '" + chunk.getName() + "' is empty"
            : null;
      }
      case FINISH_IMPORT -> {
        FinishImport finish = command.getFinishImport();
        String problem = problemWithStatus(finish.getName(), CatalogEntry.Status.IMPORTING);
        if (problem != null) {
          return problem;
        }
        List<ByteString> chunks = imports.get(finish.getName());
        if (finish.getChunks() != chunks.size()) {
          return "the import of '"
              + finish.getName()
              + "' holds "
              + chunks.size()
              + " chunks, not "
              + finish.getChunks();
        }
        MessageDigest digest = sha256();
        for (ByteString chunk : chunks) {
          digest.update(chunk.asReadOnlyByteBuffer());
        }
        return finish.getSha256().equals(ByteString.copyFrom(digest.digest()))
            ? null
            : "the chunks of '" + finish.getName() + "' are not the section that was exported";
      }
      default -> {
        return "an empty catalog command";
      }
    }
  }

  /** Why the name cannot be given out, or {@code null} if it can. */
  private String problemWithNewName(String name) {
    try {
      StateMachineRegistry.validateName(name);
    } catch (IllegalArgumentException e) {
      return e.getMessage();
    }
    if (entries.containsKey(name)) {
      return "'" + name + "' is already in the catalog as " + entries.get(name).status();
    }
    return registry.knows(name) ? "'" + name + "' is a state machine fixed at start" : null;
  }

  /** Why the entry of the name is not in one of the statuses, or {@code null} if it is. */
  private String problemWithStatus(String name, CatalogEntry.Status... allowed) {
    CatalogEntry entry = entries.get(name);
    if (entry == null) {
      return "'" + name + "' is not in the catalog";
    }
    for (CatalogEntry.Status status : allowed) {
      if (entry.status() == status) {
        return null;
      }
    }
    return "'" + name + "' is " + entry.status();
  }

  // ---- every server, at apply --------------------------------------------

  @Override
  public byte[] apply(byte[] command) {
    throw new UnsupportedOperationException("the catalog records the index of a registration");
  }

  @Override
  public byte[] apply(long index, byte[] command) {
    CatalogCommand parsed = parse(command);
    pending.remove(nameOf(parsed));
    String problem = problemWith(parsed);
    if (problem != null) {
      LOG.warn("catalog command at index {} not applied: {}", index, problem);
      return CatalogResult.newBuilder().setApplied(false).setError(problem).build().toByteArray();
    }
    switch (parsed.getCommandCase()) {
      case REGISTER -> {
        RegisterStateMachine register = parsed.getRegister();
        CatalogEntry entry =
            new CatalogEntry(
                register.getName(),
                register.getType(),
                register.getParameters(),
                CatalogEntry.Status.ACTIVE,
                index,
                "");
        open(entry);
        entries.put(entry.name(), entry);
        LOG.info(
            "registered state machine '{}' of type '{}' at index {}",
            entry.name(),
            entry.type(),
            index);
      }
      case RETIRE -> {
        CatalogEntry retired =
            entries.get(parsed.getRetire().getName()).retired(parsed.getRetire().getRedirect());
        frozen.remove(retired.name());
        close(retired);
        providers.get(retired.type()).close(retired);
        entries.put(retired.name(), retired);
        LOG.info("retired state machine '{}' at index {}", retired.name(), index);
      }
      case FREEZE -> {
        CatalogEntry entry =
            entries.get(parsed.getFreeze().getName()).frozen(parsed.getFreeze().getRedirect());
        freeze(entry, registry.attachedAs(entry.name()));
        entries.put(entry.name(), entry);
        LOG.info("froze state machine '{}' at index {}", entry.name(), index);
      }
      case UNFREEZE -> {
        CatalogEntry entry = entries.get(parsed.getUnfreeze().getName()).active();
        registry.unfreeze(entry.name(), frozen.remove(entry.name()).frozen());
        entries.put(entry.name(), entry);
        LOG.info("unfroze state machine '{}' at index {}", entry.name(), index);
      }
      case BEGIN_IMPORT -> {
        BeginImport begin = parsed.getBeginImport();
        CatalogEntry entry =
            new CatalogEntry(
                begin.getName(),
                begin.getType(),
                begin.getParameters(),
                CatalogEntry.Status.IMPORTING,
                index,
                "");
        close(entry);
        imports.put(entry.name(), new ArrayList<>());
        entries.put(entry.name(), entry);
        LOG.info(
            "import of state machine '{}' of type '{}' begun at index {}",
            entry.name(),
            entry.type(),
            index);
      }
      case IMPORT_CHUNK ->
          imports.get(parsed.getImportChunk().getName()).add(parsed.getImportChunk().getData());
      case FINISH_IMPORT -> {
        CatalogEntry entry = entries.get(parsed.getFinishImport().getName()).active();
        byte[] section = ByteString.copyFrom(imports.get(entry.name())).toByteArray();
        StateMachine imported = provider(entry).importFrom(entry, index, section);
        if (imported == null) {
          throw new IllegalStateException(
              "the provider for type '"
                  + entry.type()
                  + "' imported nothing for '"
                  + entry.name()
                  + "'");
        }
        registry.forgetClosed(entry.name());
        registry.attach(entry.name(), imported);
        imports.remove(entry.name());
        entries.put(entry.name(), entry);
        LOG.info(
            "imported state machine '{}' ({} bytes) at index {}",
            entry.name(),
            section.length,
            index);
      }
      case ABORT_IMPORT -> {
        String name = parsed.getAbortImport().getName();
        registry.forgetClosed(name);
        imports.remove(name);
        entries.remove(name);
        LOG.info("import of state machine '{}' given up at index {}", name, index);
      }
      default -> throw new IllegalStateException("unreachable: checked above");
    }
    publish();
    return CatalogResult.newBuilder().setApplied(true).build().toByteArray();
  }

  private StateMachine open(CatalogEntry entry) {
    StateMachine stateMachine = provider(entry).open(entry);
    if (stateMachine == null) {
      throw new IllegalStateException(
          "the provider for type '" + entry.type() + "' opened nothing for '" + entry.name() + "'");
    }
    registry.attach(entry.name(), stateMachine);
    return stateMachine;
  }

  private StateMachineProvider provider(CatalogEntry entry) {
    StateMachineProvider provider = providers.get(entry.type());
    if (provider == null) {
      // Only reachable from a snapshot or a replay: this server lacks what the group has.
      throw new IllegalStateException(
          "the catalog holds '"
              + entry.name()
              + "' of type '"
              + entry.type()
              + "' and this server has no provider for that type");
    }
    return provider;
  }

  private void freeze(CatalogEntry entry, StateMachine stateMachine) {
    FrozenStateMachine freezing =
        new FrozenStateMachine(entry.name(), entry.redirect(), stateMachine);
    registry.freeze(entry.name(), freezing);
    frozen.put(entry.name(), freezing);
  }

  private void close(CatalogEntry retired) {
    registry.close(
        retired.name(),
        new ClosedStateMachine(retired.name(), retired.status().name(), retired.redirect()));
  }

  // ---- reads --------------------------------------------------------------

  /**
   * The whole list (see {@link #entries(byte[])}), or for the query of {@link #export} the snapshot
   * section of a frozen state machine as it stands on this server.
   *
   * @throws CatalogConflictException if the state machine to export is not frozen here
   */
  @Override
  public byte[] read(byte[] query) {
    CatalogQuery parsed;
    try {
      parsed = CatalogQuery.parseFrom(query);
    } catch (InvalidProtocolBufferException e) {
      return published.toByteArray();
    }
    if (!parsed.hasExport()) {
      return published.toByteArray();
    }
    FrozenStateMachine exported = frozen.get(parsed.getExport().getName());
    if (exported == null) {
      throw new CatalogConflictException(
          "'"
              + parsed.getExport().getName()
              + "' is not frozen; only a frozen state machine is exported");
    }
    // Frozen: nothing is applied to it any more, so its snapshot is the same on every server.
    return exported.takeSnapshot();
  }

  /** How many entries have the status; for metrics and tests. */
  /**
   * The entry of one name as this server has applied it, if the catalog knows the name. For any
   * thread: an application asks it where a name that it no longer serves has gone ({@link
   * CatalogEntry#redirect()}).
   */
  public Optional<CatalogEntry> entry(String name) {
    return Optional.ofNullable(lookup.get(name));
  }

  public long count(CatalogEntry.Status status) {
    CatalogStatus wanted = toData(status);
    return published.getEntriesList().stream().filter(e -> e.getStatus() == wanted).count();
  }

  // ---- snapshot ------------------------------------------------------------

  @Override
  public byte[] takeSnapshot() {
    CatalogSnapshot.Builder snapshot = published.toBuilder();
    for (Map.Entry<String, List<ByteString>> importing : imports.entrySet()) {
      snapshot.addImports(
          ImportBuffer.newBuilder().setName(importing.getKey()).addAllChunks(importing.getValue()));
    }
    return snapshot.build().toByteArray();
  }

  @Override
  public void restoreSnapshot(byte[] snapshot) {
    CatalogSnapshot restored;
    try {
      restored = CatalogSnapshot.parseFrom(snapshot);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("the catalog's snapshot section is not readable", e);
    }
    for (CatalogEntry entry : entries.values()) {
      if (entry.status() == CatalogEntry.Status.ACTIVE
          || entry.status() == CatalogEntry.Status.FROZEN) {
        providers.get(entry.type()).close(entry);
      }
    }
    entries.clear();
    pending.clear();
    frozen.clear();
    imports.clear();
    registry.forgetAttachedAndClosed();
    for (CatalogEntryData data : restored.getEntriesList()) {
      CatalogEntry entry = fromData(data);
      switch (entry.status()) {
        case ACTIVE -> open(entry);
        case FROZEN -> freeze(entry, open(entry));
        case IMPORTING -> {
          close(entry);
          imports.put(entry.name(), new ArrayList<>());
        }
        case RETIRED -> close(entry);
        default -> throw new IllegalStateException("unreachable: every status is handled");
      }
      entries.put(entry.name(), entry);
    }
    for (ImportBuffer buffer : restored.getImportsList()) {
      List<ByteString> chunks = imports.get(buffer.getName());
      if (chunks == null) {
        throw new IllegalArgumentException(
            "the catalog's snapshot holds chunks for '"
                + buffer.getName()
                + "', which is not being imported");
      }
      chunks.addAll(buffer.getChunksList());
    }
    publish();
  }

  private void publish() {
    CatalogSnapshot.Builder snapshot = CatalogSnapshot.newBuilder();
    for (CatalogEntry entry : entries.values()) {
      snapshot.addEntries(
          CatalogEntryData.newBuilder()
              .setName(entry.name())
              .setType(entry.type())
              .setParameters(entry.parameters())
              .setStatus(toData(entry.status()))
              .setRegisteredAt(entry.registeredAt())
              .setRedirect(entry.redirect()));
    }
    published = snapshot.build();
    lookup = Map.copyOf(entries);
  }

  // ---- encoding -------------------------------------------------------------

  private static CatalogCommand parse(byte[] command) {
    try {
      return CatalogCommand.parseFrom(command);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalArgumentException("not a catalog command", e);
    }
  }

  private static String nameOf(CatalogCommand command) {
    return switch (command.getCommandCase()) {
      case REGISTER -> command.getRegister().getName();
      case RETIRE -> command.getRetire().getName();
      case FREEZE -> command.getFreeze().getName();
      case UNFREEZE -> command.getUnfreeze().getName();
      case BEGIN_IMPORT -> command.getBeginImport().getName();
      case IMPORT_CHUNK -> command.getImportChunk().getName();
      case FINISH_IMPORT -> command.getFinishImport().getName();
      case ABORT_IMPORT -> command.getAbortImport().getName();
      default -> "";
    };
  }

  private static CatalogStatus toData(CatalogEntry.Status status) {
    return switch (status) {
      case ACTIVE -> CatalogStatus.CATALOG_ACTIVE;
      case RETIRED -> CatalogStatus.CATALOG_RETIRED;
      case FROZEN -> CatalogStatus.CATALOG_FROZEN;
      case IMPORTING -> CatalogStatus.CATALOG_IMPORTING;
    };
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("every Java platform has SHA-256", e);
    }
  }

  private static CatalogEntry fromData(CatalogEntryData data) {
    CatalogEntry.Status status =
        switch (data.getStatus()) {
          case CATALOG_ACTIVE -> CatalogEntry.Status.ACTIVE;
          case CATALOG_RETIRED -> CatalogEntry.Status.RETIRED;
          case CATALOG_FROZEN -> CatalogEntry.Status.FROZEN;
          case CATALOG_IMPORTING -> CatalogEntry.Status.IMPORTING;
          default ->
              throw new IllegalArgumentException(
                  "catalog entry '" + data.getName() + "' has no status");
        };
    return new CatalogEntry(
        data.getName(),
        data.getType(),
        data.getParameters(),
        status,
        data.getRegisteredAt(),
        data.getRedirect());
  }
}

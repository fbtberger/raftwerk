/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.proto.NamedCommand;
import com.google.protobuf.ByteString;
import java.util.concurrent.CompletableFuture;

/**
 * The way in for client commands on a {@link RaftNode} (§5.3, §8): admission (witness, leadership,
 * transfer, overload), routing to the named state machine, the leader-side preparation of {@link
 * LeaderPreparation} state machines and the append.
 *
 * <p>Part of the node like a role state: it holds the behaviour of one concern and reaches the
 * node's shared state through {@link #node}. Methods that say {@code Locked} expect {@link
 * RaftNode#lock} to be held.
 */
final class CommandIntake {

  /** The node this belongs to. */
  final RaftNode node;

  CommandIntake(RaftNode node) {
    this.node = node;
  }

  /**
   * The node's half of the double dispatch with {@link StateMachine#beforeAppend}. Called under
   * {@code lock} only, from {@link #entryForLocked}.
   */
  final LeaderAppend leaderAppend =
      new LeaderAppend() {
        @Override
        public byte[] asSubmitted(StateMachine stateMachine, byte[] command) {
          return command;
        }

        @Override
        public byte[] prepared(LeaderPreparation stateMachine, byte[] command) {
          // Under the lock: true for exactly the position this command is appended at.
          // And under the state machine's own monitor: the apply thread applies to it
          // without the Raft lock, and holds that monitor while it does (see
          // applyToItsStateMachine), so prepare never sees an apply half done.
          LeaderPreparation.Leadership leadership =
              new LeaderPreparation.Leadership(
                  node.store.getCurrentTerm(), node.lastApplied.get() >= node.state.noOpIndex());
          byte[] prepared;
          synchronized (stateMachine) {
            prepared = stateMachine.prepare(leadership, command);
          }
          if (prepared == null) {
            throw new IllegalStateException(
                stateMachine.getClass().getSimpleName() + ".prepare returned null");
          }
          preparedUnderThisLeadership.add(stateMachine);
          justPrepared = stateMachine;
          return prepared;
        }
      };

  /**
   * The state machines that prepared a command since this node last became leader: the ones to tell
   * when the leadership is lost. Guarded by {@code lock}.
   */
  final java.util.Set<LeaderPreparation> preparedUnderThisLeadership =
      java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());

  /**
   * The state machine that prepared the command {@link #entryForLocked} has just built an entry
   * for, {@code null} if it needed no preparation. Taken by the submission that appends the entry.
   * Guarded by {@code lock}.
   */
  LeaderPreparation justPrepared;

  CompletableFuture<byte[]> submitCommand(byte[] command) {
    return submitCommand(StateMachineRegistry.APPLICATION, command);
  }

  CompletableFuture<byte[]> submitCommand(String stateMachine, byte[] command) {
    node.lock.lock();
    try {
      if (node.witness) {
        node.metrics.clientRejected();
        return node.failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        node.metrics.clientRejected();
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (leader.transferTarget() != null) {
        node.metrics.clientRejected();
        return node.failedFuture(new RaftNode.NotLeaderException(leader.transferTarget()));
      }
      if (overloadedWithWritesLocked()) {
        return node.failedFuture(
            new RaftNode.OverloadedException("commands", node.pendingClientRequests.size()));
      }
      LogEntry.Builder entry;
      try {
        entry = entryForLocked(stateMachine, command);
      } catch (RuntimeException e) {
        node.metrics.clientRejected();
        return node.failedFuture(e);
      }
      return appendPreparedLocked(leader, entry);
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> submitCommand(
      byte[] command, String clientId, long sequence, long ackedSequence) {
    return submitCommand(
        StateMachineRegistry.APPLICATION, command, clientId, sequence, ackedSequence);
  }

  CompletableFuture<byte[]> submitCommand(
      String stateMachine, byte[] command, String clientId, long sequence, long ackedSequence) {
    if (clientId == null || clientId.isEmpty()) {
      return node.failedFuture(new IllegalArgumentException("clientId must not be empty"));
    }
    if (sequence < 1 || ackedSequence >= sequence) {
      return node.failedFuture(
          new IllegalArgumentException(
              "sequence must be >= 1 and above ackedSequence (sequence="
                  + sequence
                  + ", ackedSequence="
                  + ackedSequence
                  + ")"));
    }
    node.lock.lock();
    try {
      if (node.witness) {
        node.metrics.clientRejected();
        return node.failedFuture(witnessRefusalLocked());
      }
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        node.metrics.clientRejected();
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (leader.transferTarget() != null) {
        node.metrics.clientRejected();
        return node.failedFuture(new RaftNode.NotLeaderException(leader.transferTarget()));
      }
      if (overloadedWithWritesLocked()) {
        return node.failedFuture(
            new RaftNode.OverloadedException("commands", node.pendingClientRequests.size()));
      }
      LogEntry.Builder entry;
      try {
        entry = entryForLocked(stateMachine, command);
      } catch (RuntimeException e) {
        node.metrics.clientRejected();
        return node.failedFuture(e);
      }
      return appendPreparedLocked(
          leader,
          entry.setClientId(clientId).setSequence(sequence).setAckedSequence(ackedSequence));
    } finally {
      node.lock.unlock();
    }
  }

  /**
   * Appends a client's entry and tells the state machine that prepared it, at the one point where
   * the entry is in this leader's log and nothing has been done with it yet: before it is
   * replicated and before it can be committed and applied (on a single node that happens within
   * this call). Caller must hold {@code lock}.
   */
  CompletableFuture<byte[]> appendPreparedLocked(LeaderState leader, LogEntry.Builder entry) {
    LeaderPreparation preparedBy = justPrepared;
    justPrepared = null;
    if (preparedBy == null) {
      return leader.appendAndReplicateLocked(entry, null);
    }
    byte[] command =
        (entry.hasNamedCommand() ? entry.getNamedCommand().getCommand() : entry.getCommand())
            .toByteArray();
    return leader.appendAndReplicateLocked(
        entry,
        () -> {
          synchronized (preparedBy) {
            preparedBy.appended(command);
          }
        });
  }

  /** Tells every state machine that prepared under the leadership just lost. Holds {@code lock}. */
  void tellLeadershipLostLocked() {
    for (LeaderPreparation stateMachine : preparedUnderThisLeadership) {
      try {
        synchronized (stateMachine) {
          stateMachine.leadershipLost();
        }
      } catch (RuntimeException e) {
        RaftNode.LOG.warn("{}.leadershipLost failed", stateMachine.getClass().getSimpleName(), e);
      }
    }
    preparedUnderThisLeadership.clear();
    justPrepared = null;
  }

  /**
   * Builds the log entry for a client's command: chooses the state machine it is for and, if that
   * one asks for it, lets it prepare the command. Both ways of submitting a command come through
   * here, so neither can route or prepare differently.
   *
   * <p>Leader only, and before the append: the one point at which a state machine may fix a
   * non-deterministic value into the command (see {@link LeaderPreparation}). What it returns is
   * what every server applies. Caller must hold {@code lock}.
   *
   * @throws UnknownStateMachineException if nothing is registered under the name
   * @throws RuntimeException whatever {@code prepare} threw; nothing is appended
   */
  LogEntry.Builder entryForLocked(String stateMachine, byte[] command) {
    StateMachine target = node.stateMachines.require(stateMachine);
    justPrepared = null;
    // The state machine says which kind it is by the method of leaderAppend it calls.
    byte[] prepared = target.beforeAppend(leaderAppend, command);
    LogEntry.Builder entry = LogEntry.newBuilder();
    if (target == node.stateMachines.application()) {
      entry.setCommand(ByteString.copyFrom(prepared));
    } else {
      entry.setNamedCommand(
          NamedCommand.newBuilder()
              .setStateMachine(stateMachine)
              .setCommand(ByteString.copyFrom(prepared)));
    }
    return entry;
  }

  /** The refusal a witness gives every client-facing call: not here, and where instead if known. */
  RaftNode.NotLeaderException witnessRefusalLocked() {
    String leader = node.currentLeaderId;
    return new RaftNode.NotLeaderException(
        node.config.selfId().equals(leader) ? node.state.transferTarget() : leader);
  }

  /**
   * Whether the leader has as many commands waiting for their commit as it accepts. Counts the
   * refusal.
   */
  boolean overloadedWithWritesLocked() {
    int max = node.config.maxPendingWrites();
    if (max > 0 && node.pendingClientRequests.size() >= max) {
      node.metrics.clientOverloaded(true);
      return true;
    }
    return false;
  }
}

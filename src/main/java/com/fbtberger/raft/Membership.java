/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.ClusterConfiguration;
import com.fbtberger.raft.proto.LogEntry;
import com.fbtberger.raft.transport.RaftTransport;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Cluster membership of a {@link RaftNode} (§6, §4.2.1): single-server changes, joint consensus,
 * learners, and the bookkeeping that keeps the effective configuration in step with the log. The
 * configuration itself stays in the node's fields, which the role states read on every RPC.
 *
 * <p>Part of the node like a role state: it holds the behaviour of one concern and reaches the
 * node's shared state through {@link #node}. Methods that say {@code Locked} expect {@link
 * RaftNode#lock} to be held.
 */
final class Membership {

  /** The node this belongs to. */
  final RaftNode node;

  Membership(RaftNode node) {
    this.node = node;
  }

  /** The current "host:port" for a peer, looked up across every configuration map. */
  String addressOf(String peerId) {
    String a = node.currentConfiguration.get(peerId);
    if (a == null) a = node.currentLearners.get(peerId);
    if (a == null && node.oldConfiguration != null) a = node.oldConfiguration.get(peerId);
    if (a == null) a = node.config.peerAddresses().get(peerId);
    return a;
  }

  /**
   * Second phase of joint consensus (§6): once C_old,new is committed, the leader proposes C_new.
   * Called while applying the entry at {@code appliedIndex}; does nothing unless this node leads,
   * the configuration in effect is a joint one, and that entry has been reached. Caller must hold
   * {@code lock}.
   *
   * <p>Asked from two places, because C_old,new can commit under two leaders: the one that proposed
   * it, when the joint entry itself is applied, and a successor that found it in its log, when its
   * own no-op is applied. Without the second the cluster stays in the joint configuration for good
   * -- still correct, and dependent on a majority of servers that were on their way out.
   */
  void proposeFinalConfigurationLocked(long appliedIndex) {
    LeaderState leader = node.state.asLeader();
    if (leader == null
        || node.oldConfiguration == null
        || node.currentConfigurationIndex > appliedIndex) {
      return;
    }
    node.log("joint config C_old,new committed; proposing final C_new");
    leader.appendAndReplicateLocked(
        LogEntry.newBuilder()
            .setConfiguration(configProto(node.currentConfiguration, node.currentLearners)));
  }

  /** Every voting member, across both configurations while a change is in flight. */
  java.util.Set<String> votingMembers() {
    java.util.Set<String> ids = new java.util.HashSet<>(node.currentConfiguration.keySet());
    Map<String, String> old = node.oldConfiguration;
    if (old != null) ids.addAll(old.keySet());
    return ids;
  }

  CompletableFuture<byte[]> addServer(String id, String address) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (node.currentConfiguration.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is already a member"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updated = new LinkedHashMap<>(node.currentConfiguration);
      updated.put(id, address);
      // If the id is currently a learner, adding it as a voter also
      // removes it from the learner set (that is exactly what
      // promoteLearner does; addServer of a known learner is treated the
      // same, since a member is never simultaneously a learner).
      Map<String, String> updatedLearners = withoutKey(node.currentLearners, id);
      node.log("proposing to add " + id + " (" + address + ")");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updated, updatedLearners)));
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> removeServer(String id) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (!node.currentConfiguration.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is not a current member"));
      }
      if (node.currentConfiguration.size() <= 1) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(
                "refusing to remove the last member of the cluster"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updated = new LinkedHashMap<>(node.currentConfiguration);
      updated.remove(id);
      node.log("proposing to remove " + id);
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updated, node.currentLearners)));
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> addLearner(String id, String address) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (node.currentConfiguration.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is already a voting member"));
      }
      if (node.currentLearners.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is already a learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updatedLearners = new LinkedHashMap<>(node.currentLearners);
      updatedLearners.put(id, address);
      node.log("proposing to add learner " + id + " (" + address + ")");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder()
              .setConfiguration(configProto(node.currentConfiguration, updatedLearners)));
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> removeLearner(String id) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (!node.currentLearners.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is not a current learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }

      Map<String, String> updatedLearners = new LinkedHashMap<>(node.currentLearners);
      updatedLearners.remove(id);
      node.log("proposing to remove learner " + id);
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder()
              .setConfiguration(configProto(node.currentConfiguration, updatedLearners)));
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> promoteLearner(String id) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (node.currentConfiguration.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is already a voting member"));
      }
      if (!node.currentLearners.containsKey(id)) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(id + " is not a learner"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }
      long match = leader.matchIndexOf(id);
      long target = node.commitIndex.get();
      if (match < target) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException(
                "learner "
                    + id
                    + " has not caught up yet (matchIndex "
                    + match
                    + " < commitIndex "
                    + target
                    + "); retry once it has"));
      }

      String address = node.currentLearners.get(id);
      Map<String, String> updatedMembers = new LinkedHashMap<>(node.currentConfiguration);
      updatedMembers.put(id, address);
      Map<String, String> updatedLearners = withoutKey(node.currentLearners, id);
      node.log("promoting learner " + id + " to voting member");
      return leader.appendAndReplicateLocked(
          LogEntry.newBuilder().setConfiguration(configProto(updatedMembers, updatedLearners)));
    } finally {
      node.lock.unlock();
    }
  }

  static Map<String, String> withoutKey(Map<String, String> map, String key) {
    if (!map.containsKey(key)) return map;
    Map<String, String> copy = new LinkedHashMap<>(map);
    copy.remove(key);
    return copy;
  }

  CompletableFuture<byte[]> setConfiguration(Map<String, String> newMembers) {
    node.lock.lock();
    try {
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return node.failedFuture(new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      if (newMembers.isEmpty()) {
        return node.failedFuture(
            new RaftNode.ConfigurationChangeException("new configuration must not be empty"));
      }
      CompletableFuture<byte[]> rejected = rejectIfConfigurationChangePending();
      if (rejected != null) {
        return rejected;
      }
      if (newMembers.equals(node.currentConfiguration)) {
        return CompletableFuture.completedFuture(new byte[0]);
      }

      node.log("proposing joint configuration C_old,new -> " + newMembers.keySet());
      ClusterConfiguration joint =
          toJointProto(node.currentConfiguration, newMembers, node.currentLearners);
      return leader.appendAndReplicateLocked(LogEntry.newBuilder().setConfiguration(joint));
    } finally {
      node.lock.unlock();
    }
  }

  /**
   * Returns a failed future if a config change isn't safe right now, or null if it's fine to
   * proceed.
   */
  CompletableFuture<byte[]> rejectIfConfigurationChangePending() {
    if (node.witness) {
      // Reached only while a witness leads. It is on its way out; the change
      // belongs to the data node it hands the lead to.
      return node.failedFuture(node.witnessRefusalLocked());
    }
    // §4 errata: a leader must commit an entry from its own term
    // before accepting config changes, so it knows the latest
    // committed configuration. The no-op serves this purpose.
    if (node.commitIndex.get() < node.state.noOpIndex()) {
      return node.failedFuture(
          new RaftNode.ConfigurationChangeException(
              "leader has not yet committed an entry in its current term; retry shortly"));
    }
    if (node.currentConfigurationIndex > node.commitIndex.get()) {
      return node.failedFuture(
          new RaftNode.ConfigurationChangeException(
              "a previous configuration change has not committed yet; retry once it has"));
    }
    return null;
  }

  /**
   * Finds the latest configuration entry in our own log -- scanning backwards, since we only ever
   * need the most recent one -- and installs it as the effective configuration. The scan stops at
   * the current snapshot boundary (§7), since anything at or before it has been compacted out of
   * the log; if nothing newer turns up there, falls back to the configuration bundled inside the
   * snapshot itself (also persisted by {@code saveSnapshotAndCompact}, precisely so a §6
   * configuration entry can be compacted away without this getting lost). Only with no snapshot and
   * no configuration entry at all does this fall back to the bootstrap configuration from the
   * .properties file, which is how every cluster starts out. Called once at startup, and again
   * after any log truncation that might have invalidated the currently cached configuration.
   */
  void recomputeEffectiveConfiguration() {
    long snapshotIndex = node.store.getSnapshotIndex();
    for (long i = node.store.getLastLogIndex(); i > snapshotIndex; i--) {
      LogEntry entry = node.store.getLogEntry(i);
      if (entry != null && entry.hasConfiguration()) {
        applyConfigurationLocked(i, entry.getConfiguration());
        return;
      }
    }
    RaftStorage.SnapshotMeta snapshot = node.store.getSnapshotMeta();
    if (snapshot != null && snapshot.configurationData.length > 0) {
      try {
        applyConfigurationLocked(
            snapshotIndex, ClusterConfiguration.parseFrom(snapshot.configurationData));
        return;
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalStateException("corrupt configuration in snapshot", e);
      }
    }
    // No configuration entry and no snapshot: fall back to the bootstrap
    // membership from the .properties file. A node started with
    // node.learner=true bootstraps itself as a non-voting learner (§4.2.1)
    // -- every other peer is a voting member and this node stays out of
    // the voting configuration until a committed entry promotes it, so it
    // never stands for election on its own.
    if (node.config.isLearner()) {
      Map<String, String> members = new LinkedHashMap<>(node.config.peerAddresses());
      String selfAddress = members.remove(node.config.selfId());
      Map<String, String> learners = new LinkedHashMap<>();
      if (selfAddress != null) learners.put(node.config.selfId(), selfAddress);
      applyConfigurationLocked(0, configProto(members, learners));
    } else {
      applyConfigurationLocked(0, toProto(node.config.peerAddresses()));
    }
  }

  /**
   * Installs {@code configuration} as the effective one and reconciles our peer connections to
   * match it: opens a stub for any newly added member, and closes/drops the stub for any member
   * that's no longer present. Per §6, this happens the moment the entry exists in our log -- not
   * when it commits.
   */
  void applyConfigurationLocked(long index, ClusterConfiguration configuration) {
    Map<String, String> members = new LinkedHashMap<>();
    for (ClusterConfiguration.Member member : configuration.getMembersList()) {
      members.put(member.getId(), member.getAddress());
    }
    if (configuration.getOldMembersCount() > 0) {
      Map<String, String> old = new LinkedHashMap<>();
      for (ClusterConfiguration.Member m : configuration.getOldMembersList()) {
        old.put(m.getId(), m.getAddress());
      }
      node.oldConfiguration = Map.copyOf(old);
    } else {
      node.oldConfiguration = null;
    }
    // §4.2.1: parse the non-voting learner set carried by this entry.
    Map<String, String> learners = new LinkedHashMap<>();
    for (ClusterConfiguration.Member m : configuration.getLearnersList()) {
      // Defensive: a server that is a voting member is never also a
      // learner, so drop any such overlap in favour of the voting role.
      if (!members.containsKey(m.getId())) {
        learners.put(m.getId(), m.getAddress());
      }
    }
    node.currentLearners = Map.copyOf(learners);
    node.currentConfiguration = Map.copyOf(members);
    node.currentConfigurationIndex = index;

    // The leader replicates to voters, joint-mode old voters AND learners
    // alike, so a transport must exist for every one of them.
    Map<String, String> allMembers = new LinkedHashMap<>(members);
    if (node.oldConfiguration != null) allMembers.putAll(node.oldConfiguration);
    allMembers.putAll(learners);

    for (Map.Entry<String, String> member : allMembers.entrySet()) {
      if (member.getKey().equals(node.config.selfId())) continue;
      node.peerTransports.computeIfAbsent(
          member.getKey(), id -> node.transportFactory.connect(member.getValue()));
    }

    List<String> noLongerMembers = new ArrayList<>();
    for (String peerId : node.peerTransports.keySet()) {
      if (!allMembers.containsKey(peerId)) {
        noLongerMembers.add(peerId);
      }
    }
    for (String peerId : noLongerMembers) {
      RaftTransport removed = node.peerTransports.remove(peerId);
      if (removed != null) removed.close();
      node.state.forgetPeer(peerId);
    }
  }

  static ClusterConfiguration toProto(Map<String, String> members) {
    return configProto(members, Map.of());
  }

  /**
   * Builds a (non-joint) configuration entry carrying both the voting {@code members} and the
   * non-voting {@code learners} (§4.2.1). Every leader-initiated configuration change routes
   * through here so the learner set is preserved across membership changes and log compaction
   * rather than being silently dropped.
   */
  static ClusterConfiguration configProto(
      Map<String, String> members, Map<String, String> learners) {
    ClusterConfiguration.Builder builder = ClusterConfiguration.newBuilder();
    addMembers(builder::addMembers, members);
    addMembers(builder::addLearners, learners);
    return builder.build();
  }

  static ClusterConfiguration toJointProto(
      Map<String, String> oldMembers,
      Map<String, String> newMembers,
      Map<String, String> learners) {
    ClusterConfiguration.Builder builder = ClusterConfiguration.newBuilder();
    addMembers(builder::addMembers, newMembers);
    addMembers(builder::addOldMembers, oldMembers);
    addMembers(builder::addLearners, learners);
    return builder.build();
  }

  static void addMembers(
      java.util.function.Consumer<ClusterConfiguration.Member> sink, Map<String, String> members) {
    for (Map.Entry<String, String> m : members.entrySet()) {
      sink.accept(
          ClusterConfiguration.Member.newBuilder()
              .setId(m.getKey())
              .setAddress(m.getValue())
              .build());
    }
  }

  /**
   * True if {@code peerId} is a voting member of the effective configuration (including the old
   * configuration during a joint-consensus transition). Learners return false. Used to keep
   * learners out of every majority decision.
   */
  boolean isVotingMember(String peerId) {
    if (node.currentConfiguration.containsKey(peerId)) return true;
    Map<String, String> old = node.oldConfiguration;
    return old != null && old.containsKey(peerId);
  }

  /** The voting peers (current + joint old configuration), excluding self and learners. */
  List<String> votingPeerIdsExcludingSelf() {
    java.util.LinkedHashSet<String> ids =
        new java.util.LinkedHashSet<>(node.currentConfiguration.keySet());
    Map<String, String> old = node.oldConfiguration;
    if (old != null) ids.addAll(old.keySet());
    ids.remove(node.config.selfId());
    return new ArrayList<>(ids);
  }

  /**
   * Majority size for the current configuration. During joint consensus (C_old,new), returns the
   * larger of the two majorities so that any check using {@code count >= majority()} implicitly
   * requires majorities from both old and new configurations.
   */
  int majority() {
    int newMajority = node.currentConfiguration.size() / 2 + 1;
    Map<String, String> old = node.oldConfiguration;
    if (old == null) return newMajority;
    int oldMajority = old.size() / 2 + 1;
    return Math.max(oldMajority, newMajority);
  }
}

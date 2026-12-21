/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fbtberger.raft.proto.ClusterConfiguration;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The building blocks a {@link RaftNode} is made of (decision D18): each belongs to the node it was
 * built for, and the membership bookkeeping reads the node's configuration fields.
 */
class NodeComponentsTest {

  private RaftNode node;

  @AfterEach
  void tearDown() {
    if (node != null) {
      node.shutdown();
    }
  }

  @Test
  void everyComponentWorksOnItsOwnNode() {
    node = node();

    assertSame(node, node.membership.node);
    assertSame(node, node.commandIntake.node);
    assertSame(node, node.readPath.node);
    assertSame(node, node.applier.node);
    assertSame(node, node.snapshotKeeper.node);
  }

  @Test
  void majorityIsTakenFromTheCurrentConfiguration() {
    node = node();

    assertEquals(2, node.membership.majority());
    assertEquals(Set.of("n1", "n2", "n3"), node.membership.votingMembers());
    assertEquals(List.of("n2", "n3"), sorted(node.membership.votingPeerIdsExcludingSelf()));
  }

  @Test
  void duringJointConsensusBothConfigurationsVoteAndTheLargerMajorityCounts() {
    node = node();
    node.oldConfiguration =
        Map.of(
            "n1", "localhost:9091",
            "n4", "localhost:9094",
            "n5", "localhost:9095",
            "n6", "localhost:9096",
            "n7", "localhost:9097");

    assertEquals(3, node.membership.majority());
    assertTrue(node.membership.isVotingMember("n7"));
    assertTrue(node.membership.isVotingMember("n2"));
    assertFalse(node.membership.isVotingMember("n9"));
    assertEquals(
        List.of("n2", "n3", "n4", "n5", "n6", "n7"),
        sorted(node.membership.votingPeerIdsExcludingSelf()));
  }

  @Test
  void configurationEntriesCarryMembersOldMembersAndLearners() {
    Map<String, String> members = new LinkedHashMap<>();
    members.put("a", "host-a:1");
    members.put("b", "host-b:2");

    ClusterConfiguration plain = Membership.configProto(members, Map.of("l", "host-l:3"));
    assertEquals(2, plain.getMembersCount());
    assertEquals("host-b:2", plain.getMembers(1).getAddress());
    assertEquals("l", plain.getLearners(0).getId());
    assertEquals(0, plain.getOldMembersCount());

    ClusterConfiguration joint =
        Membership.toJointProto(Map.of("z", "host-z:9"), members, Map.of());
    assertEquals(2, joint.getMembersCount());
    assertEquals("z", joint.getOldMembers(0).getId());
    assertEquals(0, joint.getLearnersCount());

    assertEquals(Map.of("b", "host-b:2"), Membership.withoutKey(members, "a"));
    assertEquals(2, members.size(), "withoutKey leaves its argument alone");
  }

  private static List<String> sorted(List<String> ids) {
    return ids.stream().sorted().toList();
  }

  private static RaftNode node() {
    return new RaftNode(
        RaftConfig.of(
            "n1",
            9091,
            Path.of("/tmp/raft-components-unused"),
            Map.of("n1", "localhost:9091", "n2", "localhost:9092", "n3", "localhost:9093")),
        new InMemoryStorage(),
        StateMachineRegistry.of(new KeyValueStateMachine()),
        addr -> null,
        RaftMetrics.noop());
  }
}

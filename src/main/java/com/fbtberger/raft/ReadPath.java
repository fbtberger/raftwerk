/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.proto.ReadIndexRequest;
import com.fbtberger.raft.proto.ReadIndexResponse;
import com.fbtberger.raft.transport.RaftTransport;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Linearizable reads of a {@link RaftNode} (§6.4): ReadIndex, lease reads, follower reads, and the
 * waiting for the applied index that every one of them ends with.
 *
 * <p>Part of the node like a role state: it holds the behaviour of one concern and reaches the
 * node's shared state through {@link #node}. Methods that say {@code Locked} expect {@link
 * RaftNode#lock} to be held.
 */
final class ReadPath {

  /** The node this belongs to. */
  final RaftNode node;

  ReadPath(RaftNode node) {
    this.node = node;
  }

  /** How long a follower waits to apply up to the read index before it gives the read up. */
  static final long FOLLOWER_READ_APPLY_TIMEOUT_MS = 2_000;

  CompletableFuture<Long> readIndex() {
    node.lock.lock();
    try {
      if (node.witness) {
        // Covers reads asked of this node and ReadIndex asked by a follower: a
        // witness leads for the moment it takes to hand the lead on, and there
        // is nothing to gain from serving a read barrier in that moment.
        return CompletableFuture.failedFuture(node.witnessRefusalLocked());
      }
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return CompletableFuture.failedFuture(
            new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      return leader.readIndex();
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<byte[]> query(byte[] query) {
    return query(StateMachineRegistry.APPLICATION, query);
  }

  CompletableFuture<byte[]> query(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = node.stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return node.failedFuture(e);
    }
    return readIndex().thenApply(readIndex -> target.read(query));
  }

  CompletableFuture<byte[]> queryWithLease(byte[] query) {
    return queryWithLease(StateMachineRegistry.APPLICATION, query);
  }

  CompletableFuture<byte[]> queryWithLease(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = node.stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return node.failedFuture(e);
    }
    return leaseRead().thenApply(ignored -> target.read(query));
  }

  CompletableFuture<Void> leaseRead() {
    node.lock.lock();
    try {
      if (node.witness) {
        return CompletableFuture.failedFuture(node.witnessRefusalLocked());
      }
      LeaderState leader = node.state.asLeader();
      if (leader == null) {
        return CompletableFuture.failedFuture(
            new RaftNode.NotLeaderException(node.currentLeaderId));
      }
      CompletableFuture<Void> served = leader.leaseReadOrNull();
      if (served != null) {
        return served;
      }
      return readIndex().thenApply(ignored -> null);
    } finally {
      node.lock.unlock();
    }
  }

  CompletableFuture<ReadIndexResponse> handleReadIndex(ReadIndexRequest request) {
    String requester = request.getRequesterId();
    long term;
    node.lock.lock();
    try {
      term = node.store.getCurrentTerm();
      if (node.state.asLeader() == null) {
        ReadIndexResponse.Builder refusal = ReadIndexResponse.newBuilder().setTerm(term);
        if (node.currentLeaderId != null) refusal.setLeaderHint(node.currentLeaderId);
        return CompletableFuture.completedFuture(refusal.build());
      }
      if (!node.votingMembers().contains(requester)
          && !node.currentLearners.containsKey(requester)) {
        node.logWarn("refusing ReadIndex from " + requester + ": not a member or learner");
        return CompletableFuture.completedFuture(
            ReadIndexResponse.newBuilder().setTerm(term).build());
      }
    } finally {
      node.lock.unlock();
    }
    node.metrics.readIndexServed();
    return readIndex()
        .handle(
            (index, failure) -> {
              ReadIndexResponse.Builder response = ReadIndexResponse.newBuilder().setTerm(term);
              if (failure == null) {
                return response.setSuccess(true).setReadIndex(index).build();
              }
              // Lost the leadership while confirming it: that is the case the round exists
              // to catch, and the answer is "not me", with whoever it is now if known.
              String hint = node.currentLeaderId;
              if (hint != null && !hint.equals(node.config.selfId())) response.setLeaderHint(hint);
              return response.build();
            });
  }

  CompletableFuture<Long> readIndexAnyRole() {
    String leaderId;
    RaftTransport toLeader;
    node.lock.lock();
    try {
      if (node.witness) {
        return CompletableFuture.failedFuture(node.witnessRefusalLocked());
      }
      if (node.state.asLeader() != null) {
        return readIndex();
      }
      leaderId = node.currentLeaderId;
      toLeader = leaderId == null ? null : node.peerTransports.get(leaderId);
    } finally {
      node.lock.unlock();
    }
    if (toLeader == null) {
      return CompletableFuture.failedFuture(new RaftNode.NotLeaderException(leaderId));
    }
    // Sent without the lock: the answer arrives on a transport thread, and the leader
    // will be sending this server a heartbeat in the meantime that needs the lock.
    return toLeader
        .readIndex(ReadIndexRequest.newBuilder().setRequesterId(node.config.selfId()).build())
        .thenCompose(
            response -> {
              if (!response.getSuccess()) {
                String hint = response.getLeaderHint().isEmpty() ? null : response.getLeaderHint();
                return CompletableFuture.<Long>failedFuture(new RaftNode.NotLeaderException(hint));
              }
              long index = response.getReadIndex();
              long deadline =
                  System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(FOLLOWER_READ_APPLY_TIMEOUT_MS);
              return awaitAppliedBy(index, deadline).thenApply(ignored -> index);
            });
  }

  CompletableFuture<byte[]> queryAnyRole(byte[] query) {
    return queryAnyRole(StateMachineRegistry.APPLICATION, query);
  }

  CompletableFuture<byte[]> queryAnyRole(String stateMachine, byte[] query) {
    StateMachine target;
    try {
      target = node.stateMachines.require(stateMachine);
    } catch (UnknownStateMachineException e) {
      return node.failedFuture(e);
    }
    boolean follower = node.state.asLeader() == null;
    return readIndexAnyRole()
        .thenApply(
            index -> {
              if (follower) node.metrics.followerReadServed();
              return target.read(query);
            });
  }

  /**
   * As {@link #awaitApplied}, but gives up at {@code deadlineNanos} with a {@link
   * FollowerReadException}: this server is too far behind to answer, another one can.
   */
  CompletableFuture<Void> awaitAppliedBy(long targetIndex, long deadlineNanos) {
    CompletableFuture<Void> reached = node.lastApplied.await(targetIndex);
    if (reached.isDone()) {
      return reached;
    }
    CompletableFuture<Void> done = new CompletableFuture<>();
    reached.whenComplete(
        (ignored, failure) -> {
          if (failure != null) {
            done.completeExceptionally(failure);
          } else {
            done.complete(null);
          }
        });
    try {
      ScheduledFuture<?> timeout =
          node.scheduler.schedule(
              () -> {
                node.lastApplied.forget(targetIndex, reached);
                done.completeExceptionally(
                    new RaftNode.FollowerReadException(
                        "this server has applied "
                            + node.lastApplied.get()
                            + " and the read needs "
                            + targetIndex
                            + "; it is too far behind"));
              },
              Math.max(0, deadlineNanos - System.nanoTime()),
              TimeUnit.NANOSECONDS);
      done.whenComplete((ignored, failure) -> timeout.cancel(false));
    } catch (java.util.concurrent.RejectedExecutionException shuttingDown) {
      done.completeExceptionally(
          new RaftNode.FollowerReadException("this server is shutting down"));
    }
    return done;
  }

  /**
   * A future that completes once this server's state machines hold the effect of every entry up to
   * {@code targetIndex}. Completed by the apply thread the moment it gets there; nobody polls.
   */
  CompletableFuture<Void> awaitApplied(long targetIndex) {
    return node.lastApplied.await(targetIndex);
  }

  int pendingReadCount() {
    node.lock.lock();
    try {
      return node.state.pendingReadCount();
    } finally {
      node.lock.unlock();
    }
  }
}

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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;

/** The applied index and the callers waiting for it: completed when reached, never polled. */
class AppliedIndexTest {

  @Test
  void aWaiterForAnIndexAlreadyAppliedIsDoneAtOnce() {
    AppliedIndex applied = new AppliedIndex(5);

    assertTrue(applied.await(5).isDone());
    assertTrue(applied.await(3).isDone());
    assertEquals(0, applied.waiting());
  }

  @Test
  void aWaiterIsCompletedWhenItsIndexIsReachedAndNotBefore() {
    AppliedIndex applied = new AppliedIndex(0);
    CompletableFuture<Void> atThree = applied.await(3);
    CompletableFuture<Void> atFive = applied.await(5);

    applied.advanceTo(2);
    assertFalse(atThree.isDone());

    applied.advanceTo(4);
    assertTrue(atThree.isDone());
    assertFalse(atFive.isDone(), "four is not five");
    assertEquals(1, applied.waiting());

    applied.advanceTo(5);
    assertTrue(atFive.isDone());
    assertEquals(0, applied.waiting());
  }

  @Test
  void oneAdvanceCompletesEveryWaiterAtOrBelowIt() {
    AppliedIndex applied = new AppliedIndex(0);
    CompletableFuture<Void> first = applied.await(7);
    CompletableFuture<Void> second = applied.await(7);
    CompletableFuture<Void> earlier = applied.await(2);

    applied.advanceTo(10);

    assertTrue(first.isDone() && second.isDone() && earlier.isDone());
    assertEquals(10, applied.get());
  }

  @Test
  void theIndexNeverMovesBack() {
    AppliedIndex applied = new AppliedIndex(8);
    CompletableFuture<Void> atNine = applied.await(9);

    applied.advanceTo(4);

    assertEquals(8, applied.get());
    assertFalse(atNine.isDone());
  }

  @Test
  void aForgottenWaiterIsNoLongerHeld() {
    AppliedIndex applied = new AppliedIndex(0);
    CompletableFuture<Void> gaveUp = applied.await(3);
    CompletableFuture<Void> stays = applied.await(3);

    applied.forget(3, gaveUp);

    assertEquals(1, applied.waiting());
    applied.advanceTo(3);
    assertFalse(gaveUp.isDone(), "forgotten, so nobody completes it any more");
    assertTrue(stays.isDone());
  }

  @Test
  void forgettingTheLastWaiterOfAnIndexOrOneThatIsNotThereLeavesTheOthers() {
    AppliedIndex applied = new AppliedIndex(0);
    CompletableFuture<Void> alone = applied.await(4);
    CompletableFuture<Void> other = applied.await(6);

    applied.forget(4, alone);
    applied.forget(5, new CompletableFuture<>());
    applied.forget(6, new CompletableFuture<>());

    assertEquals(1, applied.waiting());
    applied.advanceTo(6);
    assertTrue(other.isDone());
    assertFalse(alone.isDone());
  }

  @Test
  void closingFailsTheWaitersAndEveryLaterOne() {
    AppliedIndex applied = new AppliedIndex(1);
    CompletableFuture<Void> waiting = applied.await(2);
    RuntimeException reason = new IllegalStateException("going away");

    applied.close(reason);

    ExecutionException failed = assertThrows(ExecutionException.class, waiting::get);
    assertSame(reason, failed.getCause());
    assertEquals(0, applied.waiting(), "nothing is held for a server that went away");
    ExecutionException later = assertThrows(ExecutionException.class, () -> applied.await(3).get());
    assertSame(reason, later.getCause());
    assertTrue(applied.await(1).isDone(), "what is applied stays applied");
  }
}

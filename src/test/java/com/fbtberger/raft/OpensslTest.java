/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class OpensslTest {

  @Test
  void ciIsRecognisedFromTheUsualValues() {
    assertTrue(Openssl.inCi("true"));
    assertTrue(Openssl.inCi("1"));
  }

  @Test
  void noCiWhenTheVariableIsMissingEmptyOrFalse() {
    assertFalse(Openssl.inCi(null));
    assertFalse(Openssl.inCi(""));
    assertFalse(Openssl.inCi(" "));
    assertFalse(Openssl.inCi("false"));
    assertFalse(Openssl.inCi("FALSE"));
  }
}

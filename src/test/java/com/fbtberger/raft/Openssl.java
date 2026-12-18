/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Guard for the tests that make real certificates with the {@code openssl} command line.
 *
 * <p>On a developer machine without openssl such a test is skipped. In CI (environment variable
 * {@code CI} set, as GitHub Actions and most other CI systems do) it fails instead: a TLS test that
 * silently skips on the build server looks exactly like a TLS test that passed.
 */
public final class Openssl {

  private Openssl() {}

  /** Skips the calling test without openssl, or fails it if this runs in CI. */
  public static void requireOrSkipOutsideCi() {
    if (available()) {
      return;
    }
    if (inCi(System.getenv("CI"))) {
      fail("openssl not on PATH, and CI is set: the TLS tests must run on the build server");
    }
    assumeTrue(false, "openssl not on PATH — skipping");
  }

  static boolean inCi(String ciVariable) {
    return ciVariable != null && !ciVariable.isBlank() && !"false".equalsIgnoreCase(ciVariable);
  }

  /** Whether {@code openssl version} runs and exits with 0. */
  public static boolean available() {
    try {
      return new ProcessBuilder("openssl", "version")
              .redirectErrorStream(true)
              .redirectOutput(ProcessBuilder.Redirect.DISCARD)
              .start()
              .waitFor()
          == 0;
    } catch (java.io.IOException e) {
      return false;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }
}

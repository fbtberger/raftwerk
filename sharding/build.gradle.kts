/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

// ── fbtberger-raft-sharding ───────────────────────────────────────────────────
//
// Which Raft group holds a key (a user): the exchangeable ShardingStrategy, its factory and
// the default, rendezvous hashing. A separate, small artifact without dependencies because
// front-ends route by it and must not inherit the whole consensus library with its
// transports. Moved here from fbtberger-common on 1 December 2026.

plugins {
    `java-library`
}

group = "com.fbtberger"
version = "1.0.0"

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt())) }
}

repositories {
    mavenCentral()
}

dependencies {
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj.core)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.withType<JavaCompile>().configureEach { options.encoding = "UTF-8" }
tasks.test { useJUnitPlatform() }

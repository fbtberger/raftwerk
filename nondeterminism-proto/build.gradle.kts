/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

// ── fbtberger-raft-nondeterminism-proto ───────────────────────────────────────
//
// fbtberger/nondeterminism.proto on its own: the field options `resolve` and `sequence`
// that mark a command field as "to be issued by the Raft leader", and the messages of the
// value issuer. A separate, small artifact because a service's command .proto imports it:
// the module that compiles those commands (and every client that loads them) needs these
// descriptors, but must not inherit the whole consensus library with its transports.
// The value issuer itself is com.fbtberger.raft.nondeterminism in the main project.

plugins {
    `java-library`
    id("com.google.protobuf")
}

group = "com.fbtberger"
version = "1.0.0"

java {
    toolchain { languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt())) }
}

repositories {
    mavenCentral()
}

// Versions: ../gradle/libs.versions.toml (the root project's catalog).

dependencies {
    // `api`: the generated option classes extend protobuf's, and a consumer's generated
    // command classes reference them.
    api(libs.protobuf.java)
}

protobuf {
    protoc {
        artifact = libs.protoc.get().toString()
    }
}

tasks.withType<JavaCompile>().configureEach { options.encoding = "UTF-8" }

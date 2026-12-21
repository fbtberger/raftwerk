/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */

plugins {
    // java-library rather than java: the value issuer's API exposes the messages of
    // fbtberger-raft-nondeterminism-proto, so that one dependency is `api`.
    `java-library`
    jacoco
    alias(libs.plugins.protobuf)
    // Applied below only when Raftwerk is the root build (see "Fat jar").
    alias(libs.plugins.shadow) apply false
    // Mutation testing. jacoco above says a line ran; this says whether a test would have
    // noticed had the line been wrong.
    // Applied below only when Raftwerk is the root build (see "Mutation testing").
    alias(libs.plugins.pitest) apply false
    // Google Java Style, enforced: spotlessCheck is part of `check`, spotlessApply fixes it.
    alias(libs.plugins.spotless)
}

// ── Code style ────────────────────────────────────────────────────────────────
//
//   ./gradlew spotlessApply    rewrites the sources to Google Java Style
//   ./gradlew spotlessCheck    fails the build on any deviation (runs with `check`)
//
// google-java-format is pinned: Spotless otherwise picks the formatter by the JVM Gradle runs
// on (1.28.0 on 17, newer on 21+), and two versions do not always agree on the output. 1.28.0
// is the last one that still runs on JDK 17.
// Generated protobuf/gRPC code under build/ is not touched: the target is src/*/java only.
allprojects {
    apply(plugin = "com.diffplug.spotless")
    configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        java {
            target("src/*/java/**/*.java")
            googleJavaFormat(rootProject.libs.versions.google.java.format.get())
        }
    }
}

// ── Mutation testing ──────────────────────────────────────────────────────────
//
//   ./gradlew pitest
//
// Pointed at the classes that DECIDE and nothing else. RaftNode is 2530 lines of threads,
// timers and sockets: one mutant there means booting a cluster, and the timing-dependent
// suites (ChaosTest, the three-node ones) would report survivors that are really timeouts.
// What is left is the arithmetic the whole protocol rests on — who is a majority, what a
// configuration parses to, what the log does when it is truncated.
// The two numbers, with a floor under each (quality-baseline.json). See gradle/ratchet.gradle.kts
// for what a ratchet is and how to raise one. This repository carries its own copy of that
// script: kwatro's is in a different checkout, and a build must not reach outside its own.
apply(from = file("gradle/ratchet.gradle.kts"))

// Coverage is cheap once JaCoCo has run, so its floor is part of `check`.
tasks.named("check") { dependsOn("coverageRatchet") }

// Mutation testing only when Raftwerk is built on its own: builds that include Raftwerk
// (Raftzeit, the Aufwandserfassung, Raftspiel) never run it, and the PIT plugin still calls an API
// that Gradle 9 deprecates (Configuration.setVisible), which those builds treat as an error.
if (gradle.parent == null) {
    apply(plugin = "info.solidsoft.pitest")
    // The mutation floor is not part of `check`: a run takes minutes, so it is checked when asked.
    tasks.named("pitest") { finalizedBy("mutationRatchet") }
    configure<info.solidsoft.gradle.pitest.PitestPluginExtension> {
        // Plugin 1.19.0 (Gradle 9 ready: no ReportingExtension.getBaseDir) would bring a newer PIT
        // with more mutants; the PIT of before is pinned so that the ratchet's floor still means the same.
        pitestVersion.set(libs.versions.pit.core.get())
        junit5PluginVersion.set(libs.versions.pit.junit5.plugin.get())
        targetClasses.set(listOf(
            "com.fbtberger.raft.Quorum*",
            "com.fbtberger.raft.RaftConfig*",
            "com.fbtberger.raft.HealthCheck*",
            "com.fbtberger.raft.KeyValueStateMachine*",
            "com.fbtberger.raft.InMemoryStorage*",
            "com.fbtberger.raft.StorageMigration*",
            "com.fbtberger.raft.ElectionTiming*"
        ))
        targetTests.set(listOf(
            "com.fbtberger.raft.QuorumTest",
            "com.fbtberger.raft.RaftConfigOfTest",
            "com.fbtberger.raft.RaftConfigCopyTest",
            "com.fbtberger.raft.HealthCheckTest",
            "com.fbtberger.raft.KeyValueStateMachineTest",
            "com.fbtberger.raft.KeyValueStateMachineCowTest",
            "com.fbtberger.raft.InMemoryStorageContractTest",
            "com.fbtberger.raft.StorageMigrationTest",
            "com.fbtberger.raft.ElectionTimingTest"
        ))
        outputFormats.set(listOf("XML", "HTML"))
        timestampedReports.set(false)
        threads.set(2)
    }
}

group = "com.fbtberger"
version = "1.0.0"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(libs.versions.java.get().toInt()))
    }
}

repositories {
    mavenCentral()
}

// Versions: gradle/libs.versions.toml (version catalog), kept current by Dependabot.

dependencies {
    // Protocol Buffers
    implementation(libs.protobuf.java)
    // The value issuer's messages and field options (com.fbtberger.raft.nondeterminism.proto).
    api(project(":fbtberger-raft-nondeterminism-proto"))
    // Several Raft groups: which group holds a key. Small and dependency-free; see sharding/.
    api(project(":fbtberger-raft-sharding"))

    // gRPC
    implementation(libs.grpc.netty.shaded)
    implementation(libs.grpc.protobuf)
    implementation(libs.grpc.stub)
    compileOnly(libs.tomcat.annotations.api)

    // Berkeley DB
    implementation(libs.berkeley.je)

    // Spring IoC
    implementation(libs.spring.context)
    compileOnly(libs.spring.boot.autoconfigure)

    // Micrometer metrics
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.registry.prometheus)
    implementation(libs.micrometer.registry.jmx)

    // Netty (raw TCP transport)
    implementation(libs.netty.transport)
    implementation(libs.netty.handler)
    implementation(libs.netty.codec)

    // Hadoop RPC transport
    implementation(libs.hadoop.common) {
        exclude(group = "org.slf4j")
        exclude(group = "ch.qos.logback")
        exclude(group = "log4j")
        exclude(group = "org.apache.logging.log4j")
        exclude(group = "commons-logging")
        exclude(group = "org.eclipse.jetty")
        exclude(group = "org.apache.curator")
        exclude(group = "org.apache.zookeeper")
        exclude(group = "org.apache.avro")
        exclude(group = "com.sun.jersey")
        exclude(group = "javax.servlet")
    }

    // Keycloak access tokens on the client channel: JWT signature and claim checks.
    // Named explicitly although hadoop-common already brings it in, so that removing
    // the Hadoop transport one day cannot silently remove authorisation.
    implementation(libs.nimbus.jose.jwt)

    // Logging
    implementation(libs.slf4j.api)
    runtimeOnly(libs.logback.classic)

    // Test
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.spring.test)
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.bcpkix)
    testImplementation(libs.awaitility)
    // The value issuer tests (com.fbtberger.raft.nondeterminism) came from fbtberger-common with AssertJ.
    testImplementation(libs.assertj.core)
    // Visible to tests that assert on what a node logged: a refusal nobody can read is the
    // defect RefusedVoteSaysWhyTest exists for. At runtime this is already the backend.
    testImplementation(libs.logback.classic)
    testImplementation(libs.jmh.core)
    testAnnotationProcessor(libs.jmh.generator)
}

protobuf {
    protoc {
        artifact = libs.protoc.get().toString()
    }
    plugins {
        create("grpc") {
            artifact = libs.grpc.protoc.gen.get().toString()
        }
    }
    generateProtoTasks {
        all().forEach { task ->
            task.plugins {
                create("grpc")
            }
        }
    }
}

tasks.withType<Test> {
    useJUnitPlatform()
    // Build speed: the test classes are spread over several JVMs (half the cores, at least one).
    // Every cluster test picks its ports with ServerSocket(0) or runs in-process, so two JVMs
    // never fight over a port.
    maxParallelForks = (Runtime.getRuntime().availableProcessors() / 2).coerceAtLeast(1)
    finalizedBy(tasks.jacocoTestReport)
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        csv.required.set(true)
        xml.required.set(true)
    }

    // Measure what someone wrote, not what protoc emitted.
    //
    // Two thirds of this repository by line count is generated: 6287 of 9113 lines live in
    // com.fbtberger.raft.proto and com.fbtberger.raft.client.proto, almost all of it in the
    // message classes and their $Builder. Measured on 2026-08-30, the generated part sat at
    // 30.9 % and the hand-written part at 81.3 %, and the two together produced the 46 % that
    // used to be the headline number. That number moved with the size of the .proto files
    // rather than with the tests, which is the opposite of what a ratchet is for.
    //
    // Raising it would have meant tests for AppendEntriesRequest.newBuilder().setTerm(1) --
    // which tests protoc. The build already draws exactly this line for the mutation run a few
    // dozen lines above ("Pointed at the classes that DECIDE and nothing else"); coverage simply
    // had not been told.
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) { exclude("com/fbtberger/raft/**/proto/**", "com/fbtberger/raft/proto/**") }
        })
    )
}

tasks.jar {
    manifest {
        attributes["Main-Class"] = "com.fbtberger.raft.RaftServer"
        attributes["Bundle-License"] = "Apache-2.0"
    }
}

// Every jar this build produces carries the licence it is distributed under (Apache-2.0, §4).
allprojects {
    tasks.withType<Jar>().configureEach {
        from(rootProject.files("LICENSE", "NOTICE")) { into("META-INF") }
    }
}

// gRPC finds its transports, resolvers and load balancers through the ServiceLoader, and every
// grpc artifact ships its own META-INF/services/io.grpc.NameResolverProvider. Without an explicit
// merge, shadow keeps whichever copy it unpacked last: the fat jar ended up declaring only
// UdsNameResolverProvider, so every node built from it died at startup with
//
//   Address types of NameResolver 'unix' for 'localhost:9093' not supported by transport
//
// -- i.e. the `java -jar ...-all.jar` path in the README could not have worked. The plain jar and
// the tests are unaffected, which is why this survived: nothing that runs in CI goes through the
// shaded artifact.
//
// com.gradleup.shadow (the successor that runs on Gradle 9) excludes duplicate entries before
// mergeServiceFiles() sees them: without INCLUDE the jar again declared only the 'unix' resolver.
// INCLUDE is what the old plugin did; the merge then gets every copy of the service files.
//
// Only when Raftwerk is built on its own: the fat jar is its own deliverable (README, Docker), and
// builds that include Raftwerk (Raftzeit, the Aufwandserfassung, Raftspiel) never use it. Shadow
// 8.3 still calls an API that Gradle 9 deprecates, and those builds fail on any deprecation.
if (gradle.parent == null) {
    apply(plugin = "com.gradleup.shadow")
    tasks.named<com.github.jengelman.gradle.plugins.shadow.tasks.ShadowJar>("shadowJar") {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
        mergeServiceFiles()
    }
}

// ---------------------------------------------------------------------------
// JMH benchmarks (StorageBenchmark)
//
// Deliberately NOT wired into `build`. They take minutes and hammer the disk, and a benchmark
// that fails the build for being 8% slower on a loaded laptop just teaches people to ignore the
// build. They are a measuring instrument, not a gate.
//
// jmh-core and its annotation processor are already on the test classpath, so the benchmarks live
// in src/test/java and need no separate source set:
//
//   ./gradlew jmh
//   ./gradlew jmh -Pjmh.args="recoverFromAnExistingLog"
//   ./gradlew jmh -Pjmh.args="-p impl=wal -p batchSize=10"
// ---------------------------------------------------------------------------
tasks.register<JavaExec>("jmh") {
    group = "verification"
    description = "Runs the JMH storage benchmarks (minutes, not seconds — see StorageBenchmark)."
    dependsOn(tasks.testClasses)
    mainClass.set("org.openjdk.jmh.Main")
    classpath = sourceSets["test"].runtimeClasspath

    // Default to the storage benchmarks; -Pjmh.args overrides entirely.
    val extra = (project.findProperty("jmh.args") as String?) ?: "StorageBenchmark"
    args = extra.split(" ").filter { it.isNotBlank() }
}

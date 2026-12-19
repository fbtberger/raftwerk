/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

/**
 * Where the node's meters go: into the application's {@link PrometheusRegistry} when there is one
 * (Spring Boot actuator, so that /actuator/prometheus shows them), otherwise into a registry of the
 * node's own.
 */
class MeterRegistrySharingTest {

  @Test
  @DisplayName("With an application PrometheusRegistry, the node's meters go into it")
  void metersGoIntoTheApplicationsRegistry() {
    PrometheusRegistry application = new PrometheusRegistry();
    DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
    beans.registerSingleton("prometheusRegistry", application);

    PrometheusMeterRegistry meters =
        new RaftNodeConfiguration().meterRegistry(beans.getBeanProvider(PrometheusRegistry.class));
    meters.counter("raft.sharing.probe").increment();

    assertSame(application, meters.getPrometheusRegistry());
    assertTrue(meters.scrape().contains("raft_sharing_probe_total"));
  }

  @Test
  @DisplayName("Without one (RaftServer), the node keeps a registry of its own")
  void withoutOneTheNodeHasItsOwn() {
    PrometheusMeterRegistry meters =
        new RaftNodeConfiguration()
            .meterRegistry(
                new DefaultListableBeanFactory().getBeanProvider(PrometheusRegistry.class));
    meters.counter("raft.own.probe").increment();

    assertNotNull(meters.getPrometheusRegistry());
    assertTrue(meters.scrape().contains("raft_own_probe_total"));
  }
}

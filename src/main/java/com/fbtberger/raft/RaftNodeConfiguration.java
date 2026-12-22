/*
 * Copyright 2026 fbtBerger Technology
 * SPDX-License-Identifier: Apache-2.0
 */
package com.fbtberger.raft;

import com.fbtberger.raft.auth.ClientAuthInterceptor;
import com.fbtberger.raft.auth.KeycloakTokenVerifier;
import com.fbtberger.raft.auth.TokenVerifier;
import com.fbtberger.raft.transport.GrpcTransportFactory;
import com.fbtberger.raft.transport.GrpcTransportServer;
import com.fbtberger.raft.transport.RaftTransportFactory;
import com.fbtberger.raft.transport.RaftTransportServer;
import com.fbtberger.raft.transport.TimeoutTransport;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.grpc.ServerInterceptors;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.jmx.JmxConfig;
import io.micrometer.jmx.JmxMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring IoC configuration for a single Raft node.
 *
 * <p>All wiring is done here via {@link Bean @Bean} factory methods, keeping every Raft class
 * itself free of Spring annotations (no {@code @Component}, no {@code @Autowired} in production
 * code). This follows the pure Inversion- of-Control style: dependencies are pushed in from the
 * outside rather than pulled by the objects that need them.
 *
 * <p>Bootstrap: set the system property {@code raft.config.path} to the path of a node's {@code
 * .properties} file, then create an {@link
 * org.springframework.context.annotation.AnnotationConfigApplicationContext} with this class.
 * {@link RaftServer} does exactly that.
 *
 * <h2>Bean lifecycle</h2>
 *
 * <ul>
 *   <li>{@link RaftConfig} is loaded first; every other bean depends on it.
 *   <li>{@link RaftStorage} (the segmented WAL unless configured otherwise) is opened next and
 *       registered with {@code destroyMethod = "close"} so Spring flushes and closes it when the
 *       context is shut down.
 *   <li>{@link RaftNode} is constructed after storage and state machine are ready, and is shut down
 *       ({@code destroyMethod = "shutdown"}) before storage is closed, ensuring no in-flight writes
 *       are lost.
 *   <li>The transport {@link RaftTransportServer} is started as a bean so it's ready to accept peer
 *       RPCs before {@link RaftNode#start()} arms the election timer.
 * </ul>
 *
 * <p>Note: {@link RaftNode#start()} is intentionally <em>not</em> called here — it is called by
 * {@link RaftServer} after the transport server is confirmed running, maintaining the same explicit
 * start sequence as before Spring was introduced.
 */
@Configuration
public class RaftNodeConfiguration {

  @Bean
  public RaftConfig raftConfig(@Value("${raft.config.path}") String configPath) throws IOException {
    return RaftConfig.load(Path.of(configPath));
  }

  /**
   * The storage backend. {@code raft.storage.type} = {@code wal} (default) | {@code bdb} | {@code
   * memory}.
   *
   * <p>Was a hard-coded {@code new BerkeleyDbStorage(...)} once; now it is a property. The default
   * is the segmented WAL (see {@link RaftStorageFactory} for the history and the benchmarks).
   * Selecting a backend migrates from the other one first if that one's log is further ahead — the
   * on-disk log plus the latest snapshot ARE the persistence, so a backend swap without a migration
   * is data loss dressed up as a config change.
   */
  @Bean(destroyMethod = "close")
  public RaftStorage raftStorage(
      RaftConfig config, @Value("${raft.storage.type:wal}") String storageType) {
    return RaftStorageFactory.open(storageType, config.dataDir());
  }

  @Bean
  @ConditionalOnMissingBean(StateMachine.class)
  public StateMachine stateMachine() {
    return new KeyValueStateMachine();
  }

  @Bean
  @ConditionalOnMissingBean(RaftTransportFactory.class)
  public RaftTransportFactory transportFactory(RaftConfig config) {
    RaftTransportFactory base = new GrpcTransportFactory(config.tlsConfig());
    return address -> new TimeoutTransport(base.connect(address), config.rpcTimeouts());
  }

  /**
   * The node's Prometheus registry. Inside a Spring Boot application with the actuator (Raftzeit's
   * calendar server), the meters go into the application's own {@link PrometheusRegistry}, the one
   * {@code /actuator/prometheus} reads: with a registry of its own the endpoint answered 200 with
   * an empty body, because Boot backs off from its PrometheusMeterRegistry when this bean is there
   * (found by Raftzeit's end-to-end tests, 2026-12-19). A node without the actuator (RaftServer)
   * gets a registry of its own, as before; the metrics port serves it either way.
   */
  @Bean
  public PrometheusMeterRegistry meterRegistry(ObjectProvider<PrometheusRegistry> registry) {
    return new PrometheusMeterRegistry(
        PrometheusConfig.DEFAULT,
        registry.getIfAvailable(PrometheusRegistry::new),
        io.micrometer.core.instrument.Clock.SYSTEM);
  }

  @Bean(destroyMethod = "close")
  public JmxMeterRegistry jmxMeterRegistry() {
    return new JmxMeterRegistry(JmxConfig.DEFAULT, io.micrometer.core.instrument.Clock.SYSTEM);
  }

  @Bean
  public RaftMetrics raftMetrics(
      PrometheusMeterRegistry promRegistry, JmxMeterRegistry jmxRegistry, RaftConfig config) {
    CompositeMeterRegistry composite = new CompositeMeterRegistry();
    composite.add(promRegistry);
    composite.add(jmxRegistry);
    RaftMetrics metrics = new RaftMetrics(composite, config.selfId());
    if (config.tlsConfig().enabled()) {
      try {
        metrics.registerTlsGauges(config.tlsConfig().material());
      } catch (javax.net.ssl.SSLException e) {
        throw new IllegalStateException(e.getMessage(), e);
      }
    }
    return metrics;
  }

  @Bean(destroyMethod = "shutdown")
  public RaftNode raftNode(
      RaftConfig config,
      RaftStorage storage,
      StateMachine stateMachine,
      org.springframework.beans.factory.ObjectProvider<StateMachineRegistration> registrations,
      org.springframework.beans.factory.ObjectProvider<StateMachineProvider> providers,
      RaftTransportFactory transportFactory,
      RaftMetrics metrics,
      org.springframework.beans.factory.ObjectProvider<MonotonicClock> clock) {
    // The one StateMachine bean is the application's. Every StateMachineRegistration
    // bean adds a named state machine beside it, with a domain of its own.
    // StateMachineProvider beans add the catalog, which attaches state machines of
    // their types while the cluster runs. Without one there is no catalog, and the
    // node is what it was before catalogs existed.
    List<StateMachineProvider> providerList = providers.orderedStream().toList();
    StateMachineRegistry stateMachines =
        providerList.isEmpty()
            ? StateMachineRegistry.of(stateMachine, registrations.orderedStream().toList())
            : StateMachineRegistry.of(
                stateMachine, registrations.orderedStream().toList(), providerList);
    stateMachines.catalog().ifPresent(metrics::registerCatalogGauges);
    // A MonotonicClock bean replaces the system clock (tests); there is none in production.
    return new RaftNode(
        config,
        storage,
        stateMachines,
        transportFactory,
        metrics,
        clock.getIfAvailable(MonotonicClock::system),
        new java.util.Random());
  }

  @Bean
  public RaftNodeMXBean raftNodeMBean(RaftNode raftNode, RaftStorage storage) {
    RaftNodeMBean mbean = new RaftNodeMBean(raftNode, storage);
    try {
      var server = java.lang.management.ManagementFactory.getPlatformMBeanServer();
      var name = new javax.management.ObjectName("com.fbtberger.raft:type=RaftNode");
      // Replace, do not fail. The name is a constant and nothing unregisters it when the
      // context closes, so a SECOND context in the same JVM used to die on
      // InstanceAlreadyExistsException -- and take the whole node with it, because this
      // throws. That is a restart in the same process, and it is also why this class could
      // not be tested at all: the second test to boot a context hit it.
      //
      // The name is left as it is on purpose: it is what a JMX console is pointed at, so
      // adding the node id here would be a change to something outside this repository.
      if (server.isRegistered(name)) server.unregisterMBean(name);
      server.registerMBean(mbean, name);
    } catch (Exception e) {
      throw new RuntimeException("failed to register RaftNode MBean", e);
    }
    return mbean;
  }

  @Bean
  public RaftClientGrpcService raftClientGrpcService(RaftNode raftNode) {
    return new RaftClientGrpcService(raftNode);
  }

  /**
   * How a bearer token becomes a caller. Keycloak by default; a deployment with another identity
   * provider declares its own {@link TokenVerifier} bean and this one steps aside. With
   * authorisation switched off nothing ever asks it, and it refuses if something does.
   */
  @Bean
  @ConditionalOnMissingBean(TokenVerifier.class)
  public TokenVerifier tokenVerifier(RaftConfig config) {
    if (!config.clientAuthConfig().enabled()) {
      return token -> {
        throw new TokenVerifier.InvalidTokenException("client authorisation is not configured");
      };
    }
    return new KeycloakTokenVerifier(config.clientAuthConfig());
  }

  @Bean
  public ClientAuthInterceptor clientAuthInterceptor(
      TokenVerifier verifier, RaftConfig config, RaftMetrics metrics) {
    return new ClientAuthInterceptor(verifier, config.clientAuthConfig(), metrics);
  }

  @Bean(destroyMethod = "close")
  public RaftTransportServer raftTransportServer(
      RaftConfig config,
      RaftNode raftNode,
      RaftClientGrpcService clientService,
      ClientAuthInterceptor clientAuth)
      throws Exception {
    // The interceptor wraps the client service only. The peer service on the same port
    // authenticates by certificate and must not be asked for a Keycloak token.
    //
    // One constructor for plaintext and TLS alike. The TLS branch used to build the
    // server without the client service, so a node with tls.enabled=true answered its
    // peers and no client.
    GrpcTransportServer server =
        new GrpcTransportServer(
            config.selfPort(),
            raftNode.peerRpcHandler(),
            config.tlsConfig(),
            List.of(ServerInterceptors.intercept(clientService, clientAuth)));
    server.start();
    ClientAuthInterceptor.logStartup(config.clientAuthConfig(), config.tlsConfig().enabled());
    return server;
  }

  @Bean
  public HealthCheck healthCheck(RaftNode raftNode, RaftStorage storage) {
    return new HealthCheck(raftNode, storage);
  }

  @Bean(destroyMethod = "stop")
  public MetricsHttpServer metricsHttpServer(
      PrometheusMeterRegistry registry, RaftConfig config, HealthCheck healthCheck)
      throws Exception {
    if (config.metricsPort() <= 0) {
      return null;
    }
    HttpServer server;
    if (config.tlsConfig().enabled()) {
      // Change 78: same node identity as the peer transport (TlsConfig.buildJdkSslContext
      // reuses the same PEM cert/key), so the metrics/health endpoint speaks HTTPS too.
      HttpsServer httpsServer = HttpsServer.create(new InetSocketAddress(config.metricsPort()), 0);
      httpsServer.setHttpsConfigurator(
          new HttpsConfigurator(config.tlsConfig().buildJdkSslContext()));
      server = httpsServer;
    } else {
      server = HttpServer.create(new InetSocketAddress(config.metricsPort()), 0);
    }
    server.createContext(
        "/metrics",
        exchange -> {
          String scrape = registry.scrape();
          byte[] body = scrape.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
          exchange.sendResponseHeaders(200, body.length);
          try (OutputStream os = exchange.getResponseBody()) {
            os.write(body);
          }
        });
    server.createContext(
        "/health",
        exchange -> {
          HealthCheck.Status status = healthCheck.liveness();
          respondJson(exchange, status);
        });
    server.createContext(
        "/ready",
        exchange -> {
          HealthCheck.Status status = healthCheck.readiness();
          respondJson(exchange, status);
        });
    server.start();
    return new MetricsHttpServer(server);
  }

  private static void respondJson(
      com.sun.net.httpserver.HttpExchange exchange, HealthCheck.Status status) throws IOException {
    byte[] body = status.toJson().getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(status.ok() ? 200 : 503, body.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(body);
    }
  }
}

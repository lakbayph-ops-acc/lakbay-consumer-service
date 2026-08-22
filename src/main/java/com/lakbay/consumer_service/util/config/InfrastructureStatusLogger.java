package com.lakbay.consumer_service.util.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
@RequiredArgsConstructor
public class InfrastructureStatusLogger {

    private static final int MAX_ATTEMPTS = 8;
    private static final long INITIAL_BACKOFF_MS = 1_000L;
    private static final long MAX_BACKOFF_MS = 8_000L;
    private static final int KAFKA_PROBE_TIMEOUT_SECONDS = 5;

    private final ObjectProvider<RedisConnectionFactory> redisConnectionFactory;
    private final ObjectProvider<RedisProperties> redisProperties;
    private final KafkaProperties kafkaProperties;
    private final AtomicBoolean probing = new AtomicBoolean(false);

    @Order(Ordered.HIGHEST_PRECEDENCE)
    @EventListener(ApplicationReadyEvent.class)
    public void logConnectionStatus() {
        triggerProbe();
    }

    public void triggerProbe() {
        if (!probing.compareAndSet(false, true)) {
            return;
        }
        Thread.ofVirtual().name("infra-probe").start(() -> {
            try {
                probeRedis();
                probeKafka();
            } finally {
                probing.set(false);
            }
        });
    }

    private void probeRedis() {
        RedisConnectionFactory factory = redisConnectionFactory.getIfAvailable();
        RedisProperties props = redisProperties.getIfAvailable();
        if (factory == null) {
            log.warn("Redis probe skipped (no connection factory)");
            return;
        }
        String host = props != null ? props.getHost() : "?";
        int port = props != null ? props.getPort() : -1;
        long backoffMs = INITIAL_BACKOFF_MS;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try (RedisConnection connection = factory.getConnection()) {
                connection.ping();
                log.info("Redis connected host={} port={}", host, port);
                return;
            } catch (Exception e) {
                log.warn(
                        "Redis unavailable host={} port={} attempt={}/{}: {}",
                        host, port, attempt, MAX_ATTEMPTS, e.toString());
                if (attempt < MAX_ATTEMPTS && !sleep(backoffMs)) {
                    return;
                }
                backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
            }
        }
    }

    private void probeKafka() {
        String bootstrap = String.join(",", kafkaProperties.getBootstrapServers());
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildAdminProperties(null));
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, KAFKA_PROBE_TIMEOUT_SECONDS * 1_000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, KAFKA_PROBE_TIMEOUT_SECONDS * 1_000);
        props.put(
                AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG,
                KAFKA_PROBE_TIMEOUT_SECONDS * 1_000L);

        long backoffMs = INITIAL_BACKOFF_MS;
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try (AdminClient admin = AdminClient.create(props)) {
                DescribeClusterResult cluster = admin.describeCluster();
                String clusterId =
                        cluster.clusterId().get(KAFKA_PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                int brokers =
                        cluster.nodes().get(KAFKA_PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS).size();
                log.info(
                        "Kafka connected bootstrap={} clusterId={} brokers={}",
                        bootstrap, clusterId, brokers);
                return;
            } catch (Exception e) {
                log.warn(
                        "Kafka unavailable bootstrap={} attempt={}/{}: {}",
                        bootstrap, attempt, MAX_ATTEMPTS, e.toString());
                if (attempt < MAX_ATTEMPTS && !sleep(backoffMs)) {
                    return;
                }
                backoffMs = Math.min(backoffMs * 2, MAX_BACKOFF_MS);
            }
        }
    }

    private boolean sleep(long backoffMs) {
        try {
            Thread.sleep(backoffMs);
            return true;
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}

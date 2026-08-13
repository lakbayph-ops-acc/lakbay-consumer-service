package com.lakbay.consumer_service.util.config;

import com.lakbay.consumer_service.dto.event.OriginConnectionCacheEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    /**
     * IMPORTANT — FUTURE DLQ (dead-letter queue):
     * ---------------------------------------------------------------------------
     * Today: FixedBackOff retries (3 attempts, 1s apart) then log + skip (offset advances).
     * Poison / permanently failing records are NOT published anywhere — they are only logged.
     *
     * When enabling a DLQ, do all of the following in one change:
     * 1. Add a KafkaTemplate (or DeadLetterPublishingRecoverer) and a dedicated DLQ topic
     *    per env (e.g. lakbay.origin-connection.cache.dlq[.uat|.prod]).
     * 2. Replace the recoverer below with DeadLetterPublishingRecoverer so exhausted
     *    retries publish the original record (+ exception headers) to the DLQ.
     * 3. Align topic ACLs / Railway Kafka config; document the DLQ topic next to
     *    LAKBAY_ORIGIN_CONNECTION_CACHE_TOPIC on API + consumer.
     * 4. Add a DLQ consumer or ops runbook (replay / discard) before relying on this in prod.
     * Do not half-enable DLQ (recoverer without topic/ops) — failed messages will pile up unseen.
     * ---------------------------------------------------------------------------
     */
    private static final long RETRY_INTERVAL_MS = 1_000L;
    private static final long RETRY_MAX_ATTEMPTS = 3L;

    @Bean
    public ConsumerFactory<String, OriginConnectionCacheEvent> originConnectionCacheConsumerFactory(
            KafkaProperties kafkaProperties) {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        // Programmatic JsonDeserializer config — strip spring.json.* to avoid "not both" conflict.
        props.keySet().removeIf(key -> key != null && key.startsWith("spring.json."));
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        JsonDeserializer<OriginConnectionCacheEvent> valueDeserializer =
                new JsonDeserializer<>(OriginConnectionCacheEvent.class);
        valueDeserializer.ignoreTypeHeaders();
        valueDeserializer.addTrustedPackages("*");

        return new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), valueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OriginConnectionCacheEvent>
            originConnectionCacheKafkaListenerContainerFactory(
                    ConsumerFactory<String, OriginConnectionCacheEvent>
                            originConnectionCacheConsumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, OriginConnectionCacheEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(originConnectionCacheConsumerFactory);
        factory.setCommonErrorHandler(originConnectionCacheErrorHandler());
        return factory;
    }

    private DefaultErrorHandler originConnectionCacheErrorHandler() {
        // After retries exhausted: log and skip. See class-level IMPORTANT FUTURE DLQ note.
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, exception) -> log.error(
                        "Origin-connection cache consume failed after retries; skipping. topic={} partition={} offset={}",
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        exception),
                new FixedBackOff(RETRY_INTERVAL_MS, RETRY_MAX_ATTEMPTS));
        return errorHandler;
    }
}

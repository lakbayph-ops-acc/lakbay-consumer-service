package com.lakbay.consumer_service.util.config;

import com.lakbay.consumer_service.dto.event.OriginConnectionCacheEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConsumerConfig {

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
        return factory;
    }
}

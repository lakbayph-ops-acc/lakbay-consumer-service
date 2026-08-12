package com.lakbay.consumer_service.service.impl;

import com.lakbay.consumer_service.dto.event.OriginConnectionCacheEvent;
import com.lakbay.consumer_service.properties.OriginConnectionCacheProperties;
import com.lakbay.consumer_service.service.OriginConnectionCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class OriginConnectionCacheEventConsumerImpl {

    private final OriginConnectionCacheService cacheService;
    private final OriginConnectionCacheProperties cacheProperties;

    @KafkaListener(
            topics = "#{@originConnectionCacheProperties.kafkaTopic}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "originConnectionCacheKafkaListenerContainerFactory")
    public void consume(OriginConnectionCacheEvent event) {
        if (event == null || event.cacheKey() == null || event.cacheKey().isBlank()) {
            log.warn("Skipping invalid OriginConnectionCacheEvent");
            return;
        }
        long ttl = event.ttlSeconds() > 0 ? event.ttlSeconds() : cacheProperties.getTtlSeconds();
        cacheService.put(event.cacheKey(), event.origins(), ttl);
        log.info(
                "Warmed Redis key={} origins={} ttlSeconds={}",
                event.cacheKey(),
                event.origins() == null ? 0 : event.origins().size(),
                ttl);
    }
}

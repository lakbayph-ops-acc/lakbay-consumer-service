package com.lakbay.consumer_service.dto.event;

import com.lakbay.consumer_service.dto.OriginCommuteOption;

import java.util.List;

/**
 * Kafka payload from lakbay-api after an origin-connection cache miss.
 * Consumer writes {@code origins} to Redis under {@code cacheKey}.
 */
public record OriginConnectionCacheEvent(
        String cacheKey,
        String destinationName,
        int limit,
        long ttlSeconds,
        List<OriginCommuteOption> origins
) {
}

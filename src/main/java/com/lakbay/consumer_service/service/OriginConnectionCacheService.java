package com.lakbay.consumer_service.service;

import com.lakbay.consumer_service.dto.OriginCommuteOption;

import java.util.List;

/**
 * Redis write side for origin→destination connection cache (owned by this consumer).
 */
public interface OriginConnectionCacheService {

    void put(String cacheKey, List<OriginCommuteOption> origins, long ttlSeconds);
}

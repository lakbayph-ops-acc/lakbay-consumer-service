package com.lakbay.consumer_service.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.lakbay.consumer_service.dto.OriginCommuteOption;
import com.lakbay.consumer_service.service.OriginConnectionCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OriginConnectionCacheServiceImpl implements OriginConnectionCacheService {

    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    @Override
    public void put(String cacheKey, List<OriginCommuteOption> origins, long ttlSeconds) {
        try {
            String json = objectMapper.writeValueAsString(origins == null ? List.of() : origins);
            stringRedisTemplate.opsForValue().set(cacheKey, json, Duration.ofSeconds(ttlSeconds));
            log.debug("Redis SET key={} ttlSeconds={}", cacheKey, ttlSeconds);
        } catch (Exception e) {
            log.warn("Redis write failed for key={}: {}", cacheKey, e.toString());
            throw new IllegalStateException("Failed to warm origin-connection cache", e);
        }
    }
}

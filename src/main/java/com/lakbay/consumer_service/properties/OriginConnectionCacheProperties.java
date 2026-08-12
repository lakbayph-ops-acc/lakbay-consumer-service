package com.lakbay.consumer_service.properties;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * Cache-warm settings aligned with lakbay-api {@code lakbay.cache.origin-connection.*}.
 */
@Setter
@Getter
@Configuration
@ConfigurationProperties(prefix = "lakbay.cache.origin-connection")
public class OriginConnectionCacheProperties {

    private String keyPrefix = "origin-to-dest";
    private long ttlSeconds = 86_400L;
    private String kafkaTopic = "lakbay.origin-connection.cache";
}

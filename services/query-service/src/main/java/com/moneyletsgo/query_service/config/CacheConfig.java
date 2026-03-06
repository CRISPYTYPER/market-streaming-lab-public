package com.moneyletsgo.query_service.config;

import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.interceptor.KeyGenerator;
import org.springframework.cache.interceptor.SimpleKeyGenerator;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.serializer.GenericJacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableCaching
public class CacheConfig {

    @Bean
    public RedisCacheConfiguration redisCacheConfiguration() {
        return RedisCacheConfiguration.defaultCacheConfig()
                .serializeKeysWith(
                        RedisSerializationContext.SerializationPair.fromSerializer(
                                RedisSerializer.string()
                        )
                )
                .serializeValuesWith(
                        RedisSerializationContext.SerializationPair.fromSerializer(
                                RedisSerializer.json()
                        )
                )
                .entryTtl(Duration.ofSeconds(10)) // 캐시가 영원히 남아 있지 않고 일정 시간 뒤 자동 만료됨.
                .disableCachingNullValues(); // 조회 결과가 null일 때 그 null 자체를 캐시에 저장하지 않게 한다.
    }

    @Bean
    public RedisCacheManager redisCacheManager(
            RedisConnectionFactory connectionFactory,
            RedisCacheConfiguration defaultCacheConfiguration
    ) {
        Map<String, RedisCacheConfiguration> cacheConfigurations = new HashMap<>();

        // TTL은 캐시별로 다르게 설정하는게 이상적.
        cacheConfigurations.put(
                "latestMetrics",
                defaultCacheConfiguration.entryTtl(Duration.ofSeconds(5))
        );

        cacheConfigurations.put(
                "metricRanges",
                defaultCacheConfiguration.entryTtl(Duration.ofSeconds(30))
        );

        cacheConfigurations.put(
                "alertLogs",
                defaultCacheConfiguration.entryTtl(Duration.ofSeconds(20))
        );

        return RedisCacheManager.builder(connectionFactory)
                .cacheDefaults(defaultCacheConfiguration)
                .withInitialCacheConfigurations(cacheConfigurations)
                .build();
    }

    @Bean
    public KeyGenerator keyGenerator() {
        return new SimpleKeyGenerator();
    }
}

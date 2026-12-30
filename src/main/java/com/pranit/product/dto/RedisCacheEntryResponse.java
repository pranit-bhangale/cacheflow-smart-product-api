package com.pranit.product.dto;

public record RedisCacheEntryResponse(
        String key,
        String cacheName,
        Object value,
        Long ttlSeconds
) {
}
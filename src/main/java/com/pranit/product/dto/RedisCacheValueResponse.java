package com.pranit.product.dto;

public record RedisCacheValueResponse(
        String key,
        Object value,
        Long ttlSeconds
) {
}

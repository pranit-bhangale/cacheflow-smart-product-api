package com.pranit.product.service;

import com.pranit.product.dto.RedisCacheEntryResponse;
import com.pranit.product.dto.RedisCacheStatsResponse;
import com.pranit.product.dto.RedisCacheValueResponse;
import com.pranit.product.wrapper.PageResponse;

import java.util.List;

public interface RedisMonitoringService {

    PageResponse<String> getAllCacheKeys(int page, int size);

    PageResponse<RedisCacheEntryResponse> getAllCacheEntries(int page, int size);

    RedisCacheValueResponse getCacheValue(String key);

    Long getCacheTTL(String key);

    List<RedisCacheStatsResponse> getCacheStats();
}
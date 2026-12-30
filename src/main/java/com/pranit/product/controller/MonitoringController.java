package com.pranit.product.controller;

import com.pranit.product.aop.annotation.RateLimit;
import com.pranit.product.dto.RedisCacheEntryResponse;
import com.pranit.product.dto.RedisCacheStatsResponse;
import com.pranit.product.dto.RedisCacheValueResponse;
import com.pranit.product.factory.ApiResponseFactory;
import com.pranit.product.service.RedisMonitoringService;
import com.pranit.product.wrapper.ApiResponse;
import com.pranit.product.wrapper.PageResponse;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/monitoring/redis")
@RequiredArgsConstructor
@Validated
public class MonitoringController {

    private final RedisMonitoringService service;
    private final ApiResponseFactory factory;

    @GetMapping("/keys")
    @RateLimit(
            name = "redis-mon-keys",
            limit = 10,
            window = 60,
            cooldown = 30,
            key = RateLimit.KeyType.IP,
            failOpen = false)
    public ResponseEntity<ApiResponse<PageResponse<String>>> getKeys(
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size
    ) {
        return ResponseEntity.ok(factory.success("Cache keys fetched successfully", this.service.getAllCacheKeys(page, size)));
    }

    @GetMapping("/entries")
    public ResponseEntity<ApiResponse<PageResponse<RedisCacheEntryResponse>>> getEntries(
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size
    ) {
        return ResponseEntity.ok(factory.success("Cache entries fetched successfully", this.service.getAllCacheEntries(page, size)));
    }

    @GetMapping("/value")
    public ResponseEntity<ApiResponse<RedisCacheValueResponse>> getValue(@RequestParam @NotBlank String key) {
        return ResponseEntity.ok(factory.success("Cache value fetched successfully", this.service.getCacheValue(key)));
    }

    @GetMapping("/ttl")
    @RateLimit(
            name = "redis-mon-ttl",
            limit = 3,
            window = 10,
            cooldown = 5,
            key = RateLimit.KeyType.IP,
            failOpen = false
    )
    public ResponseEntity<ApiResponse<Long>> getTTL(@RequestParam @NotBlank String key) {
        return ResponseEntity.ok(factory.success("Cache TTL fetched successfully", this.service.getCacheTTL(key)));
    }

    @GetMapping("/stats")
    @RateLimit(
            name = "redis-mon-stats",
            limit = 20,
            window = 60,
            cooldown = 30,
            key = RateLimit.KeyType.IP,
            failOpen = false
    )
    public ResponseEntity<ApiResponse<List<RedisCacheStatsResponse>>> getStats() {
        return ResponseEntity.ok(factory.success("Cache statistics fetched successfully", this.service.getCacheStats()));
    }
}

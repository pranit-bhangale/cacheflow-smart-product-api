# CacheFlow Redis Showcase — Load Test Report

- **Generated:** 2026-12-30 12:34:17
- **Target:** `http://localhost:8080`
- **Sample Cache Key:** `v1:products::62c7e1c4-930b-647b-873c-9a4d1708218b`

## Before vs After Cache Showcase (First Time vs Again)

| Endpoint | First Time (Cold) | Again (Warm) | Saved | % Faster | Speedup |
| --- | --- | --- | --- | --- | --- |
| `GET /api/v1/products?page=0&size=20` | 267.01 ms (srv: 238 ms) | 19.88 ms (srv: 4 ms) | 247.13 ms | 92.6% | **13.43x** |
| `GET /api/v1/products/62c7e1c4-930b-647b-873c-9a4d1708218b` | 26.93 ms (srv: 14 ms) | 14.06 ms (srv: 2 ms) | 12.87 ms | 47.8% | **1.92x** |
| `GET /api/v1/monitoring/redis/entries?page=0&size=10` | 24.69 ms (srv: 11 ms) | 19.23 ms (srv: 7 ms) | 5.46 ms | 22.1% | **1.28x** |
| `GET /api/v1/monitoring/redis/value` | 16.77 ms (srv: 3 ms) | 14.98 ms (srv: 3 ms) | 1.79 ms | 10.7% | **1.12x** |

---

## Executive Summary

| Suite | Endpoint | Requests | Throughput | p95 Latency | Result |
| --- | --- | --- | --- | --- | --- |
| **Product** | `GET /api/v1/products?page=0&size=20` | 50 | 547.4 req/s | 7.93 ms | Cold->Warm: **13.43x** (92.6% faster) |
| **Product** | `GET /api/v1/products/{id}` | 50 | 734.01 req/s | 5.25 ms | Cold->Warm: **1.92x** |
| **Monitoring** | `GET /api/v1/monitoring/redis/entries` | 10 | 249.58 req/s | 11.16 ms | Non-rate-limited |
| **Monitoring** | `GET /api/v1/monitoring/redis/value` | 2 | - | 14.98 ms | 1st: 16.77 ms, 2nd: 14.98 ms |
| **Monitoring** | `GET /api/v1/monitoring/redis/ttl` | 6 | - | - | Allowed: **3**, Blocked (429): **3** |
| **Monitoring** | `GET /api/v1/monitoring/redis/keys` | 12 | - | - | Allowed: **10**, Blocked (429): **2** |
| **Monitoring** | `GET /api/v1/monitoring/redis/stats` | 5 | - | - | Allowed: **5**, Blocked (429): **0** |

---

## 1. Product API Load Test (Redis Caching)

### 1.1 Product List (`GET /api/v1/products?page=0&size=20`)

| Phase | HTTP Status | Client Total (ms) | Server `latencyMs` |
| --- | --- | --- | --- |
| First time (Cold - DB) | HTTP 200 | 267.01 | 238 |
| Again (Warm - Redis) | HTTP 200 | 19.88 | 4 |
| **Difference** | - | **-247.13 ms (92.6% faster)** | **13.43x speedup** |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | 50 / 10 |
| Duration | 0.09 s |
| Throughput | **547.4 req/s** |
| Min / Avg / Max | 3.2 / 5.97 / 8.92 ms |
| p50 / p95 / p99 | 5.91 / 7.93 / 8.92 ms |

| Status | Count |
| --- | --- |
| HTTP 200 | 50 |

### 1.2 Single Product (`GET /api/v1/products/62c7e1c4-930b-647b-873c-9a4d1708218b`)

| Phase | HTTP Status | Client Total (ms) | Server `latencyMs` |
| --- | --- | --- | --- |
| First time (Cold - DB) | HTTP 200 | 26.93 | 14 |
| Again (Warm - Redis) | HTTP 200 | 14.06 | 2 |
| **Difference** | - | **-12.87 ms (47.8% faster)** | **1.92x speedup** |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | 50 / 10 |
| Duration | 0.07 s |
| Throughput | **734.01 req/s** |
| Min / Avg / Max | 2.89 / 4.05 / 5.88 ms |
| p50 / p95 / p99 | 3.97 / 5.25 / 5.88 ms |

| Status | Count |
| --- | --- |
| HTTP 200 | 50 |

---

## 2. Monitoring API Load Test (Inspection, Cache Stats Delta & Rate Limiting)

### 2.1 Redis Cache Statistics (Before vs After Test)

| Cache | Hits (Before -> After) | Misses (Before -> After) | Puts (Before -> After) | Deletes | Hit Rate |
| --- | --- | --- | --- | --- | --- |
| `productPages` | 0 -> **51** (+51) | 0 -> **1** (+1) | 0 -> **1** (+1) | 0 | **98.08%** |
| `products` | 0 -> **51** (+51) | 0 -> **1** (+1) | 0 -> **1** (+1) | 0 | **98.08%** |

### 2.2 Entries Endpoint (`GET /api/v1/monitoring/redis/entries?page=0&size=10`)

| Phase | HTTP Status | Client Total (ms) | Server `latencyMs` |
| --- | --- | --- | --- |
| First time | HTTP 200 | 24.69 | 11 |
| Again | HTTP 200 | 19.23 | 7 |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | 10 / 5 |
| Duration | 0.04 s |
| Throughput | **249.58 req/s** |
| Min / Avg / Max | 6.82 / 8.65 / 11.16 ms |
| p50 / p95 / p99 | 8.79 / 11.16 / 11.16 ms |

| Status | Count |
| --- | --- |
| HTTP 200 | 10 |

### 2.3 Value Endpoint (`GET /api/v1/monitoring/redis/value`)

| Phase | HTTP Status | Client Total (ms) | Server `latencyMs` |
| --- | --- | --- | --- |
| First time | HTTP 200 | 16.77 | 3 |
| Again | HTTP 200 | 14.98 | 3 |

### 2.4 Rate Limiting — TTL Endpoint (limit: 3 / 10s, cooldown: 5s)

- **Allowed (HTTP 200):** 3 | **Blocked (HTTP 429):** 3 | **Other:** 0

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
| 1 | HTTP 200 | 16.28 | 3 | 2 |  |
| 2 | HTTP 200 | 15.16 | 3 | 1 |  |
| 3 | HTTP 200 | 15.43 | 3 | 0 |  |
| 4 | HTTP 429 | 20.49 |  |  | 5 |
| 5 | HTTP 429 | 5.05 |  |  | 5 |
| 6 | HTTP 429 | 3.97 |  |  | 5 |

### 2.5 Rate Limiting — Keys Endpoint (limit: 10 / 60s, cooldown: 30s)

- **Allowed (HTTP 200):** 10 | **Blocked (HTTP 429):** 2 | **Other:** 0

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
| 1 | HTTP 200 | 16.64 | 10 | 9 |  |
| 2 | HTTP 200 | 14.75 | 10 | 8 |  |
| 3 | HTTP 200 | 15.88 | 10 | 7 |  |
| 4 | HTTP 200 | 16.63 | 10 | 6 |  |
| 5 | HTTP 200 | 16.63 | 10 | 5 |  |
| 6 | HTTP 200 | 18.27 | 10 | 4 |  |
| 7 | HTTP 200 | 16.3 | 10 | 3 |  |
| 8 | HTTP 200 | 16.36 | 10 | 2 |  |
| 9 | HTTP 200 | 15.87 | 10 | 1 |  |
| 10 | HTTP 200 | 20.58 | 10 | 0 |  |
| 11 | HTTP 429 | 4.37 |  |  | 30 |
| 12 | HTTP 429 | 3.56 |  |  | 30 |

### 2.6 Rate Limiting — Stats Endpoint (limit: 20 / 60s, cooldown: 30s)

- **Allowed (HTTP 200):** 5 | **Blocked (HTTP 429):** 0 | **Other:** 0

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
| 1 | HTTP 200 | 13.54 | 20 | 18 |  |
| 2 | HTTP 200 | 13.42 | 20 | 17 |  |
| 3 | HTTP 200 | 13.9 | 20 | 16 |  |
| 4 | HTTP 200 | 14.08 | 20 | 15 |  |
| 5 | HTTP 200 | 13.36 | 20 | 14 |  |

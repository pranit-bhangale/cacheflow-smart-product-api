# CacheFlow Smart Product API

A Spring Boot & Redis showcase demonstrating **production-style caching**, **atomic Lua sliding-window rate limiting**, and **live cache observability** over a seeded 10,000-product PostgreSQL catalog.

## Highlights

### Redis Caching
- **Per-cache TTLs with ±10% jitter** (`AppConfiguration.java`) to avoid cache stampedes.
- **Thundering-herd protection** via `sync = true` on `@Cacheable`.
- **Canonical cache keys** (`ProductPageKey`) so equivalent queries share the same Redis entry.
- **Transactional consistency** (`transactionAware()`) with `@CachePut` / `@CacheEvict` on create, update, and delete.
- **Fail-open `CacheErrorHandler`** so Redis outages degrade gracefully instead of failing API requests.
- **Non-blocking key inspection** using Redis `SCAN` (`BatchStrategies.scan`), never `KEYS *`.
- **Safe JSON serialization** with an explicit `BasicPolymorphicTypeValidator` allowlist.

### Distributed Rate Limiting
- **Atomic sliding-window + cooldown** implemented in Redis Lua ([`rate_limiting.lua`](src/main/resources/lua/rate_limiting.lua)) using Redis server `TIME`.
- **Declarative `@RateLimit` annotation** (repeatable via `@RateLimits`) enforced through Spring AOP.
- Supports `IP`, `USER`, `USER_OR_IP`, and SpEL `EXPRESSION` key strategies (with SHA-256 PII hashing).
- Configurable **fail-open** (allow when Redis is down) or **fail-closed** (`503 Service Unavailable`).
- Standard response headers: `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `Retry-After`.
- Low-cardinality Micrometer metrics: `ratelimit.requests`, `ratelimit.key.fallback`, `ratelimit.redis.latency`.

### Unified API Contract
- All endpoints return a consistent `ApiResponse<T>` envelope with `startTimestamp`, `endTimestamp`, and `latencyMs`.
- All errors (including `429 Too Many Requests`) return a consistent `ErrorResponse` schema.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Load Test"] --> Interceptor["ApiExecutionInterceptor (latency tracking)"]
    Interceptor --> Aspect["RateLimitAspect (@RateLimit)"]
    Aspect -->|Atomic Lua script| Redis[("Redis (Cache + Rate Limits)")]
    Aspect --> ProductAPI["ProductController (/api/v1/products)"]
    Aspect --> MonitorAPI["MonitoringController (/api/v1/monitoring/redis)"]
    ProductAPI --> CacheService["ProductCacheService (@Cacheable/@CachePut/@CacheEvict)"]
    CacheService -->|Cache hit/miss| Redis
    CacheService -->|Cache miss / write| Postgres[("PostgreSQL (10k seeded products)")]
    MonitorAPI --> MonitorService["RedisMonitoringService (SCAN / TTL / Stats)"]
    MonitorService --> Redis
```

---

## Tech Stack

- **Java 25** & **Spring Boot 4.2.1** (Virtual Threads enabled)
- **Spring Data Redis** (Lettuce + `commons-pool2`) & **Lua scripting**
- **Spring Data JPA** & **PostgreSQL 16**
- **Flyway** (`src/main/resources/migration/V1__init.sql`, `V2__seed.sql`)
- **Springdoc OpenAPI / Swagger UI**
- **Spring Boot Actuator** & **Micrometer**

---

## Quick Start

### 1. Start PostgreSQL & Redis
Redis runs on port `6379` with **no password** and **AOF + RDB persistence** enabled.

```powershell
docker compose up -d
```

### 2. Run the Application
```powershell
$env:DB_PASSWORD="postgres"
.\mvnw.cmd spring-boot:run
```

On startup, Flyway automatically creates the `products` table and seeds **10,000 products**.

- **API Base URL:** `http://localhost:8080`
- **Swagger UI:** `http://localhost:8080/swagger-ui.html`
- **Actuator Health / Metrics:** `http://localhost:8080/actuator/health`, `http://localhost:8080/actuator/metrics`

### 3. Run Tests
```powershell
.\mvnw.cmd test
```

---

## API Endpoints

### Product API (`/api/v1/products`)
| Method | Endpoint | Caching | Rate Limit | Description |
| --- | --- | --- | --- | --- |
| `GET` | `/api/v1/products` | `@Cacheable("productPages")` | - | Paginated product search, filter & sort |
| `GET` | `/api/v1/products/{id}` | `@Cacheable("products")` | - | Fetch single product by UUID |
| `POST` | `/api/v1/products` | `@CachePut` + evict `productPages` | 10 / 60s (15s cooldown) | Create a new product |
| `PUT` | `/api/v1/products/{id}` | `@CachePut` + evict `productPages` | 20 / 60s (15s cooldown) | Update an existing product |
| `DELETE` | `/api/v1/products/{id}` | `@CacheEvict` both caches | 10 / 60s (15s cooldown) | Delete a product |

### Monitoring API (`/api/v1/monitoring/redis`)
| Method | Endpoint | Rate Limit | Description |
| --- | --- | --- | --- |
| `GET` | `/api/v1/monitoring/redis/keys` | 10 / 60s (30s cooldown, fail-closed) | Paginated Redis cache keys (`SCAN`) |
| `GET` | `/api/v1/monitoring/redis/entries` | - | Paginated cache entries with values & TTL |
| `GET` | `/api/v1/monitoring/redis/value?key=...` | - | Inspect a cached value & remaining TTL |
| `GET` | `/api/v1/monitoring/redis/ttl?key=...` | 3 / 10s (5s cooldown, fail-closed) | Check remaining TTL (great for testing `429`) |
| `GET` | `/api/v1/monitoring/redis/stats` | 20 / 60s (30s cooldown, fail-closed) | Live hit/miss/put/delete counts & hit rate |

---

## Demo Recipes

### Observe Cache Hit Speedup
```powershell
# First call (cold - hits PostgreSQL)
curl.exe -s "http://localhost:8080/api/v1/products?page=0&size=20" | Select-String "latencyMs"

# Second call (warm - served from Redis)
curl.exe -s "http://localhost:8080/api/v1/products?page=0&size=20" | Select-String "latencyMs"
```

### Trigger Rate Limiting (`429 Too Many Requests`)
```powershell
$key = [uri]::EscapeDataString("v1:productPages::p=0&s=20&k=&c=&min=&max=&by=productName&dir=asc")
1..6 | ForEach-Object {
    curl.exe -i -s "http://localhost:8080/api/v1/monitoring/redis/ttl?key=$key" | Select-String "HTTP/|X-RateLimit|Retry-After"
}
```

---

## Load Testing & Report

Run the included PowerShell load test script ([`load-test.ps1`](load-test.ps1)) to benchmark both suites separately (**Product API** caching vs **Monitoring API** rate limiting):

```powershell
.\load-test.ps1
```

Customize load parameters:
```powershell
.\load-test.ps1 -BaseUrl "http://localhost:8080" -ProductRequests 100 -ProductConcurrency 10 -TtlRateLimitProbes 6 -KeysRateLimitProbes 12 -StatsRateLimitProbes 5
```

- **Generated Report:** [**Load Test Report (`load-test-report.md`)**](load-test-report.md) *(generated automatically when you run `.\load-test.ps1`)*

The report includes:
1. Executive summary comparing Product and Monitoring suites.
2. Cold vs warm cache speedup & concurrent throughput / percentiles (`p50`, `p95`, `p99`).
3. Per-request rate limit verification (`200` vs `429`, `X-RateLimit-*`, `Retry-After`).
4. Final Redis cache hit/miss statistics snapshot.

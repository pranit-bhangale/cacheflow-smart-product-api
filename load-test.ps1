<#
.SYNOPSIS
    Load testing & Redis demo showcase script for CacheFlow Smart Product API.
    Clearly demonstrates:
      1. Product API    - First-time (Cold / DB) vs Repeat (Warm / Redis) latency & concurrent throughput
      2. Monitoring API - Before/After cache stats delta, inspection latency & Lua rate limiting (200 vs 429)
    Generates a detailed Markdown report (load-test-report.md).

.EXAMPLE
    .\load-test.ps1
    .\load-test.ps1 -BaseUrl "http://localhost:8080" -ProductRequests 100 -ProductConcurrency 10
#>
param(
    [string]$BaseUrl = "http://localhost:8080",
    [int]$ProductRequests = 50,
    [int]$ProductConcurrency = 10,
    [int]$MonitorEntriesRequests = 10,
    [int]$TtlRateLimitProbes = 6,
    [int]$KeysRateLimitProbes = 12,
    [int]$StatsRateLimitProbes = 5,
    [string]$ReportPath = "load-test-report.md"
)

$ErrorActionPreference = "Stop"

function Invoke-TimedRequest {
    param([string]$Url)
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $statusCode = 0
    $retryAfter = ""
    $rateLimitLimit = ""
    $rateLimitRemaining = ""
    $content = ""
    $serverLatencyMs = $null
    $errorMsg = ""
    try {
        $resp = Invoke-WebRequest -Uri $Url -Method Get -UseBasicParsing -TimeoutSec 15
        $statusCode = [int]$resp.StatusCode
        $content = $resp.Content
        if ($resp.Headers["X-RateLimit-Limit"]) { $rateLimitLimit = [string]$resp.Headers["X-RateLimit-Limit"] }
        if ($resp.Headers["X-RateLimit-Remaining"]) { $rateLimitRemaining = [string]$resp.Headers["X-RateLimit-Remaining"] }
        if ($resp.Headers["Retry-After"]) { $retryAfter = [string]$resp.Headers["Retry-After"] }
        try {
            $parsed = $content | ConvertFrom-Json
            if ($null -ne $parsed.latencyMs) { $serverLatencyMs = [double]$parsed.latencyMs }
        } catch {}
    } catch {
        $ex = $_.Exception
        if ($ex.Response) {
            $statusCode = [int]$ex.Response.StatusCode
            $retryAfter = [string]$ex.Response.Headers["Retry-After"]
            $rateLimitLimit = [string]$ex.Response.Headers["X-RateLimit-Limit"]
            $rateLimitRemaining = [string]$ex.Response.Headers["X-RateLimit-Remaining"]
        } else {
            $statusCode = -1
            $errorMsg = $ex.Message
        }
    }
    $sw.Stop()
    [PSCustomObject]@{
        StatusCode         = $statusCode
        LatencyMs          = [math]::Round($sw.Elapsed.TotalMilliseconds, 2)
        ServerLatencyMs    = $serverLatencyMs
        RateLimitLimit     = $rateLimitLimit
        RateLimitRemaining = $rateLimitRemaining
        RetryAfter         = $retryAfter
        Content            = $content
        Error              = $errorMsg
    }
}

function Get-Comparison {
    param(
        [string]$Label,
        $Cold,
        $Warm
    )
    $savedMs = [math]::Round($Cold.LatencyMs - $Warm.LatencyMs, 2)
    $pctFaster = if ($Cold.LatencyMs -gt 0) { [math]::Round(($savedMs / $Cold.LatencyMs) * 100, 1) } else { 0 }
    $speedup = if ($Warm.LatencyMs -gt 0) { [math]::Round($Cold.LatencyMs / $Warm.LatencyMs, 2) } else { 0 }
    [PSCustomObject]@{
        Label         = $Label
        ColdStatus    = $Cold.StatusCode
        WarmStatus    = $Warm.StatusCode
        ColdMs        = $Cold.LatencyMs
        WarmMs        = $Warm.LatencyMs
        ColdServerMs  = if ($null -ne $Cold.ServerLatencyMs) { "$($Cold.ServerLatencyMs)" } else { "-" }
        WarmServerMs  = if ($null -ne $Warm.ServerLatencyMs) { "$($Warm.ServerLatencyMs)" } else { "-" }
        SavedMs       = $savedMs
        PctFaster     = $pctFaster
        Speedup       = $speedup
    }
}

function Get-Percentile {
    param([double[]]$SortedValues, [double]$Percentile)
    if ($SortedValues.Count -eq 0) { return 0 }
    $idx = [math]::Ceiling(($Percentile / 100.0) * $SortedValues.Count) - 1
    if ($idx -lt 0) { $idx = 0 }
    if ($idx -ge $SortedValues.Count) { $idx = $SortedValues.Count - 1 }
    return [math]::Round($SortedValues[$idx], 2)
}

function Invoke-ConcurrentLoad {
    param(
        [string]$Url,
        [int]$TotalRequests,
        [int]$Concurrency
    )
    $pool = [runspacefactory]::CreateRunspacePool(1, $Concurrency)
    $pool.Open()
    $jobs = @()
    $loadSw = [System.Diagnostics.Stopwatch]::StartNew()

    $scriptBlock = {
        param([string]$TargetUrl)
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $status = 0
        $err = ""
        try {
            $resp = Invoke-WebRequest -Uri $TargetUrl -Method Get -UseBasicParsing -TimeoutSec 15
            $status = [int]$resp.StatusCode
        } catch {
            if ($_.Exception.Response) {
                $status = [int]$_.Exception.Response.StatusCode
            } else {
                $status = -1
                $err = $_.Exception.Message
            }
        }
        $sw.Stop()
        [PSCustomObject]@{
            StatusCode = $status
            LatencyMs  = [math]::Round($sw.Elapsed.TotalMilliseconds, 2)
            Error      = $err
        }
    }

    for ($i = 0; $i -lt $TotalRequests; $i++) {
        $ps = [powershell]::Create().AddScript($scriptBlock).AddArgument($Url)
        $ps.RunspacePool = $pool
        $jobs += [PSCustomObject]@{ Pipe = $ps; Handle = $ps.BeginInvoke() }
    }

    $results = @(foreach ($job in $jobs) {
        $job.Pipe.EndInvoke($job.Handle)
        $job.Pipe.Dispose()
    })
    $loadSw.Stop()
    $pool.Close()
    $pool.Dispose()

    $durationSec = [math]::Max($loadSw.Elapsed.TotalSeconds, 0.001)
    $latencies = @($results | ForEach-Object { [double]$_.LatencyMs } | Sort-Object)
    $avg = if ($latencies.Count -gt 0) { [math]::Round(($latencies | Measure-Object -Average).Average, 2) } else { 0 }
    $min = if ($latencies.Count -gt 0) { $latencies[0] } else { 0 }
    $max = if ($latencies.Count -gt 0) { $latencies[$latencies.Count - 1] } else { 0 }
    $statusCounts = $results | Group-Object StatusCode | Sort-Object Name

    [PSCustomObject]@{
        TotalRequests = $TotalRequests
        Concurrency   = $Concurrency
        DurationSec   = [math]::Round($durationSec, 2)
        Rps           = [math]::Round($TotalRequests / $durationSec, 2)
        MinMs         = $min
        AvgMs         = $avg
        P50Ms         = Get-Percentile -SortedValues $latencies -Percentile 50
        P95Ms         = Get-Percentile -SortedValues $latencies -Percentile 95
        P99Ms         = Get-Percentile -SortedValues $latencies -Percentile 99
        MaxMs         = $max
        StatusCounts  = $statusCounts
    }
}

function Get-CacheStatsSnapshot {
    param([string]$Url)
    try {
        $resp = Invoke-RestMethod -Uri $Url -Method Get -TimeoutSec 10
        if ($null -ne $resp.data) { return @($resp.data) }
        return @($resp)
    } catch {
        return @()
    }
}

function Invoke-RateLimitProbe {
    param(
        [string]$Label,
        [string]$Url,
        [int]$Count
    )
    Write-Host "`n  Probing $Label ($Count sequential requests)..." -ForegroundColor Yellow
    $probeResults = @()
    for ($i = 1; $i -le $Count; $i++) {
        $res = Invoke-TimedRequest -Url $Url
        $probeResults += [PSCustomObject]@{
            RequestNum = $i
            StatusCode = $res.StatusCode
            LatencyMs  = $res.LatencyMs
            Limit      = $res.RateLimitLimit
            Remaining  = $res.RateLimitRemaining
            RetryAfter = $res.RetryAfter
        }
        Write-Host ("    #{0}: HTTP {1} | {2} ms | Limit={3} Remaining={4} Retry-After={5}" -f `
            $i, $res.StatusCode, $res.LatencyMs, $res.RateLimitLimit, $res.RateLimitRemaining, $res.RetryAfter)
    }
    $allowed = @($probeResults | Where-Object { $_.StatusCode -eq 200 }).Count
    $blocked = @($probeResults | Where-Object { $_.StatusCode -eq 429 }).Count
    $other   = $Count - $allowed - $blocked
    [PSCustomObject]@{
        Label   = $Label
        Url     = $Url
        Count   = $Count
        Allowed = $allowed
        Blocked = $blocked
        Other   = $other
        Results = $probeResults
    }
}

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  CacheFlow Smart Product API - Redis Showcase Load Test" -ForegroundColor Cyan
Write-Host "  Target: $BaseUrl" -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

$statsUrl = "$BaseUrl/api/v1/monitoring/redis/stats"

# Baseline cache stats snapshot BEFORE running product tests
$statsBefore = Get-CacheStatsSnapshot -Url $statsUrl

# ==========================================================
# SUITE 1: PRODUCT API (First-Time Cold vs Repeat Warm Cache)
# ==========================================================
Write-Host "`n[SUITE 1] PRODUCT API (First-Time Cold vs Repeat Warm)" -ForegroundColor Magenta

$productsListUrl = "$BaseUrl/api/v1/products?page=0&size=20"
Write-Host "  [1.1] Product List: First time (cold) vs Again (warm)" -ForegroundColor Yellow
$listCold = Invoke-TimedRequest -Url $productsListUrl
$listWarm = Invoke-TimedRequest -Url $productsListUrl
$listCmp  = Get-Comparison -Label "GET /api/v1/products?page=0&size=20" -Cold $listCold -Warm $listWarm
Write-Host ("    Cold: HTTP {0} | total={1}ms (server={2}ms)" -f $listCmp.ColdStatus, $listCmp.ColdMs, $listCmp.ColdServerMs)
Write-Host ("    Warm: HTTP {0} | total={1}ms (server={2}ms)" -f $listCmp.WarmStatus, $listCmp.WarmMs, $listCmp.WarmServerMs)
Write-Host ("    Diff: saved {0}ms | {1}% faster | {2}x speedup" -f $listCmp.SavedMs, $listCmp.PctFaster, $listCmp.Speedup) -ForegroundColor Green

# Extract a real product ID for single-product cache test
$sampleProductId = $null
if ($listCold.StatusCode -eq 200 -and $listCold.Content) {
    try {
        $json = $listCold.Content | ConvertFrom-Json
        if ($json.data.contents.Count -gt 0) {
            $sampleProductId = $json.data.contents[0].id
        }
    } catch {}
}

Write-Host "  [1.2] Concurrent load (Warm Cache): GET /api/v1/products?page=0&size=20 ($ProductRequests reqs, concurrency $ProductConcurrency)" -ForegroundColor Yellow
$listLoad = Invoke-ConcurrentLoad -Url $productsListUrl -TotalRequests $ProductRequests -Concurrency $ProductConcurrency
Write-Host ("    Done in {0}s | {1} req/s | p50={2}ms p95={3}ms p99={4}ms" -f `
    $listLoad.DurationSec, $listLoad.Rps, $listLoad.P50Ms, $listLoad.P95Ms, $listLoad.P99Ms)

$byIdCmp = $null
$byIdLoad = $null
if ($sampleProductId) {
    $productByIdUrl = "$BaseUrl/api/v1/products/$sampleProductId"
    Write-Host "  [1.3] Single Product: First time (cold) vs Again (warm)" -ForegroundColor Yellow
    $byIdCold = Invoke-TimedRequest -Url $productByIdUrl
    $byIdWarm = Invoke-TimedRequest -Url $productByIdUrl
    $byIdCmp  = Get-Comparison -Label "GET /api/v1/products/$sampleProductId" -Cold $byIdCold -Warm $byIdWarm
    Write-Host ("    Cold: HTTP {0} | total={1}ms (server={2}ms)" -f $byIdCmp.ColdStatus, $byIdCmp.ColdMs, $byIdCmp.ColdServerMs)
    Write-Host ("    Warm: HTTP {0} | total={1}ms (server={2}ms)" -f $byIdCmp.WarmStatus, $byIdCmp.WarmMs, $byIdCmp.WarmServerMs)
    Write-Host ("    Diff: saved {0}ms | {1}% faster | {2}x speedup" -f $byIdCmp.SavedMs, $byIdCmp.PctFaster, $byIdCmp.Speedup) -ForegroundColor Green

    Write-Host "  [1.4] Concurrent load (Warm Cache): GET /api/v1/products/$sampleProductId ($ProductRequests reqs, concurrency $ProductConcurrency)" -ForegroundColor Yellow
    $byIdLoad = Invoke-ConcurrentLoad -Url $productByIdUrl -TotalRequests $ProductRequests -Concurrency $ProductConcurrency
    Write-Host ("    Done in {0}s | {1} req/s | p50={2}ms p95={3}ms p99={4}ms" -f `
        $byIdLoad.DurationSec, $byIdLoad.Rps, $byIdLoad.P50Ms, $byIdLoad.P95Ms, $byIdLoad.P99Ms)
}

# ==========================================================
# SUITE 2: MONITORING API (First-Time vs Repeat & Rate Limits)
# ==========================================================
Write-Host "`n[SUITE 2] MONITORING API (Inspection, Stats Delta & Rate Limiting)" -ForegroundColor Magenta

$sampleCacheKey = if ($sampleProductId) {
    "v1:products::$sampleProductId"
} else {
    "v1:productPages::p=0&s=20&k=&c=&min=&max=&by=productName&dir=asc"
}
$encodedKey = [uri]::EscapeDataString($sampleCacheKey)

Write-Host "  [2.1] Entries Endpoint: First time vs Again" -ForegroundColor Yellow
$entriesFirst  = Invoke-TimedRequest -Url "$BaseUrl/api/v1/monitoring/redis/entries?page=0&size=10"
$entriesSecond = Invoke-TimedRequest -Url "$BaseUrl/api/v1/monitoring/redis/entries?page=0&size=10"
$entriesCmp    = Get-Comparison -Label "GET /api/v1/monitoring/redis/entries?page=0&size=10" -Cold $entriesFirst -Warm $entriesSecond
Write-Host ("    1st: HTTP {0} | total={1}ms (server={2}ms)" -f $entriesCmp.ColdStatus, $entriesCmp.ColdMs, $entriesCmp.ColdServerMs)
Write-Host ("    2nd: HTTP {0} | total={1}ms (server={2}ms)" -f $entriesCmp.WarmStatus, $entriesCmp.WarmMs, $entriesCmp.WarmServerMs)

Write-Host "  [2.2] Concurrent load: GET /api/v1/monitoring/redis/entries ($MonitorEntriesRequests reqs, concurrency 5)" -ForegroundColor Yellow
$entriesLoad = Invoke-ConcurrentLoad -Url "$BaseUrl/api/v1/monitoring/redis/entries?page=0&size=10" -TotalRequests $MonitorEntriesRequests -Concurrency 5
Write-Host ("    Done in {0}s | {1} req/s | p50={2}ms p95={3}ms" -f `
    $entriesLoad.DurationSec, $entriesLoad.Rps, $entriesLoad.P50Ms, $entriesLoad.P95Ms)

Write-Host "  [2.3] Value Endpoint: First time vs Again" -ForegroundColor Yellow
$valFirst  = Invoke-TimedRequest -Url "$BaseUrl/api/v1/monitoring/redis/value?key=$encodedKey"
$valSecond = Invoke-TimedRequest -Url "$BaseUrl/api/v1/monitoring/redis/value?key=$encodedKey"
$valCmp    = Get-Comparison -Label "GET /api/v1/monitoring/redis/value" -Cold $valFirst -Warm $valSecond
Write-Host ("    1st: HTTP {0} | total={1}ms (server={2}ms)" -f $valCmp.ColdStatus, $valCmp.ColdMs, $valCmp.ColdServerMs)
Write-Host ("    2nd: HTTP {0} | total={1}ms (server={2}ms)" -f $valCmp.WarmStatus, $valCmp.WarmMs, $valCmp.WarmServerMs)

# Rate-limited monitoring endpoints
$ttlProbe   = Invoke-RateLimitProbe -Label "GET /api/v1/monitoring/redis/ttl (limit 3/10s)"   -Url "$BaseUrl/api/v1/monitoring/redis/ttl?key=$encodedKey" -Count $TtlRateLimitProbes
$keysProbe  = Invoke-RateLimitProbe -Label "GET /api/v1/monitoring/redis/keys (limit 10/60s)" -Url "$BaseUrl/api/v1/monitoring/redis/keys?page=0&size=10" -Count $KeysRateLimitProbes
$statsProbe = Invoke-RateLimitProbe -Label "GET /api/v1/monitoring/redis/stats (limit 20/60s)" -Url $statsUrl -Count $StatsRateLimitProbes

# Final cache stats snapshot AFTER running tests
Write-Host "`n  [2.4] Redis cache stats snapshot (Before vs After)..." -ForegroundColor Yellow
$statsAfter = Get-CacheStatsSnapshot -Url $statsUrl
foreach ($s in $statsAfter) {
    Write-Host ("    Cache '{0}': hits={1}, misses={2}, puts={3}, deletes={4}, hitRate={5:N2}%" -f `
        $s.cacheName, $s.hits, $s.misses, $s.puts, $s.deletes, $s.hitRate)
}

# ==========================================================
# REPORT GENERATION
# ==========================================================
$timestamp = Get-Date -Format "yyyy-MM-dd HH:mm:ss"

function Format-StatusRows($groups) {
    ($groups | ForEach-Object { "| HTTP $($_.Name) | $($_.Count) |" }) -join "`n"
}

function Format-ProbeRows($probe) {
    ($probe.Results | ForEach-Object {
        "| $($_.RequestNum) | HTTP $($_.StatusCode) | $($_.LatencyMs) | $($_.Limit) | $($_.Remaining) | $($_.RetryAfter) |"
    }) -join "`n"
}

function Format-ComparisonRow($cmp) {
    "| ``$($cmp.Label)`` | $($cmp.ColdMs) ms (srv: $($cmp.ColdServerMs) ms) | $($cmp.WarmMs) ms (srv: $($cmp.WarmServerMs) ms) | $($cmp.SavedMs) ms | $($cmp.PctFaster)% | **$($cmp.Speedup)x** |"
}

$comparisonRows = @(
    (Format-ComparisonRow $listCmp)
)
if ($byIdCmp) { $comparisonRows += (Format-ComparisonRow $byIdCmp) }
$comparisonRows += (Format-ComparisonRow $entriesCmp)
$comparisonRows += (Format-ComparisonRow $valCmp)
$comparisonTableBody = $comparisonRows -join "`n"

$beforeMap = @{}
foreach ($b in $statsBefore) { $beforeMap[$b.cacheName] = $b }

$statsDeltaRows = if ($statsAfter.Count -gt 0) {
    ($statsAfter | ForEach-Object {
        $b = $beforeMap[$_.cacheName]
        $dHits   = if ($b) { $_.hits - $b.hits } else { $_.hits }
        $dMisses = if ($b) { $_.misses - $b.misses } else { $_.misses }
        $dPuts   = if ($b) { $_.puts - $b.puts } else { $_.puts }
        "| ``$($_.cacheName)`` | $(if ($b) { $b.hits } else { 0 }) -> **$($_.hits)** (+$dHits) | $(if ($b) { $b.misses } else { 0 }) -> **$($_.misses)** (+$dMisses) | $(if ($b) { $b.puts } else { 0 }) -> **$($_.puts)** (+$dPuts) | $($_.deletes) | **$([math]::Round($_.hitRate, 2))%** |"
    }) -join "`n"
} else {
    "| _Unavailable_ | - | - | - | - | - |"
}

$listStatusRows = Format-StatusRows $listLoad.StatusCounts
$entriesStatusRows = Format-StatusRows $entriesLoad.StatusCounts

$byIdSection = if ($byIdLoad) {
    $byIdStatusRows = Format-StatusRows $byIdLoad.StatusCounts
@"

### 1.2 Single Product (``GET /api/v1/products/$sampleProductId``)

| Phase | HTTP Status | Client Total (ms) | Server ``latencyMs`` |
| --- | --- | --- | --- |
| First time (Cold - DB) | HTTP $($byIdCmp.ColdStatus) | $($byIdCmp.ColdMs) | $($byIdCmp.ColdServerMs) |
| Again (Warm - Redis) | HTTP $($byIdCmp.WarmStatus) | $($byIdCmp.WarmMs) | $($byIdCmp.WarmServerMs) |
| **Difference** | - | **-$($byIdCmp.SavedMs) ms ($($byIdCmp.PctFaster)% faster)** | **$($byIdCmp.Speedup)x speedup** |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | $($byIdLoad.TotalRequests) / $($byIdLoad.Concurrency) |
| Duration | $($byIdLoad.DurationSec) s |
| Throughput | **$($byIdLoad.Rps) req/s** |
| Min / Avg / Max | $($byIdLoad.MinMs) / $($byIdLoad.AvgMs) / $($byIdLoad.MaxMs) ms |
| p50 / p95 / p99 | $($byIdLoad.P50Ms) / $($byIdLoad.P95Ms) / $($byIdLoad.P99Ms) ms |

| Status | Count |
| --- | --- |
$byIdStatusRows
"@
} else {
    "`n### 1.2 Single Product`n`n_Skipped (no product ID returned from list endpoint)._`n"
}

$report = @"
# CacheFlow Redis Showcase — Load Test Report

- **Generated:** $timestamp
- **Target:** ``$BaseUrl``
- **Sample Cache Key:** ``$sampleCacheKey``

## Before vs After Cache Showcase (First Time vs Again)

| Endpoint | First Time (Cold) | Again (Warm) | Saved | % Faster | Speedup |
| --- | --- | --- | --- | --- | --- |
$comparisonTableBody

---

## Executive Summary

| Suite | Endpoint | Requests | Throughput | p95 Latency | Result |
| --- | --- | --- | --- | --- | --- |
| **Product** | ``GET /api/v1/products?page=0&size=20`` | $($listLoad.TotalRequests) | $($listLoad.Rps) req/s | $($listLoad.P95Ms) ms | Cold->Warm: **$($listCmp.Speedup)x** ($($listCmp.PctFaster)% faster) |
| **Product** | ``GET /api/v1/products/{id}`` | $(if ($byIdLoad) { $byIdLoad.TotalRequests } else { 0 }) | $(if ($byIdLoad) { "$($byIdLoad.Rps) req/s" } else { "-" }) | $(if ($byIdLoad) { "$($byIdLoad.P95Ms) ms" } else { "-" }) | Cold->Warm: **$(if ($byIdCmp) { "$($byIdCmp.Speedup)x" } else { "-" })** |
| **Monitoring** | ``GET /api/v1/monitoring/redis/entries`` | $($entriesLoad.TotalRequests) | $($entriesLoad.Rps) req/s | $($entriesLoad.P95Ms) ms | Non-rate-limited |
| **Monitoring** | ``GET /api/v1/monitoring/redis/value`` | 2 | - | $($valCmp.WarmMs) ms | 1st: $($valCmp.ColdMs) ms, 2nd: $($valCmp.WarmMs) ms |
| **Monitoring** | ``GET /api/v1/monitoring/redis/ttl`` | $($ttlProbe.Count) | - | - | Allowed: **$($ttlProbe.Allowed)**, Blocked (429): **$($ttlProbe.Blocked)** |
| **Monitoring** | ``GET /api/v1/monitoring/redis/keys`` | $($keysProbe.Count) | - | - | Allowed: **$($keysProbe.Allowed)**, Blocked (429): **$($keysProbe.Blocked)** |
| **Monitoring** | ``GET /api/v1/monitoring/redis/stats`` | $($statsProbe.Count) | - | - | Allowed: **$($statsProbe.Allowed)**, Blocked (429): **$($statsProbe.Blocked)** |

---

## 1. Product API Load Test (Redis Caching)

### 1.1 Product List (``GET /api/v1/products?page=0&size=20``)

| Phase | HTTP Status | Client Total (ms) | Server ``latencyMs`` |
| --- | --- | --- | --- |
| First time (Cold - DB) | HTTP $($listCmp.ColdStatus) | $($listCmp.ColdMs) | $($listCmp.ColdServerMs) |
| Again (Warm - Redis) | HTTP $($listCmp.WarmStatus) | $($listCmp.WarmMs) | $($listCmp.WarmServerMs) |
| **Difference** | - | **-$($listCmp.SavedMs) ms ($($listCmp.PctFaster)% faster)** | **$($listCmp.Speedup)x speedup** |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | $($listLoad.TotalRequests) / $($listLoad.Concurrency) |
| Duration | $($listLoad.DurationSec) s |
| Throughput | **$($listLoad.Rps) req/s** |
| Min / Avg / Max | $($listLoad.MinMs) / $($listLoad.AvgMs) / $($listLoad.MaxMs) ms |
| p50 / p95 / p99 | $($listLoad.P50Ms) / $($listLoad.P95Ms) / $($listLoad.P99Ms) ms |

| Status | Count |
| --- | --- |
$listStatusRows
$byIdSection

---

## 2. Monitoring API Load Test (Inspection, Cache Stats Delta & Rate Limiting)

### 2.1 Redis Cache Statistics (Before vs After Test)

| Cache | Hits (Before -> After) | Misses (Before -> After) | Puts (Before -> After) | Deletes | Hit Rate |
| --- | --- | --- | --- | --- | --- |
$statsDeltaRows

### 2.2 Entries Endpoint (``GET /api/v1/monitoring/redis/entries?page=0&size=10``)

| Phase | HTTP Status | Client Total (ms) | Server ``latencyMs`` |
| --- | --- | --- | --- |
| First time | HTTP $($entriesCmp.ColdStatus) | $($entriesCmp.ColdMs) | $($entriesCmp.ColdServerMs) |
| Again | HTTP $($entriesCmp.WarmStatus) | $($entriesCmp.WarmMs) | $($entriesCmp.WarmServerMs) |

| Concurrent Load Metric | Value |
| --- | --- |
| Total Requests / Concurrency | $($entriesLoad.TotalRequests) / $($entriesLoad.Concurrency) |
| Duration | $($entriesLoad.DurationSec) s |
| Throughput | **$($entriesLoad.Rps) req/s** |
| Min / Avg / Max | $($entriesLoad.MinMs) / $($entriesLoad.AvgMs) / $($entriesLoad.MaxMs) ms |
| p50 / p95 / p99 | $($entriesLoad.P50Ms) / $($entriesLoad.P95Ms) / $($entriesLoad.P99Ms) ms |

| Status | Count |
| --- | --- |
$entriesStatusRows

### 2.3 Value Endpoint (``GET /api/v1/monitoring/redis/value``)

| Phase | HTTP Status | Client Total (ms) | Server ``latencyMs`` |
| --- | --- | --- | --- |
| First time | HTTP $($valCmp.ColdStatus) | $($valCmp.ColdMs) | $($valCmp.ColdServerMs) |
| Again | HTTP $($valCmp.WarmStatus) | $($valCmp.WarmMs) | $($valCmp.WarmServerMs) |

### 2.4 Rate Limiting — TTL Endpoint (limit: 3 / 10s, cooldown: 5s)

- **Allowed (HTTP 200):** $($ttlProbe.Allowed) | **Blocked (HTTP 429):** $($ttlProbe.Blocked) | **Other:** $($ttlProbe.Other)

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
$(Format-ProbeRows $ttlProbe)

### 2.5 Rate Limiting — Keys Endpoint (limit: 10 / 60s, cooldown: 30s)

- **Allowed (HTTP 200):** $($keysProbe.Allowed) | **Blocked (HTTP 429):** $($keysProbe.Blocked) | **Other:** $($keysProbe.Other)

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
$(Format-ProbeRows $keysProbe)

### 2.6 Rate Limiting — Stats Endpoint (limit: 20 / 60s, cooldown: 30s)

- **Allowed (HTTP 200):** $($statsProbe.Allowed) | **Blocked (HTTP 429):** $($statsProbe.Blocked) | **Other:** $($statsProbe.Other)

| # | Status | Latency (ms) | X-RateLimit-Limit | X-RateLimit-Remaining | Retry-After (s) |
| --- | --- | --- | --- | --- | --- |
$(Format-ProbeRows $statsProbe)
"@

Set-Content -Path $ReportPath -Value $report -Encoding UTF8
Write-Host "`nReport saved to: $ReportPath" -ForegroundColor Green

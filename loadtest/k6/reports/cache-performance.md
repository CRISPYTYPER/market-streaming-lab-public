# Cache Performance Report

## Endpoint
`GET /api/metrics/latest?symbol=BTCUSDT`

## Test Tool
k6

## Test Environment

| Item | Value |
|-----|------|
| Virtual Users | 50 |
| Duration | 30s |
| Database | PostgreSQL |
| Cache | Redis |
| Runtime | Local (Mac) |
| API Server | Spring Boot |

---

# Cache OFF Result

### k6 Metrics

| Metric | Value |
|------|------|
| avg latency | **1.89 ms** |
| median | **1.07 ms** |
| p90 | **2.7 ms** |
| p95 | **4.34 ms** |
| max | **385.84 ms** |
| requests/sec | **4126 req/s** |

---

# Cache ON Result

### k6 Metrics

| Metric | Value |
|------|------|
| avg latency | **2.14 ms** |
| median | **1.18 ms** |
| p90 | **3.24 ms** |
| p95 | **5.32 ms** |
| max | **354.2 ms** |
| requests/sec | **4022 req/s** |

---

# Comparison

| Metric | Cache OFF | Cache ON |
|------|-----------|----------|
| avg | 1.89 ms | 2.14 ms |
| p95 | **4.34 ms** | **5.32 ms** |
| throughput | 4126 req/s | 4022 req/s |

---

# Analysis

In this test environment, Redis caching did **not improve latency** for the `/metrics/latest` endpoint.

The likely reasons are:

1. **Local PostgreSQL latency is already extremely low**
    - Query execution takes around ~1ms.

2. **Redis network + serialization overhead**
    - Additional Redis round-trip and JSON serialization introduce small overhead.

3. **Dataset size is small**
    - The query retrieves only the latest single row, which PostgreSQL handles efficiently with indexing.

Because of these factors, the Redis cache layer added a small amount of overhead rather than reducing response time.

---

# Conclusion

Although Redis caching is commonly used to reduce database load and improve latency, its benefits depend on workload characteristics.

For this endpoint:

- Database query latency was already very low.
- Redis added additional network and serialization overhead.

Therefore, the cache layer did not produce measurable performance improvements in this environment.

However, caching would likely provide benefits under the following conditions:

- Higher database latency
- Larger query results
- Higher database load
- Distributed environments with network distance

---

# Future Improvements

Potential improvements for this architecture include:

- Cache warming using Kafka events (`an.metrics.v1`)
- Read-through cache with shorter TTL
- Pre-aggregation of frequently accessed metrics
- Scaling database workloads across multiple services

---

# Test Command

```bash
k6 run metrics-latest.js \
--summary-export=results/cache-off/summary.json

k6 run metrics-latest.js \
--summary-export=results/cache-on/summary.json
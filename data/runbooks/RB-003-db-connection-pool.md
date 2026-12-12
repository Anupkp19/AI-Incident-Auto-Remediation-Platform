---
id: RB-003
services: inventory-service,payments-service
tags: database connection pool exhausted hikari postgres too many connections slow query latency
recommended_action: find the new query pattern; disable the feature flag or roll back the change that introduced it
---
# Database connection pool exhaustion

## Symptoms
"connection pool exhausted" / "Connection is not available" errors, p99 latency spikes,
active DB connections pinned at the pool maximum, slow-query log grows.

## Diagnosis
1. Find what changed: new feature flag, new code path, traffic spike or slow migration.
2. Look for N+1 query patterns (one query per item inside a loop).
3. Check database CPU and lock waits.

## Remediation
Remove the source of the extra queries first (disable the feature flag or roll back).
Do not just raise the pool size: it moves the bottleneck to the database.

## Verification
Active connections drop below 70% of the pool and p99 latency returns to baseline.

---
id: RB-002
services: payments-service,checkout-api
tags: memory oom oomkilled heap leak restart container limit jvm
recommended_action: modify_infra rolling restart and raise memory limit
---
# Memory pressure and OOMKilled pods

## Symptoms
Containers restart with exit code 137 (OOMKilled). Memory working set grows steadily
toward the limit (sawtooth pattern after restarts). JVM services log OutOfMemoryError.

## Diagnosis
1. Plot container_memory_working_set_bytes for 6-24h: steady growth means a leak.
2. Look for caches without eviction, unbounded queues, or large payloads.
3. Check whether the memory limit was recently lowered.

## Remediation
Short term: `modify_infra` rolling restart and raise the memory limit by 25-50%.
Long term: fix the leak (add eviction / bound the cache) and redeploy.

## Verification
Restarts stop and memory stays below 80% of the limit for 30 minutes.

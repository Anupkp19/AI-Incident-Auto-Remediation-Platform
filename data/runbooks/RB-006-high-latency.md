---
id: RB-006
services: checkout-api,inventory-service,payments-service,auth-service
tags: latency p99 slow saturation cpu throttling
recommended_action: identify the saturated resource; scale out or remove the new load source
---
# High latency (generic)

## Symptoms
p99 latency above SLO with or without errors.

## Diagnosis
Check saturation in order: CPU throttling, memory, DB connections, downstream latency,
GC pauses. Correlate with deploys and flag changes.

## Remediation
Scale out with `modify_infra` if saturation is CPU-bound and traffic grew; otherwise
remove the new source of load.

## Verification
p99 latency back under SLO for 15 minutes.

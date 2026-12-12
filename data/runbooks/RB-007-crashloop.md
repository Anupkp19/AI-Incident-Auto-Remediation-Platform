---
id: RB-007
services: checkout-api,payments-service,inventory-service,auth-service
tags: crashloopbackoff crash loop startup probe config secret missing
recommended_action: roll back the config or deployment that broke startup
---
# CrashLoopBackOff

## Symptoms
Pods restart repeatedly at startup; readiness never passes.

## Diagnosis
Read the last container logs; check for missing config/secret, failed migrations, or a
bad image.

## Remediation
Roll back the deployment or config change with `deploy_service`.

## Verification
All replicas Ready for 10 minutes.

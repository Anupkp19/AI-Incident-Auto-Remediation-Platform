---
id: RB-001
services: checkout-api,inventory-service,payments-service,auth-service
tags: deployment rollback regression release 5xx error rate
recommended_action: deploy_service rollback to previous version
---
# Roll back a bad deployment

## Symptoms
Error rate (HTTP 5xx) or latency jumps within minutes of a new release. New exception
types appear in logs that did not exist before the deploy (KeyError, NullPointerException,
schema mismatch). Health checks may still pass.

## Diagnosis
1. Compare the deploy timestamp with the first occurrence of the new errors.
2. Check the diff of the release for removed defaults, renamed fields and config changes.
3. Confirm that the previous version was healthy for at least 24 hours.

## Remediation
Roll back to the previous version: `deploy_service` with operation `rollback`.
Rollback is reversible; re-deploy the fixed version once a regression test is added.

## Verification
5xx rate returns to baseline (< 0.5%) within 5 minutes and the new exception stops.

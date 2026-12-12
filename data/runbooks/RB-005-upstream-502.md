---
id: RB-005
services: auth-service,checkout-api
tags: 502 bad gateway upstream connect error envoy proxy reset connection termination
recommended_action: investigate upstream dependency health; escalate to the owning team
---
# Intermittent 502 / upstream connect errors

## Symptoms
Envoy/NGINX returns 502 with "upstream connect error or disconnect/reset before headers".
Often intermittent and spread across pods.

## Diagnosis
1. Check whether errors are concentrated on one node or zone.
2. Compare keep-alive / idle timeouts between the proxy and the upstream.
3. Check the upstream dependency's health and recent changes.

## Remediation
No safe automatic fix: gather evidence and escalate to the owning team / on-call.

## Verification
502 rate below 0.1% for 30 minutes.

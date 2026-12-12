---
id: RB-004
services: inventory-service,checkout-api
tags: feature flag kill switch toggle config change rollout
recommended_action: toggle_feature_flag revert the flag to its previous value
---
# Feature flag kill switch

## Symptoms
A regression starts right after a feature flag change, without any deployment.

## Diagnosis
1. Check the flag audit log for changes in the last 2 hours.
2. Correlate the change time with the first anomaly in metrics.

## Remediation
Revert the flag to its previous value with `toggle_feature_flag`. This is low risk and
fully reversible. Notify the flag owner.

## Verification
The anomaly disappears within one metrics scrape interval after the flag is reverted.

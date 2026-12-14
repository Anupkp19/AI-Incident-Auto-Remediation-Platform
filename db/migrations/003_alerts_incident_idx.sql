-- Resolving an incident looks up the fingerprints of its alerts to close their Redis dedup
-- windows (iar_common/dedup.py), so the same failure returning after a fix opens a new incident.
CREATE INDEX IF NOT EXISTS alerts_incident_idx ON alerts (incident_id) WHERE incident_id IS NOT NULL;

-- Rich alert context: where it runs, who owns it, runbook and dashboard links, the
-- numbers that tripped the alert, the last deploy and a few log lines (AlertContext in
-- iar_common/models.py). Alerts keep the context their vendor sent; incidents keep the
-- merged context of every alert grouped into them.
ALTER TABLE alerts    ADD COLUMN IF NOT EXISTS context     jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE alerts    ADD COLUMN IF NOT EXISTS annotations jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS context     jsonb NOT NULL DEFAULT '{}'::jsonb;

-- find incidents by owner team or region without scanning the JSON
CREATE INDEX IF NOT EXISTS incidents_context_team_idx   ON incidents ((context->>'team'));
CREATE INDEX IF NOT EXISTS incidents_context_region_idx ON incidents ((context->>'region'));

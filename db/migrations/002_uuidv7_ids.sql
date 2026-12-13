-- Time-ordered IDs (UUID version 7, RFC 9562).
--
-- The services mint every incident, alert, proposed-action and chat-session ID as a
-- UUIDv7 (iar_common/ids.py): the first 48 bits are the Unix time in milliseconds, so
-- IDs sort by creation time and new rows append to the end of each primary-key index.
-- Postgres 16 has no built-in uuidv7() (it arrives in 18), so this migration adds:
--   * iar_uuid_v7()          generate one in SQL (used as the column default below)
--   * iar_uuid_v7_time(uuid) read the creation time back out of an ID
-- and a CHECK that new incident IDs really are version 7. The check is NOT VALID, so it
-- applies to new rows only and an older database with v4 IDs still migrates cleanly.

CREATE OR REPLACE FUNCTION iar_uuid_v7() RETURNS uuid
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    ts_ms bigint := floor(extract(epoch FROM clock_timestamp()) * 1000);
    b     bytea  := gen_random_bytes(16);
BEGIN
    -- bytes 0-5: big-endian Unix milliseconds
    FOR i IN 0..5 LOOP
        b := set_byte(b, i, ((ts_ms >> ((5 - i) * 8)) & 255)::int);
    END LOOP;
    b := set_byte(b, 6, (get_byte(b, 6) & 15) | 112);   -- version 7 (0111xxxx)
    b := set_byte(b, 8, (get_byte(b, 8) & 63) | 128);   -- RFC 9562 variant (10xxxxxx)
    RETURN encode(b, 'hex')::uuid;
END;
$$;

CREATE OR REPLACE FUNCTION iar_uuid_v7_time(id uuid) RETURNS timestamptz
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT to_timestamp(('x' || lpad(substr(replace(id::text, '-', ''), 1, 12), 16, '0'))::bit(64)::bigint / 1000.0)
$$;

ALTER TABLE proposed_actions ALTER COLUMN id SET DEFAULT iar_uuid_v7();

ALTER TABLE incidents
    ADD CONSTRAINT incidents_id_is_uuid_v7 CHECK (substr(id::text, 15, 1) = '7') NOT VALID;

COMMENT ON COLUMN incidents.id IS 'UUIDv7: time-ordered; iar_uuid_v7_time(id) gives the creation time';
COMMENT ON COLUMN alerts.id IS 'UUIDv7 minted by the ingestion service';

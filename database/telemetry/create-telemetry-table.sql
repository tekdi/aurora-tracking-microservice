-- Optional telemetry storage (see README: "Telemetry (optional)").
-- Run once against the TELEMETRY database (TELEMETRY_POSTGRES_DATABASE),
-- not the main tracking database:
--   psql -h <host> -U <user> -d <telemetry-db> -f database/telemetry/create-telemetry-table.sql
-- Safe to run again: it only creates what is missing.
CREATE TABLE IF NOT EXISTS public.telemetry (
    id serial PRIMARY KEY,
    syncts bigint NOT NULL,
    params jsonb NOT NULL,
    ets bigint NOT NULL,
    events jsonb NOT NULL,
    mid character varying NOT NULL,
    api_id character varying NOT NULL,
    ver character varying NOT NULL,
    channel character varying NOT NULL,
    pid character varying NOT NULL
);

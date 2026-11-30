CREATE TABLE IF NOT EXISTS schema_version(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS settings(key text PRIMARY KEY, value jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS connectors(
 id uuid PRIMARY KEY, kind text NOT NULL, name text NOT NULL, enabled boolean NOT NULL DEFAULT false,
 config jsonb NOT NULL DEFAULT '{}', secret text NOT NULL DEFAULT '',
 health jsonb NOT NULL DEFAULT '{}', next_allowed timestamptz NOT NULL DEFAULT now(),
 failures integer NOT NULL DEFAULT 0, circuit_until timestamptz, last_test timestamptz,
 created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS jobs(
 id uuid PRIMARY KEY, asset_key text NOT NULL, generation integer NOT NULL DEFAULT 1,
 title text NOT NULL, identity jsonb NOT NULL, policy jsonb NOT NULL,
 state text NOT NULL DEFAULT 'searching', progress integer NOT NULL DEFAULT 0 CHECK(progress BETWEEN 0 AND 100),
 context jsonb NOT NULL DEFAULT '{}', attempt integer NOT NULL DEFAULT 0, max_attempts integer NOT NULL DEFAULT 8,
 next_run timestamptz NOT NULL DEFAULT now(), lease_owner text, lease_until timestamptz,
 cancel_requested boolean NOT NULL DEFAULT false, last_error text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(asset_key, generation));
CREATE INDEX IF NOT EXISTS jobs_claim ON jobs(next_run, lease_until) WHERE state NOT IN ('completed','failed','cancelled','blocked');
CREATE TABLE IF NOT EXISTS requests(
 require_key text PRIMARY KEY, job_id uuid REFERENCES jobs(id), revision bigint NOT NULL DEFAULT 0,
 sequence bigint NOT NULL DEFAULT 0, remote_job text NOT NULL DEFAULT '', requester text NOT NULL DEFAULT '',
 status text NOT NULL, payload jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS outbox(
 id uuid PRIMARY KEY, require_key text NOT NULL REFERENCES requests(require_key), job_id uuid NOT NULL,
 sequence bigint NOT NULL, payload jsonb NOT NULL, sent_at timestamptz,
 next_run timestamptz NOT NULL DEFAULT now(), attempts integer NOT NULL DEFAULT 0,
 last_error text NOT NULL DEFAULT '', UNIQUE(require_key, sequence));
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(next_run) WHERE sent_at IS NULL;
ALTER TABLE outbox DROP CONSTRAINT IF EXISTS outbox_require_key_sequence_key;
CREATE UNIQUE INDEX IF NOT EXISTS outbox_job_sequence ON outbox(require_key,job_id,sequence);
CREATE TABLE IF NOT EXISTS resources(
 id uuid PRIMARY KEY, asset_key text NOT NULL, connector_id uuid REFERENCES connectors(id),
 path text NOT NULL, size bigint NOT NULL CHECK(size>=0), identity jsonb NOT NULL DEFAULT '{}',
 labels jsonb NOT NULL DEFAULT '{}', emby_item_id text NOT NULL DEFAULT '',
 available boolean NOT NULL DEFAULT true, missing_since timestamptz, verified_at timestamptz,
 mapping_version bigint NOT NULL DEFAULT 1, updated_at timestamptz NOT NULL DEFAULT now());
CREATE UNIQUE INDEX IF NOT EXISTS resource_location ON resources(COALESCE(connector_id,'00000000-0000-0000-0000-000000000000'::uuid), path);
CREATE INDEX IF NOT EXISTS resource_asset ON resources(asset_key);
CREATE INDEX IF NOT EXISTS resource_emby ON resources(emby_item_id) WHERE available;
CREATE TABLE IF NOT EXISTS index_cursors(
 connector_id uuid NOT NULL REFERENCES connectors(id), path text NOT NULL, page integer NOT NULL DEFAULT 1,
 fingerprint text NOT NULL DEFAULT '', last_success timestamptz, next_run timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(connector_id,path));
CREATE TABLE IF NOT EXISTS subscriptions(
 id uuid PRIMARY KEY, title text NOT NULL, identity jsonb NOT NULL, policy jsonb NOT NULL,
 enabled boolean NOT NULL DEFAULT false, interval_seconds integer NOT NULL DEFAULT 21600 CHECK(interval_seconds>=3600),
 next_run timestamptz NOT NULL DEFAULT now(), last_error text NOT NULL DEFAULT '', created_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE index_cursors ADD COLUMN IF NOT EXISTS failures integer NOT NULL DEFAULT 0;
ALTER TABLE index_cursors ADD COLUMN IF NOT EXISTS last_error text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS cleanup_receipts(
 job_id uuid NOT NULL REFERENCES jobs(id), path text NOT NULL, proof jsonb NOT NULL,
 state text NOT NULL DEFAULT 'prepared', created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz, PRIMARY KEY(job_id,path));
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS manual_requested boolean NOT NULL DEFAULT false;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS lease_until timestamptz;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS last_checked timestamptz;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS last_count integer NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS account_leases(
 id uuid PRIMARY KEY, connector_id uuid NOT NULL REFERENCES connectors(id), scope text NOT NULL,
 expires_at timestamptz NOT NULL DEFAULT now()+interval '90 seconds');
CREATE INDEX IF NOT EXISTS lease_account ON account_leases(connector_id,expires_at);
CREATE TABLE IF NOT EXISTS link_cache(
 cache_key text PRIMARY KEY, connector_id uuid NOT NULL REFERENCES connectors(id), ciphertext text NOT NULL,
 expires_at timestamptz NOT NULL, mapping_version bigint NOT NULL);
CREATE TABLE IF NOT EXISTS audit(
 id bigserial PRIMARY KEY, category text NOT NULL, entity text NOT NULL DEFAULT '',
 message text NOT NULL, details jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS audit_time ON audit(created_at DESC);
CREATE TABLE IF NOT EXISTS sessions(token_hash text PRIMARY KEY, expires_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS rate_limits(key text PRIMARY KEY, count integer NOT NULL, reset_at timestamptz NOT NULL);
INSERT INTO schema_version(version) VALUES(1) ON CONFLICT DO NOTHING;

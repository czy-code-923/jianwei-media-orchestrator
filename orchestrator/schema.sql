CREATE TABLE IF NOT EXISTS schema_version(version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS settings(key text PRIMARY KEY, value jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS administrators(username text PRIMARY KEY,password_hash text NOT NULL,totp text NOT NULL DEFAULT '',enabled boolean NOT NULL DEFAULT true,created_at timestamptz NOT NULL DEFAULT now());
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
ALTER TABLE index_cursors ADD COLUMN IF NOT EXISTS scan_state jsonb NOT NULL DEFAULT '{}';
ALTER TABLE index_cursors ADD COLUMN IF NOT EXISTS lease_until timestamptz;
CREATE TABLE IF NOT EXISTS cleanup_receipts(
 job_id uuid NOT NULL REFERENCES jobs(id), path text NOT NULL, proof jsonb NOT NULL,
 state text NOT NULL DEFAULT 'prepared', created_at timestamptz NOT NULL DEFAULT now(),
 completed_at timestamptz, PRIMARY KEY(job_id,path));
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS manual_requested boolean NOT NULL DEFAULT false;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS lease_until timestamptz;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS last_checked timestamptz;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS last_count integer NOT NULL DEFAULT 0;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS archived_at timestamptz;
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS revision bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS resource_automation(
 id uuid PRIMARY KEY,fingerprint text NOT NULL,ids jsonb NOT NULL,organize boolean NOT NULL DEFAULT true,
 state text NOT NULL DEFAULT 'queued',cursor integer NOT NULL DEFAULT 0,results jsonb NOT NULL DEFAULT '[]',
 last_error text NOT NULL DEFAULT '',next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE resource_automation ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
ALTER TABLE resource_automation ADD COLUMN IF NOT EXISTS options jsonb NOT NULL DEFAULT '{}';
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
CREATE TABLE IF NOT EXISTS operation_leases(key text PRIMARY KEY, owner text NOT NULL, expires_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS playback_demands(id uuid PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,expires_at timestamptz NOT NULL);
CREATE INDEX IF NOT EXISTS playback_demand_account ON playback_demands(connector_id,expires_at);
CREATE TABLE IF NOT EXISTS download_deletions(id uuid PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id),torrent_hash text NOT NULL,owner text NOT NULL DEFAULT '',job_id uuid NOT NULL,mode text NOT NULL,name text NOT NULL,state text NOT NULL DEFAULT 'queued',proof jsonb NOT NULL DEFAULT '{}',error text NOT NULL DEFAULT '',lease_until timestamptz,created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),UNIQUE(connector_id,torrent_hash));
INSERT INTO schema_version(version) VALUES(1) ON CONFLICT DO NOTHING;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS archived_at timestamptz;
CREATE TABLE IF NOT EXISTS playback_leases(
 viewer text NOT NULL,item_id text NOT NULL,connector_id uuid NOT NULL REFERENCES connectors(id),
 state text NOT NULL DEFAULT 'reserved',created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),expires_at timestamptz NOT NULL,
 PRIMARY KEY(viewer,item_id));
CREATE INDEX IF NOT EXISTS playback_account ON playback_leases(connector_id,expires_at);
ALTER TABLE playback_leases ADD COLUMN IF NOT EXISTS media_source_id text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS playback_starts(
 id bigserial PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id),item_id text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS playback_start_window ON playback_starts(connector_id,created_at);
CREATE TABLE IF NOT EXISTS media_operations(
 id uuid PRIMARY KEY,kind text NOT NULL,title text NOT NULL DEFAULT '',job_id uuid,
 state text NOT NULL DEFAULT 'queued',details jsonb NOT NULL DEFAULT '{}',error text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),archived_at timestamptz);
CREATE TABLE IF NOT EXISTS feeds(
 id uuid PRIMARY KEY,name text NOT NULL,kind text NOT NULL,provider text NOT NULL DEFAULT '',
 secret text NOT NULL,config jsonb NOT NULL DEFAULT '{}',enabled boolean NOT NULL DEFAULT false,
 next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,failures integer NOT NULL DEFAULT 0,
 last_success timestamptz,last_error text NOT NULL DEFAULT '',created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS feed_entries(
 id uuid PRIMARY KEY,feed_id uuid NOT NULL REFERENCES feeds(id),fingerprint text NOT NULL,
 title text NOT NULL,secret text NOT NULL DEFAULT '',size bigint NOT NULL DEFAULT 0,
 identity jsonb NOT NULL DEFAULT '{}',job_id uuid REFERENCES jobs(id),state text NOT NULL DEFAULT 'pending',
 created_at timestamptz NOT NULL DEFAULT now(),UNIQUE(feed_id,fingerprint));
CREATE TABLE IF NOT EXISTS notification_outbox(
 id uuid PRIMARY KEY,event_key text NOT NULL UNIQUE,job_id uuid REFERENCES jobs(id),
 payload jsonb NOT NULL,state text NOT NULL DEFAULT 'pending',attempts integer NOT NULL DEFAULT 0,
 next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,error text NOT NULL DEFAULT '',sent_at timestamptz);
CREATE TABLE IF NOT EXISTS search_results(id uuid PRIMARY KEY,secret text NOT NULL,expires_at timestamptz NOT NULL);
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS next_run timestamptz NOT NULL DEFAULT now();
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS lease_until timestamptz;
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS attempts integer NOT NULL DEFAULT 0;
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS error text NOT NULL DEFAULT '';
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS transferred_at timestamptz;
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS manual_run boolean NOT NULL DEFAULT false;
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS display_title text NOT NULL DEFAULT '';
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS transfer_started_at timestamptz;
ALTER TABLE feeds ADD COLUMN IF NOT EXISTS manual_requested boolean NOT NULL DEFAULT false;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS emby_source_id text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS replica_tasks(
 id uuid PRIMARY KEY,source_id uuid NOT NULL REFERENCES resources(id),target_id uuid NOT NULL REFERENCES connectors(id),
 state text NOT NULL DEFAULT 'queued',context jsonb NOT NULL DEFAULT '{}',attempts integer NOT NULL DEFAULT 0,
 error text NOT NULL DEFAULT '',lease_until timestamptz,next_run timestamptz NOT NULL DEFAULT now(),
 created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),UNIQUE(source_id,target_id));
ALTER TABLE resources ADD COLUMN IF NOT EXISTS expires_at timestamptz;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS retired_at timestamptz;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS provider_file_id text NOT NULL DEFAULT '';
ALTER TABLE resources ADD COLUMN IF NOT EXISTS provider_hash text NOT NULL DEFAULT '';
ALTER TABLE resources ADD COLUMN IF NOT EXISTS last_seen_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE index_cursors ADD COLUMN IF NOT EXISTS scan_started_at timestamptz NOT NULL DEFAULT now();
CREATE TABLE IF NOT EXISTS remote_delete_receipts(
 resource_id uuid PRIMARY KEY REFERENCES resources(id),state text NOT NULL DEFAULT 'prepared',
 proof jsonb NOT NULL,attempts integer NOT NULL DEFAULT 0,error text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now(),completed_at timestamptz);
CREATE TABLE IF NOT EXISTS disk_reservations(job_id uuid PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,bytes bigint NOT NULL,updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS source_search_cache(key text PRIMARY KEY,value text NOT NULL,expires_at timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS resource_deletions(id uuid PRIMARY KEY,resource_id uuid NOT NULL,secret text NOT NULL,state text NOT NULL DEFAULT 'pending',attempts integer NOT NULL DEFAULT 0,error text NOT NULL DEFAULT '',next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS resource_suppressions(key text PRIMARY KEY,created_at timestamptz NOT NULL DEFAULT now());
ALTER TABLE requests ADD COLUMN IF NOT EXISTS archived_at timestamptz;
ALTER TABLE requests ADD COLUMN IF NOT EXISTS job_record_state text NOT NULL DEFAULT '';
ALTER TABLE requests ADD COLUMN IF NOT EXISTS job_record_id uuid;
CREATE TABLE IF NOT EXISTS account_waiters(id uuid PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,expires_at timestamptz NOT NULL);
CREATE INDEX IF NOT EXISTS account_waiters_live ON account_waiters(connector_id,expires_at);

ALTER TABLE sessions ADD COLUMN IF NOT EXISTS username text;
ALTER TABLE subscriptions DROP CONSTRAINT IF EXISTS subscriptions_interval_seconds_check;
ALTER TABLE subscriptions ADD CONSTRAINT subscriptions_interval_seconds_check CHECK(interval_seconds BETWEEN 600 AND 604800);
CREATE TABLE IF NOT EXISTS proxy_transfers(id uuid PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,viewer text NOT NULL,bytes bigint NOT NULL DEFAULT 0,expires_at timestamptz NOT NULL);
CREATE INDEX IF NOT EXISTS proxy_transfers_live ON proxy_transfers(expires_at);
CREATE TABLE IF NOT EXISTS pt_download_reservations(job_key text PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,bytes bigint NOT NULL CHECK(bytes>=0),proof jsonb NOT NULL DEFAULT '{}',created_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS pt_download_reservations_day ON pt_download_reservations(connector_id,created_at);
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS inventory_next_run timestamptz NOT NULL DEFAULT now();
CREATE INDEX IF NOT EXISTS jobs_request_inventory ON jobs(inventory_next_run) WHERE state='blocked' AND context->>'dispatch_hold'='true' AND archived_at IS NULL;
CREATE INDEX IF NOT EXISTS resources_request_inventory ON resources((identity->>'source'),(identity->>'media_id'),(identity->>'media_type')) WHERE available AND verified_at IS NOT NULL AND emby_item_id<>'' AND retired_at IS NULL;
CREATE INDEX IF NOT EXISTS jobs_inventory_files ON jobs USING gin((context->'files') jsonb_path_ops) WHERE state='completed';
CREATE TABLE IF NOT EXISTS resource_repairs(
 resource_id uuid PRIMARY KEY REFERENCES resources(id) ON DELETE CASCADE,
 state text NOT NULL DEFAULT 'queued',context jsonb NOT NULL DEFAULT '{}',attempts integer NOT NULL DEFAULT 0,
 error text NOT NULL DEFAULT '',next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,
 updated_at timestamptz NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS resource_repairs_due ON resource_repairs(next_run) WHERE state='queued';
CREATE TABLE IF NOT EXISTS account_task_waiters(
 id uuid PRIMARY KEY,connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,expires_at timestamptz NOT NULL);
CREATE INDEX IF NOT EXISTS account_task_waiters_live ON account_task_waiters(connector_id,expires_at);

CREATE TABLE IF NOT EXISTS recovery_codes(key text PRIMARY KEY,username text NOT NULL,purpose text NOT NULL,code_hash text NOT NULL,address_hash text NOT NULL,attempts integer NOT NULL DEFAULT 0,expires_at timestamptz NOT NULL,created_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS subtitle_files(connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,path text NOT NULL,size bigint NOT NULL,fingerprint text NOT NULL,seen_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(connector_id,path));
CREATE TABLE IF NOT EXISTS subtitle_jobs(resource_id uuid PRIMARY KEY REFERENCES resources(id) ON DELETE CASCADE,state text NOT NULL DEFAULT 'queued',error text NOT NULL DEFAULT '',attempts integer NOT NULL DEFAULT 0,next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,updated_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS mirror_demands(source_id uuid PRIMARY KEY REFERENCES resources(id) ON DELETE CASCADE,reason text NOT NULL,expires_at timestamptz NOT NULL,created_at timestamptz NOT NULL DEFAULT now());

ALTER TABLE mirror_demands ADD COLUMN IF NOT EXISTS next_run timestamptz NOT NULL DEFAULT now();
CREATE TABLE IF NOT EXISTS cloud_share_receipts(id uuid PRIMARY KEY,owner_key text UNIQUE NOT NULL,connector_id uuid REFERENCES connectors(id) ON DELETE SET NULL,task_id uuid REFERENCES replica_tasks(id) ON DELETE SET NULL,source_id uuid REFERENCES resources(id) ON DELETE SET NULL,secret text NOT NULL DEFAULT '',file_id text NOT NULL DEFAULT '',state text NOT NULL,created_at timestamptz NOT NULL DEFAULT now(),expires_at timestamptz NOT NULL DEFAULT now()+interval '1 day',next_run timestamptz NOT NULL DEFAULT now(),lease_until timestamptz,attempts integer NOT NULL DEFAULT 0,error text NOT NULL DEFAULT '');

CREATE TABLE IF NOT EXISTS dian_unlocks(connector_id uuid NOT NULL REFERENCES connectors(id) ON DELETE CASCADE,candidate text NOT NULL,day date NOT NULL,cost integer NOT NULL CHECK(cost>=0),state text NOT NULL,secret text NOT NULL DEFAULT '',PRIMARY KEY(connector_id,candidate));
CREATE TABLE IF NOT EXISTS mirror_heat(viewer text NOT NULL,item_id text NOT NULL,media_source_id text NOT NULL,last_seen timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(viewer,item_id,media_source_id));
CREATE INDEX IF NOT EXISTS mirror_heat_recent ON mirror_heat(last_seen);

-- Host-proven container incarnation ownership; never applied to playback leases.
CREATE OR REPLACE FUNCTION jw_lease_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.lease_until IS NOT NULL AND (TG_OP='INSERT' OR NEW.lease_until IS DISTINCT FROM OLD.lease_until) THEN
  NEW.owner_instance:=nullif(current_setting('jianwei.owner',true),'');
 END IF;
 RETURN NEW;
END $$;
ALTER TABLE account_leases ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE account_leases ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
ALTER TABLE account_waiters ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE account_waiters ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
ALTER TABLE account_task_waiters ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE account_task_waiters ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE jobs ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON jobs;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON jobs FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();
ALTER TABLE replica_tasks ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE replica_tasks ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON replica_tasks;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON replica_tasks FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();
ALTER TABLE resource_automation ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE resource_automation ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON resource_automation;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON resource_automation FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();
ALTER TABLE feed_entries ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE feed_entries ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON feed_entries;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON feed_entries FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();
ALTER TABLE subscriptions ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE subscriptions ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON subscriptions;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON subscriptions FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();

ALTER TABLE mirror_demands ADD COLUMN IF NOT EXISTS client_secret text NOT NULL DEFAULT '';

ALTER TABLE feeds ADD COLUMN IF NOT EXISTS owner_instance text;
ALTER TABLE feeds ALTER COLUMN owner_instance SET DEFAULT nullif(current_setting('jianwei.owner',true),'');
DROP TRIGGER IF EXISTS jw_owner ON feeds;
CREATE TRIGGER jw_owner BEFORE INSERT OR UPDATE OF lease_until ON feeds FOR EACH ROW EXECUTE FUNCTION jw_lease_owner();

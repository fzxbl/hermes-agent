"""DDL for the Postgres backend: the session/authority core, one copy per profile schema.

Mirrors ``persistence/sqlite/_schema_ddl.py`` column for column so repository SQL reads the same
names. Type mapping: INTEGER -> bigint, REAL -> double precision, BLOB -> bytea, TEXT stays text
(JSON columns stay text, as in sqlite). Flag columns stay 0/1 integers so ``active = 1`` means the
same thing on both backends. AUTOINCREMENT ids are ``bigint GENERATED ALWAYS AS IDENTITY``.

The one function it defines, ``cfg_marker``, reads a JSON marker of a text cell and answers NULL for a cell that is not
JSON (sqlite's ``json_extract`` over ``json_valid``), so lineage predicates never fail on a damaged ``model_config``.

Deliberately absent: the FTS5 shadow tables (``pg_trgm`` GIN indexes cover the same columns), the
sqlite triggers (repositories maintain ``transcript_revision`` / ``display_order`` / ``message_uid``
themselves), and the worker ledger and hosted-room tables, which this backend does not serve yet.
"""

from __future__ import annotations

from psycopg import Connection, sql

from persistence.authority.vocabulary import CRON_PRINCIPAL_ID

SCHEMA_VERSION = 1

# pg_trgm lives in ``public`` so every profile schema shares one operator class.
_EXTENSION_SQL = "CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public"

SCHEMA_SQL = """
-- A JSON marker of a text cell, NULL when the cell is not JSON or not an object holding the key (sqlite's
-- json_extract over json_valid). ``model_config`` is a text column a damaged row may hold garbage in.
CREATE OR REPLACE FUNCTION cfg_marker(cfg text, marker text) RETURNS text
LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $fn$
BEGIN
    RETURN cfg::jsonb ->> marker;
EXCEPTION WHEN others THEN
    RETURN NULL;
END
$fn$;

CREATE TABLE IF NOT EXISTS schema_version (
    version bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS state_meta (
    key text PRIMARY KEY,
    value text,
    seq bigint GENERATED ALWAYS AS IDENTITY
);

CREATE TABLE IF NOT EXISTS system_prompts (
    hash text PRIMARY KEY,
    prompt text NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    id text PRIMARY KEY,
    runtime_revision bigint NOT NULL DEFAULT 0,
    runtime_generation bigint NOT NULL DEFAULT 0,
    source text NOT NULL,
    created_source text,
    user_id text,
    session_key text,
    chat_id text,
    chat_type text,
    thread_id text,
    display_name text,
    origin_json text,
    expiry_finalized bigint DEFAULT 0,
    model text,
    model_config text,
    system_prompt text,
    system_prompt_hash text REFERENCES system_prompts(hash),
    parent_session_id text REFERENCES sessions(id),
    started_at double precision NOT NULL,
    ended_at double precision,
    end_reason text,
    message_count bigint DEFAULT 0,
    tool_call_count bigint DEFAULT 0,
    input_tokens bigint DEFAULT 0,
    output_tokens bigint DEFAULT 0,
    cache_read_tokens bigint DEFAULT 0,
    cache_write_tokens bigint DEFAULT 0,
    reasoning_tokens bigint DEFAULT 0,
    cwd text,
    git_branch text,
    git_repo_root text,
    git_metadata_generation bigint NOT NULL DEFAULT 0,
    billing_provider text,
    billing_base_url text,
    billing_mode text,
    estimated_cost_usd double precision,
    actual_cost_usd double precision,
    cost_status text,
    cost_source text,
    pricing_version text,
    title text,
    title_source text,
    last_activity_at double precision,
    last_activity_description text,
    last_activity_provenance text,
    api_call_count bigint DEFAULT 0,
    handoff_state text,
    handoff_platform text,
    handoff_error text,
    compression_failure_cooldown_until double precision,
    compression_failure_error text,
    compression_fallback_streak bigint NOT NULL DEFAULT 0,
    compression_ineffective_count bigint NOT NULL DEFAULT 0,
    compression_recovery_deadline double precision,
    compression_overload_streak bigint NOT NULL DEFAULT 0,
    profile_name text,
    transport_profile text,
    rewind_count bigint NOT NULL DEFAULT 0,
    archived bigint NOT NULL DEFAULT 0,
    auto_archived bigint NOT NULL DEFAULT 0,
    pinned bigint NOT NULL DEFAULT 0,
    hidden bigint NOT NULL DEFAULT 0,
    last_read_at double precision,
    tool_names text,
    transcript_revision bigint NOT NULL DEFAULT 0,
    prompt_cache_clock text
);

CREATE TABLE IF NOT EXISTS messages (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    session_id text NOT NULL REFERENCES sessions(id),
    role text NOT NULL,
    content text,
    tool_call_id text,
    tool_calls text,
    tool_name text,
    effect_disposition text,
    timestamp double precision NOT NULL,
    token_count bigint,
    finish_reason text,
    reasoning text,
    reasoning_content text,
    reasoning_details text,
    codex_reasoning_items text,
    codex_message_items text,
    platform_message_id text,
    observed bigint DEFAULT 0,
    _compressed_summary bigint NOT NULL DEFAULT 0,
    active bigint NOT NULL DEFAULT 1,
    compacted bigint NOT NULL DEFAULT 0,
    api_content text,
    display_kind text,
    display_metadata text,
    display_identity bytea,
    display_order bigint,
    message_uid text,
    absorbed_message_uids text,
    tool_call_uids text,
    tool_call_uid text
);

CREATE TABLE IF NOT EXISTS conversation_generations (
    source text NOT NULL,
    session_key text NOT NULL,
    generation bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (source, session_key)
);

CREATE TABLE IF NOT EXISTS session_model_usage (
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    model text NOT NULL,
    billing_provider text NOT NULL DEFAULT '',
    billing_base_url text NOT NULL DEFAULT '',
    billing_mode text NOT NULL DEFAULT '',
    task text NOT NULL DEFAULT '',
    api_call_count bigint NOT NULL DEFAULT 0,
    input_tokens bigint NOT NULL DEFAULT 0,
    output_tokens bigint NOT NULL DEFAULT 0,
    cache_read_tokens bigint NOT NULL DEFAULT 0,
    cache_write_tokens bigint NOT NULL DEFAULT 0,
    reasoning_tokens bigint NOT NULL DEFAULT 0,
    estimated_cost_usd double precision NOT NULL DEFAULT 0,
    actual_cost_usd double precision NOT NULL DEFAULT 0,
    cost_status text,
    cost_source text,
    first_seen double precision,
    last_seen double precision,
    PRIMARY KEY (session_id, model, billing_provider, billing_base_url, billing_mode, task)
);

CREATE TABLE IF NOT EXISTS runtime_epoch (
    singleton bigint PRIMARY KEY CHECK (singleton = 1),
    epoch bigint NOT NULL CHECK (epoch > 0),
    instance_id text NOT NULL
);

CREATE TABLE IF NOT EXISTS session_admissions (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    admission_id text NOT NULL UNIQUE,
    request_id text NOT NULL,
    principal_id text NOT NULL,
    target_session_id text NOT NULL REFERENCES sessions(id) ON DELETE RESTRICT,
    lineage_json text NOT NULL,
    payload_json text NOT NULL,
    payload_digest text NOT NULL,
    intent text NOT NULL CHECK (intent IN ('queue','steer','redirect')),
    status text NOT NULL CHECK (status IN ('queued','started','unknown','terminal')),
    outcome text,
    owner_epoch bigint,
    generation bigint,
    UNIQUE (principal_id, target_session_id, request_id),
    CHECK (status <> 'started' OR (owner_epoch IS NOT NULL AND generation IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS session_turn_leases (
    conversation_id text PRIMARY KEY,
    holder text NOT NULL,
    acquired_at double precision NOT NULL,
    expires_at double precision NOT NULL
);

CREATE TABLE IF NOT EXISTS compression_locks (
    session_id text PRIMARY KEY,
    holder text NOT NULL,
    acquired_at double precision NOT NULL,
    expires_at double precision NOT NULL
);

CREATE TABLE IF NOT EXISTS async_delegations (
    delegation_id text PRIMARY KEY,
    origin_session text NOT NULL,
    origin_ui_session_id text NOT NULL DEFAULT '',
    parent_session_id text,
    state text NOT NULL,
    dispatched_at double precision NOT NULL,
    completed_at double precision,
    updated_at double precision NOT NULL,
    event_json text,
    result_json text,
    delivery_state text NOT NULL DEFAULT 'pending',
    delivery_attempts bigint NOT NULL DEFAULT 0,
    delivered_at double precision,
    owner_pid bigint,
    owner_started_at bigint,
    task_json text,
    owner_execution_id text,
    delivery_claim text,
    delivery_claimed_at double precision,
    origin_session_id text NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS resumable_subagents (
    subagent_id text PRIMARY KEY,
    state text NOT NULL,
    pinned bigint NOT NULL DEFAULT 0,
    stop_cause text,
    owner_pid bigint,
    owner_started_at bigint,
    record_json text NOT NULL,
    created_at double precision NOT NULL,
    updated_at double precision NOT NULL,
    expires_at double precision
);

CREATE TABLE IF NOT EXISTS delivery_obligations (
    obligation_id text PRIMARY KEY,
    session_key text NOT NULL,
    platform text NOT NULL,
    chat_id text NOT NULL,
    thread_id text,
    content text NOT NULL,
    state text NOT NULL,
    attempts bigint NOT NULL DEFAULT 0,
    created_at double precision NOT NULL,
    updated_at double precision NOT NULL,
    owner_pid bigint,
    owner_started_at bigint,
    last_error text,
    adapter_profile text
);

CREATE TABLE IF NOT EXISTS gateway_routing (
    scope text NOT NULL DEFAULT '',
    session_key text NOT NULL,
    entry_json text NOT NULL,
    updated_at double precision NOT NULL,
    PRIMARY KEY (scope, session_key)
);

CREATE TABLE IF NOT EXISTS gateway_heartbeats (
    backend_id text PRIMARY KEY,
    pid bigint NOT NULL,
    started_at double precision NOT NULL,
    last_heartbeat double precision NOT NULL,
    profile text NOT NULL DEFAULT '',
    host text NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS gateway_hygiene_state (
    session_key text PRIMARY KEY,
    failure_streak bigint NOT NULL DEFAULT 0
);

-- Telegram DM topic state, keyed by the ROUTED profile (a row label inside this schema, never a store selector). The
-- tables exist from the start; ``prepare_topic_storage`` only stamps the topic schema version into ``state_meta``.
CREATE TABLE IF NOT EXISTS telegram_dm_topic_mode (
    profile_name text NOT NULL DEFAULT 'default',
    chat_id text NOT NULL,
    user_id text NOT NULL,
    enabled bigint NOT NULL DEFAULT 1,
    activated_at double precision NOT NULL,
    updated_at double precision NOT NULL,
    has_topics_enabled bigint,
    allows_users_to_create_topics bigint,
    capability_checked_at double precision,
    intro_message_id text,
    pinned_message_id text,
    PRIMARY KEY (profile_name, chat_id)
);

CREATE TABLE IF NOT EXISTS telegram_dm_topic_bindings (
    profile_name text NOT NULL DEFAULT 'default',
    chat_id text NOT NULL,
    thread_id text NOT NULL,
    user_id text NOT NULL,
    session_key text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    managed_mode text NOT NULL DEFAULT 'auto',
    linked_at double precision NOT NULL,
    updated_at double precision NOT NULL,
    PRIMARY KEY (profile_name, chat_id, thread_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_telegram_dm_topic_bindings_session ON telegram_dm_topic_bindings(session_id);
CREATE INDEX IF NOT EXISTS idx_telegram_dm_topic_bindings_user ON telegram_dm_topic_bindings(profile_name, user_id, chat_id);

CREATE INDEX IF NOT EXISTS idx_sessions_source ON sessions(source);
CREATE INDEX IF NOT EXISTS idx_sessions_source_id ON sessions(source, id);
CREATE INDEX IF NOT EXISTS idx_sessions_parent ON sessions(parent_session_id);
CREATE INDEX IF NOT EXISTS idx_sessions_started ON sessions(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_session_key ON sessions(session_key, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_gateway_peer
    ON sessions(source, user_id, chat_id, chat_type, thread_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_handoff_state ON sessions(handoff_state, started_at);
CREATE INDEX IF NOT EXISTS idx_sessions_system_prompt_hash ON sessions(system_prompt_hash);
CREATE INDEX IF NOT EXISTS idx_sessions_effective_activity
    ON sessions((COALESCE(last_activity_at, started_at)) DESC, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_local_created_started
    ON sessions(created_source, started_at DESC) WHERE source = 'local';
CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_messages_session_id ON messages(session_id, id);
CREATE INDEX IF NOT EXISTS idx_messages_session_active ON messages(session_id, active, timestamp);
CREATE INDEX IF NOT EXISTS idx_messages_assistant_calls_by_session
    ON messages(session_id) WHERE role = 'assistant' AND tool_calls IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_display_page
    ON messages(session_id, display_order, active DESC, id DESC) WHERE active = 1 OR compacted = 1;
CREATE INDEX IF NOT EXISTS idx_messages_display_backfill
    ON messages(session_id)
    WHERE (display_order IS NULL OR display_identity IS NULL) AND (active = 1 OR compacted = 1);
CREATE INDEX IF NOT EXISTS idx_messages_display_identity
    ON messages(session_id, display_identity, display_order)
    WHERE display_identity IS NOT NULL AND (active = 1 OR compacted = 1);
CREATE INDEX IF NOT EXISTS idx_messages_session_uid ON messages(session_id, message_uid) WHERE active = 1;
CREATE INDEX IF NOT EXISTS idx_session_admissions_pending
    ON session_admissions(target_session_id, status, seq);
CREATE INDEX IF NOT EXISTS idx_session_admissions_cron_request
    ON session_admissions(principal_id, request_id, target_session_id)
    WHERE principal_id = '""" + CRON_PRINCIPAL_ID + """';
CREATE INDEX IF NOT EXISTS idx_compression_locks_expires ON compression_locks(expires_at);
CREATE INDEX IF NOT EXISTS idx_session_turn_leases_expires ON session_turn_leases(expires_at);
CREATE INDEX IF NOT EXISTS idx_session_model_usage_session ON session_model_usage(session_id);
CREATE INDEX IF NOT EXISTS idx_session_model_usage_model ON session_model_usage(model);
CREATE INDEX IF NOT EXISTS idx_async_delegations_delivery ON async_delegations(delivery_state, completed_at);

-- Substring search in place of sqlite's FTS5 (messages_fts / messages_fts_trigram).
CREATE INDEX IF NOT EXISTS idx_messages_content_trgm ON messages USING gin (content public.gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_messages_tool_name_trgm ON messages USING gin (tool_name public.gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_messages_tool_calls_trgm ON messages USING gin (tool_calls public.gin_trgm_ops);
CREATE INDEX IF NOT EXISTS idx_sessions_title_trgm ON sessions USING gin (title public.gin_trgm_ops);
"""


# The advisory-lock key namespace for schema bootstrap. ``CREATE SCHEMA``/``CREATE ... IF NOT EXISTS`` are not
# atomic against a concurrent catalog insert, so two pools first-touching one schema race into a UniqueViolation on
# pg_namespace/pg_type. Holding one per-schema transaction-scoped advisory lock across the whole DDL serializes them;
# the distinct string prefix keeps the key off the per-session locks the repositories take (hashtextextended of a
# session id).
_SCHEMA_INIT_LOCK_PREFIX = "hermes_schema_init:"
SCHEMA_INIT_LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))"


def schema_init_lock_key(schema: str) -> str:
    """The advisory-lock input string for one schema's bootstrap, namespaced off the repositories' per-session locks."""
    return _SCHEMA_INIT_LOCK_PREFIX + schema


def init_schema(conn: Connection, schema: str) -> None:
    """Create (idempotently) the core tables and indexes inside ``schema`` and commit.

    ``schema`` is escaped as an identifier and pinned as ``search_path`` for this transaction only,
    so the shared connection's own setting is untouched. A per-schema transaction-scoped advisory lock is taken
    first, so two pools bootstrapping the same schema concurrently serialize rather than race the catalog inserts.
    """
    with conn.transaction():
        conn.execute(SCHEMA_INIT_LOCK_SQL, (schema_init_lock_key(schema),))
        conn.execute(_EXTENSION_SQL)
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
        conn.execute("SELECT set_config('search_path', %s, true)", (f"{schema},public",))
        conn.execute(SCHEMA_SQL)
        conn.execute(
            "INSERT INTO schema_version (version) SELECT %s WHERE NOT EXISTS (SELECT 1 FROM schema_version)",
            (SCHEMA_VERSION,),
        )
        conn.execute(
            "INSERT INTO state_meta (key, value) VALUES ('schema_version', %s) ON CONFLICT (key) DO NOTHING",
            (str(SCHEMA_VERSION),),
        )

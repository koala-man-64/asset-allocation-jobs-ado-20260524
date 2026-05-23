BEGIN;

CREATE TABLE IF NOT EXISTS core.gold_sync_shard_state (
    domain TEXT NOT NULL,
    layout_version TEXT NOT NULL,
    date_start DATE NOT NULL,
    date_end DATE NOT NULL,
    shard_key TEXT NOT NULL,
    source_commit DOUBLE PRECISION,
    source_manifest TEXT,
    source_hash TEXT,
    status TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    symbol_count INTEGER NOT NULL DEFAULT 0,
    deleted_rows INTEGER NOT NULL DEFAULT 0,
    upserted_rows INTEGER NOT NULL DEFAULT 0,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    error TEXT,
    PRIMARY KEY (domain, layout_version, date_start, date_end, shard_key),
    CONSTRAINT gold_sync_shard_state_date_order CHECK (date_start <= date_end),
    CONSTRAINT gold_sync_shard_state_counts_nonnegative CHECK (
        row_count >= 0
        AND symbol_count >= 0
        AND deleted_rows >= 0
        AND upserted_rows >= 0
    ),
    CONSTRAINT gold_sync_shard_state_status_check CHECK (
        status IN ('pending', 'running', 'success', 'failed', 'retry_pending', 'shadow')
    )
);

CREATE INDEX IF NOT EXISTS idx_gold_sync_shard_state_domain_status
    ON core.gold_sync_shard_state(domain, layout_version, status, synced_at DESC);

CREATE INDEX IF NOT EXISTS idx_gold_sync_shard_state_domain_date_shard
    ON core.gold_sync_shard_state(domain, layout_version, date_start, date_end, shard_key);

COMMENT ON TABLE core.gold_sync_shard_state IS
    'Additive market Gold sync control state for date ranges and symbol-hash shards during alpha26-to-shard migration.';

COMMENT ON COLUMN core.gold_sync_shard_state.shard_key IS
    'Stable shard key such as symbol_hash_07; alpha26 compatibility remains in core.gold_sync_state.';

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'backtest_service') THEN
    GRANT SELECT ON TABLE core.gold_sync_shard_state TO backtest_service;
  END IF;
END $$;

COMMIT;

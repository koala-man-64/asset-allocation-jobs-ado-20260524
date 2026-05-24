from __future__ import annotations

from pathlib import Path


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def test_move_public_tables_to_core_handles_prior_public_symbols_shape() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0016_move_public_tables_to_core.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "IF to_regclass('public.symbols') IS NOT NULL THEN" in text, (
        "0016 must only move public.symbols when the prior table still exists"
    )
    assert "information_schema.columns" in text, (
        "0016 must inspect prior public.symbols columns before referencing them"
    )
    assert "column_name = 'source_alpha_vantage'" in text, (
        "0016 must detect the prior source_alpha_vantage column"
    )
    assert "column_name = 'source_alphavantage'" in text, (
        "0016 must tolerate environments where source_alphavantage exists instead"
    )
    assert "EXECUTE format($symbols_move$" in text, (
        "0016 must build the public.symbols move dynamically to avoid invalid column references"
    )
    assert "COALESCE(source_alpha_vantage, source_alphavantage, FALSE)" not in text, (
        "0016 must not statically reference both previous source columns in the SELECT list"
    )


def test_apply_postgres_migrations_streams_file_inputs_to_docker_psql() -> None:
    repo_root = _repo_root()
    script = repo_root / "scripts" / "apply_postgres_migrations.ps1"
    text = script.read_text(encoding="utf-8")

    assert '$dockerArgs += "-f"' in text, (
        "apply_postgres_migrations must preserve -f when rewriting Docker psql args"
    )
    assert '$dockerArgs += "-"' in text, (
        "apply_postgres_migrations must rewrite Docker file inputs to stdin"
    )
    assert 'Get-Content -Path $dockerStdinPath -Raw -Encoding UTF8 | & docker @cmd' in text, (
        "apply_postgres_migrations must stream migration SQL into dockerized psql"
    )


def test_gold_sync_migration_rebuilds_incompatible_gold_tables_without_backup_renames() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0019_gold_postgres_sync.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "DROP TABLE gold.market_data;" in text
    assert "DROP TABLE gold.finance_data;" in text
    assert "DROP TABLE gold.earnings_data;" in text
    assert "DROP TABLE gold.price_target_data;" in text
    assert "ALTER TABLE gold.market_data RENAME TO" not in text
    assert "_0006" not in text


def test_cleanup_migration_drops_noncanonical_gold_tables() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0029_drop_noncanonical_gold_tables.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "FROM pg_tables" in text
    assert "schemaname = 'gold'" in text
    assert "tablename NOT IN (" in text
    assert "DROP TABLE IF EXISTS gold.%I" in text


def test_drop_forward_pe_migration_rebuilds_finance_view_before_column_drop() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0028_drop_forward_pe_from_gold_finance.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "DROP VIEW IF EXISTS gold.finance_data_by_date;" in text
    assert "ALTER TABLE IF EXISTS gold.finance_data" in text
    assert "DROP COLUMN IF EXISTS forward_pe;" in text
    assert "CREATE OR REPLACE VIEW gold.finance_data_by_date AS" in text
    assert "SELECT * FROM gold.finance_data;" in text
    assert "GRANT SELECT ON TABLE gold.finance_data_by_date TO backtest_service;" in text


def test_alpha_vantage_source_unification_migration_drops_legacy_alias_column() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0030_unify_alpha_vantage_symbol_source.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "ALTER TABLE core.symbols ADD COLUMN IF NOT EXISTS source_alpha_vantage BOOLEAN;" in text
    assert "column_name = 'source_alphavantage'" in text
    assert "COALESCE(source_alpha_vantage, source_alphavantage, FALSE)" in text
    assert "DROP COLUMN source_alphavantage" in text


def test_gold_column_lookup_migration_defines_constraints_and_indexes() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0031_gold_column_lookup.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS gold.column_lookup" in text
    assert "PRIMARY KEY (schema_name, table_name, column_name)" in text
    assert "CHECK (schema_name = 'gold')" in text
    assert "calculation_type IN ('source', 'derived_sql', 'derived_python', 'external', 'manual')" in text
    assert "status IN ('draft', 'reviewed', 'approved')" in text
    assert "idx_gold_column_lookup_schema_table" in text
    assert "idx_gold_column_lookup_status" in text
    assert "USING GIN (calculation_dependencies)" in text


def test_add_gold_finance_ratio_columns_migration_rebuilds_view_and_adds_ratio_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0033_add_gold_finance_ratio_columns.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "DROP VIEW IF EXISTS gold.finance_data_by_date;" in text
    assert "ALTER TABLE IF EXISTS gold.finance_data" in text
    assert "ADD COLUMN IF NOT EXISTS price_to_book DOUBLE PRECISION" in text
    assert "ADD COLUMN IF NOT EXISTS current_ratio DOUBLE PRECISION" in text
    assert "ADD COLUMN IF NOT EXISTS free_cash_flow DOUBLE PRECISION" in text
    assert "CREATE OR REPLACE VIEW gold.finance_data_by_date AS" in text
    assert "SELECT * FROM gold.finance_data;" in text
    assert "GRANT SELECT ON TABLE gold.finance_data_by_date TO backtest_service;" in text


def test_backtest_results_cutover_migration_creates_result_tables_and_v2_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0034_backtest_results_postgres_cutover.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.backtest_run_summary" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_timeseries" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_rolling_metrics" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_trades" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_selection_trace" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_regime_trace" in text
    assert "ADD COLUMN IF NOT EXISTS results_ready_at TIMESTAMPTZ" in text
    assert "ADD COLUMN IF NOT EXISTS results_schema_version SMALLINT NOT NULL DEFAULT 1" in text
    assert "period_return DOUBLE PRECISION" in text
    assert "window_periods INTEGER" in text
    assert "ALTER TABLE core.backtest_timeseries" in text
    assert "ALTER TABLE core.backtest_rolling_metrics" in text
    assert "DROP COLUMN IF EXISTS summary_json" in text
    assert "DROP COLUMN IF EXISTS artifact_manifest_path" in text
    assert "DROP COLUMN IF EXISTS output_dir" in text
    assert "DROP COLUMN IF EXISTS adls_container" in text
    assert "DROP COLUMN IF EXISTS adls_prefix" in text


def test_backtest_summary_metrics_v3_migration_adds_cost_and_exposure_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0035_backtest_summary_metrics_v3.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "gross_total_return DOUBLE PRECISION" in text
    assert "gross_annualized_return DOUBLE PRECISION" in text
    assert "total_commission DOUBLE PRECISION" in text
    assert "total_slippage_cost DOUBLE PRECISION" in text
    assert "total_transaction_cost DOUBLE PRECISION" in text
    assert "cost_drag_bps DOUBLE PRECISION" in text
    assert "avg_gross_exposure DOUBLE PRECISION" in text
    assert "avg_net_exposure DOUBLE PRECISION" in text
    assert "sortino_ratio DOUBLE PRECISION" in text
    assert "calmar_ratio DOUBLE PRECISION" in text


def test_backtest_position_analytics_v4_migration_adds_closed_position_surface() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0036_backtest_position_analytics_v4.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "ADD COLUMN IF NOT EXISTS closed_positions INTEGER" in text
    assert "ADD COLUMN IF NOT EXISTS hit_rate DOUBLE PRECISION" in text
    assert "ADD COLUMN IF NOT EXISTS expectancy_return DOUBLE PRECISION" in text
    assert "ALTER TABLE IF EXISTS core.backtest_trades" in text
    assert "ADD COLUMN IF NOT EXISTS position_id TEXT" in text
    assert "ADD COLUMN IF NOT EXISTS trade_role TEXT" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_closed_positions" in text
    assert "holding_period_bars INTEGER NOT NULL DEFAULT 0" in text
    assert "average_cost DOUBLE PRECISION NOT NULL" in text
    assert "realized_pnl DOUBLE PRECISION NOT NULL" in text
    assert "total_transaction_cost DOUBLE PRECISION NOT NULL DEFAULT 0" in text
    assert "idx_backtest_closed_positions_run_closed_at" in text
    assert "GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE core.backtest_closed_positions TO backtest_service;" in text


def test_results_freshness_migration_creates_refresh_tables_and_canonical_run_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0037_results_freshness.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.ranking_refresh_state" in text
    assert "CHECK (status IN ('idle', 'dirty', 'claimed', 'failed'))" in text
    assert "CREATE TABLE IF NOT EXISTS core.canonical_backtest_targets" in text
    assert "ADD COLUMN IF NOT EXISTS canonical_target_id TEXT" in text
    assert "ADD COLUMN IF NOT EXISTS canonical_fingerprint TEXT" in text
    assert "fk_core_runs_canonical_target" in text


def test_economic_catalyst_migration_creates_serving_tables_and_views() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0038_economic_catalyst_data.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.economic_catalyst_source_state" in text
    assert "CREATE TABLE IF NOT EXISTS gold.economic_catalyst_events" in text
    assert "CREATE TABLE IF NOT EXISTS gold.economic_catalyst_event_versions" in text


def test_default_regime_v2_migration_seeds_canonical_revision_and_activation() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0039_default_regime_v2.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "INSERT INTO core.regime_models" in text
    assert "'default-regime'" in text
    assert "version = GREATEST(core.regime_models.version, EXCLUDED.version)" in text
    assert "highVolEnterThreshold\": 28.0" in text
    assert "highVolExitThreshold\": 28.0" in text
    assert "haltVixThreshold\": 32.0" in text
    assert "haltVixStreakDays\": 2" in text
    assert "WHERE model_name = 'default-regime' AND version = 2" in text
    assert "SELECT 'default-regime', 2, 'migration-0039', NOW()" in text


def test_default_regime_multilabel_cutover_migration_normalizes_tables_and_policy() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0040_default_regime_multilabel_cutover.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS gold.regime_macro_inputs_daily" in text
    assert "rate_2y DOUBLE PRECISION" in text
    assert "rate_10y DOUBLE PRECISION" in text
    assert "curve_2s10s DOUBLE PRECISION" in text
    assert "hy_oas DOUBLE PRECISION" in text
    assert "hy_oas_z_20d DOUBLE PRECISION" in text
    assert "rates_event_flag BOOLEAN" in text
    assert "computed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()" in text
    assert "ADD COLUMN IF NOT EXISTS qqq_close DOUBLE PRECISION" in text
    assert "ADD COLUMN IF NOT EXISTS rsi_14d DOUBLE PRECISION" in text
    assert "ADD PRIMARY KEY (as_of_date, model_name, model_version, regime_code)" in text
    assert "ADD PRIMARY KEY (model_name, model_version, regime_code)" in text
    assert "ADD PRIMARY KEY (model_name, model_version, effective_from_date, regime_code, transition_type)" in text
    assert "ADD COLUMN IF NOT EXISTS active_regimes_json JSONB" in text
    assert "ADD COLUMN IF NOT EXISTS signals_json JSONB" in text
    assert "'mode', 'observe_only'" in text
    assert "'default-regime'," in text
    assert "'Default multi-label observational regime monitor model'" in text
    assert "'migration-0040'" in text


def test_strategy_publication_reconcile_migration_creates_idempotent_signal_table() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0041_strategy_publication_reconcile.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.strategy_publication_reconcile_signals" in text
    assert "PRIMARY KEY (job_key, source_fingerprint)" in text
    assert "CHECK (status IN ('pending', 'processed', 'error'))" in text
    assert "claim_token TEXT" in text
    assert "attempt_count INTEGER NOT NULL DEFAULT 0" in text
    assert "idx_core_strategy_publication_reconcile_pending" in text
    assert "idx_core_strategy_publication_reconcile_claims" in text
    assert "GRANT USAGE ON SCHEMA core" in text
    assert "GRANT SELECT, INSERT, UPDATE ON TABLE core.strategy_publication_reconcile_signals" in text


def test_backtest_research_safe_vnext_migration_adds_diagnostics_and_metadata() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0042_backtest_research_safe_vnext.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.backtest_policy_events" in text
    assert "CREATE TABLE IF NOT EXISTS core.backtest_data_quality_events" in text
    assert "research_integrity_status" in text
    assert "execution_model_quality" in text
    assert "approval_readiness" in text
    assert "data_quality_event_count" in text
    assert "policy_event_count" in text
    assert "idx_backtest_data_quality_events_run_bar_seq" in text
    assert "severity IN ('warning', 'error', 'fatal')" in text


def test_gold_market_contract_reconcile_migration_adds_required_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0043_reconcile_gold_market_output_contract.sql"
    )
    text = migration.read_text(encoding="utf-8")

    required_columns = (
        "dividend_amount",
        "split_coefficient",
        "is_dividend_day",
        "is_split_day",
        "rsi_14d",
        "dist_prev_week_high_atr",
        "dist_prev_week_low_atr",
        "dist_prev_month_high_atr",
        "dist_prev_month_low_atr",
        "position_in_20d_range",
        "position_in_55d_range",
        "swept_sr_resistance_1",
        "swept_sr_support_1",
        "bearish_sweep_magnitude_atr",
        "bullish_sweep_magnitude_atr",
        "bearish_sweep_reclaim_frac",
        "bullish_sweep_reclaim_frac",
        "bars_since_bearish_sweep",
        "bars_since_bullish_sweep",
        "bearish_confirm_after_sweep",
        "bullish_confirm_after_sweep",
        "amihud_20d",
        "amihud_z_252d",
        "dollar_volume_20d",
        "dollar_volume_z_252d",
        "liquidity_stress_score",
    )

    for column in required_columns:
        assert f"ADD COLUMN IF NOT EXISTS {column} " in text

    assert "CREATE OR REPLACE VIEW gold.market_data_by_date AS" in text
    assert "SELECT * FROM gold.market_data;" in text


def test_gold_market_qmom_migration_adds_research_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0045_add_gold_market_qmom_research_columns.sql"
    )
    text = migration.read_text(encoding="utf-8")

    for column in (
        "qmom_adr_pct_20d",
        "qmom_volume_ratio_1d_50d",
        "qmom_range_contraction_5d_20d",
        "qmom_breakout_close_above_20d_high",
        "qmom_breakout_distance_20d_pct",
        "qmom_trend_filter",
        "qmom_daily_research_score",
    ):
        assert f"ADD COLUMN IF NOT EXISTS {column} " in text

    assert "Non-executable Qullamaggie-style research score" in text
    assert "CREATE OR REPLACE VIEW gold.market_data_by_date AS" in text
    assert "SELECT * FROM gold.market_data;" in text


def test_gold_market_runner_discovery_migration_adds_research_columns() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0046_add_gold_market_runner_discovery_columns.sql"
    )
    text = migration.read_text(encoding="utf-8")

    for column in (
        "runner_distance_to_20d_high_pct",
        "runner_distance_to_55d_high_pct",
        "runner_base_age_days",
        "runner_volume_dryup_10d_50d",
        "runner_close_location_value",
        "runner_range_expansion_atr",
        "runner_days_since_breakout",
        "runner_breakout_hold_1d",
        "runner_failed_breakout_1d",
    ):
        assert f"ADD COLUMN IF NOT EXISTS {column} " in text

    assert "Runner-discovery research input" in text
    assert "CREATE OR REPLACE VIEW gold.market_data_by_date AS" in text
    assert "SELECT * FROM gold.market_data;" in text


def test_portfolio_regime_activation_gate_migration_adds_attribution_decision_json() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0044_portfolio_regime_activation_gate.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "ALTER TABLE IF EXISTS core.portfolio_attribution" in text
    assert "ADD COLUMN IF NOT EXISTS regime_activation_json JSONB" in text


def test_quiver_gold_postgres_sync_migration_creates_serving_tables_indexes_and_views() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0047_quiver_gold_postgres_sync.sql"
    )
    text = migration.read_text(encoding="utf-8")

    for table_name in (
        "quiver_political_trading_daily",
        "quiver_government_contracts_daily",
        "quiver_insider_trading_daily",
        "quiver_institutional_holding_changes_daily",
        "quiver_wall_street_bets_daily",
        "quiver_patents_daily",
        "quiver_congress_holdings_daily",
    ):
        assert f"CREATE TABLE IF NOT EXISTS gold.{table_name}" in text
        assert f"CREATE OR REPLACE VIEW gold.{table_name}_by_date AS" in text
        assert f"GRANT SELECT ON TABLE gold.{table_name} TO backtest_service;" in text
        assert f"GRANT SELECT ON TABLE gold.{table_name}_by_date TO backtest_service;" in text

    assert "PRIMARY KEY (as_of_date, symbol)" in text
    assert "buy_count_1d INTEGER" in text
    assert "mentions_30d INTEGER" in text
    assert "mentions_1d INTEGER" in text
    assert "active_symbol_count_1d INTEGER" in text
    assert "patent_count_30d INTEGER" in text
    assert "holding_count_30d INTEGER" in text


def test_market_signals_quiver_daily_measures_migration_is_additive() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0051_market_signals_quiver_daily_measures.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "ALTER TABLE gold.quiver_insider_trading_daily" in text
    assert "ADD COLUMN IF NOT EXISTS buy_count_1d INTEGER" in text
    assert "ADD COLUMN IF NOT EXISTS sell_count_1d INTEGER" in text
    assert "ADD COLUMN IF NOT EXISTS notional_proxy_1d DOUBLE PRECISION" in text
    assert "ALTER TABLE gold.quiver_wall_street_bets_daily" in text
    assert "ADD COLUMN IF NOT EXISTS mentions_1d INTEGER" in text
    assert "ADD COLUMN IF NOT EXISTS active_symbol_count_1d INTEGER" in text
    assert "DROP TABLE" not in text


def test_backtest_benchmark_attribution_v9_migration_adds_jsonb_summary_surface() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0052_backtest_benchmark_attribution_v9.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "ADD COLUMN IF NOT EXISTS benchmark_attribution_json JSONB" in text
    assert "backtest_run_summary_benchmark_attribution_json_check" in text
    assert "jsonb_typeof(benchmark_attribution_json) = 'object'" in text


def test_gold_market_sync_shard_state_migration_is_additive_control_state() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0050_gold_market_sync_shard_state.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "CREATE TABLE IF NOT EXISTS core.gold_sync_shard_state" in text
    assert "PRIMARY KEY (domain, layout_version, date_start, date_end, shard_key)" in text
    assert "CHECK (date_start <= date_end)" in text
    assert "CREATE INDEX IF NOT EXISTS idx_gold_sync_shard_state_domain_date_shard" in text
    assert "GRANT SELECT ON TABLE core.gold_sync_shard_state TO backtest_service;" in text
    assert "ALTER TABLE gold.market_data" not in text
    assert "DROP TABLE" not in text


def test_alternative_data_universe_seed_migration_uses_governed_fields() -> None:
    repo_root = _repo_root()
    migration = (
        repo_root
        / "deploy"
        / "sql"
        / "postgres"
        / "migrations"
        / "0048_seed_alternative_data_universe.sql"
    )
    text = migration.read_text(encoding="utf-8")

    assert "'alternative-data-mentioned'::TEXT AS name" in text
    assert "INSERT INTO core.universe_configs" in text
    assert "INSERT INTO core.universe_config_revisions" in text
    assert "ON CONFLICT (name) DO NOTHING" in text

    for field_id in (
        "alternative.wall_street_bets_observed_date",
        "alternative.insider_trading_observed_date",
        "alternative.congressional_trading_observed_date",
        "alternative.government_contract_observed_date",
        "alternative.institutional_holding_observed_date",
        "alternative.patent_observed_date",
        "alternative.congress_holding_observed_date",
    ):
        assert f"'field', '{field_id}'" in text
    assert "'operator', 'is_not_null'" in text

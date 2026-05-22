BEGIN;

CREATE TABLE IF NOT EXISTS gold.currency_intraday_features (
    symbol TEXT NOT NULL,
    base_currency TEXT NOT NULL,
    quote_currency TEXT NOT NULL,
    provider_symbol TEXT NOT NULL,
    interval TEXT NOT NULL CHECK (interval IN ('1m', '5m', '15m')),
    "timestamp" TIMESTAMPTZ NOT NULL,
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume DOUBLE PRECISION,
    vwap DOUBLE PRECISION,
    transactions BIGINT,
    return_1_bar DOUBLE PRECISION,
    return_5_bar DOUBLE PRECISION,
    return_20_bar DOUBLE PRECISION,
    return_60_bar DOUBLE PRECISION,
    realized_vol_20_bar DOUBLE PRECISION,
    realized_vol_60_bar DOUBLE PRECISION,
    true_range DOUBLE PRECISION,
    atr_14_bar DOUBLE PRECISION,
    hl_range_pct DOUBLE PRECISION,
    sma_20_bar DOUBLE PRECISION,
    sma_50_bar DOUBLE PRECISION,
    sma_200_bar DOUBLE PRECISION,
    sma_20_gt_sma_50 INTEGER,
    sma_50_gt_sma_200 INTEGER,
    above_sma_50 INTEGER,
    rsi_14_bar DOUBLE PRECISION,
    dollar_volume DOUBLE PRECISION,
    dollar_volume_20_bar DOUBLE PRECISION,
    volume_z_20_bar DOUBLE PRECISION,
    vwap_deviation_pct DOUBLE PRECISION,
    computed_at TIMESTAMPTZ,
    source_hash TEXT,
    PRIMARY KEY (symbol, interval, "timestamp")
);

CREATE INDEX IF NOT EXISTS idx_gold_currency_intraday_features_interval_time_symbol
    ON gold.currency_intraday_features(interval, "timestamp" DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_currency_intraday_features_symbol_interval_time
    ON gold.currency_intraday_features(symbol, interval, "timestamp" DESC);

CREATE OR REPLACE VIEW gold.currency_intraday_features_by_timestamp AS
SELECT * FROM gold.currency_intraday_features;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'backtest_service') THEN
    GRANT SELECT ON TABLE gold.currency_intraday_features TO backtest_service;
    GRANT SELECT ON TABLE gold.currency_intraday_features_by_timestamp TO backtest_service;
  END IF;
END $$;

COMMIT;

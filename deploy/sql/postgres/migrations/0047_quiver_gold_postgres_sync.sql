BEGIN;

CREATE TABLE IF NOT EXISTS gold.quiver_political_trading_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    purchase_count_30d INTEGER,
    purchase_count_90d INTEGER,
    sale_count_30d INTEGER,
    sale_count_90d INTEGER,
    net_amount_proxy_30d DOUBLE PRECISION,
    net_amount_proxy_90d DOUBLE PRECISION,
    senate_count_30d INTEGER,
    senate_count_90d INTEGER,
    house_count_30d INTEGER,
    house_count_90d INTEGER,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_government_contracts_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    award_count_30d INTEGER,
    award_count_90d INTEGER,
    award_amount_30d DOUBLE PRECISION,
    award_amount_90d DOUBLE PRECISION,
    large_award_flag_30d INTEGER,
    large_award_flag_90d INTEGER,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_insider_trading_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    buy_count_1d INTEGER,
    buy_count_30d INTEGER,
    buy_count_90d INTEGER,
    sell_count_1d INTEGER,
    sell_count_30d INTEGER,
    sell_count_90d INTEGER,
    notional_proxy_1d DOUBLE PRECISION,
    notional_proxy_30d DOUBLE PRECISION,
    notional_proxy_90d DOUBLE PRECISION,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_institutional_holding_changes_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    breadth_30d INTEGER,
    breadth_90d INTEGER,
    net_change_pct_30d DOUBLE PRECISION,
    net_change_pct_90d DOUBLE PRECISION,
    abs_change_pct_30d DOUBLE PRECISION,
    abs_change_pct_90d DOUBLE PRECISION,
    held_normalized_30d DOUBLE PRECISION,
    held_normalized_90d DOUBLE PRECISION,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_wall_street_bets_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    mentions_1d INTEGER,
    mentions_30d INTEGER,
    mentions_90d INTEGER,
    active_symbol_count_1d INTEGER,
    active_days_30d INTEGER,
    active_days_90d INTEGER,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_patents_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    patent_count_30d INTEGER,
    patent_count_90d INTEGER,
    active_days_30d INTEGER,
    active_days_90d INTEGER,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE TABLE IF NOT EXISTS gold.quiver_congress_holdings_daily (
    as_of_date DATE NOT NULL,
    symbol TEXT NOT NULL,
    holding_count_30d INTEGER,
    holding_count_90d INTEGER,
    active_days_30d INTEGER,
    active_days_90d INTEGER,
    PRIMARY KEY (as_of_date, symbol)
);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_political_trading_symbol_date
    ON gold.quiver_political_trading_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_political_trading_date_symbol
    ON gold.quiver_political_trading_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_government_contracts_symbol_date
    ON gold.quiver_government_contracts_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_government_contracts_date_symbol
    ON gold.quiver_government_contracts_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_insider_trading_symbol_date
    ON gold.quiver_insider_trading_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_insider_trading_date_symbol
    ON gold.quiver_insider_trading_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_inst_holding_changes_symbol_date
    ON gold.quiver_institutional_holding_changes_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_inst_holding_changes_date_symbol
    ON gold.quiver_institutional_holding_changes_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_wall_street_bets_symbol_date
    ON gold.quiver_wall_street_bets_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_wall_street_bets_date_symbol
    ON gold.quiver_wall_street_bets_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_patents_symbol_date
    ON gold.quiver_patents_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_patents_date_symbol
    ON gold.quiver_patents_daily(as_of_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_gold_quiver_congress_holdings_symbol_date
    ON gold.quiver_congress_holdings_daily(symbol, as_of_date DESC);
CREATE INDEX IF NOT EXISTS idx_gold_quiver_congress_holdings_date_symbol
    ON gold.quiver_congress_holdings_daily(as_of_date DESC, symbol);

CREATE OR REPLACE VIEW gold.quiver_political_trading_daily_by_date AS
SELECT * FROM gold.quiver_political_trading_daily;

CREATE OR REPLACE VIEW gold.quiver_government_contracts_daily_by_date AS
SELECT * FROM gold.quiver_government_contracts_daily;

CREATE OR REPLACE VIEW gold.quiver_insider_trading_daily_by_date AS
SELECT * FROM gold.quiver_insider_trading_daily;

CREATE OR REPLACE VIEW gold.quiver_institutional_holding_changes_daily_by_date AS
SELECT * FROM gold.quiver_institutional_holding_changes_daily;

CREATE OR REPLACE VIEW gold.quiver_wall_street_bets_daily_by_date AS
SELECT * FROM gold.quiver_wall_street_bets_daily;

CREATE OR REPLACE VIEW gold.quiver_patents_daily_by_date AS
SELECT * FROM gold.quiver_patents_daily;

CREATE OR REPLACE VIEW gold.quiver_congress_holdings_daily_by_date AS
SELECT * FROM gold.quiver_congress_holdings_daily;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'backtest_service') THEN
    GRANT SELECT ON TABLE gold.quiver_political_trading_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_government_contracts_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_insider_trading_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_institutional_holding_changes_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_wall_street_bets_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_patents_daily TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_congress_holdings_daily TO backtest_service;

    GRANT SELECT ON TABLE gold.quiver_political_trading_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_government_contracts_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_insider_trading_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_institutional_holding_changes_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_wall_street_bets_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_patents_daily_by_date TO backtest_service;
    GRANT SELECT ON TABLE gold.quiver_congress_holdings_daily_by_date TO backtest_service;
  END IF;
END $$;

COMMIT;

BEGIN;

ALTER TABLE gold.quiver_insider_trading_daily
    ADD COLUMN IF NOT EXISTS buy_count_1d INTEGER,
    ADD COLUMN IF NOT EXISTS sell_count_1d INTEGER,
    ADD COLUMN IF NOT EXISTS notional_proxy_1d DOUBLE PRECISION;

ALTER TABLE gold.quiver_wall_street_bets_daily
    ADD COLUMN IF NOT EXISTS mentions_1d INTEGER,
    ADD COLUMN IF NOT EXISTS active_symbol_count_1d INTEGER;

COMMIT;

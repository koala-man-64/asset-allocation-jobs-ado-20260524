-- Persist per-sleeve regime activation decisions from portfolio materialization.

ALTER TABLE IF EXISTS core.portfolio_attribution
  ADD COLUMN IF NOT EXISTS regime_activation_json JSONB;

BEGIN;

WITH seed_config AS (
  SELECT
    'alternative-data-mentioned'::TEXT AS name,
    'Stocks observed at least once in available alternative-data history, including Wall Street Bets, insider trading, congressional trading, government contracts, institutional holdings, patents, and congress holdings.'::TEXT AS description,
    jsonb_build_object(
      'source', 'postgres_gold',
      'root', jsonb_build_object(
        'kind', 'group',
        'operator', 'or',
        'clauses', jsonb_build_array(
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.wall_street_bets_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.insider_trading_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.congressional_trading_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.government_contract_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.institutional_holding_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.patent_observed_date',
            'operator', 'is_not_null'
          ),
          jsonb_build_object(
            'kind', 'condition',
            'field', 'alternative.congress_holding_observed_date',
            'operator', 'is_not_null'
          )
        )
      )
    ) AS config
),
inserted AS (
  INSERT INTO core.universe_configs (name, description, version, config, created_at, updated_at)
  SELECT name, description, 1, config, NOW(), NOW()
  FROM seed_config
  ON CONFLICT (name) DO NOTHING
  RETURNING name, description, version, config
)
INSERT INTO core.universe_config_revisions (universe_name, version, description, config, created_at)
SELECT name, version, description, config, NOW()
FROM inserted
ON CONFLICT (universe_name, version) DO NOTHING;

COMMIT;

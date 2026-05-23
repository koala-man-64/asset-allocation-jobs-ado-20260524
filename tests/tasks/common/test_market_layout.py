from __future__ import annotations

import pytest

from asset_allocation_contracts.market_layout import (
    MARKET_LAYOUT_ALPHA26,
    MARKET_LAYOUT_DATE_PARTITIONED_V1,
    MARKET_LAYOUT_SYMBOL_HASH_SHARD_V1,
)
from tasks.common import market_layout


def test_market_layout_defaults_preserve_current_jobs_behavior() -> None:
    settings = market_layout.market_layout_runtime_settings({})

    assert settings.bronze_layout_write == ("alpha26",)
    assert settings.silver_layout_read == "alpha26"
    assert settings.silver_layout_write == ("alpha26",)
    assert settings.gold_compute_partition == "alpha26"
    assert settings.postgres_sync_mode == "active"
    assert settings.shadow_write is False


def test_market_layout_flags_parse_shadow_migration_modes() -> None:
    settings = market_layout.market_layout_runtime_settings(
        {
            "MARKET_BRONZE_LAYOUT_WRITE": "alpha26,date",
            "MARKET_SILVER_LAYOUT_READ": "date",
            "MARKET_SILVER_LAYOUT_WRITE": "alpha26,date",
            "MARKET_GOLD_COMPUTE_PARTITION": "symbol_hash_shard",
            "MARKET_POSTGRES_SYNC_MODE": "shadow",
            "MARKET_LAYOUT_SHADOW_WRITE": "1",
        }
    )

    assert settings.bronze_layout_write == ("alpha26", "date")
    assert settings.silver_layout_read == "date"
    assert settings.silver_layout_write == ("alpha26", "date")
    assert settings.gold_compute_partition == "symbol_hash_shard"
    assert settings.postgres_sync_mode == "shadow"
    assert settings.shadow_write is True


def test_market_layout_tokens_map_to_shared_contract_versions() -> None:
    assert market_layout.market_layout_token_to_version("alpha26") == MARKET_LAYOUT_ALPHA26
    assert market_layout.market_layout_token_to_version("date") == MARKET_LAYOUT_DATE_PARTITIONED_V1
    assert market_layout.market_layout_token_to_version("symbol_hash_shard") == MARKET_LAYOUT_SYMBOL_HASH_SHARD_V1


def test_market_layout_invalid_modes_fail_fast() -> None:
    with pytest.raises(ValueError, match="MARKET_SILVER_LAYOUT_READ"):
        market_layout.market_silver_layout_read_mode({"MARKET_SILVER_LAYOUT_READ": "letter"})

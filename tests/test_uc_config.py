import sys

import pytest

from src.utils.uc_config import resolve_target_table


def test_resolve_target_table_defaults(
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("UC_TARGET_TABLE", raising=False)
    monkeypatch.delenv("UC_CATALOG_NAME", raising=False)
    monkeypatch.delenv("UC_SCHEMA_NAME", raising=False)
    monkeypatch.delenv("UC_TABLE_NAME", raising=False)
    monkeypatch.setattr(sys, "argv", ["job.py"])

    assert resolve_target_table() == "lakehouse_demo.silver.events_delta"


def test_resolve_target_table_env_override(
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("UC_CATALOG_NAME", "prod_catalog")
    monkeypatch.setenv("UC_SCHEMA_NAME", "curated")
    monkeypatch.setenv("UC_TABLE_NAME", "orders_delta")
    monkeypatch.setattr(sys, "argv", ["job.py"])

    assert resolve_target_table() == "prod_catalog.curated.orders_delta"


def test_resolve_target_table_full_uc_table_cli_wins(
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("UC_TARGET_TABLE", "env_cat.env_schema.env_table")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "job.py",
            "--uc-table",
            "cli_cat.cli_schema.cli_table",
            "--catalog",
            "ignored_cat",
            "--raw-path",
            "s3://bucket/raw/",
        ],
    )

    assert resolve_target_table() == "cli_cat.cli_schema.cli_table"


def test_resolve_target_table_component_cli_flags(
        monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("UC_TARGET_TABLE", raising=False)
    monkeypatch.setattr(
        sys,
        "argv",
        ["job.py", "--catalog", "analytics", "--schema", "silver_v2"],
    )

    assert resolve_target_table() == "analytics.silver_v2.events_delta"
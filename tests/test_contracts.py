"""Data-contract validation: schema drift, type shift, null policing.

`validate_bronze_table(table_name, table)` raises ContractError listing every
problem at once; unknown table names pass through unvalidated. These tests
document the contract semantics via hand-built tables (no network).
"""

from __future__ import annotations

from datetime import datetime

import pyarrow as pa
import pytest

from zeitgeist.contracts import ContractError, validate_bronze_table
from zeitgeist.gdelt import EVENT_COLUMNS


def _gdelt_events(num_rows: int = 1) -> pa.Table:
    """Fully valid gdelt_events table: 61 string cols + batch_ts + ingested_at."""
    cols = {name: pa.array(["v"] * num_rows, type=pa.string()) for name in EVENT_COLUMNS}
    cols["batch_ts"] = pa.array(
        [datetime(2026, 8, 18, 1, 0)] * num_rows, type=pa.timestamp("us")
    )
    cols["ingested_at"] = pa.array(
        [datetime(2026, 8, 18, 1, 1)] * num_rows, type=pa.timestamp("us")
    )
    return pa.table(cols)


def test_valid_gdelt_events_passes():
    validate_bronze_table("gdelt_events", _gdelt_events(3))  # must not raise


def test_unknown_table_passes_through():
    validate_bronze_table("not_a_table", pa.table({"a": ["x"]}))  # must not raise


def test_missing_column_detected():
    table = _gdelt_events().drop_columns("globaleventid")
    with pytest.raises(ContractError) as exc:
        validate_bronze_table("gdelt_events", table)
    assert any("missing columns" in p for p in exc.value.problems)
    assert exc.value.table == "gdelt_events"


def test_unexpected_column_detected():
    table = _gdelt_events().append_column("stowaway", pa.array(["x"]))
    with pytest.raises(ContractError) as exc:
        validate_bronze_table("gdelt_events", table)
    assert any("unexpected columns" in p for p in exc.value.problems)


def test_wrong_column_type_detected():
    # replace a string column with an int64 column of the same name
    table = _gdelt_events(2)
    idx = table.column_names.index("nummentions")
    table = table.set_column(idx, "nummentions", pa.array([1, 2], type=pa.int64()))
    with pytest.raises(ContractError) as exc:
        validate_bronze_table("gdelt_events", table)
    assert any("nummentions" in p and "expected string" in p for p in exc.value.problems)


def test_required_column_null_detected():
    table = _gdelt_events(2)
    idx = table.column_names.index("globaleventid")
    table = table.set_column(
        idx, "globaleventid", pa.array([None, "a"], type=pa.string())
    )
    with pytest.raises(ContractError) as exc:
        validate_bronze_table("gdelt_events", table)
    assert any("globaleventid" in p and "nulls" in p for p in exc.value.problems)


def test_optional_null_is_allowed():
    # actor1name is optional (required=False) - a null there must NOT fail
    table = _gdelt_events(2)
    idx = table.column_names.index("actor1name")
    table = table.set_column(idx, "actor1name", pa.array([None, "a"], type=pa.string()))
    validate_bronze_table("gdelt_events", table)  # must not raise

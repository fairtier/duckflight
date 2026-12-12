"""ADBC bulk ingest (``cursor.adbc_ingest``) against a DuckFlight whose
default database is an Iceberg catalog, as on every workspace.

Ingest used to fail there for every target: the rows were exposed to DuckDB
through a view, and DuckDB creates that view in the default database, which
the Iceberg catalog refuses.
"""

from __future__ import annotations

import datetime
import decimal
import os
import uuid

import pyarrow as pa
import pytest
from adbc_driver_flightsql import dbapi

from conftest import HOST, PASSWORD, USER

LAKE_PORT = int(os.environ["DUCKFLIGHT_LAKE_PORT"])

# (catalog, schema, the table's qualified prefix). None means "not sent":
# the table lands in the default database, the lake.
TARGETS = {
    "lake_default": (None, None, ""),
    "lake_qualified": ("lake", "default", 'lake."default".'),
    "memory": ("memory", "main", "memory.main."),
}


def connect(autocommit: bool = True):
    return dbapi.connect(
        f"grpc+tcp://{HOST}:{LAKE_PORT}",
        db_kwargs={"username": USER, "password": PASSWORD},
        autocommit=autocommit,
    )


def rows(start: int, n: int) -> pa.Table:
    ids = list(range(start, start + n))
    return pa.table(
        {
            "id": pa.array(ids, pa.int64()),
            "name": pa.array([f"n{i}" if i % 7 else None for i in ids], pa.string()),
            "amount": pa.array([decimal.Decimal(i) / 100 for i in ids], pa.decimal128(10, 2)),
            "ok": pa.array([i % 2 == 0 for i in ids], pa.bool_()),
            "day": pa.array([datetime.date(2024, 2, 29)] * n, pa.date32()),
            "ts": pa.array(
                [datetime.datetime(2024, 2, 29, 1, 2, 3, tzinfo=datetime.timezone.utc)] * n,
                pa.timestamp("us", tz="UTC"),
            ),
        }
    )


def ingest(conn, table: str, data: pa.Table, mode: str, target: str) -> int:
    catalog, schema, _ = TARGETS[target]
    with conn.cursor() as cur:
        return cur.adbc_ingest(table, data, mode=mode, catalog_name=catalog, db_schema_name=schema)


def query(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


@pytest.fixture(params=list(TARGETS))
def target(request) -> str:
    return request.param


@pytest.fixture
def table() -> str:
    return "ingest_" + uuid.uuid4().hex[:12]


def test_create_append_replace(target, table):
    prefix = TARGETS[target][2]
    with connect() as conn:
        # More rows than one DuckDB data chunk (2048), in several batches.
        data = rows(1, 5000)
        data = pa.Table.from_batches(data.to_batches(max_chunksize=1500))
        assert ingest(conn, table, data, "create", target) == 5000
        assert ingest(conn, table, rows(5001, 10), "append", target) == 10
        assert ingest(conn, table, rows(5011, 5), "create_append", target) == 5
        got = query(conn, f"SELECT count(*), sum(id), count(name), sum(amount), min(day), min(ts) FROM {prefix}{table}")
        assert got == [
            (
                5015,
                5015 * 5016 // 2,
                5015 - 5015 // 7,
                decimal.Decimal(5015 * 5016 // 2) / 100,
                datetime.date(2024, 2, 29),
                datetime.datetime(2024, 2, 29, 1, 2, 3, tzinfo=datetime.timezone.utc),
            )
        ]

        assert ingest(conn, table, rows(100, 3), "replace", target) == 3
        assert query(conn, f"SELECT count(*), sum(id) FROM {prefix}{table}") == [(3, 303)]


@pytest.mark.parametrize("commit", [False, True])
def test_with_autocommit_off(target, table, commit):
    prefix = TARGETS[target][2]
    with connect() as conn:
        ingest(conn, table, rows(1, 2), "create", target)
    with connect(autocommit=False) as conn:
        assert ingest(conn, table, rows(3, 4), "append", target) == 4
        if commit:
            conn.commit()
        else:
            conn.rollback()
    with connect() as conn:
        want = 6 if commit else 2
        assert query(conn, f"SELECT count(*) FROM {prefix}{table}") == [(want,)]

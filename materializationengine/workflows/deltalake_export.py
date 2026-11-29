from __future__ import annotations

import itertools
import json
import math
import os
import re
import time
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Literal

import adbc_driver_postgresql.dbapi as pg_dbapi
import numpy as np
import polars as pl
import pyarrow as pa
import shapely
from cavebear import IcebergBucket, PartitionSpec

# Importing geoalchemy2 registers the PostGIS ``geometry`` type in the shared
# ``PGDialect.ischema_names`` map, so SQLAlchemy's inspector recognizes geometry
# columns instead of warning "Did not recognize type 'geometry'".
#
# Do NOT re-alias ``geometry`` to BYTEA here.  ``PGDialect.ischema_names`` is a
# single process-global dict shared with geoalchemy2, so mutating it would
# un-register ``Geometry`` for the whole process -- including the Flask workers
# that import this module via the Celery ``include`` list.  Client code keys off
# the reflected type (``isinstance(column.type, Geometry)``) to expand points
# into x/y/z and to build view jsonschemas, and would silently emit raw WKB and
# 500 on /views/schemas.  See ViewSchemas in blueprints/client/api2.py.
#
# Nothing in this module needs geometry typed as binary: geometry columns are
# discovered from information_schema by _get_geometry_columns, and the data path
# is ADBC, which streams geometry as WKB bytes regardless of SQLAlchemy types.
import geoalchemy2  # noqa: F401
from celery.utils.log import get_task_logger
from sqlalchemy import Integer, inspect, text
from sqlalchemy.engine import Engine

from materializationengine.celery_init import celery

celery_logger = get_task_logger(__name__)

# Columns to drop from every Delta Lake export by default.
_DEFAULT_DROP_COLUMNS = ["created", "deleted", "superceded_id"]


@dataclass
class TableSource:
    """Encapsulates the (possibly joined) table identity for a frozen DB export.

    Provides a unified ``from_clause`` for SQL queries that need the full
    joined result set (streaming, etc.) and a ``table_names`` list for
    inspecting physical tables (indexes, ``pg_class`` stats, etc.).

    When ``segmentation_table`` is ``None`` the table is treated as a
    single flat table (either annotation-only or already merged).
    """

    annotation_table: str
    segmentation_table: str | None = None

    @property
    def from_clause(self) -> str:
        """SQL FROM fragment: single table or JOIN."""
        if self.segmentation_table is None:
            return f'"{self.annotation_table}"'
        return f'"{self.annotation_table}" JOIN "{self.segmentation_table}" USING (id)'

    @property
    def table_names(self) -> list[str]:
        """Physical table names for inspection (indexes, pg_class, etc.)."""
        names = [self.annotation_table]
        if self.segmentation_table is not None:
            names.append(self.segmentation_table)
        return names


@dataclass
class DeltaLakeOutputSpec:
    name: str
    partition_by: str | None = None
    partition_strategy: Literal["percentile_range", "uniform_range", "bucket"] | None = (
        None
    )
    n_partitions: int | Literal["auto"] = "auto"
    zorder_columns: list[str] = field(default_factory=list)
    bloom_filter_columns: list[str] = field(default_factory=list)
    bloom_filter_fpp: float | None = None
    source_geometry_column: str | None = None
    source_table: str | None = None
    bounds: list | None = None
    target_file_size_mb: int | None = None
    # Rows per Parquet row group; None uses DELTALAKE_MAX_ROW_GROUP_SIZE, then delta-rs's
    # default (see apply_default_row_group_size).
    max_row_group_size: int | None = None

    def __post_init__(self):
        if not self.name:
            raise ValueError("DeltaLakeOutputSpec.name must be a non-empty string")
        if self.partition_strategy == "hash":
            raise ValueError(
                'partition_strategy "hash" was removed: use "bucket" '
                "(the Iceberg bucket hash, with a power-of-two n_partitions)"
            )
        # A spec has a partition column and a strategy, or neither (flat). A flat
        # spec ignores the strategy, so a leftover one (for example from the
        # wizard) is cleared. A column without a strategy is an error.
        if self.partition_by is None:
            self.partition_strategy = None
        elif self.partition_strategy is None:
            raise ValueError(
                f"output spec {self.name!r}: partition_by {self.partition_by!r} "
                "needs a partition_strategy"
            )
        if self.partition_strategy == "bucket":
            if self.source_geometry_column is not None:
                raise ValueError(
                    f"output spec {self.name!r}: a Morton column cannot use bucket; "
                    "use uniform_range"
                )
            if self.n_partitions not in ("auto", None):
                try:
                    IcebergBucket(self.n_partitions)
                except ValueError as exc:
                    raise ValueError(
                        f"output spec {self.name!r}: bucket n_partitions must be "
                        f'"auto" or a power of two in [1, 2**30], got {self.n_partitions!r}'
                    ) from exc
        if self.max_row_group_size is not None:
            if isinstance(self.max_row_group_size, bool) or not isinstance(self.max_row_group_size, int) \
                    or self.max_row_group_size < 1:
                raise ValueError("DeltaLakeOutputSpec.max_row_group_size must be a positive integer")

    def cavebear_spec(self) -> PartitionSpec | None:
        """The cavebear partition spec of a ``bucket`` spec, or ``None`` for other strategies.

        The spec has one field, ``{partition_by}_partition``, because an output spec
        has one partition column. ``n_partitions`` must be resolved first.
        """
        if self.partition_strategy != "bucket":
            return None
        if not isinstance(self.n_partitions, int):
            raise ValueError(
                f"output spec {self.name!r}: resolve n_partitions before writing"
            )
        return PartitionSpec({self.partition_by: IcebergBucket(self.n_partitions)})


def apply_default_row_group_size(specs: list[DeltaLakeOutputSpec], default: int | None) -> None:
    """Give every spec without its own max_row_group_size the deployment default."""
    if not default:
        return
    for spec in specs:
        if spec.max_row_group_size is None:
            spec.max_row_group_size = int(default)


# Spatial column prefix priority (lower index = higher priority) used when a
# table/view exposes more than one geometry column and we must pick a single
# one to partition on via its Morton code.
_SPATIAL_PREFIX_PRIORITY = ["ctr", "post", "pre", "pt", "bb"]


def _spatial_col_rank(col_name: str) -> int:
    """Rank a geometry column by ``_SPATIAL_PREFIX_PRIORITY`` (lower = preferred)."""
    for i, prefix in enumerate(_SPATIAL_PREFIX_PRIORITY):
        if col_name.startswith(prefix):
            return i
    return len(_SPATIAL_PREFIX_PRIORITY)


_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_$]*$")


def _validate_identifier(name: str) -> str:
    """Raise ``ValueError`` if *name* is not a safe SQL identifier.

    Prevents SQL injection at f-string interpolation sites where identifier
    quoting alone is insufficient (e.g. subquery table names, pg_class lookups).
    """
    if not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return name


def _adbc_fetchone(connection_string: str, query: str):
    """Execute *query* via ADBC and return a single row (or ``None``)."""
    with pg_dbapi.connect(connection_string) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchone()


def _adbc_fetchall(connection_string: str, query: str) -> list:
    """Execute *query* via ADBC and return all rows."""
    with pg_dbapi.connect(connection_string) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchall()


def _resolve_select_columns(
    connection_string: str,
    source: TableSource,
    drop_columns: list[str],
) -> list[str]:
    """Query column names from the source table(s) and exclude *drop_columns*.

    Returns the ordered list of column names to SELECT.  Columns present
    in *drop_columns* but absent from the table are silently ignored.
    When the source is a JOIN, columns from both tables are included
    (de-duplicated, preserving order).
    """
    drop_set = set(drop_columns)
    seen: set[str] = set()
    columns: list[str] = []

    for tbl in source.table_names:
        _validate_identifier(tbl)
        query = (
            f"SELECT column_name FROM information_schema.columns "
            f"WHERE table_name = '{tbl}' ORDER BY ordinal_position"
        )
        rows = _adbc_fetchall(connection_string, query)
        for (col_name,) in rows:
            if col_name not in drop_set and col_name not in seen:
                columns.append(col_name)
                seen.add(col_name)

    return columns


def _classify_relation(connection_string: str, name: str) -> str | None:
    """Classify a frozen-DB relation as ``"table"``, ``"view"``, or ``None``.

    Inspects ``pg_class.relkind``: ordinary/partitioned tables (``r``/``p``)
    are ``"table"``; ordinary and materialized views (``v``/``m``) are
    ``"view"``.  Returns ``None`` when no relation with *name* exists.

    Analysis views are cloned into the frozen DB as materialized views (via
    ``CREATE DATABASE ... WITH TEMPLATE``) and so are not registered in
    ``MaterializedMetadata`` — this lets callers route them to the
    view-specific row-count and spec-discovery paths.
    """
    _validate_identifier(name)
    row = _adbc_fetchone(
        connection_string,
        f"SELECT relkind FROM pg_class WHERE relname = '{name}'",
    )
    if row is None:
        return None
    relkind = row[0]
    if relkind in ("r", "p"):
        return "table"
    if relkind in ("v", "m"):
        return "view"
    return None


def estimate_view_rows(engine: Engine, name: str) -> int:
    """Estimate the row count of a view without scanning it.

    Views are not tracked in ``MaterializedMetadata``, so their row count must
    come from elsewhere.  ``pg_class.reltuples`` is a fast catalog lookup that
    is exact for a materialized view immediately after ``REFRESH``/``ANALYZE``,
    so it is used when positive.  Otherwise — a *regular* view (which has no
    stored stats) or a materialized view with stale/never-analyzed stats
    (``reltuples`` is ``-1``) — fall back to the Postgres **planner estimate**
    from ``EXPLAIN``, which is computed from base-table statistics without
    executing the query.

    A plain ``COUNT(*)`` is deliberately avoided: for a regular view that
    aggregates over a huge base table it runs the full query and can take
    minutes (or have its connection dropped by the gateway), which previously
    surfaced in the wizard as an HTML timeout / "not valid JSON" error.

    The row count only drives partition-count heuristics, progress reporting,
    and the existing-export guard's message; it never gates the data written
    (the export streams ``SELECT *`` in full), so an estimate is safe.

    ``EXPLAIN`` is run through the SQLAlchemy *engine* rather than the ADBC
    helpers because the ADBC postgres driver wraps statements in
    ``COPY (...) TO STDOUT``, which rejects ``EXPLAIN``.
    """
    _validate_identifier(name)
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT reltuples FROM pg_class WHERE relname = :name"),
            {"name": name},
        ).fetchone()
        if row is not None and row[0] is not None and row[0] > 0:
            return int(row[0])

        plan_row = conn.execute(
            text(f'EXPLAIN (FORMAT JSON) SELECT * FROM "{name}"')
        ).fetchone()

    plan = plan_row[0]
    if isinstance(plan, str):
        plan = json.loads(plan)
    return max(0, int(plan[0]["Plan"]["Plan Rows"]))


def _get_geometry_columns(connection_string: str, name: str) -> list[str]:
    """Return PostGIS geometry column names on *name*, in ordinal order.

    Detects columns via ``information_schema.columns.udt_name = 'geometry'``,
    which works identically for tables, views, and materialized views -- unlike
    SQLAlchemy reflection, which cannot see the columns of a plain view.
    """
    _validate_identifier(name)
    rows = _adbc_fetchall(
        connection_string,
        f"SELECT column_name FROM information_schema.columns "
        f"WHERE table_name = '{name}' AND udt_name = 'geometry' "
        f"ORDER BY ordinal_position",
    )
    return [col_name for (col_name,) in rows]


def discover_default_output_specs(
    source: TableSource,
    engine: Engine,
) -> list[DeltaLakeOutputSpec]:
    """Derive one output spec per indexed column on the exported table(s).

    Indexes from all physical tables in *source* are inspected so that
    segmentation columns (e.g. root-id columns) are also considered for
    partitioning.  Each emitted spec records which physical table its
    partition column came from (``source_table``), so that downstream
    pre-queries (e.g. percentile boundaries) can target the correct table
    without an unnecessary JOIN.

    For non-spatial (B-tree) indexes, each indexed column becomes the
    partition column and z-order column.  The primary key and the B-tree
    columns use the ``bucket`` strategy if they have an integer type (IDs,
    root IDs, supervoxel IDs), and ``percentile_range`` otherwise, because the
    Iceberg bucket hash accepts only integers.  For spatial (GiST) indexes,
    at most **one** column is selected using the prefix priority
    ``ctr > post > pre > pt > bb``.  The chosen column is partitioned
    on a Morton code derived from its decoded coordinates, with z-ordering
    on the individual coordinate columns.  Timestamp columns are skipped.
    """
    inspector = inspect(engine)

    # Gather indexes from all physical tables, tracking provenance.
    _timestamp_types = {
        "TIMESTAMP",
        "TIMESTAMP WITHOUT TIME ZONE",
        "TIMESTAMP WITH TIME ZONE",
        "TIMESTAMPTZ",
    }
    timestamp_columns: set[str] = set()
    integer_columns: set[str] = set()
    # List of (index_dict, owning_table_name) tuples.
    indexed_entries: list[tuple[dict, str]] = []

    for tbl in source.table_names:
        indexed_entries.extend((idx, tbl) for idx in inspector.get_indexes(tbl))

        for c in inspector.get_columns(tbl):
            try:
                type_str = str(c["type"]).upper()
            except Exception:
                continue
            if type_str in _timestamp_types:
                timestamp_columns.add(c["name"])
            if isinstance(c["type"], Integer):
                integer_columns.add(c["name"])

    def id_strategy(column: str) -> str:
        return "bucket" if column in integer_columns else "percentile_range"

    specs: list[DeltaLakeOutputSpec] = []

    # Always include a spec for the primary key ``id`` column.
    # get_indexes() excludes the implicit PK index, but partitioning by
    # ``id`` is useful as a baseline output (e.g. for row-level lookups).
    pk = inspector.get_pk_constraint(source.annotation_table)
    pk_columns = pk.get("constrained_columns", []) if pk else []
    if pk_columns:
        pk_col = pk_columns[0]
        specs.append(
            DeltaLakeOutputSpec(
                name=pk_col,
                partition_by=pk_col,
                partition_strategy=id_strategy(pk_col),
                n_partitions="auto",
                zorder_columns=[pk_col],
                bloom_filter_columns=[],
                source_table=source.annotation_table,
            )
        )

    # Collect spatial (GiST) candidates; pick at most one after the loop.
    spatial_candidates: list[tuple[str, str]] = []  # (column_name, owning_table)

    for idx, owning_table in indexed_entries:
        column_names = idx.get("column_names", [])
        if not column_names:
            continue
        col = column_names[0]

        # Skip timestamp columns — they are typically metadata
        # (created, deleted) and don't benefit from partitioning.
        if col in timestamp_columns:
            continue

        dialect_options = idx.get("dialect_options", {})
        if "gist" in (dialect_options or {}).values():
            spatial_candidates.append((col, owning_table))
        else:
            specs.append(
                DeltaLakeOutputSpec(
                    name=col,
                    partition_by=col,
                    partition_strategy=id_strategy(col),
                    n_partitions="auto",
                    zorder_columns=[col],
                    bloom_filter_columns=[],
                    source_table=owning_table,
                )
            )

    # Select at most one spatial column, preferring ctr > post > pre > pt > bb.
    if spatial_candidates:
        spatial_candidates.sort(key=lambda c: _spatial_col_rank(c[0]))
        col, owning_table = spatial_candidates[0]
        # Spatial index — partition on Morton code, z-order on Morton column
        # NOTE: using the uniform range approach here as the percentile approach
        # won't work without some extra tooling, as the morton column doesn't
        # exist in the db
        specs.append(
            DeltaLakeOutputSpec(
                name=f"{col}_morton",
                partition_by=f"{col}_morton",
                partition_strategy="uniform_range",
                n_partitions="auto",
                zorder_columns=[f"{col}_morton"],
                bloom_filter_columns=[],
                source_geometry_column=col,
                source_table=owning_table,
            )
        )

    return specs


def discover_view_output_specs(
    source: TableSource,
    connection_string: str,
) -> list[DeltaLakeOutputSpec]:
    """Derive output specs for a view, inferring from columns instead of indexes.

    A view export always produces a ``flat`` (un-partitioned) lake.  It is both a
    useful full export *and* the staging input for :func:`export_view_to_deltalake`'s
    re-partitioning pass — the view query is executed once into the flat lake, and
    any partitioned specs are then derived from that materialized data (the view
    itself cannot be cheaply counted or sampled; see ``export_view_to_deltalake``).

    In addition to ``flat``, columns are inspected to give views the same
    partition quality tables get:

    * If the view has an ``id`` column → a ``bucket`` spec on ``id``
      (mirrors the PK spec emitted for tables).  The view gives no column
      types here, so ``id`` is taken to be an integer; the write fails with a
      clear error if it is not.
    * Among PostGIS geometry columns, at most **one** is selected by the prefix
      priority ``ctr > post > pre > pt > bb`` and partitioned on its Morton code
      (``uniform_range``), exactly as the table spatial branch does — so the
      downstream geometry-decode / Morton pipeline is reused unchanged.
    """
    view_name = source.annotation_table
    columns = _resolve_select_columns(connection_string, source, [])

    # The flat base is always produced first; it doubles as the staging lake
    # that partitioned specs are re-partitioned from.
    specs: list[DeltaLakeOutputSpec] = [DeltaLakeOutputSpec(name="flat")]

    if "id" in columns:
        specs.append(
            DeltaLakeOutputSpec(
                name="id",
                partition_by="id",
                partition_strategy="bucket",
                n_partitions="auto",
                zorder_columns=["id"],
                bloom_filter_columns=[],
                source_table=view_name,
            )
        )

    geometry_columns = _get_geometry_columns(connection_string, view_name)
    if geometry_columns:
        col = min(geometry_columns, key=_spatial_col_rank)
        specs.append(
            DeltaLakeOutputSpec(
                name=f"{col}_morton",
                partition_by=f"{col}_morton",
                partition_strategy="uniform_range",
                n_partitions="auto",
                zorder_columns=[f"{col}_morton"],
                bloom_filter_columns=[],
                source_geometry_column=col,
                source_table=view_name,
            )
        )

    return specs


# Fallback estimate when pg_class stats are unavailable.
_DEFAULT_BYTES_PER_ROW = 200


def estimate_bytes_per_row(
    connection_string: str,
    source: TableSource,
) -> int:
    """Estimate per-row byte size from Postgres catalog statistics.

    Sums ``pg_class.relpages`` and ``pg_class.reltuples`` across all
    physical tables in *source* (to account for join-widened rows) and
    derives an on-disk average row width.  Falls back to
    ``_DEFAULT_BYTES_PER_ROW`` if no table has stats.
    """
    total_pages = 0
    total_tuples = 0.0

    for tbl in source.table_names:
        _validate_identifier(tbl)
        query = f"SELECT relpages, reltuples FROM pg_class WHERE relname = '{tbl}'"
        row = _adbc_fetchone(connection_string, query)
        if row is not None and row[0] > 0 and row[1] > 0:
            total_pages += row[0]
            total_tuples = max(total_tuples, row[1])  # rows are shared via JOIN

    if total_tuples <= 0 or total_pages <= 0:
        return _DEFAULT_BYTES_PER_ROW

    # Each page is 8 KiB in Postgres.
    return int(total_pages * 8192 / total_tuples)


def resolve_n_partitions(
    n_partitions: int | Literal["auto"],
    row_count: int,
    target_file_size_mb: int = 256,
    bytes_per_row: int = _DEFAULT_BYTES_PER_ROW,
    partition_strategy: str | None = None,
) -> int:
    """Return a concrete partition count.

    When *n_partitions* is ``"auto"``, compute from *row_count* and the
    target file size heuristic.  Otherwise pass through the explicit value.
    For the ``bucket`` strategy, an ``"auto"`` count is rounded up to a power
    of two (``IcebergBucket.round_up``).

    For a table-specific estimate of *bytes_per_row*, call
    :func:`estimate_bytes_per_row` and pass the result here.
    """
    if n_partitions != "auto":
        return int(n_partitions)

    target_bytes = target_file_size_mb * 1024 * 1024
    estimated_total_bytes = row_count * bytes_per_row
    n = max(1, math.ceil(estimated_total_bytes / target_bytes))
    if partition_strategy == "bucket":
        n = IcebergBucket.round_up(n)
    return n


def compute_partition_boundaries(
    connection_string: str,
    table_name: str,
    column_name: str,
    n_partitions: int,
    sample_percent: float | None = None,
) -> list:
    """Query Postgres for approximate percentile boundaries.

    Returns a sorted list of ``n_partitions - 1`` boundary values that
    split *column_name* into roughly equal-sized partitions.

    If *sample_percent* is set (0–100), a ``TABLESAMPLE SYSTEM`` clause
    is appended so that only a random page-level sample of the table is
    scanned.  This makes the query fast even on very large tables, at the
    cost of slightly approximate boundaries.
    """
    if n_partitions <= 1:
        return []

    _validate_identifier(table_name)
    _validate_identifier(column_name)

    fractions = [i / n_partitions for i in range(1, n_partitions)]
    fractions_sql = ", ".join(str(f) for f in fractions)

    from_clause = f'"{table_name}"'
    if sample_percent is not None:
        from_clause += f" TABLESAMPLE SYSTEM({sample_percent})"

    query = (
        f"SELECT percentile_disc(ARRAY[{fractions_sql}]) "
        f'WITHIN GROUP (ORDER BY "{column_name}") '
        f"FROM {from_clause}"
    )

    row = _adbc_fetchone(connection_string, query)

    # percentile_disc with an array argument returns a single-element row
    # containing a Postgres array → Python list.
    # Guard against NULL result (empty table or all-NULL column).
    if row is None or row[0] is None:
        return []
    boundaries = list(row[0])
    return boundaries


_DEFAULT_SAMPLE_ROWS = 500_000


def _estimate_sample_percent(
    connection_string: str,
    table_name: str,
    target_rows: int = _DEFAULT_SAMPLE_ROWS,
) -> float | None:
    """Compute a TABLESAMPLE SYSTEM percentage for *target_rows*.

    Returns ``None`` if the table is small enough that a full scan is
    faster than sampling overhead (i.e. ``reltuples <= target_rows``).
    """
    _validate_identifier(table_name)
    row = _adbc_fetchone(
        connection_string,
        f"SELECT reltuples FROM pg_class WHERE relname = '{table_name}'",
    )
    if row is None or row[0] <= 0:
        return None
    reltuples = float(row[0])
    if reltuples <= target_rows:
        return None  # Table is small — scan the whole thing.
    return min(target_rows / reltuples * 100, 100.0)


def _compute_sampled_percentile_bounds(
    connection_string: str,
    table_name: str,
    column_partitions: dict[str, int],
    target_sample_rows: int = _DEFAULT_SAMPLE_ROWS,
) -> dict[str, list]:
    """Compute percentile boundaries for multiple columns in one query.

    Groups all columns into a single ``SELECT`` with one
    ``percentile_disc`` aggregate per column, optionally sampling via
    ``TABLESAMPLE SYSTEM``.  This avoids repeated scans of the same
    table.

    Parameters
    ----------
    column_partitions
        Mapping of ``{column_name: n_partitions}``.  Columns with
        ``n_partitions <= 1`` are skipped (returned as empty lists).
    target_sample_rows
        Desired sample size.  If the table has fewer rows, the full
        table is scanned instead.

    Returns
    -------
    dict[str, list]
        Mapping of ``{column_name: [breakpoints]}``.
    """
    # Separate trivial columns (no partitioning needed).
    results: dict[str, list] = {}
    nontrivial: dict[str, int] = {}
    for col, n in column_partitions.items():
        if n <= 1:
            results[col] = []
        else:
            nontrivial[col] = n

    if not nontrivial:
        return results

    _validate_identifier(table_name)
    for col in nontrivial:
        _validate_identifier(col)

    sample_percent = _estimate_sample_percent(
        connection_string, table_name, target_sample_rows
    )

    from_clause = f'"{table_name}"'
    if sample_percent is not None:
        from_clause += f" TABLESAMPLE SYSTEM({sample_percent})"

    # Build one percentile_disc aggregate per column.
    agg_parts = []
    col_order = list(nontrivial.keys())
    for col in col_order:
        n = nontrivial[col]
        fractions = [i / n for i in range(1, n)]
        fractions_sql = ", ".join(str(f) for f in fractions)
        agg_parts.append(
            f'percentile_disc(ARRAY[{fractions_sql}]) WITHIN GROUP (ORDER BY "{col}")'
        )

    query = f"SELECT {', '.join(agg_parts)} FROM {from_clause}"
    row = _adbc_fetchone(connection_string, query)

    # Guard against NULL result (empty table or all-NULL columns).
    if row is None:
        for col in col_order:
            results[col] = []
        return results

    for i, col in enumerate(col_order):
        results[col] = [] if row[i] is None else list(row[i])

    return results


def _parse_box3d(box3d_str: str) -> tuple[float, float, float, float, float, float]:
    """Parse a PostGIS ``BOX3D(xmin ymin zmin, xmax ymax zmax)`` string.

    Returns ``(x_min, y_min, z_min, x_max, y_max, z_max)``.
    """
    # Strip the "BOX3D(" prefix and ")" suffix.
    inner = box3d_str.strip().removeprefix("BOX3D(").removesuffix(")")
    lo, hi = inner.split(",")
    x_min, y_min, z_min = (float(v) for v in lo.split())
    x_max, y_max, z_max = (float(v) for v in hi.split())
    return x_min, y_min, z_min, x_max, y_max, z_max


def compute_uniform_range_bounds(
    connection_string: str,
    table_name: str,
    column_name: str,
    source_geometry_column: str | None = None,
    sample_pages: int = 1000,
) -> tuple[float, float]:
    """Query Postgres for the min/max range of a partition column.

    For geometry-derived Morton columns (*source_geometry_column* is set),
    uses ``ST_3DExtent`` with ``TABLESAMPLE SYSTEM`` to approximate the
    3-D bounding box from a page-level sample, then Morton-encodes the
    corners.  *sample_pages* controls how many 8 KiB pages are sampled
    (default 1000 ≈ 8 MB of heap data).

    For regular columns, queries ``MIN``/``MAX`` directly (no sampling).

    Returns a ``(min_val, max_val)`` tuple suitable for
    :func:`assign_partition`.
    """
    _validate_identifier(table_name)

    if source_geometry_column is not None:
        col = source_geometry_column
        _validate_identifier(col)

        # Pre-fetch relpages to compute a safe TABLESAMPLE percentage.
        # This avoids the inline subquery `sample_pages / relpages * 100`
        # overflowing 100% (or dividing by zero) for small/empty tables.
        relpages_row = _adbc_fetchone(
            connection_string,
            f"SELECT relpages FROM pg_class WHERE relname = '{table_name}'",
        )
        relpages = relpages_row[0] if relpages_row is not None else 0

        if relpages <= 0:
            # Table is empty or has no stats — full scan (no TABLESAMPLE).
            tablesample_clause = ""
        else:
            pct = min(sample_pages / relpages * 100.0, 100.0)
            tablesample_clause = f" TABLESAMPLE SYSTEM({pct})"

        query = (
            f"SELECT ST_XMin(bbox), ST_YMin(bbox), ST_ZMin(bbox), "
            f"ST_XMax(bbox), ST_YMax(bbox), ST_ZMax(bbox) FROM ("
            f'SELECT ST_3DExtent("{col}") AS bbox '
            f'FROM "{table_name}"{tablesample_clause}) sub'
        )
        row = _adbc_fetchone(connection_string, query)
        # Guard: ST_3DExtent returns NULL when the sample has no geometries.
        if row is None or row[0] is None:
            return 0.0, 0.0
        x_min, y_min, z_min, x_max, y_max, z_max = (float(v) for v in row)

        # Morton-encode the bounding-box corners.  The actual min/max
        # Morton values in the data may not correspond to opposite
        # corners, but assign_partition clips out-of-range
        # values so slightly wider bounds are safe.
        corners = morton_encode_3d(
            np.array([x_min, x_max], dtype=np.uint64),
            np.array([y_min, y_max], dtype=np.uint64),
            np.array([z_min, z_max], dtype=np.uint64),
        )
        return float(corners.min()), float(corners.max())
    else:
        _validate_identifier(column_name)
        query = (
            f'SELECT MIN("{column_name}")::float, MAX("{column_name}")::float '
            f'FROM "{table_name}"'
        )
        row = _adbc_fetchone(connection_string, query)
        # Guard: MIN/MAX return NULL for empty tables or all-NULL columns.
        if row is None or row[0] is None:
            return 0.0, 0.0
        return float(row[0]), float(row[1])


def resolve_bounds(
    spec: DeltaLakeOutputSpec,
    connection_string: str,
    table_name: str,
) -> None:
    """Populate ``spec.bounds`` in place if not already set.

    Dispatches on ``spec.partition_strategy``:

    * ``percentile_range`` → :func:`compute_partition_boundaries` with
      optional sampling (list of N-1 breakpoints stored directly).
    * ``uniform_range`` → :func:`compute_uniform_range_bounds` followed
      by ``np.linspace`` to produce the same N-1 interior breakpoints.
    * ``bucket`` / ``None`` → no-op (bucket partitioning doesn't use bounds).

    If ``spec.bounds`` is already non-``None`` (user-supplied), this
    function is a no-op regardless of strategy.

    .. note::

       Prefer :func:`resolve_all_bounds` when resolving multiple specs —
       it batches percentile queries per physical table into a single SQL
       statement, avoiding repeated scans.
    """
    if spec.bounds is not None:
        return
    if spec.partition_by is None or spec.partition_strategy in (None, "bucket"):
        return

    boundary_table = spec.source_table or table_name
    n = spec.n_partitions if isinstance(spec.n_partitions, int) else 1

    if spec.partition_strategy == "percentile_range":
        sample_percent = _estimate_sample_percent(connection_string, boundary_table)
        spec.bounds = compute_partition_boundaries(
            connection_string,
            boundary_table,
            spec.partition_by,
            n,
            sample_percent=sample_percent,
        )

    elif spec.partition_strategy == "uniform_range":
        col_min, col_max = compute_uniform_range_bounds(
            connection_string,
            boundary_table,
            spec.partition_by,
            source_geometry_column=spec.source_geometry_column,
        )
        if n <= 1 or col_min == col_max:
            spec.bounds = []
        else:
            spec.bounds = np.linspace(col_min, col_max, n + 1)[1:-1].tolist()


def resolve_all_bounds(
    specs: list[DeltaLakeOutputSpec],
    connection_string: str,
    default_table: str,
) -> None:
    """Resolve bounds for all *specs* in place, batching per physical table.

    ``percentile_range`` specs that share the same ``source_table`` are
    grouped into a single SQL query with one ``percentile_disc`` aggregate
    per column, optionally using ``TABLESAMPLE SYSTEM`` for large tables.

    ``uniform_range`` and other strategies are resolved individually via
    :func:`resolve_bounds`.
    """
    from collections import defaultdict

    # Separate percentile specs (batchable) from others.
    percentile_groups: dict[str, list[DeltaLakeOutputSpec]] = defaultdict(list)
    other_specs: list[DeltaLakeOutputSpec] = []

    for spec in specs:
        if spec.bounds is not None:
            continue
        if spec.partition_by is None or spec.partition_strategy in (None, "bucket"):
            continue
        if spec.partition_strategy == "percentile_range":
            table = spec.source_table or default_table
            percentile_groups[table].append(spec)
        else:
            other_specs.append(spec)

    # Batch percentile queries per physical table.
    for table, group in percentile_groups.items():
        column_partitions = {}
        for spec in group:
            n = spec.n_partitions if isinstance(spec.n_partitions, int) else 1
            column_partitions[spec.partition_by] = n

        bounds_map = _compute_sampled_percentile_bounds(
            connection_string, table, column_partitions
        )

        for spec in group:
            spec.bounds = bounds_map.get(spec.partition_by, [])

    # Resolve remaining specs individually.
    for spec in other_specs:
        resolve_bounds(spec, connection_string, default_table)


def assign_partition(
    table: pl.DataFrame,
    column_name: str,
    breakpoints: list,
) -> pl.DataFrame:
    """Add a ``{column_name}_partition`` column using pre-computed breakpoints.

    Works for any strategy that produces breakpoints (percentile-range,
    uniform-range, or user-supplied).  Rows are assigned to bins defined by
    ``pl.cut`` over the sorted *breakpoints*.

    If *breakpoints* is empty, all rows land in partition 0.
    """
    partition_col = f"{column_name}_partition"

    if not breakpoints:
        return table.with_columns(pl.lit(0).cast(pl.Int32).alias(partition_col))

    col = table[column_name]
    sorted_breaks = sorted(breakpoints)

    partition_series = col.cast(pl.Float64).cut(
        breaks=[float(b) for b in sorted_breaks],
        labels=[str(i) for i in range(len(sorted_breaks) + 1)],
    )
    return table.with_columns(
        partition_series.cast(pl.Utf8).cast(pl.Int32).alias(partition_col)
    )


def stream_table_to_arrow(
    connection_string: str,
    source: TableSource,
    row_limit: int | None = None,
    drop_columns: list[str] | None = None,
):
    """Stream a table from a frozen Postgres DB as Arrow RecordBatches.

    Yields :class:`pyarrow.RecordBatch` objects.

    If *drop_columns* is set, those columns are excluded from the SQL
    ``SELECT`` so they never leave Postgres.  This reduces data over the
    wire and lowers memory pressure in the streaming buffer.

    If *row_limit* is set, a SQL ``LIMIT`` clause is appended so that at
    most that many rows are streamed.  Useful for local testing; does not
    affect partition calculations upstream.  When the source is a JOIN,
    the LIMIT is pushed into a subquery on the annotation table so that
    Postgres can use a nested-loop / index plan instead of hash-joining
    the full tables before truncating.
    """
    if drop_columns:
        columns = _resolve_select_columns(connection_string, source, drop_columns)
        select_clause = ", ".join(f'"{c}"' for c in columns)
    else:
        select_clause = "*"

    if row_limit is not None and source.segmentation_table is not None:
        # Push LIMIT into a subquery on the annotation table so Postgres
        # can nested-loop into the segmentation table's PK index instead
        # of hash-joining hundreds of millions of rows first.
        anno = source.annotation_table
        seg = source.segmentation_table
        from_clause = (
            f'(SELECT * FROM "{anno}" LIMIT {int(row_limit)}) "{anno}" '
            f'JOIN "{seg}" USING (id)'
        )
        query = f"SELECT {select_clause} FROM {from_clause}"
    else:
        query = f"SELECT {select_clause} FROM {source.from_clause}"
        if row_limit is not None:
            query += f" LIMIT {int(row_limit)}"

    with pg_dbapi.connect(connection_string) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            reader = cur.fetch_record_batch()
            for batch in reader:
                yield batch


# TODO see if this is already implemented somewhere easy to import to reduce footprint
def _spread_bits_21(v: np.ndarray) -> np.ndarray:
    """Spread a 21-bit value so each bit occupies every 3rd position.

    Standard bit-interleaving step for 3D Morton codes.  Input values
    must be unsigned 64-bit integers with at most 21 significant bits.
    """
    v = np.asarray(v, dtype=np.uint64)
    v &= np.uint64(0x1FFFFF)
    v = (v | (v << np.uint64(32))) & np.uint64(0x001F00000000FFFF)
    v = (v | (v << np.uint64(16))) & np.uint64(0x001F0000FF0000FF)
    v = (v | (v << np.uint64(8))) & np.uint64(0x100F00F00F00F00F)
    v = (v | (v << np.uint64(4))) & np.uint64(0x10C30C30C30C30C3)
    v = (v | (v << np.uint64(2))) & np.uint64(0x1249249249249249)
    return v


# TODO see if this is already implemented somewhere easy to import to reduce footprint
def morton_encode_3d(x: np.ndarray, y: np.ndarray, z: np.ndarray) -> np.ndarray:
    """Bit-interleave three coordinate arrays into 63-bit Morton codes.

    Each coordinate should fit in 21 bits (values 0 – 2 097 151).
    Returns an ``int64`` array.
    """
    return (
        _spread_bits_21(x)
        | (_spread_bits_21(y) << np.uint64(1))
        | (_spread_bits_21(z) << np.uint64(2))
    ).astype(np.int64)


def add_morton_column(
    table: pl.DataFrame,
    geometry_col: str,
) -> pl.DataFrame:
    """Add a ``{geometry_col}_morton`` column from decoded coordinate columns.

    Reads ``{geometry_col}_x``, ``{geometry_col}_y``, ``{geometry_col}_z``
    (Int32) and bit-interleaves them into a 63-bit Morton code (Int64).
    Null rows in the coordinate columns produce null Morton values.

    .. warning::

       Morton encoding currently assumes coordinates are non-negative and
       fit in 21 bits (< 2 097 152).  Negative values will wrap to large
       unsigned values and be silently truncated.  Values exceeding 21 bits
       will also be truncated.  Both cases degrade spatial locality of the
       resulting Morton codes but do not cause errors.
    """
    # TODO: normalise coordinates before Morton encoding so that negative
    #  and/or large-range values are handled correctly.  This requires
    #  global coordinate bounds (min/max per axis across the full table)
    #  so the shift + coarsen step is consistent across streaming flushes.
    col = geometry_col
    x_series = table[f"{col}_x"]
    y_series = table[f"{col}_y"]
    z_series = table[f"{col}_z"]
    n_rows = len(table)

    valid_mask = (
        x_series.is_not_null() & y_series.is_not_null() & z_series.is_not_null()
    ).to_numpy()
    n_valid = int(valid_mask.sum())

    if n_valid == 0:
        morton_series = pl.Series(f"{col}_morton", [None] * n_rows, dtype=pl.Int64)
    elif n_valid == n_rows:
        morton = morton_encode_3d(
            x_series.to_numpy().astype(np.uint64),
            y_series.to_numpy().astype(np.uint64),
            z_series.to_numpy().astype(np.uint64),
        )
        morton_series = pl.Series(f"{col}_morton", morton, dtype=pl.Int64)
    else:
        valid_x = x_series.drop_nulls().to_numpy().astype(np.uint64)
        valid_y = y_series.drop_nulls().to_numpy().astype(np.uint64)
        valid_z = z_series.drop_nulls().to_numpy().astype(np.uint64)
        morton_full = np.full(n_rows, None, dtype=object)
        morton_full[valid_mask] = morton_encode_3d(valid_x, valid_y, valid_z)
        morton_series = pl.Series(f"{col}_morton", morton_full.tolist(), dtype=pl.Int64)

    return table.with_columns(morton_series)


def decode_geometry_columns(
    table: pl.DataFrame,
    geometry_columns: list[str],
) -> pl.DataFrame:
    """Replace WKB geometry columns with decoded coordinate columns.

    For each column in *geometry_columns*:

    * Decode WKB binary → x, y, z (Int32) columns named
      ``{col}_x``, ``{col}_y``, ``{col}_z``.
    * Drop the original binary column.

    To also compute Morton codes from the decoded coordinates, call
    :func:`add_morton_column` separately.
    """
    for col in geometry_columns:
        wkb_series = table[col]
        n_rows = len(wkb_series)

        # Build the null mask without materializing the full column as Python
        # objects — avoids duplicating buffered WKB data for large flushes.
        valid_mask = wkb_series.is_not_null().to_numpy()
        n_valid = int(valid_mask.sum())

        if n_valid == 0:
            # All nulls — emit null columns and skip decoding.
            new_cols = [
                pl.Series(f"{col}_x", [None] * n_rows, dtype=pl.Int32),
                pl.Series(f"{col}_y", [None] * n_rows, dtype=pl.Int32),
                pl.Series(f"{col}_z", [None] * n_rows, dtype=pl.Int32),
            ]
        else:
            # Decode only non-null geometries, then scatter back.
            # drop_nulls() preserves order, matching the True positions in valid_mask.
            valid_wkb = wkb_series.drop_nulls().to_list()
            points = shapely.from_wkb(valid_wkb)
            coords = shapely.get_coordinates(points, include_z=True)

            if n_valid == n_rows:
                # Fast path — no nulls to scatter.
                x = coords[:, 0].astype(np.int32)
                y = coords[:, 1].astype(np.int32)
                z = coords[:, 2].astype(np.int32)
            else:
                # Scatter decoded coords into full-length nullable arrays.
                # Use object dtype for intermediate storage (supports None),
                # then convert to list so Polars can construct nullable Int32
                # series (object arrays can't be cast to Int32 directly).
                x_full = np.full(n_rows, None, dtype=object)
                y_full = np.full(n_rows, None, dtype=object)
                z_full = np.full(n_rows, None, dtype=object)
                x_full[valid_mask] = coords[:, 0].astype(np.int32)
                y_full[valid_mask] = coords[:, 1].astype(np.int32)
                z_full[valid_mask] = coords[:, 2].astype(np.int32)
                x = x_full.tolist()
                y = y_full.tolist()
                z = z_full.tolist()

            new_cols = [
                pl.Series(f"{col}_x", x, dtype=pl.Int32),
                pl.Series(f"{col}_y", y, dtype=pl.Int32),
                pl.Series(f"{col}_z", z, dtype=pl.Int32),
            ]

        table = table.with_columns(new_cols).drop(col)

    return table


def _strip_arrow_extension_types(table: pa.Table) -> pa.Table:
    """Replace all Arrow extension-typed columns with their plain storage arrays.

    ADBC streams PostGIS geometry columns as binary with the
    ``arrow.opaque`` extension type.  This metadata is meaningless once
    the data leaves Postgres — we decode WKB ourselves — and causes
    warnings when Polars encounters an unregistered extension type.

    Stripping extension wrappers here, at the Arrow ↔ Polars boundary,
    is the correct fix: we're removing semantically void metadata before a
    conversion where it would only cause confusion.
    """
    for idx, field in enumerate(table.schema):
        if not isinstance(field.type, pa.BaseExtensionType):
            continue
        col = table.column(idx)
        storage_type = field.type.storage_type
        storage_chunks = [chunk.storage for chunk in col.chunks]
        plain = pa.chunked_array(storage_chunks, type=storage_type)
        table = table.set_column(idx, pa.field(field.name, storage_type), plain)
    return table


# ---------------------------------------------------------------------------
# Flush hot path.
#
# The flush used to convert the whole accumulated buffer to Polars at once,
# decode WKB through shapely, and then hand each output spec its own full-size
# Arrow copy.  Measured against a synthetic synapses_pni_2 buffer that peaked at
# 8.2x the buffer size, which is what OOM-killed the v1822 export: a 1 GiB
# threshold against an 8 GiB container limit leaves no room for an 8x spike.
#
# Two costs dominated.  Shapely decoding cost 4.2x on its own -- `.to_list()`
# materialises every WKB blob as a Python bytes object and `shapely.from_wkb`
# then builds a GEOS geometry per row.  The rest came from materialising the
# full table once per spec.  Both are fixed by working one RecordBatch at a
# time and streaming batches into the writer, so peak memory is set by the
# decoded buffer rather than by a multiple of it.
# ---------------------------------------------------------------------------

_WKB_LITTLE_ENDIAN = 1
_WKB_TYPE_POINT = 1
_WKB_Z_FLAG = 0x80000000
_WKB_M_FLAG = 0x40000000
_WKB_SRID_FLAG = 0x20000000
_WKB_HEADER_COMPARE_BYTES = 5  # endianness byte + 4-byte type word


def _wkb_pointz_coord_offset(header: bytes, width: int) -> int | None:
    """Byte offset of the X ordinate within a fixed-width EWKB Point Z blob.

    Returns ``None`` for anything the vectorised reader should not attempt --
    big-endian blobs, non-point geometries, an M dimension, 2D points, or a
    width that disagrees with the header.  The caller then falls back to
    shapely, which handles the general case.

    2D points are deliberately excluded rather than zero-filled: the shapely
    path asks for `include_z=True` and gets NaN for them, so matching its
    behaviour here would mean reproducing a cast of NaN to int32.
    """
    if len(header) < _WKB_HEADER_COMPARE_BYTES:
        return None
    if header[0] != _WKB_LITTLE_ENDIAN:
        return None
    type_word = int.from_bytes(header[1:5], "little")
    if type_word & _WKB_M_FLAG:
        return None
    if not type_word & _WKB_Z_FLAG:
        return None
    if (type_word & 0x0000FFFF) != _WKB_TYPE_POINT:
        return None
    offset = 5 + (4 if type_word & _WKB_SRID_FLAG else 0)
    if width != offset + 24:  # three float64 ordinates
        return None
    return offset


def _decode_wkb_pointz_vectorised(arr: pa.Array):
    """Decode a binary array of EWKB Point Z blobs with numpy alone.

    Returns ``(x, y, z, valid_mask)`` as Int32 arrays covering only the valid
    rows, with *valid_mask* ``None`` when there are no nulls.  Returns ``None``
    if the array is not uniform fixed-width little-endian Point Z, leaving the
    caller to fall back to shapely.

    Arrow stores no bytes at all for a null entry, so the valid blobs remain
    contiguous with a constant stride even when nulls are present.  That lets
    this reshape the values buffer directly instead of building a gather index,
    which for a large flush would itself cost several times the coordinate data.
    """
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    if isinstance(arr, pa.ExtensionArray):
        arr = arr.storage
    if not isinstance(arr, (pa.BinaryArray, pa.LargeBinaryArray)):
        return None

    n_rows = len(arr)
    if n_rows == 0:
        return None

    buffers = arr.buffers()
    if len(buffers) != 3 or buffers[1] is None or buffers[2] is None:
        return None

    offset_dtype = np.int64 if isinstance(arr, pa.LargeBinaryArray) else np.int32
    offsets = np.frombuffer(buffers[1], dtype=offset_dtype)
    offsets = offsets[arr.offset : arr.offset + n_rows + 1]
    if offsets.size != n_rows + 1:
        return None
    values = np.frombuffer(buffers[2], dtype=np.uint8)

    valid = None
    if arr.null_count:
        valid = arr.is_valid().to_numpy(zero_copy_only=False)

    lengths = np.diff(offsets)
    valid_lengths = lengths if valid is None else lengths[valid]
    if valid_lengths.size == 0:
        return None
    width = int(valid_lengths[0])
    if width <= 0 or not np.all(valid_lengths == width):
        return None

    starts = offsets[:-1] if valid is None else offsets[:-1][valid]
    base = int(starts[0])
    n_valid = int(starts.size)

    # Contiguity is what makes the reshape below correct; verify rather than
    # assume it, since a sliced or concatenated array could break it.
    if int(starts[-1]) != base + (n_valid - 1) * width:
        return None
    if base + n_valid * width > values.size:
        return None

    coord_offset = _wkb_pointz_coord_offset(
        bytes(values[base : base + _WKB_HEADER_COMPARE_BYTES]), width
    )
    if coord_offset is None:
        return None

    block = values[base : base + n_valid * width].reshape(n_valid, width)

    # Every blob must carry the same endianness and geometry type; a column
    # mixing point types would otherwise be silently misread. SRID is allowed
    # to vary because it does not move the ordinates.
    headers = block[:, :_WKB_HEADER_COMPARE_BYTES]
    if not np.array_equal(headers, np.broadcast_to(headers[0], headers.shape)):
        return None

    coords = np.ascontiguousarray(block[:, coord_offset : coord_offset + 24])
    coords = coords.view(np.float64).reshape(n_valid, 3)
    return (
        coords[:, 0].astype(np.int32),
        coords[:, 1].astype(np.int32),
        coords[:, 2].astype(np.int32),
        valid,
    )


def _int32_column(values: np.ndarray, valid: np.ndarray | None, n_rows: int) -> pa.Array:
    """Build a nullable Int32 Arrow array from valid-row values plus a mask."""
    if valid is None:
        return pa.array(values, type=pa.int32())
    full = np.zeros(n_rows, dtype=np.int32)
    full[valid] = values
    return pa.array(full, mask=~valid, type=pa.int32())


def _decode_geometry_batch(
    batch: pa.RecordBatch,
    geometry_columns: list[str],
) -> pa.RecordBatch:
    """Replace WKB geometry columns with ``{col}_x/_y/_z`` Int32 columns.

    The Arrow-level equivalent of :func:`decode_geometry_columns`, operating on
    a single RecordBatch so peak memory tracks the batch rather than the whole
    flush buffer.  Also strips ``arrow.opaque`` extension wrappers, which is why
    the streaming path does not need a separate
    :func:`_strip_arrow_extension_types` pass.
    """
    names = list(batch.schema.names)
    columns = [batch.column(i) for i in range(batch.num_columns)]

    # Drop extension wrappers on every column, not just geometry ones, so the
    # Polars conversion downstream never meets an unregistered extension type.
    for idx, field in enumerate(batch.schema):
        if isinstance(field.type, pa.BaseExtensionType):
            columns[idx] = columns[idx].storage

    n_rows = batch.num_rows
    for col in geometry_columns:
        if col not in names:
            continue
        idx = names.index(col)
        source = columns[idx]

        decoded = _decode_wkb_pointz_vectorised(source)
        if decoded is not None:
            x, y, z, valid = decoded
            new_cols = [
                _int32_column(x, valid, n_rows),
                _int32_column(y, valid, n_rows),
                _int32_column(z, valid, n_rows),
            ]
        else:
            # General case: hand this one batch to shapely. Still bounded,
            # because a batch is orders of magnitude smaller than a flush.
            frame = pl.from_arrow(pa.record_batch([source], names=[col]))
            frame = decode_geometry_columns(frame, [col])
            decoded_tbl = frame.to_arrow().combine_chunks()
            new_cols = [
                decoded_tbl.column(f"{col}_{axis}").combine_chunks()
                for axis in ("x", "y", "z")
            ]
            new_cols = [
                c.chunk(0) if isinstance(c, pa.ChunkedArray) else c for c in new_cols
            ]

        del names[idx], columns[idx]
        for axis, arr in zip(("x", "y", "z"), new_cols):
            names.append(f"{col}_{axis}")
            columns.append(arr)

    return pa.RecordBatch.from_arrays(columns, names=names)


def _partition_indices(values: pl.Series, breakpoints: list) -> np.ndarray | None:
    """Bin indices matching ``pl.cut``, computed with ``np.searchsorted``.

    ``assign_partition`` goes through ``pl.cut``, whose categorical result has
    to be cast Utf8 then Int32 -- materialising a string per row. ``searchsorted``
    with ``side="left"`` reproduces the same ``(b[i-1], b[i]]`` bins directly as
    integers.  Returns ``None`` when the column has nulls, which ``pl.cut``
    propagates and this shortcut does not model.
    """
    if values.null_count():
        return None
    array = values.to_numpy()
    if array.dtype.kind not in "iuf":
        return None
    breaks = np.asarray(sorted(float(b) for b in breakpoints), dtype=np.float64)
    return np.searchsorted(breaks, array.astype(np.float64), side="left").astype(
        np.int32
    )


def _as_array(column) -> pa.Array:
    """Flatten a possibly-chunked column to a single Array.

    ``RecordBatch.from_arrays`` will not take a ChunkedArray, and a zero-row
    batch produces a column with no chunks at all, so neither ``chunk(0)`` nor
    ``combine_chunks`` is safe on its own.
    """
    if isinstance(column, pa.ChunkedArray):
        if column.num_chunks == 1:
            return column.chunk(0)
        return pa.concat_arrays([chunk for chunk in column.chunks] or
                                [pa.array([], type=column.type)])
    return column


def _spec_derived_columns(
    batch: pa.RecordBatch,
    spec: DeltaLakeOutputSpec,
) -> list[tuple[str, pa.Array]]:
    """The Morton and/or partition columns this spec adds to a decoded batch.

    Returns only the *new* columns rather than a rebuilt batch, so the caller can
    attach them to the decoded batches without copying the batches themselves.
    A ``bucket`` spec gets its partition column from cavebear, straight from the
    Arrow batch. A bucket spec has no Morton column (``DeltaLakeOutputSpec``
    rejects that), so its source column is always in the batch.
    """
    bucket_spec = spec.cavebear_spec()
    if bucket_spec is not None:
        return [
            (name, _as_array(array))
            for name, array in bucket_spec.partition_arrays(batch).items()
        ]

    needs_morton = spec.source_geometry_column is not None
    needs_partition = (
        spec.partition_by is not None and spec.partition_strategy is not None
    )
    if not needs_morton and not needs_partition:
        return []

    frame = pl.from_arrow(batch)
    if isinstance(frame, pl.Series):
        frame = frame.to_frame()

    added: list[str] = []
    if needs_morton:
        morton_col = f"{spec.source_geometry_column}_morton"
        frame = add_morton_column(frame, spec.source_geometry_column)
        added.append(morton_col)

    if needs_partition:
        part_col = spec.partition_by
        if spec.bounds is not None:
            indices = _partition_indices(frame[part_col], spec.bounds)
            if indices is not None:
                frame = frame.with_columns(
                    pl.Series(f"{part_col}_partition", indices, dtype=pl.Int32)
                )
            else:
                frame = assign_partition(frame, part_col, spec.bounds)
            added.append(f"{part_col}_partition")

    table = frame.select(added).to_arrow().combine_chunks()
    return [(name, _as_array(table.column(name))) for name in added]


def _apply_spec_to_batch(
    batch: pa.RecordBatch,
    spec: DeltaLakeOutputSpec,
) -> pa.RecordBatch:
    """A decoded batch plus this spec's derived columns."""
    columns = [batch.column(i) for i in range(batch.num_columns)]
    names = list(batch.schema.names)
    for name, array in _spec_derived_columns(batch, spec):
        names.append(name)
        columns.append(array)
    return pa.RecordBatch.from_arrays(columns, names=names)


# How many partitions one ``write_deltalake`` call may span. The writer holds an
# open Parquet writer per partition it has seen and flushes them only when the
# call returns, so a single call covering every partition pins them all at once
# -- measured at 3.9x the flush buffer for 63 partitions. Writing a bounded group
# at a time caps the open writers without fragmenting the output: each group
# still emits exactly the files for its own partitions, so the file count is
# unchanged. Lowering ``target_file_size`` also bounds memory, but only by
# splitting the output into many more, much smaller files.
#
# The tension is commit count: each group is its own commit, and every
# ``write_deltalake`` replays the table's transaction log, so smaller groups
# make later flushes progressively slower. Over eight 256 MiB flushes, 8 gave
# 2521 MiB at 2.4 s/flush and 16 gave 2604 MiB at 1.6 s/flush, while one call
# per spec gave 3308 MiB at 1.3 s. 16 buys nearly all of the memory saving for a
# third less time.
_PARTITION_WRITE_GROUP = int(
    os.environ.get("DELTALAKE_PARTITION_WRITE_GROUP", 16) or 16
)


def _write_partitioned_in_groups(
    table: pa.Table,
    uri: str,
    partition_column: str,
    partition_values: np.ndarray | None = None,
    group_size: int = _PARTITION_WRITE_GROUP,
) -> None:
    """Append *table* to a partitioned lake a bounded group of partitions at a time.

    Selects each group with a filter rather than sorting the whole table: the
    filter allocates only the rows of the group it is about to write, whereas a
    sort would hold a second full-size copy alongside the original.
    """
    from deltalake import write_deltalake

    if table.num_rows == 0:
        return

    column = table.column(partition_column)
    if column.null_count:
        # Nulls have no numeric group; rare enough to take the simple path.
        write_deltalake(uri, table, mode="append", partition_by=[partition_column])
        return

    if partition_values is None:
        partition_values = column.to_numpy()

    lo, hi = int(partition_values.min()), int(partition_values.max())
    if hi - lo < group_size:
        write_deltalake(uri, table, mode="append", partition_by=[partition_column])
        return

    for start in range(lo, hi + 1, group_size):
        mask = (partition_values >= start) & (partition_values < start + group_size)
        if not mask.any():
            continue
        chunk = table.filter(pa.array(mask))
        try:
            write_deltalake(
                uri, chunk, mode="append", partition_by=[partition_column]
            )
        finally:
            del chunk


def _spec_partition_by(spec: "DeltaLakeOutputSpec") -> list[str] | None:
    """The ``partition_by`` argument for this spec's ``write_deltalake`` call."""
    if spec.partition_by is None or spec.partition_strategy is None:
        return None
    bucket_spec = spec.cavebear_spec()
    if bucket_spec is not None:
        return [f.name for f in bucket_spec.fields]
    if spec.bounds is not None:
        return [f"{spec.partition_by}_partition"]
    return None


def _create_bucket_lake(uri: str, schema: pa.Schema, spec: DeltaLakeOutputSpec) -> None:
    """Create the empty Delta Lake of a ``bucket`` spec. Call it once, before any write.

    The partition spec lives in the custom table property ``cave.partition_spec``.
    A plain ``write_deltalake`` cannot set a custom property, so
    ``cavebear.create_delta`` makes the table with it, and every write after that
    only appends. *schema* is the schema of the written data; partition columns of
    the spec in it are left out, because ``create_delta`` adds them. It fails if a
    table exists at *uri*: an export never appends to a table it did not create.
    """
    import cavebear

    bucket_spec = spec.cavebear_spec()
    partition_names = {f.name for f in bucket_spec.fields}
    data_schema = pa.schema([f for f in schema if f.name not in partition_names])
    cavebear.create_delta(uri, data_schema, bucket_spec)


def _create_bucket_lakes(
    first_batch: pa.RecordBatch,
    output_specs: list[DeltaLakeOutputSpec],
    output_uri_base: str,
    geometry_columns: list[str],
) -> None:
    """Create the lake of every ``bucket`` spec, from the first streamed batch.

    The schema is that of the decoded batch, as :func:`_flush_buffer` writes it, so
    the flushes that follow only append.
    """
    bucket_specs = [s for s in output_specs if s.partition_strategy == "bucket"]
    if not bucket_specs:
        return
    schema = _decode_geometry_batch(first_batch.slice(0, 1), geometry_columns).schema
    for spec in bucket_specs:
        _create_bucket_lake(f"{output_uri_base}/{spec.name}", schema, spec)


_malloc_trim = None
_malloc_trim_checked = False


def _release_freed_heap() -> None:
    """Hand memory freed during a flush back to the OS. glibc only, best effort.

    The Parquet writer allocates and frees large native buffers on every flush.
    glibc keeps that memory in its arenas instead of returning it, so RSS
    ratchets upward across a long export even though almost nothing stays live --
    measured climbing from 1.3 GB to 2.1 GB over six 256 MiB flushes, and the
    container limit is enforced on RSS, not on live bytes. ``malloc_trim``
    releases the free pages and flattens that curve.

    A no-op anywhere without glibc (musl, macOS), so it is safe to call
    unconditionally.
    """
    global _malloc_trim, _malloc_trim_checked
    if not _malloc_trim_checked:
        _malloc_trim_checked = True
        try:
            import ctypes

            libc = ctypes.CDLL("libc.so.6")
            libc.malloc_trim.argtypes = [ctypes.c_size_t]
            libc.malloc_trim.restype = ctypes.c_int
            _malloc_trim = libc.malloc_trim
        except (OSError, AttributeError):
            _malloc_trim = None
    if _malloc_trim is not None:
        try:
            _malloc_trim(0)
        except Exception:  # pragma: no cover - never fail a flush over this
            pass


def _flush_buffer(
    buffer: list[pa.RecordBatch],
    output_specs: list[DeltaLakeOutputSpec],
    output_uri_base: str,
    geometry_columns: list[str],
) -> None:
    """Decode geometry once, then append to each target Delta Lake.

    Peak memory tracks the decoded buffer rather than a multiple of it. Three
    things make that hold:

    * Geometry is decoded a batch at a time and only once, up front. Decoding
      *shrinks* the data -- three 33-byte WKB blobs become nine Int32s -- so the
      decoded buffer is smaller than the raw batches it replaces, and the raw
      batches are released as they are consumed.
    * Each spec's derived columns are attached to those same decoded batches
      instead of rebuilding them, so the only new allocation per spec is the
      derived columns. Previously every spec copied the whole table twice while
      the shared frame stayed alive alongside it.
    * Partitioned lakes are written a bounded group of partitions at a time; see
      :func:`_write_partitioned_in_groups`.

    Together these took a synthetic 512 MiB synapse buffer from 6.8x the buffer
    size to 3.6x, and the sustained peak over eight flushes from 5.3 GB to 3.4 GB.
    """
    from deltalake import write_deltalake

    # Consume from the end so the source batches can be freed as we go; the
    # caller's list is emptied either way.
    decoded: list[pa.RecordBatch] = []
    while buffer:
        decoded.append(_decode_geometry_batch(buffer.pop(), geometry_columns))
    decoded.reverse()

    if not decoded:
        return

    try:
        for spec in output_specs:
            uri = f"{output_uri_base}/{spec.name}"
            partition_by = _spec_partition_by(spec)

            if partition_by is None:
                # Nothing to group by, so stream and never hold the full table.
                # The schema comes from a one-row probe rather than a zero-row
                # slice, so Morton encoding and binning see real data.
                schema = _apply_spec_to_batch(decoded[0].slice(0, 1), spec).schema
                reader = pa.RecordBatchReader.from_batches(
                    schema,
                    (_apply_spec_to_batch(batch, spec) for batch in decoded),
                )
                write_deltalake(uri, reader, mode="append")
                continue

            # Attach the derived columns to the decoded batches rather than
            # rebuilding them: from_batches shares the existing buffers, so the
            # only new allocation is the derived columns themselves.
            part_col = partition_by[0]
            derived = [_spec_derived_columns(batch, spec) for batch in decoded]
            names = [name for name, _ in derived[0]]
            table = pa.Table.from_batches(decoded)
            for position, name in enumerate(names):
                table = table.append_column(
                    name, pa.chunked_array([cols[position][1] for cols in derived])
                )
            # Keep the partition values as numpy so the group filter below does
            # not have to re-read them off the table for every group.
            part_position = names.index(part_col)
            values = np.concatenate(
                [
                    cols[part_position][1].to_numpy(zero_copy_only=False)
                    for cols in derived
                ]
            )
            del derived
            try:
                _write_partitioned_in_groups(table, uri, part_col, values)
            finally:
                del table, values
    finally:
        decoded.clear()
        _release_freed_heap()


def _table_geometry_columns(
    connection_string: str,
    source: TableSource,
    output_specs: list[DeltaLakeOutputSpec],
) -> list[str]:
    """Every geometry column the export decodes from WKB into ``{col}_x/_y/_z``.

    That is all PostGIS geometry columns of the exported table(s), not only the
    one a Morton spec partitions on: :func:`discover_default_output_specs` keeps
    at most one spatial column (``ctr`` > ``post`` > ``pre`` ...), and decoding
    only that one left a synapse table's ``pre_pt_position`` and
    ``post_pt_position`` as raw WKB. Views already decode every geometry column
    (see :func:`export_view_to_deltalake`).
    """
    columns = {
        spec.source_geometry_column
        for spec in output_specs
        if spec.source_geometry_column is not None
    }
    for name in source.table_names:
        columns.update(_get_geometry_columns(connection_string, name))
    return sorted(columns)


def export_table_to_deltalake(
    connection_string: str,
    source: TableSource,
    output_specs: list[DeltaLakeOutputSpec],
    output_uri_base: str,
    flush_threshold_bytes: int = 2 * 1024 * 1024 * 1024,
    total_rows: int | None = None,
    progress_callback: Callable[[int, int | None], None] | None = None,
    optimize_callback: Callable[[str, str], None] | None = None,
    row_limit: int | None = None,
    optimize_max_concurrent_tasks: int = 1,
    optimize_target_size: int | None = None,
    optimize_max_spill_size: int | None = None,
    skip_optimize: bool = False,
) -> None:
    """Stream a table from Postgres and write to one or more Delta Lakes.

    This is the main entry point for the export pipeline.  It:

    1. Streams Arrow batches from the frozen Postgres DB.
    2. Accumulates batches until *flush_threshold_bytes* is exceeded.
    3. On each flush: decodes geometry, assigns partition buckets, and
       appends to each target Delta Lake.

    Partition bounds must be pre-resolved on each spec's ``bounds`` field
    (via :func:`resolve_bounds`) before calling this function, so that bin
    edges are consistent across flushes.

    Parameters
    ----------
    progress_callback
        If provided, called after each Arrow batch with
        ``(rows_processed_so_far, total_rows)``.  *total_rows* may be
        ``None`` if the caller doesn't know the table size.
    optimize_callback
        If provided, called before each spec's optimize step with
        ``(spec_name, action)`` where *action* is one of
        ``"z_order"``, ``"compact"``, or ``"vacuum"``.  Used to update
        external progress tracking (e.g. Redis phase/log).
    total_rows
        Total expected row count (e.g. from ``MaterializedMetadata``).
        Passed through to *progress_callback*.
    row_limit
        If set, only stream this many rows from Postgres (SQL ``LIMIT``).
        Useful for local testing.  Does **not** affect partition
        calculations or bounds — those still use the full table.
    """
    if row_limit is not None and total_rows is not None:
        total_rows = min(total_rows, row_limit)
    geometry_columns = _table_geometry_columns(connection_string, source, output_specs)

    buffer: list[pa.RecordBatch] = []
    buffer_bytes = 0
    rows_processed = 0

    batches = iter(
        stream_table_to_arrow(
            connection_string,
            source,
            row_limit=row_limit,
            drop_columns=_DEFAULT_DROP_COLUMNS,
        )
    )
    # Bucket lakes are created once, from the first batch, before any flush.
    first = next(batches, None)
    if first is not None:
        _create_bucket_lakes(first, output_specs, output_uri_base, geometry_columns)
        batches = itertools.chain([first], batches)

    for batch in batches:
        buffer.append(batch)
        buffer_bytes += batch.nbytes
        rows_processed += batch.num_rows

        if progress_callback is not None:
            progress_callback(rows_processed, total_rows)

        if buffer_bytes >= flush_threshold_bytes:
            _flush_buffer(
                buffer,
                output_specs,
                output_uri_base,
                geometry_columns,
            )
            buffer = []
            buffer_bytes = 0

    # Flush any remaining data.
    if buffer:
        _flush_buffer(
            buffer,
            output_specs,
            output_uri_base,
            geometry_columns,
        )

    # Optimize each Delta Lake: z-order, bloom filters, and vacuum.
    #
    # skip_optimize hands this phase to the caller. Each spec is a separate Delta
    # table, so the optimizes are independent and the only reason they run serially
    # here -- with max_concurrent_tasks=1 -- is that a single celery pod could not
    # afford more. A Ray driver fans them out across workers instead; see
    # materializationengine/rayjobs/entrypoints/deltalake_export.py.
    if skip_optimize:
        celery_logger.info(
            "skip_optimize: leaving optimize/vacuum of %d Delta Lake(s) to the caller",
            len(output_specs),
        )
        return

    celery_logger.info("Optimizing Delta Lakes (z-order, bloom filters, vacuum)...")
    for spec in output_specs:
        uri = f"{output_uri_base}/{spec.name}"
        action = "z_order" if spec.zorder_columns else "compact"
        if optimize_callback is not None:
            optimize_callback(spec.name, action)
        optimize_deltalake(
            uri,
            zorder_columns=spec.zorder_columns or None,
            bloom_filter_columns=spec.bloom_filter_columns or None,
            fpp=spec.bloom_filter_fpp or 0.001,
            max_concurrent_tasks=optimize_max_concurrent_tasks,
            target_size=optimize_target_size,
            max_spill_size=optimize_max_spill_size,
            max_row_group_size=spec.max_row_group_size,
        )
        if optimize_callback is not None:
            optimize_callback(spec.name, "vacuum")


def _flush_flat_buffer(
    buffer: list[pa.RecordBatch],
    base_uri: str,
    geometry_columns: list[str],
) -> None:
    """Decode geometry and append accumulated batches to a flat Delta Lake.

    Like :func:`_flush_buffer` but writes a single un-partitioned lake (no
    partition assignment).  Used by :func:`_stream_view_to_flat_lake`.
    """
    from deltalake import write_deltalake

    arrow_table = pa.Table.from_batches(buffer)
    buffer.clear()
    arrow_table = _strip_arrow_extension_types(arrow_table)
    df = pl.from_arrow(arrow_table)
    del arrow_table
    if geometry_columns:
        df = decode_geometry_columns(df, geometry_columns)
    write_deltalake(base_uri, df.to_arrow(), mode="append")


def _stream_view_to_flat_lake(
    connection_string: str,
    source: TableSource,
    base_uri: str,
    geometry_columns: list[str],
    flush_threshold_bytes: int,
    progress_callback: Callable[[int, int | None], None] | None = None,
) -> int:
    """Pass 1: stream a view once into a flat Delta Lake; return the row count.

    The view query is executed exactly once.  Geometry columns are decoded to
    ``{col}_x/_y/_z`` so the materialized lake can be re-partitioned (including
    Morton encoding) without re-running the view.  The exact row count is
    accumulated from the streamed batches — no ``COUNT(*)`` is issued.
    """
    buffer: list[pa.RecordBatch] = []
    buffer_bytes = 0
    rows_processed = 0

    for batch in stream_table_to_arrow(
        connection_string,
        source,
        drop_columns=_DEFAULT_DROP_COLUMNS,
    ):
        buffer.append(batch)
        buffer_bytes += batch.nbytes
        rows_processed += batch.num_rows

        if progress_callback is not None:
            progress_callback(rows_processed, None)

        if buffer_bytes >= flush_threshold_bytes:
            _flush_flat_buffer(buffer, base_uri, geometry_columns)
            buffer = []
            buffer_bytes = 0

    if buffer:
        _flush_flat_buffer(buffer, base_uri, geometry_columns)

    return rows_processed


def _lake_bytes_per_row(base_uri: str, row_count: int) -> int:
    """Average on-disk bytes/row of a Delta Lake, from its add-action stats.

    Parquet is compressed, so this reflects the *output* file size — exactly
    what :func:`resolve_n_partitions` needs to target a Delta output file size
    (a better basis than the Postgres ``pg_class`` estimate for views).
    """
    if row_count <= 0:
        return _DEFAULT_BYTES_PER_ROW
    from deltalake import DeltaTable

    try:
        actions = DeltaTable(base_uri).get_add_actions(flatten=True)
        total_bytes = sum(actions.column("size_bytes").to_pylist())
    except Exception:
        return _DEFAULT_BYTES_PER_ROW
    if total_bytes <= 0:
        return _DEFAULT_BYTES_PER_ROW
    return max(1, int(total_bytes / row_count))


def _percentile_bounds_from_lake(
    base_uri: str,
    column: str,
    n_partitions: int,
) -> list:
    """Percentile breakpoints for *column*, computed from the materialized lake.

    Mirrors :func:`compute_partition_boundaries` but reads from the flat Delta
    Lake (cheap, columnar) instead of querying the view.  Returns ``n-1``
    breakpoints, or ``[]`` for the trivial / all-null cases.
    """
    if n_partitions <= 1:
        return []
    fractions = [i / n_partitions for i in range(1, n_partitions)]
    lf = pl.scan_delta(base_uri)
    row = (
        lf.select(
            [
                pl.col(column)
                .quantile(f, interpolation="nearest")
                .alias(f"q{i}")
                for i, f in enumerate(fractions)
            ]
        )
        .collect()
        .row(0)
    )
    bounds = [b for b in row if b is not None]
    return bounds


def _morton_bounds_from_lake(
    base_uri: str,
    geometry_column: str,
    n_partitions: int,
) -> list:
    """Uniform Morton-range breakpoints, computed from the materialized lake.

    Mirrors :func:`compute_uniform_range_bounds` + the ``uniform_range`` branch
    of :func:`resolve_bounds`: take the bounding box of the decoded
    ``{col}_x/_y/_z`` columns, Morton-encode its corners, then ``linspace`` the
    interior breakpoints.
    """
    if n_partitions <= 1:
        return []
    col = geometry_column
    stats = (
        pl.scan_delta(base_uri)
        .select(
            pl.col(f"{col}_x").min().alias("xmin"),
            pl.col(f"{col}_x").max().alias("xmax"),
            pl.col(f"{col}_y").min().alias("ymin"),
            pl.col(f"{col}_y").max().alias("ymax"),
            pl.col(f"{col}_z").min().alias("zmin"),
            pl.col(f"{col}_z").max().alias("zmax"),
        )
        .collect()
        .row(0, named=True)
    )
    if stats["xmin"] is None:
        return []
    corners = morton_encode_3d(
        np.array([stats["xmin"], stats["xmax"]], dtype=np.uint64),
        np.array([stats["ymin"], stats["ymax"]], dtype=np.uint64),
        np.array([stats["zmin"], stats["zmax"]], dtype=np.uint64),
    )
    col_min, col_max = float(corners.min()), float(corners.max())
    if col_min == col_max:
        return []
    return np.linspace(col_min, col_max, n_partitions + 1)[1:-1].tolist()


def _repartition_view_spec_from_lake(
    base_uri: str,
    spec: DeltaLakeOutputSpec,
    output_uri_base: str,
    row_count: int,
    bytes_per_row: int,
    target_partition_size_mb: int,
    optimize_max_concurrent_tasks: int = 1,
    optimize_target_size: int | None = None,
    optimize_max_spill_size: int | None = None,
) -> None:
    """Pass 2: write one partitioned spec by reading back the flat base lake.

    Bounds are derived from the materialized data (now that the row count is
    known) and rows are streamed batch-by-batch from the base lake — the view
    is never touched again.
    """
    from deltalake import DeltaTable, write_deltalake

    out_uri = f"{output_uri_base}/{spec.name}"

    n = spec.n_partitions
    if n == "auto" or n is None:
        effective_target = spec.target_file_size_mb or target_partition_size_mb
        n = resolve_n_partitions(
            "auto",
            row_count,
            target_file_size_mb=effective_target,
            bytes_per_row=bytes_per_row,
            partition_strategy=spec.partition_strategy,
        )
    bucket_spec = None
    if spec.partition_strategy == "bucket":
        spec = replace(spec, n_partitions=n)
        bucket_spec = spec.cavebear_spec()

    if spec.partition_strategy == "percentile_range":
        bounds = _percentile_bounds_from_lake(base_uri, spec.partition_by, n)
    elif spec.partition_strategy == "uniform_range":
        bounds = _morton_bounds_from_lake(base_uri, spec.source_geometry_column, n)
    else:
        bounds = spec.bounds

    partition_col = f"{spec.partition_by}_partition"

    def partitioned(batch: pa.RecordBatch) -> pa.Table:
        df = pl.from_arrow(batch)
        if spec.source_geometry_column is not None:
            df = add_morton_column(df, spec.source_geometry_column)
        if bucket_spec is not None:
            table = df.to_arrow()
            for name, array in bucket_spec.partition_arrays(table).items():
                table = table.append_column(name, array)
            return table
        return assign_partition(df, spec.partition_by, bounds or []).to_arrow()

    dataset = DeltaTable(base_uri).to_pyarrow_dataset()
    tables = (partitioned(b) for b in dataset.to_batches() if b.num_rows)
    if bucket_spec is not None:
        # Created once, from the first batch, before any write.
        first = next(tables, None)
        if first is not None:
            _create_bucket_lake(out_uri, first.schema, spec)
            tables = itertools.chain([first], tables)
    for table in tables:
        write_deltalake(
            out_uri,
            table,
            mode="append",
            partition_by=[partition_col],
        )

    optimize_deltalake(
        out_uri,
        zorder_columns=spec.zorder_columns or None,
        bloom_filter_columns=spec.bloom_filter_columns or None,
        fpp=spec.bloom_filter_fpp or 0.001,
        max_concurrent_tasks=optimize_max_concurrent_tasks,
        target_size=optimize_target_size,
        max_spill_size=optimize_max_spill_size,
        max_row_group_size=spec.max_row_group_size,
    )


def export_view_to_deltalake(
    connection_string: str,
    view_name: str,
    output_specs: list[DeltaLakeOutputSpec],
    output_uri_base: str,
    flush_threshold_bytes: int = 2 * 1024 * 1024 * 1024,
    target_partition_size_mb: int = 256,
    progress_callback: Callable[[int, int | None], None] | None = None,
    phase_callback: Callable[[str, str], None] | None = None,
    optimize_callback: Callable[[str, str], None] | None = None,
    optimize_max_concurrent_tasks: int = 1,
    optimize_target_size: int | None = None,
    optimize_max_spill_size: int | None = None,
) -> int:
    """Two-pass, count-free export of a (regular) view to one or more Delta Lakes.

    A view cannot be cheaply counted or sampled — every upfront query executes
    its full (often aggregating) definition.  So instead of resolving partition
    counts/bounds against the source first, this:

    1. **Streams the view exactly once** into a flat (un-partitioned) base Delta
       Lake, decoding geometry and counting rows as it goes.
    2. **Re-partitions from that materialized lake**: now that the true row
       count is known, partition counts and bounds are derived from the cheap
       columnar data, and each partitioned spec is written by reading the base
       lake back.

    *output_specs* must contain exactly one un-partitioned spec (``partition_by``
    is ``None``) — the flat base; the rest are partitioned specs derived from it.

    Returns the exact streamed row count.
    """
    source = TableSource(annotation_table=view_name)
    geometry_columns = _get_geometry_columns(connection_string, view_name)

    flat_spec = next((s for s in output_specs if s.partition_by is None), None)
    base_name = flat_spec.name if flat_spec is not None else "flat"
    base_uri = f"{output_uri_base}/{base_name}"
    partitioned_specs = [s for s in output_specs if s.partition_by is not None]

    # --- Pass 1: stream the view once into the flat base lake ---
    if phase_callback is not None:
        phase_callback("streaming", "Streaming view to flat Delta Lake...")
    row_count = _stream_view_to_flat_lake(
        connection_string,
        source,
        base_uri,
        geometry_columns,
        flush_threshold_bytes,
        progress_callback=progress_callback,
    )

    if optimize_callback is not None:
        optimize_callback(base_name, "z_order" if flat_spec and flat_spec.zorder_columns else "compact")
    optimize_deltalake(
        base_uri,
        zorder_columns=(flat_spec.zorder_columns or None) if flat_spec else None,
        bloom_filter_columns=(flat_spec.bloom_filter_columns or None) if flat_spec else None,
        fpp=(flat_spec.bloom_filter_fpp or 0.001) if flat_spec else 0.001,
        max_concurrent_tasks=optimize_max_concurrent_tasks,
        target_size=optimize_target_size,
        max_spill_size=optimize_max_spill_size,
        max_row_group_size=flat_spec.max_row_group_size if flat_spec else None,
    )
    if optimize_callback is not None:
        optimize_callback(base_name, "vacuum")

    # --- Pass 2: re-partition each partitioned spec from the base lake ---
    bytes_per_row = _lake_bytes_per_row(base_uri, row_count)
    for spec in partitioned_specs:
        if phase_callback is not None:
            phase_callback(
                "repartitioning",
                f"Re-partitioning '{spec.name}' from flat lake ({row_count:,} rows)...",
            )
        if optimize_callback is not None:
            optimize_callback(spec.name, "z_order" if spec.zorder_columns else "compact")
        _repartition_view_spec_from_lake(
            base_uri,
            spec,
            output_uri_base,
            row_count,
            bytes_per_row,
            target_partition_size_mb,
            optimize_max_concurrent_tasks=optimize_max_concurrent_tasks,
            optimize_target_size=optimize_target_size,
            optimize_max_spill_size=optimize_max_spill_size,
        )
        if optimize_callback is not None:
            optimize_callback(spec.name, "vacuum")

    return row_count


def optimize_deltalake(
    uri: str,
    zorder_columns: list[str] | None = None,
    bloom_filter_columns: list[str] | None = None,
    fpp: float = 0.001,
    max_concurrent_tasks: int = 1,
    target_size: int | None = None,
    max_spill_size: int | None = None,
    max_row_group_size: int | None = None,
) -> None:
    """Z-order, add bloom filters, and vacuum a completed Delta Lake.

    Parameters
    ----------
    uri
        Path or URI of the Delta Lake table.
    zorder_columns
        Columns to z-order on.  If empty or ``None``, runs ``compact``
        instead (file compaction without reordering).
    bloom_filter_columns
        Columns to create bloom filters for.  Bloom filter properties
        are passed to the optimizer via ``WriterProperties``.
    fpp
        False-positive probability for bloom filters.
    max_concurrent_tasks
        Maximum number of concurrent file-merge tasks.  Lower values
        reduce peak memory (default 1 = process one bin at a time).
    target_size
        Target output file size in bytes.  If ``None``, uses the
        delta-rs default (``delta.targetFileSize`` or 256 MB).
    max_spill_size
        Maximum bytes allowed in memory before spilling to disk.
        If ``None``, uses DataFusion's default.
    max_row_group_size
        Maximum rows per Parquet row group in the rewritten files.  If
        ``None``, uses the delta-rs default.
    """
    from deltalake import DeltaTable
    from deltalake.writer import (
        BloomFilterProperties,
        ColumnProperties,
        WriterProperties,
    )

    dt = DeltaTable(uri)

    properties: dict = {}
    if bloom_filter_columns:
        bloom = BloomFilterProperties(set_bloom_filter_enabled=True, fpp=fpp)
        col_props = ColumnProperties(bloom_filter_properties=bloom)
        properties["column_properties"] = {col: col_props for col in bloom_filter_columns}
    if max_row_group_size:
        properties["max_row_group_size"] = int(max_row_group_size)
    writer_properties = WriterProperties(**properties) if properties else None

    celery_logger.info(
        "Optimizing Delta Lake at %s (z-order: %s, bloom filters: %s, row group rows: %s)",
        uri,
        zorder_columns or "none",
        bloom_filter_columns or "none",
        max_row_group_size or "default",
    )
    optimize_kwargs: dict = {
        "max_concurrent_tasks": max_concurrent_tasks,
        "writer_properties": writer_properties,
    }
    if target_size is not None:
        optimize_kwargs["target_size"] = target_size
    if max_spill_size is not None:
        optimize_kwargs["max_spill_size"] = max_spill_size

    if zorder_columns:
        dt.optimize.z_order(
            columns=zorder_columns,
            **optimize_kwargs,
        )
    else:
        dt.optimize.compact(**optimize_kwargs)

    celery_logger.info("Vacuuming Delta Lake at %s", uri)
    try:
        dt.vacuum(
            dry_run=False,
            retention_hours=0,
            enforce_retention_duration=False,
            full=True,
        )
    except Exception as exc:
        # delta-rs can fail on tables with all-null columns due to
        # "unmasked nulls for non-nullable StructArray" in the
        # transaction log stats.  Log and continue — the data is
        # already written and optimized; vacuum just cleans up old files.
        celery_logger.warning("Vacuum failed for %s: %s", uri, exc)


def make_tqdm_progress_callback(
    total_rows: int,
    **tqdm_kwargs,
) -> tuple[Callable[[int, int | None], None], Callable[[], None]]:
    """Create a tqdm-based progress callback for :func:`export_table_to_deltalake`.

    Returns ``(callback, close)`` — pass *callback* as the
    ``progress_callback`` argument; call *close* when the export is done
    to finalize the progress bar.

    Example::

        cb, close = make_tqdm_progress_callback(row_count)
        try:
            export_table_to_deltalake(..., total_rows=row_count, progress_callback=cb)
        finally:
            close()
    """
    from tqdm import tqdm

    bar = tqdm(total=total_rows, unit="rows", **tqdm_kwargs)
    _prev = {"rows": 0}

    def _callback(rows_so_far: int, _total: int | None) -> None:
        delta = rows_so_far - _prev["rows"]
        if delta > 0:
            bar.update(delta)
        _prev["rows"] = rows_so_far

    def _close() -> None:
        bar.close()

    return _callback, _close


_DELTALAKE_PROGRESS_TTL = 86400  # 24 hours


def deltalake_export_redis_key(
    datastack: str, version: int, table_name: str, job_id: str | None = None
) -> str:
    """Return the Redis key used to track Delta Lake export progress."""
    base = f"deltalake_export:{datastack}:v{version}:{table_name}"
    if job_id:
        return f"{base}:{job_id}"
    return base


def _deltalake_log_redis_key(
    datastack: str, version: int, table_name: str, job_id: str | None = None
) -> str:
    """Return the Redis key for the capped log list."""
    base = f"deltalake_log:{datastack}:v{version}:{table_name}"
    if job_id:
        return f"{base}:{job_id}"
    return base


_DELTALAKE_LOG_MAX_ENTRIES = 100


def append_deltalake_log(
    datastack: str,
    version: int,
    table_name: str,
    message: str,
    job_id: str | None = None,
) -> None:
    """Append a timestamped log entry to the capped Redis log list."""
    client = _get_redis_client()
    key = _deltalake_log_redis_key(datastack, version, table_name, job_id=job_id)
    timestamped = f"{datetime.now(timezone.utc).strftime('%H:%M:%S')} {message}"
    client.rpush(key, timestamped)
    client.ltrim(key, -_DELTALAKE_LOG_MAX_ENTRIES, -1)
    client.expire(key, _DELTALAKE_PROGRESS_TTL)


def _get_redis_client():
    """The shared Redis client, for deltalake export progress."""
    from materializationengine.redis_client import get_redis_client

    return get_redis_client(0)


@contextmanager
def _progress_heartbeat(write_fn: Callable[[], None], interval: float = 10.0):
    """Call *write_fn* every *interval* seconds in a daemon thread.

    Used to keep an export's Redis status fresh while the worker is blocked on
    a long, silent operation — e.g. an aggregating view where Postgres emits no
    rows until the whole aggregation completes, so the per-batch progress
    callback would otherwise not fire for minutes.  *write_fn* must be safe to
    call concurrently with the main thread's own status writes (last-writer-wins
    on the same Redis key, both deriving from the same shared counter).
    """
    import threading

    stop = threading.Event()

    def _run() -> None:
        while not stop.wait(interval):
            try:
                write_fn()
            except Exception:
                celery_logger.warning("progress heartbeat failed", exc_info=True)

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=2)


def make_redis_progress_callback(
    datastack: str,
    version: int,
    table_name: str,
    job_id: str | None = None,
) -> Callable[[int, int | None], None]:
    """Create a Redis-backed progress callback for :func:`export_table_to_deltalake`.

    Writes a JSON blob to Redis on each invocation so that API consumers
    can poll export progress.  The key expires after 24 hours.
    """
    client = _get_redis_client()
    key = deltalake_export_redis_key(datastack, version, table_name, job_id=job_id)

    def _callback(rows_so_far: int, total: int | None) -> None:
        pct = (rows_so_far / total * 100) if total else None
        payload = {
            "status": "exporting",
            "phase": "streaming",
            "rows_processed": rows_so_far,
            "total_rows": total,
            "percent_complete": round(pct, 2) if pct is not None else None,
            "error": None,
            "last_updated": datetime.now(timezone.utc).isoformat(),
        }
        client.set(key, json.dumps(payload), ex=_DELTALAKE_PROGRESS_TTL)

    return _callback


def set_deltalake_export_status(
    datastack: str,
    version: int,
    table_name: str,
    status: str,
    total_rows: int | None = None,
    rows_processed: int | None = None,
    phase: str | None = None,
    error: str | None = None,
    job_id: str | None = None,
    elapsed_seconds: float | None = None,
    rows_per_second: float | None = None,
) -> None:
    """Write a terminal status (``complete``, ``failed``, etc.) to Redis.

    *elapsed_seconds* and *rows_per_second* provide a live "heartbeat" for
    exports whose total row count is unknown (e.g. views): the UI can show that
    work is progressing — and how fast — even before/without a percentage.
    """
    client = _get_redis_client()
    key = deltalake_export_redis_key(datastack, version, table_name, job_id=job_id)
    pct = None
    if rows_processed is not None and total_rows:
        pct = round(rows_processed / total_rows * 100, 2)
    payload = {
        "status": status,
        "phase": phase,
        "rows_processed": rows_processed,
        "total_rows": total_rows,
        "percent_complete": pct,
        "elapsed_seconds": (
            round(elapsed_seconds, 1) if elapsed_seconds is not None else None
        ),
        "rows_per_second": (
            round(rows_per_second) if rows_per_second is not None else None
        ),
        "error": error,
        "last_updated": datetime.now(timezone.utc).isoformat(),
    }
    client.set(key, json.dumps(payload), ex=_DELTALAKE_PROGRESS_TTL)


def get_deltalake_export_progress(
    datastack: str,
    version: int,
    table_name: str,
    job_id: str | None = None,
) -> dict | None:
    """Read the current export progress from Redis.

    Returns the progress dict (including ``log_entries``), or ``None``
    if no export is tracked.
    """
    client = _get_redis_client()
    key = deltalake_export_redis_key(datastack, version, table_name, job_id=job_id)
    raw = client.get(key)
    if raw is None:
        return None
    progress = json.loads(raw)
    # Attach log entries from the capped Redis list.
    log_key = _deltalake_log_redis_key(datastack, version, table_name, job_id=job_id)
    log_entries = client.lrange(log_key, 0, -1)
    progress["log_entries"] = [
        entry.decode() if isinstance(entry, bytes) else entry
        for entry in (log_entries or [])
    ]
    return progress


def _build_frozen_db_connection_string(
    sql_uri_config: str,
    datastack: str,
    version: int,
) -> str:
    """Build a ``postgresql://`` connection string for a frozen DB.

    The frozen DB naming convention is ``{datastack}__mat{version}``.
    *sql_uri_config* is the base SQLAlchemy URI (e.g. from
    ``SQLALCHEMY_DATABASE_URI``); the database name is replaced.
    """
    base = sql_uri_config.rpartition("/")[0]
    return f"{base}/{datastack}__mat{version}"


@celery.task(
    name="deltalake:write_deltalake_table",
    bind=True,
    acks_late=True,
    soft_time_limit=21000,
    time_limit=21300,
)
def write_deltalake_table(
    self,
    datastack_info: dict,
    version: int,
    table_name: str,
    output_specs: list[dict] | None = None,
    job_id: str | None = None,
) -> None:
    """Orchestrate a full Delta Lake export for one table.

    1. Resolve output specs (from *output_specs* arg or index-derived
       defaults).
    2. Compute partition boundaries.
    3. Stream the table from the frozen DB → Delta Lake.
    4. Optimize each Delta Lake (z-order, bloom filters, vacuum).

    Parameters
    ----------
    datastack_info
        Datastack info dict (from ``get_datastack_info``).
    version
        Materialization version number.
    table_name
        Annotation table name in the frozen DB.
    output_specs
        Optional list of output spec dicts.  If ``None``, defaults are
        derived from table indexes.
    job_id
        Unique identifier for this export job.  Used to disambiguate
        Redis progress keys when the same table/version is exported
        multiple times.
    """
    run_deltalake_export(
        datastack_info,
        version,
        table_name,
        output_specs=output_specs,
        job_id=job_id,
    )


def _serial_optimize_runner(
    jobs: list[tuple["DeltaLakeOutputSpec", str]],
    optimize_kwargs: dict,
    optimize_callback: Callable[[str, str], None] | None = None,
) -> None:
    """Optimize each Delta Lake one after another, in this process.

    The historical behaviour, and still the right one for the Celery path: a
    single pod cannot afford two z-orders at once, which is why
    ``max_concurrent_tasks`` defaults to 1.
    """
    celery_logger.info("Optimizing Delta Lakes (z-order, bloom filters, vacuum)...")
    for spec, uri in jobs:
        action = "z_order" if spec.zorder_columns else "compact"
        if optimize_callback is not None:
            optimize_callback(spec.name, action)
        optimize_deltalake(
            uri,
            zorder_columns=spec.zorder_columns or None,
            bloom_filter_columns=spec.bloom_filter_columns or None,
            fpp=spec.bloom_filter_fpp or 0.001,
            max_row_group_size=spec.max_row_group_size,
            **optimize_kwargs,
        )
        if optimize_callback is not None:
            optimize_callback(spec.name, "vacuum")


def run_deltalake_export(
    datastack_info: dict,
    version: int,
    table_name: str,
    output_specs: list[dict] | None = None,
    job_id: str | None = None,
    optimize_runner: Callable[..., None] | None = None,
) -> None:
    """Orchestrate a full Delta Lake export for one table, without Celery.

    This is the whole export pipeline as a plain function so that it has exactly
    one implementation regardless of what drives it. :func:`write_deltalake_table`
    is a thin Celery wrapper over it, and the Ray entrypoint
    (``materializationengine.rayjobs.entrypoints.deltalake_export``) calls it
    directly -- there is no broker in that path, so no ack, no visibility
    timeout, and no redelivery of a task that is still running.

    Parameters
    ----------
    optimize_runner
        Callable ``(jobs, optimize_kwargs, optimize_callback)`` that performs the
        final optimize/vacuum pass, where *jobs* is a list of
        ``(spec, uri)`` pairs. Defaults to :func:`_serial_optimize_runner`.

        This is the seam Ray plugs into. Each spec is a separate Delta table, so
        the optimizes are mutually independent; running them concurrently is safe
        precisely because they touch different tables -- and therefore different
        transaction logs. (Concurrent writers against the *same* table would be
        correct but would serialise on that table's commit file, which on GCS is
        a single object limited to roughly one mutation per second.)

        Only the regular-table path is routed through this. The view path is a
        different two-pass algorithm whose optimizes are interleaved with
        re-partitioning, and it still runs serially.
    """
    from dynamicannotationdb.key_utils import build_segmentation_table_name
    from sqlalchemy import create_engine

    from materializationengine.database import db_manager
    from materializationengine.models import MaterializedMetadata
    from materializationengine.utils import get_config_param

    datastack = datastack_info["datastack"]

    # --- Job-scoped helpers that bind job_id into Redis key calls ---
    def _log(message: str) -> None:
        append_deltalake_log(datastack, version, table_name, message, job_id=job_id)

    def _set_status(**kwargs) -> None:
        set_deltalake_export_status(
            datastack, version, table_name, job_id=job_id, **kwargs
        )

    def _phase(phase: str, message: str, **status_kwargs) -> None:
        """Log to celery + Redis log list + Redis status in one call."""
        celery_logger.info("%s (v%d): %s", table_name, version, message)
        _log(message)
        _set_status(status="exporting", phase=phase, **status_kwargs)

    try:
        # Validate table_name early to prevent SQL injection through all downstream
        # f-string identifier interpolations in the export pipeline.
        _validate_identifier(table_name)
        pcg_table_name = datastack_info["segmentation_source"].split("/")[-1]
        analysis_database = f"{datastack}__mat{version}"

        sql_uri_config = get_config_param("SQLALCHEMY_DATABASE_URI")
        connection_string = _build_frozen_db_connection_string(
            sql_uri_config, datastack, version
        )

        output_bucket = get_config_param("DELTALAKE_OUTPUT_BUCKET")
        if not output_bucket:
            raise ValueError("DELTALAKE_OUTPUT_BUCKET not set in app config")
        output_uri_base = f"{output_bucket}/{datastack}/v{version}/{table_name}"

        celery_logger.info("Outputting Delta Lakes to: %s", output_uri_base)

        flush_threshold = get_config_param(
            "DELTALAKE_FLUSH_THRESHOLD_BYTES", 2 * 1024 * 1024 * 1024
        )
        target_partition_size_mb = get_config_param(
            "DELTALAKE_TARGET_PARTITION_SIZE_MB", 256
        )
        optimize_max_concurrent_tasks = get_config_param(
            "DELTALAKE_OPTIMIZE_MAX_CONCURRENT_TASKS", 1
        )
        optimize_target_size = get_config_param(
            "DELTALAKE_OPTIMIZE_TARGET_SIZE_BYTES", None
        )
        optimize_max_spill_size = get_config_param(
            "DELTALAKE_OPTIMIZE_MAX_SPILL_SIZE_BYTES", None
        )

        # --- Resolve table structure from frozen DB metadata ---
        engine = db_manager.get_engine(analysis_database)

        # Views are materialized views cloned into the frozen DB; they are not
        # tracked in MaterializedMetadata and have no segmentation join.
        relation_kind = _classify_relation(connection_string, table_name)
        if relation_kind is None:
            raise ValueError(
                f"No table or view named {table_name!r} in {analysis_database}"
            )
        is_view = relation_kind == "view"

        if is_view:
            # A view's row count is unknown until it is streamed once — counting
            # it upfront would execute the full (often aggregating) view query.
            # export_view_to_deltalake fills this in from the streamed batches.
            row_count = None
            segmentation_table_name = None
        else:
            # Determine if the table was merged and look up row count.
            with db_manager.session_scope(analysis_database) as session:
                metadata_row = (
                    session.query(MaterializedMetadata)
                    .filter(MaterializedMetadata.table_name == table_name)
                    .first()
                )
                if metadata_row is None:
                    raise ValueError(
                        f"No MaterializedMetadata entry for table {table_name!r} "
                        f"in {analysis_database}"
                    )
                row_count = metadata_row.row_count

            # Detect segmentation table presence.
            seg_table_name = build_segmentation_table_name(table_name, pcg_table_name)
            has_seg_table = engine.dialect.has_table(engine, seg_table_name)
            segmentation_table_name = seg_table_name if has_seg_table else None

        celery_logger.info(
            "%s %s (v%d): %s rows, segmentation=%s",
            "View" if is_view else "Table",
            table_name,
            version,
            row_count if row_count is not None else "unknown (streamed)",
            segmentation_table_name or "none",
        )

        source = TableSource(
            annotation_table=table_name,
            segmentation_table=segmentation_table_name,
        )

        # --- Resolve output specs ---
        if output_specs is not None:
            _phase(
                "resolving_specs",
                f"Resolving {len(output_specs)} user-provided output specs...",
                total_rows=row_count,
            )
            resolved_specs = [DeltaLakeOutputSpec(**s) for s in output_specs]
        elif is_view:
            _phase(
                "discovering_specs",
                "Discovering output specs...",
                total_rows=row_count,
            )
            resolved_specs = discover_view_output_specs(source, connection_string)
        else:
            _phase(
                "discovering_specs",
                "Discovering output specs...",
                total_rows=row_count,
            )
            resolved_specs = discover_default_output_specs(source, engine)

        apply_default_row_group_size(
            resolved_specs, get_config_param("DELTALAKE_MAX_ROW_GROUP_SIZE", None)
        )
        for spec in resolved_specs:
            celery_logger.info(
                "  - partition_by: %s, strategy: %s, row group rows: %s",
                spec.partition_by,
                spec.partition_strategy,
                spec.max_row_group_size or "default",
            )

        if not resolved_specs:
            celery_logger.warning(
                "No output specs for table %s — skipping Delta Lake export",
                table_name,
            )
            return

        # --- Validate unique output names ---
        seen = set()
        for spec in resolved_specs:
            ln = spec.name
            if ln in seen:
                raise ValueError(
                    f"Duplicate output spec name {ln!r}. "
                    f"Each spec must have a unique name."
                )
            seen.add(ln)

        # --- Existing Delta Lake detection ---
        for spec in resolved_specs:
            uri = f"{output_uri_base}/{spec.name}"
            try:
                from deltalake import DeltaTable

                dt = DeltaTable(uri)
                existing_rows = dt.count()
            except Exception:
                existing_rows = None

            if (
                existing_rows is not None
                and not is_view
                and existing_rows != row_count
            ):
                raise RuntimeError(
                    f"Delta Lake for table {table_name!r} already exists at "
                    f"{uri} but has {existing_rows} rows (expected {row_count}). "
                    f"This may be the result of a partial export. "
                    f"Delete the existing Delta Lake before re-exporting."
                )

            if existing_rows is not None:
                raise RuntimeError(
                    f"Delta Lake for {table_name!r} already exists at "
                    f"{uri} with {existing_rows} rows. "
                    f"Delete the existing Delta Lake before re-exporting."
                )

        # Boundary computation / partition sizing differs by relation kind and
        # is handled per-branch below: views can't be counted or sampled
        # upfront (it would execute the full view), so the table-only steps
        # (estimate_bytes_per_row, small-table trim, resolve_all_bounds) must
        # NOT run for views — they are done in the else branch only.

        # --- Stream and write ---
        _last_log_time = {"t": 0.0}

        def _log_progress(rows_so_far: int, total: int | None) -> None:
            now = time.monotonic()
            if now - _last_log_time["t"] < 30:
                return
            _last_log_time["t"] = now
            pct = f" ({rows_so_far / total * 100:.1f}%)" if total else ""
            celery_logger.info(
                "%s (v%d): %d rows exported%s",
                table_name,
                version,
                rows_so_far,
                pct,
            )

        redis_callback = make_redis_progress_callback(
            datastack, version, table_name, job_id=job_id
        )

        def _progress(rows_so_far: int, total: int | None) -> None:
            _log_progress(rows_so_far, total)
            redis_callback(rows_so_far, total)

        def _optimize_callback(spec_name: str, action: str) -> None:
            msg = (
                f"Vacuuming Delta Lake '{spec_name}'..."
                if action == "vacuum"
                else f"Optimizing Delta Lake '{spec_name}' ({action})..."
            )
            _log(msg)
            _set_status(status="exporting", phase="optimizing")

        if is_view:
            # Views can't be counted/sampled cheaply, so stream once into a flat
            # lake (which yields the exact row count) and re-partition from it.
            # Postgres emits no rows until an aggregating view is fully computed,
            # so a heartbeat keeps the UI live (elapsed + rows/s) during that wait
            # — without it the per-batch callback wouldn't fire for minutes.
            _view_state = {"rows": 0, "phase": "streaming"}
            _view_start = time.monotonic()

            def _view_status_write() -> None:
                elapsed = time.monotonic() - _view_start
                rows = _view_state["rows"]
                rate = rows / elapsed if elapsed > 0 else None
                _set_status(
                    status="exporting",
                    phase=_view_state["phase"],
                    rows_processed=rows,
                    elapsed_seconds=elapsed,
                    rows_per_second=rate,
                )

            def _view_progress(rows_so_far: int, total: int | None) -> None:
                _view_state["rows"] = rows_so_far
                _log_progress(rows_so_far, total)
                _view_status_write()

            def _view_phase(phase: str, message: str) -> None:
                _view_state["phase"] = phase
                celery_logger.info("%s (v%d): %s", table_name, version, message)
                _log(message)
                _view_status_write()

            _log(
                "Executing view query in Postgres — for large aggregating views "
                "the first rows can take several minutes."
            )

            with _progress_heartbeat(_view_status_write, interval=10.0):
                row_count = export_view_to_deltalake(
                    connection_string=connection_string,
                    view_name=table_name,
                    output_specs=resolved_specs,
                    output_uri_base=output_uri_base,
                    flush_threshold_bytes=flush_threshold,
                    target_partition_size_mb=target_partition_size_mb,
                    progress_callback=_view_progress,
                    phase_callback=_view_phase,
                    optimize_callback=_optimize_callback,
                    optimize_max_concurrent_tasks=optimize_max_concurrent_tasks,
                    optimize_target_size=optimize_target_size,
                    optimize_max_spill_size=optimize_max_spill_size,
                )
        else:
            # --- Estimate bytes per row and resolve partition counts / bounds ---
            _phase(
                "computing_boundaries",
                f"Resolved {len(resolved_specs)} output specs. "
                "Computing partition boundaries...",
                total_rows=row_count,
            )
            bytes_per_row = estimate_bytes_per_row(connection_string, source)

            # For a small table, collapse to a single output spec — partitioning
            # a tiny table just produces many undersized files.
            small_table_threshold_mb = get_config_param(
                "DELTALAKE_SMALL_TABLE_THRESHOLD_MB", 200
            )
            estimated_total_mb = row_count * bytes_per_row / (1024 * 1024)
            if (
                estimated_total_mb < small_table_threshold_mb
                and len(resolved_specs) > 1
            ):
                celery_logger.info(
                    "Table %s estimated size %.1f MB < threshold %s MB — "
                    "trimming to single spec",
                    table_name,
                    estimated_total_mb,
                    small_table_threshold_mb,
                )
                resolved_specs = resolved_specs[:1]

            for spec in resolved_specs:
                if spec.n_partitions == "auto" or spec.n_partitions is None:
                    effective_target = (
                        spec.target_file_size_mb or target_partition_size_mb
                    )
                    spec.n_partitions = resolve_n_partitions(
                        "auto",
                        row_count,
                        target_file_size_mb=effective_target,
                        bytes_per_row=bytes_per_row,
                        partition_strategy=spec.partition_strategy,
                    )

            resolve_all_bounds(resolved_specs, connection_string, table_name)

            _phase(
                "streaming",
                f"Streaming {row_count:,} rows to Delta Lake...",
                total_rows=row_count,
            )

            # skip_optimize: the streaming write and the optimize pass are
            # separated so the caller decides how the latter runs. Serial in
            # process for Celery; fanned out across Ray workers otherwise.
            export_table_to_deltalake(
                connection_string=connection_string,
                source=source,
                output_specs=resolved_specs,
                output_uri_base=output_uri_base,
                flush_threshold_bytes=flush_threshold,
                total_rows=row_count,
                progress_callback=_progress,
                optimize_callback=_optimize_callback,
                optimize_max_concurrent_tasks=optimize_max_concurrent_tasks,
                optimize_target_size=optimize_target_size,
                optimize_max_spill_size=optimize_max_spill_size,
                skip_optimize=True,
            )

            optimize_kwargs = {
                "max_concurrent_tasks": optimize_max_concurrent_tasks,
                "target_size": optimize_target_size,
                "max_spill_size": optimize_max_spill_size,
            }
            jobs = [
                (spec, f"{output_uri_base}/{spec.name}") for spec in resolved_specs
            ]
            _phase(
                "optimizing",
                f"Optimizing {len(jobs)} Delta Lake(s)...",
                total_rows=row_count,
            )
            (optimize_runner or _serial_optimize_runner)(
                jobs, optimize_kwargs, _optimize_callback
            )
    except Exception as e:
        try:
            _log(f"Export failed: {e}")
            _set_status(
                status="failed", total_rows=row_count, phase="failed", error=str(e)
            )
        except Exception:
            celery_logger.warning(
                "%s (v%d): failed to update Redis status after export error",
                table_name,
                version,
                exc_info=True,
            )
        raise

    _log("Export complete.")
    _set_status(
        status="complete",
        total_rows=row_count,
        rows_processed=row_count,
        phase="complete",
    )
    celery_logger.info("%s (v%d): export complete", table_name, version)

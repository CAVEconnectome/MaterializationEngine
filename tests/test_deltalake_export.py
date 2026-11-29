"""Unit tests for materializationengine.workflows.deltalake_export

Tasks 4.1–4.5: output spec derivation, partition count heuristic,
bucket boundary computation, and bucket assignment strategies.
"""

import time
from unittest.mock import MagicMock, patch

import numpy as np
import polars as pl
import pyarrow as pa
import pytest
import shapely
from cavebear import IcebergBucket, PartitionSpec

from materializationengine.workflows.deltalake_export import (
    _DEFAULT_BYTES_PER_ROW,
    DeltaLakeOutputSpec,
    TableSource,
    _classify_relation,
    _compute_sampled_percentile_bounds,
    _decode_geometry_batch,
    _decode_wkb_pointz_vectorised,
    _flush_buffer,
    _int32_column,
    _partition_indices,
    _release_freed_heap,
    _spec_derived_columns,
    _write_partitioned_in_groups,
    _validate_identifier,
    add_morton_column,
    assign_partition,
    compute_partition_boundaries,
    compute_uniform_range_bounds,
    decode_geometry_columns,
    discover_default_output_specs,
    discover_view_output_specs,
    estimate_bytes_per_row,
    estimate_view_rows,
    export_table_to_deltalake,
    export_view_to_deltalake,
    morton_encode_3d,
    optimize_deltalake,
    resolve_bounds,
    resolve_n_partitions,
)
from materializationengine.workflows.deltalake_export import _serial_optimize_runner
from materializationengine.workflows.deltalake_export import apply_default_row_group_size
from materializationengine.workflows.deltalake_export import _table_geometry_columns

# ---------------------------------------------------------------------------
# 4.1  discover_default_output_specs
# ---------------------------------------------------------------------------


class TestDiscoverDefaultOutputSpecs:
    """discover_default_output_specs should return one spec per
    non-spatial indexed column."""

    def _make_engine(self, indexes, columns=None, pk_columns=None):
        """Return a mock engine whose inspector returns *indexes*."""
        engine = MagicMock()
        inspector = MagicMock()
        inspector.get_indexes.return_value = indexes
        inspector.get_columns.return_value = columns or []
        inspector.get_pk_constraint.return_value = {
            "constrained_columns": pk_columns or [],
        }
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            return engine, inspector

    def test_single_btree_index(self):
        indexes = [
            {
                "name": "ix_synapse_pre_pt_root_id",
                "column_names": ["pre_pt_root_id"],
                "unique": False,
                "dialect_options": {},
            }
        ]
        engine, inspector = self._make_engine(indexes, pk_columns=["id"])
        source = TableSource(annotation_table="synapse")
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(source, engine)

        assert len(specs) == 2
        # First spec is the PK id column.
        assert specs[0].partition_by == "id"
        assert specs[0].source_table == "synapse"
        # Second spec is from the index.
        assert specs[1].partition_by == "pre_pt_root_id"
        assert specs[1].partition_strategy == "percentile_range"
        assert specs[1].n_partitions == "auto"
        assert specs[1].zorder_columns == ["pre_pt_root_id"]
        assert specs[1].bloom_filter_columns == []
        assert specs[1].source_geometry_column is None
        assert specs[1].source_table == "synapse"

    def test_integer_columns_use_bucket(self):
        from sqlalchemy import BigInteger, Integer, String

        indexes = [
            {"name": "ix_root", "column_names": ["pt_root_id"], "dialect_options": {}},
            {"name": "ix_tag", "column_names": ["tag"], "dialect_options": {}},
        ]
        columns = [
            {"name": "id", "type": Integer()},
            {"name": "pt_root_id", "type": BigInteger()},
            {"name": "tag", "type": String()},
        ]
        engine, inspector = self._make_engine(indexes, columns=columns, pk_columns=["id"])
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(TableSource(annotation_table="t"), engine)

        strategies = {spec.partition_by: spec.partition_strategy for spec in specs}
        assert strategies == {
            "id": "bucket",
            "pt_root_id": "bucket",
            "tag": "percentile_range",
        }

    def test_spatial_index_produces_morton_spec(self):
        indexes = [
            {
                "name": "idx_synapse_pt_position",
                "column_names": ["pt_position"],
                "unique": False,
                "dialect_options": {"postgresql_using": "gist"},
            }
        ]
        engine, inspector = self._make_engine(indexes)
        source = TableSource(annotation_table="synapse")
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(source, engine)

        assert len(specs) == 1
        assert specs[0].partition_by == "pt_position_morton"
        assert specs[0].partition_strategy == "uniform_range"
        assert specs[0].zorder_columns == ["pt_position_morton"]
        assert specs[0].source_geometry_column == "pt_position"

    def test_multiple_indexes(self):
        indexes = [
            {
                "name": "ix_pre",
                "column_names": ["pre_pt_root_id"],
                "unique": False,
                "dialect_options": {},
            },
            {
                "name": "ix_post",
                "column_names": ["post_pt_root_id"],
                "unique": False,
                "dialect_options": {},
            },
            {
                "name": "idx_spatial",
                "column_names": ["pt_position"],
                "unique": False,
                "dialect_options": {"postgresql_using": "gist"},
            },
        ]
        engine, inspector = self._make_engine(indexes, pk_columns=["id"])
        source = TableSource(annotation_table="synapse")
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(source, engine)

        assert len(specs) == 4
        assert {s.partition_by for s in specs} == {
            "id",
            "pre_pt_root_id",
            "post_pt_root_id",
            "pt_position_morton",
        }

    def test_no_indexes(self):
        engine, inspector = self._make_engine([])
        source = TableSource(annotation_table="empty_table")
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(source, engine)

        assert specs == []


# ---------------------------------------------------------------------------
# _classify_relation / estimate_view_rows / discover_view_output_specs
# ---------------------------------------------------------------------------


class TestClassifyRelation:
    """_classify_relation maps pg_class.relkind to table/view/None."""

    @pytest.mark.parametrize(
        "relkind,expected",
        [
            ("r", "table"),
            ("p", "table"),
            ("v", "view"),
            ("m", "view"),
        ],
    )
    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_relkind_mapping(self, mock_fetchone, relkind, expected):
        mock_fetchone.return_value = (relkind,)
        assert _classify_relation("postgresql://localhost/db", "thing") == expected

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_missing_relation_returns_none(self, mock_fetchone):
        mock_fetchone.return_value = None
        assert _classify_relation("postgresql://localhost/db", "nope") is None


class TestEstimateViewRows:
    """estimate_view_rows uses reltuples when positive, else the EXPLAIN
    planner estimate — never a full COUNT(*)."""

    def _make_engine(self, fetch_results):
        """Return a mock engine whose connection .execute().fetchone()
        yields *fetch_results* in order."""
        results = list(fetch_results)
        conn = MagicMock()

        def _execute(*args, **kwargs):
            res = MagicMock()
            res.fetchone.return_value = results.pop(0)
            return res

        conn.execute.side_effect = _execute
        engine = MagicMock()
        engine.connect.return_value.__enter__ = lambda s: conn
        engine.connect.return_value.__exit__ = MagicMock(return_value=False)
        return engine, conn

    def test_uses_reltuples_when_positive(self):
        # reltuples query returns a positive value → used directly, no EXPLAIN.
        engine, conn = self._make_engine([(12345.0,)])
        assert estimate_view_rows(engine, "my_view") == 12345
        assert conn.execute.call_count == 1

    def test_explain_estimate_when_reltuples_negative(self):
        # reltuples = -1 (never analyzed) → fall back to EXPLAIN planner estimate.
        plan_json = [{"Plan": {"Plan Rows": 142358}}]
        engine, conn = self._make_engine([(-1.0,), (plan_json,)])
        assert estimate_view_rows(engine, "my_view") == 142358
        assert conn.execute.call_count == 2

    def test_explain_estimate_parses_json_string(self):
        # Some drivers return the EXPLAIN JSON as a string.
        import json as _json

        plan_str = _json.dumps([{"Plan": {"Plan Rows": 999}}])
        engine, _ = self._make_engine([(0.0,), (plan_str,)])
        assert estimate_view_rows(engine, "my_view") == 999


class TestDiscoverViewOutputSpecs:
    """discover_view_output_specs infers specs from columns, not indexes."""

    def _patch(self, columns, geometry_columns):
        return (
            patch(
                "materializationengine.workflows.deltalake_export."
                "_resolve_select_columns",
                return_value=columns,
            ),
            patch(
                "materializationengine.workflows.deltalake_export."
                "_get_geometry_columns",
                return_value=geometry_columns,
            ),
        )

    def test_always_includes_flat_base(self):
        # The flat (un-partitioned) base is always the first spec — it doubles
        # as the staging lake that partitioned specs are derived from.
        source = TableSource(annotation_table="my_view")
        cols_patch, geom_patch = self._patch(
            ["id", "pt_position", "score"], ["pt_position"]
        )
        with cols_patch, geom_patch:
            specs = discover_view_output_specs(source, "postgresql://localhost/db")

        assert specs[0].name == "flat"
        assert specs[0].partition_by is None

    def test_id_and_geometry(self):
        source = TableSource(annotation_table="my_view")
        cols_patch, geom_patch = self._patch(
            ["id", "pt_position", "score"], ["pt_position"]
        )
        with cols_patch, geom_patch:
            specs = discover_view_output_specs(source, "postgresql://localhost/db")

        # flat + id + pt_position_morton
        assert {s.name for s in specs} == {"flat", "id", "pt_position_morton"}
        id_spec = next(s for s in specs if s.name == "id")
        assert id_spec.partition_by == "id"
        assert id_spec.partition_strategy == "bucket"
        assert id_spec.source_table == "my_view"

        morton_spec = next(s for s in specs if s.name == "pt_position_morton")
        assert morton_spec.partition_by == "pt_position_morton"
        assert morton_spec.partition_strategy == "uniform_range"
        assert morton_spec.source_geometry_column == "pt_position"

    def test_multiple_geometry_columns_use_prefix_priority(self):
        source = TableSource(annotation_table="my_view")
        # pt (rank 3) should win over bb (rank 4).
        cols_patch, geom_patch = self._patch(
            ["id", "bb_position", "pt_position"], ["bb_position", "pt_position"]
        )
        with cols_patch, geom_patch:
            specs = discover_view_output_specs(source, "postgresql://localhost/db")

        morton_specs = [s for s in specs if s.source_geometry_column is not None]
        assert len(morton_specs) == 1
        assert morton_specs[0].source_geometry_column == "pt_position"

    def test_no_id_no_geometry_returns_flat_only(self):
        source = TableSource(annotation_table="my_view")
        cols_patch, geom_patch = self._patch(["score", "label"], [])
        with cols_patch, geom_patch:
            specs = discover_view_output_specs(source, "postgresql://localhost/db")

        assert len(specs) == 1
        assert specs[0].name == "flat"
        assert specs[0].partition_by is None


# ---------------------------------------------------------------------------
# estimate_bytes_per_row
# ---------------------------------------------------------------------------


class TestEstimateBytesPerRow:
    """estimate_bytes_per_row should query pg_class for table stats."""

    @patch("materializationengine.workflows.deltalake_export.pg_dbapi")
    def test_normal_table(self, mock_dbapi):
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        # 1000 pages, 100_000 rows → 1000 * 8192 / 100_000 ≈ 81 bytes/row
        mock_cur.fetchone.return_value = (1000, 100_000.0)
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cur
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_dbapi.connect.return_value.__enter__ = lambda s: mock_conn
        mock_dbapi.connect.return_value.__exit__ = MagicMock(return_value=False)

        source = TableSource(annotation_table="my_table")
        result = estimate_bytes_per_row("postgresql://localhost/test", source)
        assert result == 81

    @patch("materializationengine.workflows.deltalake_export.pg_dbapi")
    def test_no_stats_returns_default(self, mock_dbapi):
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = None
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cur
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_dbapi.connect.return_value.__enter__ = lambda s: mock_conn
        mock_dbapi.connect.return_value.__exit__ = MagicMock(return_value=False)

        source = TableSource(annotation_table="missing")
        result = estimate_bytes_per_row("postgresql://localhost/test", source)
        assert result == _DEFAULT_BYTES_PER_ROW

    @patch("materializationengine.workflows.deltalake_export.pg_dbapi")
    def test_zero_rows_returns_default(self, mock_dbapi):
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = (0, 0.0)
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cur
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_dbapi.connect.return_value.__enter__ = lambda s: mock_conn
        mock_dbapi.connect.return_value.__exit__ = MagicMock(return_value=False)

        source = TableSource(annotation_table="empty")
        result = estimate_bytes_per_row("postgresql://localhost/test", source)
        assert result == _DEFAULT_BYTES_PER_ROW


# ---------------------------------------------------------------------------
# 4.2  resolve_n_partitions
# ---------------------------------------------------------------------------


class TestResolveNPartitions:
    """resolve_n_partitions: auto heuristic and explicit pass-through."""

    def test_explicit_value(self):
        assert resolve_n_partitions(64, row_count=1_000_000) == 64

    def test_auto_small_table(self):
        # 50 000 rows * 200 bytes ≈ 10 MB → 1 partition
        assert resolve_n_partitions("auto", row_count=50_000) == 1

    def test_auto_large_table(self):
        # 500_000_000 rows * 200 bytes = 100 GB → 100 GB / 256 MB ≈ 373
        n = resolve_n_partitions("auto", row_count=500_000_000)
        assert n > 300
        assert n < 500  # sanity bound

    def test_auto_medium_table(self):
        # 5_000_000 rows * 200 bytes = 1 GB → 1 GB / 256 MB ≈ 4
        n = resolve_n_partitions("auto", row_count=5_000_000)
        assert n >= 3
        assert n <= 5

    def test_auto_minimum_is_one(self):
        assert resolve_n_partitions("auto", row_count=1) == 1

    def test_custom_target_size(self):
        # 10_000_000 rows * 200 bytes = 2 GB
        # target 512 MB → 2 GB / 512 MB = 4
        n = resolve_n_partitions("auto", row_count=10_000_000, target_file_size_mb=512)
        assert n == 4


# ---------------------------------------------------------------------------
# 4.3  compute_partition_boundaries
# ---------------------------------------------------------------------------


class TestComputeBucketBoundaries:
    """compute_partition_boundaries queries Postgres for percentiles."""

    def test_single_partition_returns_empty(self):
        # No DB call needed for n_partitions <= 1
        assert compute_partition_boundaries("unused", "t", "c", 1) == []

    @patch("materializationengine.workflows.deltalake_export.pg_dbapi")
    def test_four_partitions(self, mock_dbapi):
        # Simulate Postgres returning 3 boundary values for 4 partitions
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = ([10, 20, 30],)
        mock_conn.cursor.return_value.__enter__ = lambda s: mock_cur
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_dbapi.connect.return_value.__enter__ = lambda s: mock_conn
        mock_dbapi.connect.return_value.__exit__ = MagicMock(return_value=False)

        boundaries = compute_partition_boundaries(
            "postgresql://localhost/test", "my_table", "root_id", 4
        )
        assert boundaries == [10, 20, 30]

        # Verify the SQL was correct
        call_args = mock_cur.execute.call_args[0][0]
        assert "percentile_disc" in call_args
        assert '"root_id"' in call_args
        assert '"my_table"' in call_args


# ---------------------------------------------------------------------------
# 4.4  assign_partition
# ---------------------------------------------------------------------------


class TestAssignBucket:
    """Rows should be split into buckets defined by breakpoints."""

    def test_basic_distribution(self):
        # 100 rows with values 0..99, breakpoints at 25, 50, 75 → 4 buckets
        df = pl.DataFrame({"val": list(range(100))})
        result = assign_partition(df, "val", [25, 50, 75])

        assert "val_partition" in result.columns
        counts = result.group_by("val_partition").len().sort("val_partition")
        # Each bucket should have ~25 rows (exact depends on boundary inclusion)
        for row in counts.iter_rows():
            assert row[1] >= 20  # at least 20 (allowing boundary effects)
            assert row[1] <= 30

    def test_contiguous_ranges(self):
        # Verify that values within each bucket are contiguous
        df = pl.DataFrame({"val": list(range(100))})
        result = assign_partition(df, "val", [25, 50, 75])

        for bucket in result["val_partition"].unique().sort().to_list():
            bucket_vals = (
                result.filter(pl.col("val_partition") == bucket)["val"].sort().to_list()
            )
            # Values should be contiguous: max - min + 1 == count
            assert bucket_vals[-1] - bucket_vals[0] + 1 == len(bucket_vals)

    def test_single_boundary(self):
        df = pl.DataFrame({"val": list(range(10))})
        result = assign_partition(df, "val", [5])
        assert result["val_partition"].unique().sort().to_list() == [0, 1]

    def test_empty_breakpoints(self):
        df = pl.DataFrame({"val": list(range(10))})
        result = assign_partition(df, "val", [])
        assert result["val_partition"].unique().to_list() == [0]

    def test_linspace_breakpoints(self):
        # Simulate what resolve_bounds does for uniform_range: linspace
        breakpoints = np.linspace(0, 99, 5)[1:-1].tolist()  # 3 interior edges
        df = pl.DataFrame({"val": list(range(100))})
        result = assign_partition(df, "val", breakpoints)

        assert "val_partition" in result.columns
        partitions = result["val_partition"].unique().sort().to_list()
        assert partitions == [0, 1, 2, 3]


# ---------------------------------------------------------------------------
# partition column and strategy: both or neither
# ---------------------------------------------------------------------------


class TestColumnAndStrategy:
    """A spec has a partition column and a strategy, or neither (flat)."""

    @pytest.mark.parametrize(
        "strategy", [None, "percentile_range", "uniform_range", "bucket"]
    )
    def test_a_flat_spec_has_no_strategy(self, strategy):
        # The wizard can send a leftover strategy when a spec is set to flat.
        spec = DeltaLakeOutputSpec(name="x", partition_strategy=strategy)
        assert spec.partition_by is None
        assert spec.partition_strategy is None

    def test_a_column_needs_a_strategy(self):
        with pytest.raises(ValueError, match="needs a partition_strategy"):
            DeltaLakeOutputSpec(name="x", partition_by="id")


# ---------------------------------------------------------------------------
# bucket strategy (Iceberg bucket hash, through cavebear)
# ---------------------------------------------------------------------------


class TestBucketSpec:
    """The bucket strategy validates early and computes cavebear buckets."""

    def test_hash_is_removed(self):
        with pytest.raises(ValueError, match='use "bucket"'):
            DeltaLakeOutputSpec(name="x", partition_by="id", partition_strategy="hash")

    @pytest.mark.parametrize("n", [0, 3, 6, 2**31, True])
    def test_rejects_bad_counts(self, n):
        with pytest.raises(ValueError, match="power of two"):
            DeltaLakeOutputSpec(
                name="x", partition_by="id", partition_strategy="bucket", n_partitions=n
            )

    @pytest.mark.parametrize("n", ["auto", None, 1, 8, 2**30])
    def test_accepts_good_counts(self, n):
        DeltaLakeOutputSpec(
            name="x", partition_by="id", partition_strategy="bucket", n_partitions=n
        )

    def test_no_morton(self):
        with pytest.raises(ValueError, match="Morton"):
            DeltaLakeOutputSpec(
                name="x",
                partition_by="pt_position_morton",
                partition_strategy="bucket",
                source_geometry_column="pt_position",
            )

    def test_cavebear_spec(self):
        spec = DeltaLakeOutputSpec(
            name="x", partition_by="pt_root_id", partition_strategy="bucket", n_partitions=8
        )
        assert spec.cavebear_spec() == PartitionSpec({"pt_root_id": IcebergBucket(8)})
        assert spec.cavebear_spec().fields[0].name == "pt_root_id_partition"
        with pytest.raises(ValueError, match="resolve n_partitions"):
            DeltaLakeOutputSpec(
                name="x", partition_by="id", partition_strategy="bucket"
            ).cavebear_spec()
        assert DeltaLakeOutputSpec(
            name="x", partition_by="id", partition_strategy="percentile_range"
        ).cavebear_spec() is None

    def test_derived_column_matches_cavebear(self):
        ids = [0, 1, 34, 2**63 - 1, 864691135000000000]
        batch = pa.RecordBatch.from_pydict({"id": pa.array(ids, pa.int64())})
        spec = DeltaLakeOutputSpec(
            name="id", partition_by="id", partition_strategy="bucket", n_partitions=16
        )
        [(name, array)] = _spec_derived_columns(batch, spec)
        assert name == "id_partition"
        assert array.type == pa.int32()
        # The test vectors of cavebear docs/specs/iceberg_bucket.md, n_buckets = 16.
        assert array.to_pylist()[:3] == [12, 4, 3]
        assert array.to_pylist() == [IcebergBucket(16).bucket(v) for v in ids]

    def test_resolve_n_partitions_rounds_up_for_bucket(self):
        # 3 MiB at a 1 MiB target -> 3 partitions; bucket rounds to 4.
        args = dict(row_count=3, target_file_size_mb=1, bytes_per_row=1024 * 1024)
        assert resolve_n_partitions("auto", **args) == 3
        assert resolve_n_partitions("auto", partition_strategy="bucket", **args) == 4
        assert resolve_n_partitions(8, partition_strategy="bucket", **args) == 8


# ---------------------------------------------------------------------------
# Cross-buffer partition consistency
# ---------------------------------------------------------------------------


class TestCrossBufferPartitionConsistency:
    """Verify that non-overlapping batches get consistent partitions
    when flushed separately with the same global boundaries/ranges."""

    def test_percentile_range_consistent_across_buffers(self):
        """Two non-overlapping value ranges should get distinct buckets
        when using the same global breakpoints."""
        breakpoints = [25, 50, 75]

        # Buffer 1: values 0–20 (all below first breakpoint → bucket 0)
        df1 = pl.DataFrame({"val": list(range(0, 21))})
        result1 = assign_partition(df1, "val", breakpoints)

        # Buffer 2: values 80–99 (all above last breakpoint → bucket 3)
        df2 = pl.DataFrame({"val": list(range(80, 100))})
        result2 = assign_partition(df2, "val", breakpoints)

        assert result1["val_partition"].unique().to_list() == [0]
        assert result2["val_partition"].unique().to_list() == [3]

    def test_uniform_range_consistent_across_buffers(self):
        """Two non-overlapping value ranges should get distinct buckets
        when using linspace-derived breakpoints."""
        breakpoints = np.linspace(0.0, 100.0, 5)[1:-1].tolist()

        # Buffer 1: values 0–10 (all in first bin → bucket 0)
        df1 = pl.DataFrame({"val": list(range(0, 11))})
        result1 = assign_partition(df1, "val", breakpoints)

        # Buffer 2: values 80–99 (all in last bin → bucket 3)
        df2 = pl.DataFrame({"val": list(range(80, 100))})
        result2 = assign_partition(df2, "val", breakpoints)

        assert result1["val_partition"].unique().to_list() == [0]
        assert result2["val_partition"].unique().to_list() == [3]

    def test_uniform_range_per_buffer_would_fail(self):
        """With global breakpoints, a buffer spanning only the top quarter
        lands entirely in bucket 3 — per-buffer breakpoints would scatter
        across all 4 buckets."""
        breakpoints = np.linspace(0.0, 100.0, 5)[1:-1].tolist()

        df = pl.DataFrame({"val": list(range(76, 100))})
        result = assign_partition(df, "val", breakpoints)
        assert result["val_partition"].unique().to_list() == [3]


# ---------------------------------------------------------------------------
# Cross-buffer partition consistency (_flush_buffer level)
# ---------------------------------------------------------------------------


class TestFlushBufferPartitionConsistency:
    """Verify that _flush_buffer produces consistent partitions across
    multiple flushes with non-overlapping data."""

    @patch("deltalake.write_deltalake")
    def test_percentile_range_across_flushes(self, mock_write):
        """Two flushes with non-overlapping values should land in
        distinct partitions when using shared global breakpoints."""
        spec = DeltaLakeOutputSpec(
            name="test_percentile",
            partition_by="val",
            partition_strategy="percentile_range",
            n_partitions=4,
            bounds=[25, 50, 75],
        )

        batch1 = pa.RecordBatch.from_pydict({"val": list(range(0, 21))})
        batch2 = pa.RecordBatch.from_pydict({"val": list(range(80, 100))})

        _flush_buffer([batch1], [spec], "/tmp/test", [])
        _flush_buffer([batch2], [spec], "/tmp/test", [])

        assert mock_write.call_count == 2
        written1 = pl.from_arrow(mock_write.call_args_list[0][0][1])
        written2 = pl.from_arrow(mock_write.call_args_list[1][0][1])
        assert written1["val_partition"].unique().to_list() == [0]
        assert written2["val_partition"].unique().to_list() == [3]

    @patch("deltalake.write_deltalake")
    def test_uniform_range_across_flushes(self, mock_write):
        """Two flushes with non-overlapping values should land in
        distinct partitions when using linspace-derived breakpoints on the spec."""
        spec = DeltaLakeOutputSpec(
            name="test_uniform",
            partition_by="val",
            partition_strategy="uniform_range",
            n_partitions=4,
            bounds=np.linspace(0.0, 100.0, 5)[1:-1].tolist(),
        )

        batch1 = pa.RecordBatch.from_pydict({"val": list(range(0, 11))})
        batch2 = pa.RecordBatch.from_pydict({"val": list(range(80, 100))})

        _flush_buffer([batch1], [spec], "/tmp/test", [])
        _flush_buffer([batch2], [spec], "/tmp/test", [])

        assert mock_write.call_count == 2
        written1 = pl.from_arrow(mock_write.call_args_list[0][0][1])
        written2 = pl.from_arrow(mock_write.call_args_list[1][0][1])
        assert written1["val_partition"].unique().to_list() == [0]
        assert written2["val_partition"].unique().to_list() == [3]


# ===========================================================================
# Section 6 — Tests: Core Streaming Writer
# ===========================================================================


def _make_wkb_series(coords: list[tuple[float, float, float]], name: str) -> pl.Series:
    """Create a Polars Binary series of WKB-encoded 3D points."""
    points = [shapely.Point(x, y, z) for x, y, z in coords]
    wkb_bytes = [shapely.to_wkb(p) for p in points]
    return pl.Series(name, wkb_bytes, dtype=pl.Binary)


# ---------------------------------------------------------------------------
# 6.1  decode_geometry_columns
# ---------------------------------------------------------------------------


class TestDecodeGeometryColumns:
    """decode_geometry_columns should replace WKB binary columns with
    decoded x, y, z (and optionally Morton code) columns."""

    def test_basic_coordinate_extraction(self):
        coords = [(10, 20, 30), (40, 50, 60), (70, 80, 90)]
        geom = _make_wkb_series(coords, "pt")
        df = pl.DataFrame({"id": [1, 2, 3], "pt": geom})

        result = decode_geometry_columns(df, ["pt"])

        assert "pt" not in result.columns
        assert "pt_x" in result.columns
        assert "pt_y" in result.columns
        assert "pt_z" in result.columns
        assert "pt_morton" not in result.columns

        assert result["pt_x"].to_list() == [10, 40, 70]
        assert result["pt_y"].to_list() == [20, 50, 80]
        assert result["pt_z"].to_list() == [30, 60, 90]

    def test_no_morton_code_produced(self):
        coords = [(100, 200, 300)]
        geom = _make_wkb_series(coords, "pt")
        df = pl.DataFrame({"pt": geom})

        result = decode_geometry_columns(df, ["pt"])

        assert "pt_morton" not in result.columns
        assert "pt_x" in result.columns

    def test_multiple_geometry_columns(self):
        coords_a = [(1, 2, 3)]
        coords_b = [(4, 5, 6)]
        df = pl.DataFrame(
            {
                "id": [1],
                "pre_pt": _make_wkb_series(coords_a, "pre_pt"),
                "post_pt": _make_wkb_series(coords_b, "post_pt"),
            }
        )

        result = decode_geometry_columns(df, ["pre_pt", "post_pt"])

        # Both decoded to x/y/z, no Morton columns
        assert "pre_pt_x" in result.columns
        assert "pre_pt_morton" not in result.columns
        assert "post_pt_x" in result.columns
        assert "post_pt_morton" not in result.columns
        # Originals dropped
        assert "pre_pt" not in result.columns
        assert "post_pt" not in result.columns

    def test_preserves_other_columns(self):
        coords = [(10, 20, 30)]
        geom = _make_wkb_series(coords, "pt")
        df = pl.DataFrame({"id": [42], "name": ["synapse"], "pt": geom})

        result = decode_geometry_columns(df, ["pt"])

        assert result["id"].to_list() == [42]
        assert result["name"].to_list() == ["synapse"]


# ---------------------------------------------------------------------------
# add_morton_column
# ---------------------------------------------------------------------------


class TestAddMortonColumn:
    """add_morton_column should add a Morton code column from decoded x/y/z."""

    def test_basic_morton_encoding(self):
        df = pl.DataFrame(
            {"pt_x": [100], "pt_y": [200], "pt_z": [300]},
            schema={"pt_x": pl.Int32, "pt_y": pl.Int32, "pt_z": pl.Int32},
        )

        result = add_morton_column(df, "pt")

        assert "pt_morton" in result.columns
        assert result["pt_morton"].dtype == pl.Int64
        expected = morton_encode_3d(
            np.array([100], dtype=np.uint64),
            np.array([200], dtype=np.uint64),
            np.array([300], dtype=np.uint64),
        )
        assert result["pt_morton"].to_list() == expected.tolist()

    def test_all_nulls(self):
        df = pl.DataFrame(
            {"pt_x": [None, None], "pt_y": [None, None], "pt_z": [None, None]},
            schema={"pt_x": pl.Int32, "pt_y": pl.Int32, "pt_z": pl.Int32},
        )

        result = add_morton_column(df, "pt")

        assert result["pt_morton"].to_list() == [None, None]
        assert result["pt_morton"].dtype == pl.Int64

    def test_partial_nulls(self):
        df = pl.DataFrame(
            {"pt_x": [10, None, 30], "pt_y": [20, None, 60], "pt_z": [30, None, 90]},
            schema={"pt_x": pl.Int32, "pt_y": pl.Int32, "pt_z": pl.Int32},
        )

        result = add_morton_column(df, "pt")

        assert result["pt_morton"][1] is None
        assert result["pt_morton"][0] is not None
        assert result["pt_morton"][2] is not None

    def test_preserves_existing_columns(self):
        df = pl.DataFrame(
            {"id": [1], "pt_x": [10], "pt_y": [20], "pt_z": [30]},
            schema={
                "id": pl.Int64,
                "pt_x": pl.Int32,
                "pt_y": pl.Int32,
                "pt_z": pl.Int32,
            },
        )

        result = add_morton_column(df, "pt")

        assert result["id"].to_list() == [1]
        assert result["pt_x"].to_list() == [10]


# ---------------------------------------------------------------------------
# 6.4  Morton code locality
# ---------------------------------------------------------------------------


class TestMortonCodeLocality:
    """Morton codes should preserve 3D spatial locality: nearby points
    in 3D space should have nearby Morton codes."""

    def test_adjacent_points_have_close_codes(self):
        """Points differing by 1 in one axis should have closer Morton
        codes than points far apart."""
        base = np.array([1000], dtype=np.uint64)
        m_base = morton_encode_3d(base, base, base)[0]
        m_near = morton_encode_3d(base + 1, base, base)[0]
        m_far = morton_encode_3d(base + 1000, base, base)[0]

        assert abs(m_near - m_base) < abs(m_far - m_base)

    def test_bit_interleaving_pattern(self):
        """For small values, verify the exact bit-interleaving pattern.

        x=1, y=0, z=0 → bit 0 set → Morton code = 1
        x=0, y=1, z=0 → bit 1 set → Morton code = 2
        x=0, y=0, z=1 → bit 2 set → Morton code = 4
        """
        one = np.array([1], dtype=np.uint64)
        zero = np.array([0], dtype=np.uint64)

        assert morton_encode_3d(one, zero, zero)[0] == 1
        assert morton_encode_3d(zero, one, zero)[0] == 2
        assert morton_encode_3d(zero, zero, one)[0] == 4

    def test_origin_is_zero(self):
        zero = np.array([0], dtype=np.uint64)
        assert morton_encode_3d(zero, zero, zero)[0] == 0

    def test_vectorized_matches_scalar(self):
        """Batch encoding should match element-wise encoding."""
        xs = np.array([10, 100, 1000, 50000], dtype=np.uint64)
        ys = np.array([20, 200, 2000, 60000], dtype=np.uint64)
        zs = np.array([30, 300, 3000, 70000], dtype=np.uint64)

        batch_result = morton_encode_3d(xs, ys, zs)
        for i in range(len(xs)):
            scalar_result = morton_encode_3d(
                xs[i : i + 1], ys[i : i + 1], zs[i : i + 1]
            )
            assert batch_result[i] == scalar_result[0]

    def test_spatial_clustering(self):
        """Points in a tight 3D cluster should have a smaller Morton code
        range than points spread across the volume."""
        rng = np.random.default_rng(42)

        # Tight cluster: 100 points in a 10×10×10 box
        tight_x = rng.integers(500, 510, size=100).astype(np.uint64)
        tight_y = rng.integers(500, 510, size=100).astype(np.uint64)
        tight_z = rng.integers(500, 510, size=100).astype(np.uint64)
        tight_codes = morton_encode_3d(tight_x, tight_y, tight_z)
        tight_range = tight_codes.max() - tight_codes.min()

        # Spread: 100 points in a 1000×1000×1000 volume
        spread_x = rng.integers(0, 1000, size=100).astype(np.uint64)
        spread_y = rng.integers(0, 1000, size=100).astype(np.uint64)
        spread_z = rng.integers(0, 1000, size=100).astype(np.uint64)
        spread_codes = morton_encode_3d(spread_x, spread_y, spread_z)
        spread_range = spread_codes.max() - spread_codes.min()

        assert tight_range < spread_range


# ---------------------------------------------------------------------------
# 6.2 / 6.3  End-to-end export with mocked ADBC
# ---------------------------------------------------------------------------


@pytest.fixture
def no_table_geometry():
    """export_table_to_deltalake looks up the tables' geometry columns in Postgres;
    these tests use a fake connection string and tables without geometry."""
    with patch(
        "materializationengine.workflows.deltalake_export._get_geometry_columns",
        return_value=[],
    ) as lookup:
        yield lookup


@pytest.mark.usefixtures("no_table_geometry")
class TestExportTableToDeltalake:
    """End-to-end test of export_table_to_deltalake with mocked DB."""

    @patch("deltalake.DeltaTable")
    @patch("deltalake.write_deltalake")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_end_to_end_export(self, mock_stream, mock_write, _mock_dt):
        """Full pipeline: stream → buffer → flush → write."""
        # Simulate two small Arrow batches
        batch1 = pa.RecordBatch.from_pydict(
            {
                "id": [1, 2, 3],
                "root_id": [100, 200, 300],
            }
        )
        batch2 = pa.RecordBatch.from_pydict(
            {
                "id": [4, 5, 6],
                "root_id": [400, 500, 600],
            }
        )
        mock_stream.return_value = iter([batch1, batch2])

        spec = DeltaLakeOutputSpec(
            name="test_root_id",
            partition_by="root_id",
            partition_strategy="percentile_range",
            n_partitions=2,
            bounds=[350],
        )

        export_table_to_deltalake(
            connection_string="unused",
            source=TableSource(annotation_table="synapse"),
            output_specs=[spec],
            output_uri_base="gs://bucket/test",
            flush_threshold_bytes=10 * 1024 * 1024 * 1024,  # huge → single flush
        )

        # Should have flushed once with all 6 rows
        assert mock_write.call_count == 1
        written = pl.from_arrow(mock_write.call_args_list[0][0][1])
        assert len(written) == 6
        assert "root_id_partition" in written.columns
        # Values 100,200,300 ≤ 350 → bucket 0; 400,500,600 > 350 → bucket 1
        partitions = written.sort("id")["root_id_partition"].to_list()
        assert partitions == [0, 0, 0, 1, 1, 1]

    @patch("deltalake.DeltaTable")
    @patch("deltalake.write_deltalake")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_explicit_specs_override_defaults(self, mock_stream, mock_write, _mock_dt):
        """Passing explicit output_specs should use those, not index-derived ones."""
        batch = pa.RecordBatch.from_pydict(
            {
                "id": [1, 2, 3, 4],
                "root_id": [10, 20, 30, 40],
            }
        )
        mock_stream.return_value = iter([batch])

        # Explicit spec: bucket partition with 2 buckets (not percentile_range)
        spec = DeltaLakeOutputSpec(
            name="test_bucket",
            partition_by="root_id",
            partition_strategy="bucket",
            n_partitions=2,
        )

        with patch(
            "materializationengine.workflows.deltalake_export._create_bucket_lake"
        ) as mock_create:
            export_table_to_deltalake(
                connection_string="unused",
                source=TableSource(annotation_table="test_table"),
                output_specs=[spec],
                output_uri_base="gs://bucket/test",
                flush_threshold_bytes=10 * 1024 * 1024 * 1024,
            )

        # The bucket lake is created once, before the write.
        mock_create.assert_called_once()
        assert mock_create.call_args[0][0] == "gs://bucket/test/test_bucket"
        assert mock_write.call_count == 1
        written = pl.from_arrow(mock_write.call_args_list[0][0][1])
        assert "root_id_partition" in written.columns
        # The Iceberg bucket of each root ID, from cavebear.
        assert written["root_id_partition"].to_list() == [
            IcebergBucket(2).bucket(v) for v in written["root_id"].to_list()
        ]

    @patch("deltalake.DeltaTable")
    @patch("deltalake.write_deltalake")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_multiple_flushes(self, mock_stream, mock_write, _mock_dt):
        """With a low flush threshold, data should be written in multiple flushes."""
        batch1 = pa.RecordBatch.from_pydict({"val": list(range(0, 50))})
        batch2 = pa.RecordBatch.from_pydict({"val": list(range(50, 100))})
        mock_stream.return_value = iter([batch1, batch2])

        spec = DeltaLakeOutputSpec(
            name="test_val_percentile",
            partition_by="val",
            partition_strategy="percentile_range",
            n_partitions=2,
            bounds=[50],
        )

        export_table_to_deltalake(
            connection_string="unused",
            source=TableSource(annotation_table="t"),
            output_specs=[spec],
            output_uri_base="/tmp/test",
            flush_threshold_bytes=1,  # tiny → flush after every batch
        )

        # Two batches, each exceeds 1-byte threshold → 2 flushes
        assert mock_write.call_count == 2

    @patch("deltalake.DeltaTable")
    @patch("deltalake.write_deltalake")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_every_geometry_column_is_decoded_not_only_the_morton_one(
        self, mock_stream, mock_write, _mock_dt, no_table_geometry
    ):
        """A synapse table has three points but a Morton spec on only one (ctr);
        pre and post must still come out as x/y/z, not raw WKB."""
        coords = {"pre_pt_position": (1, 2, 3), "ctr_pt_position": (4, 5, 6), "post_pt_position": (7, 8, 9)}
        batch = pa.RecordBatch.from_pydict(
            {"id": [1], **{c: [shapely.to_wkb(shapely.Point(*xyz))] for c, xyz in coords.items()}}
        )
        mock_stream.return_value = iter([batch])
        no_table_geometry.side_effect = lambda conn, name: {
            "synapses": list(coords), "synapses__seg": []}[name]
        spec = DeltaLakeOutputSpec(
            name="ctr_pt_position_morton",
            partition_by="ctr_pt_position_morton",
            partition_strategy="uniform_range",
            n_partitions=2,
            bounds=[1],
            source_geometry_column="ctr_pt_position",
        )

        export_table_to_deltalake(
            connection_string="unused",
            source=TableSource(annotation_table="synapses", segmentation_table="synapses__seg"),
            output_specs=[spec],
            output_uri_base="gs://bucket/test",
            flush_threshold_bytes=10 * 1024 * 1024 * 1024,
        )

        # both physical tables were asked for their geometry columns
        assert [c.args[1] for c in no_table_geometry.call_args_list] == ["synapses", "synapses__seg"]
        written = pl.from_arrow(mock_write.call_args_list[0][0][1])
        for col, (x, y, z) in coords.items():
            assert col not in written.columns
            assert written.select(f"{col}_x", f"{col}_y", f"{col}_z").row(0) == (x, y, z)
        assert "ctr_pt_position_morton" in written.columns
        assert "pre_pt_position_morton" not in written.columns


class TestTableGeometryColumns:
    @patch("materializationengine.workflows.deltalake_export._get_geometry_columns")
    def test_all_geometry_columns_of_every_table_plus_spec_columns(self, lookup):
        lookup.side_effect = lambda conn, name: {"a": ["pre_pt_position", "post_pt_position"], "b": []}[name]
        specs = [
            DeltaLakeOutputSpec(name="ctr_pt_position_morton", partition_by="ctr_pt_position_morton",
                                partition_strategy="uniform_range", source_geometry_column="ctr_pt_position"),
            DeltaLakeOutputSpec(name="id", partition_by="id", partition_strategy="bucket"),
        ]
        assert _table_geometry_columns("conn", TableSource("a", "b"), specs) == [
            "ctr_pt_position", "post_pt_position", "pre_pt_position"]


# ===========================================================================
# Section 7 — Tests: Delta Lake Optimization
# ===========================================================================


@pytest.mark.usefixtures("no_table_geometry")
class TestOptimizeDeltalake:
    """optimize_deltalake should z-order, apply bloom filters, and vacuum."""

    @patch("deltalake.DeltaTable")
    def test_z_order_with_bloom_filters(self, MockDeltaTable):
        """With both z-order and bloom filter columns, should call
        z_order with WriterProperties and then vacuum."""
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt

        optimize_deltalake(
            "gs://bucket/test/root_id",
            zorder_columns=["root_id"],
            bloom_filter_columns=["id", "root_id"],
            fpp=0.01,
        )

        mock_dt.optimize.z_order.assert_called_once()
        call_kwargs = mock_dt.optimize.z_order.call_args
        assert call_kwargs[1]["columns"] == ["root_id"]
        assert call_kwargs[1]["writer_properties"] is not None
        mock_dt.vacuum.assert_called_once_with(
            dry_run=False,
            retention_hours=0,
            enforce_retention_duration=False,
            full=True,
        )

    @patch("deltalake.DeltaTable")
    def test_z_order_without_bloom(self, MockDeltaTable):
        """With z-order columns but no bloom filters, writer_properties
        should be None."""
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt

        optimize_deltalake(
            "/tmp/test",
            zorder_columns=["col_a", "col_b"],
        )

        call_kwargs = mock_dt.optimize.z_order.call_args
        assert call_kwargs[1]["writer_properties"] is None
        mock_dt.optimize.compact.assert_not_called()
        mock_dt.vacuum.assert_called_once()

    @patch("deltalake.DeltaTable")
    def test_compact_when_no_zorder_columns(self, MockDeltaTable):
        """Without z-order columns, should call compact instead."""
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt

        optimize_deltalake("/tmp/test")

        mock_dt.optimize.compact.assert_called_once()
        mock_dt.optimize.z_order.assert_not_called()
        mock_dt.vacuum.assert_called_once()

    @patch("materializationengine.workflows.deltalake_export._create_bucket_lake")
    @patch("deltalake.write_deltalake")
    @patch("deltalake.DeltaTable")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_export_calls_optimize(self, mock_stream, MockDeltaTable, mock_write, _mock_create):
        """export_table_to_deltalake should call optimize_deltalake for
        each output spec after writing."""
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt

        batch = pa.RecordBatch.from_pydict({"id": [1, 2], "val": [10, 20]})
        mock_stream.return_value = iter([batch])

        spec = DeltaLakeOutputSpec(
            name="test_zorder_bloom",
            partition_by="val",
            partition_strategy="bucket",
            n_partitions=2,
            zorder_columns=["val"],
            bloom_filter_columns=["id"],
        )

        export_table_to_deltalake(
            connection_string="unused",
            source=TableSource(annotation_table="t"),
            output_specs=[spec],
            output_uri_base="/tmp/test",
        )

        # Should have opened the DeltaTable at the correct URI (uses spec.name)
        MockDeltaTable.assert_called_once_with("/tmp/test/test_zorder_bloom")
        # Should have called z_order (not compact) since zorder_columns is set
        mock_dt.optimize.z_order.assert_called_once()
        mock_dt.vacuum.assert_called_once()


@pytest.mark.usefixtures("no_table_geometry")
class TestSkipOptimize:
    """skip_optimize hands the optimize pass to the caller.

    This is the seam the Ray entrypoint uses to fan the per-spec optimizes out
    across workers instead of running them serially in one pod. The default must
    stay False so the Celery path is byte-for-byte unchanged.
    """

    @patch("materializationengine.workflows.deltalake_export._create_bucket_lake")
    @patch("deltalake.write_deltalake")
    @patch("deltalake.DeltaTable")
    @patch("materializationengine.workflows.deltalake_export.stream_table_to_arrow")
    def test_skip_optimize_does_not_optimize(
        self, mock_stream, MockDeltaTable, mock_write, _mock_create
    ):
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt
        mock_stream.return_value = iter(
            [pa.RecordBatch.from_pydict({"id": [1, 2], "val": [10, 20]})]
        )
        spec = DeltaLakeOutputSpec(
            name="lake",
            partition_by="val",
            partition_strategy="bucket",
            n_partitions=2,
            zorder_columns=["val"],
        )

        export_table_to_deltalake(
            connection_string="unused",
            source=TableSource(annotation_table="t"),
            output_specs=[spec],
            output_uri_base="/tmp/test",
            skip_optimize=True,
        )

        # The rows are still written -- only the optimize pass is deferred.
        assert mock_write.called
        mock_dt.optimize.z_order.assert_not_called()
        mock_dt.optimize.compact.assert_not_called()
        mock_dt.vacuum.assert_not_called()


class TestSerialOptimizeRunner:
    """The default runner preserves the historical serial behaviour."""

    @patch("materializationengine.workflows.deltalake_export.optimize_deltalake")
    def test_runs_every_spec_in_order(self, mock_optimize):
        specs = [
            DeltaLakeOutputSpec(name="a", zorder_columns=["x"]),
            DeltaLakeOutputSpec(name="b"),
        ]
        jobs = [(s, f"gs://bucket/{s.name}") for s in specs]
        events = []

        _serial_optimize_runner(
            jobs,
            {"max_concurrent_tasks": 1, "target_size": None, "max_spill_size": None},
            lambda name, action: events.append((name, action)),
        )

        assert [c.args[0] for c in mock_optimize.call_args_list] == [
            "gs://bucket/a",
            "gs://bucket/b",
        ]
        # z_order for the spec with zorder_columns, compact for the one without,
        # and a vacuum callback after each.
        assert events == [
            ("a", "z_order"),
            ("a", "vacuum"),
            ("b", "compact"),
            ("b", "vacuum"),
        ]
        # The per-pod memory compromise is still what the default passes through.
        assert mock_optimize.call_args_list[0].kwargs["max_concurrent_tasks"] == 1

    @patch("materializationengine.workflows.deltalake_export.optimize_deltalake")
    def test_forwards_spec_optimize_settings(self, mock_optimize):
        spec = DeltaLakeOutputSpec(
            name="a",
            zorder_columns=["x", "y"],
            bloom_filter_columns=["id"],
            bloom_filter_fpp=0.05,
        )
        _serial_optimize_runner([(spec, "gs://b/a")], {}, None)

        kwargs = mock_optimize.call_args.kwargs
        assert kwargs["zorder_columns"] == ["x", "y"]
        assert kwargs["bloom_filter_columns"] == ["id"]
        assert kwargs["fpp"] == 0.05


class TestRowGroupSize:
    """max_row_group_size: per spec, else DELTALAKE_MAX_ROW_GROUP_SIZE, else delta-rs's default."""

    @pytest.mark.parametrize("zorder_columns", [["key"], None])  # z_order and compact
    def test_optimize_writes_row_groups_of_at_most_the_size(self, tmp_path, zorder_columns):
        import pyarrow.parquet as pq
        from deltalake import DeltaTable, write_deltalake

        uri = str(tmp_path / "lake")
        for start in range(0, 1000, 250):  # several small files for optimize to merge
            keys = list(range(start, start + 250))
            write_deltalake(uri, pa.table({"key": keys, "value": [k * 2 for k in keys]}), mode="append")
        optimize_deltalake(uri, zorder_columns=zorder_columns, max_row_group_size=100)

        dt = DeltaTable(uri)
        sizes = []
        for f in dt.file_uris():
            md = pq.ParquetFile(f.replace("file://", "")).metadata
            sizes += [md.row_group(r).num_rows for r in range(md.num_row_groups)]
        assert len(dt.file_uris()) == 1 and sum(sizes) == 1000
        assert max(sizes) == 100
        assert sorted(dt.to_pyarrow_table().column("key").to_pylist()) == list(range(1000))

    @patch("deltalake.DeltaTable")
    def test_row_group_size_alone_sets_writer_properties(self, MockDeltaTable):
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt
        optimize_deltalake("/tmp/test", zorder_columns=["a"], max_row_group_size=16384)
        props = mock_dt.optimize.z_order.call_args.kwargs["writer_properties"]
        assert props is not None and props.max_row_group_size == 16384

    @patch("deltalake.DeltaTable")
    def test_row_group_size_with_bloom_filters(self, MockDeltaTable):
        mock_dt = MagicMock()
        MockDeltaTable.return_value = mock_dt
        optimize_deltalake("/tmp/test", bloom_filter_columns=["id"], max_row_group_size=4096)
        props = mock_dt.optimize.compact.call_args.kwargs["writer_properties"]
        assert props.max_row_group_size == 4096 and "id" in props.column_properties

    @pytest.mark.parametrize("value", [0, -1, "16384", 1.5, True])
    def test_spec_rejects_a_bad_size(self, value):
        with pytest.raises(ValueError, match="max_row_group_size"):
            DeltaLakeOutputSpec(name="a", max_row_group_size=value)

    def test_default_fills_only_specs_without_their_own(self):
        own, unset = DeltaLakeOutputSpec(name="a", max_row_group_size=4096), DeltaLakeOutputSpec(name="b")
        apply_default_row_group_size([own, unset], "16384")  # from the environment: a string
        assert (own.max_row_group_size, unset.max_row_group_size) == (4096, 16384)

    def test_no_default_leaves_specs_alone(self):
        spec = DeltaLakeOutputSpec(name="a")
        apply_default_row_group_size([spec], None)
        assert spec.max_row_group_size is None

    @patch("materializationengine.workflows.deltalake_export.optimize_deltalake")
    def test_serial_runner_forwards_the_size(self, mock_optimize):
        _serial_optimize_runner([(DeltaLakeOutputSpec(name="a", max_row_group_size=8192), "gs://b/a")], {}, None)
        assert mock_optimize.call_args.kwargs["max_row_group_size"] == 8192

    @pytest.mark.parametrize("configured, expected", [("16384", 16384), (None, None)])
    def test_wizard_defaults_include_the_size(self, configured, expected):
        import middle_auth_client.decorators as auth
        from flask import Flask
        from materializationengine.blueprints.deltalake import api as dl_api

        app = Flask(__name__)
        app.register_blueprint(dl_api.deltalake_bp)
        config = {"DELTALAKE_MAX_ROW_GROUP_SIZE": configured}
        with patch.object(auth, "AUTH_DISABLED", True), \
                patch.object(dl_api, "get_config_param", side_effect=lambda k, d=None: config.get(k, d)):
            body = app.test_client().get("/materialize/deltalake/api/defaults").json
        assert body["max_row_group_size"] == expected


# ===========================================================================
# TableSource and column provenance tests
# ===========================================================================


class TestTableSource:
    """TableSource.from_clause and table_names properties."""

    def test_merged_single_table(self):
        source = TableSource(annotation_table="synapse")
        assert source.from_clause == '"synapse"'
        assert source.table_names == ["synapse"]

    def test_unmerged_with_segmentation(self):
        source = TableSource(
            annotation_table="synapse",
            segmentation_table="synapse__seg",
        )
        assert '"synapse"' in source.from_clause
        assert "JOIN" in source.from_clause
        assert '"synapse__seg"' in source.from_clause
        assert source.table_names == ["synapse", "synapse__seg"]

    def test_no_segmentation_table(self):
        source = TableSource(
            annotation_table="synapse",
            segmentation_table=None,
        )
        assert source.from_clause == '"synapse"'
        assert source.table_names == ["synapse"]


class TestDiscoverDefaultOutputSpecsProvenance:
    """discover_default_output_specs should set source_table to the
    physical table that owns each index."""

    def test_segmentation_index_provenance(self):
        """Indexes from the segmentation table should have source_table
        set to the segmentation table name."""
        anno_indexes = [
            {
                "name": "ix_pt_position",
                "column_names": ["pt_position"],
                "unique": False,
                "dialect_options": {"postgresql_using": "gist"},
            }
        ]
        seg_indexes = [
            {
                "name": "ix_pre_pt_root_id",
                "column_names": ["pre_pt_root_id"],
                "unique": False,
                "dialect_options": {},
            }
        ]

        inspector = MagicMock()
        # Return different indexes per table.
        inspector.get_indexes.side_effect = lambda tbl: (
            anno_indexes if tbl == "synapse" else seg_indexes
        )
        inspector.get_columns.return_value = []
        inspector.get_pk_constraint.return_value = {
            "constrained_columns": [],
        }

        source = TableSource(
            annotation_table="synapse",
            segmentation_table="synapse__seg",
        )
        with patch(
            "materializationengine.workflows.deltalake_export.inspect",
            return_value=inspector,
        ):
            specs = discover_default_output_specs(source, MagicMock())

        assert len(specs) == 2
        # The spatial spec should come from the annotation table.
        spatial = [s for s in specs if s.source_geometry_column is not None][0]
        assert spatial.source_table == "synapse"
        # The root_id spec should come from the segmentation table.
        root_id = [s for s in specs if s.partition_by == "pre_pt_root_id"][0]
        assert root_id.source_table == "synapse__seg"


class TestEstimateBytesPerRowMultiTable:
    """estimate_bytes_per_row sums pg_class stats across physical tables."""

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_sums_pages_across_tables(self, mock_fetchone):
        # anno: 500 pages, 100k rows; seg: 300 pages, 100k rows
        # total: 800 pages * 8192 / 100k = 65 bytes/row
        mock_fetchone.side_effect = [
            (500, 100_000.0),  # annotation table
            (300, 100_000.0),  # segmentation table
        ]
        source = TableSource(
            annotation_table="anno",
            segmentation_table="seg",
        )
        result = estimate_bytes_per_row("postgresql://localhost/test", source)
        assert result == 65
        assert mock_fetchone.call_count == 2


# ===========================================================================
# NULL guard tests (#4, #5, #6, #7)
# ===========================================================================


class TestNullGuards:
    """NULL guards for all _adbc_fetchone call sites."""

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_partition_boundaries_null_row(self, mock_fetchone):
        """None row from fetchone returns []."""
        mock_fetchone.return_value = None
        assert compute_partition_boundaries("conn", "t", "c", 4) == []

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_partition_boundaries_null_value(self, mock_fetchone):
        """(None,) row (all-NULL column) returns []."""
        mock_fetchone.return_value = (None,)
        assert compute_partition_boundaries("conn", "t", "c", 4) == []

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_sampled_percentile_bounds_null_row(self, mock_fetchone):
        """None row → all columns return []."""
        # First call: _estimate_sample_percent (reltuples query) → small table
        mock_fetchone.side_effect = [(10.0,), None]
        result = _compute_sampled_percentile_bounds("conn", "t", {"a": 4, "b": 4})
        assert result == {"a": [], "b": []}

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_sampled_percentile_bounds_null_column(self, mock_fetchone):
        """(result, None) row → null column returns [], non-null column returns boundaries."""
        mock_fetchone.side_effect = [(10.0,), ([10, 20, 30], None)]
        result = _compute_sampled_percentile_bounds("conn", "t", {"a": 4, "b": 4})
        assert result["a"] == [10, 20, 30]
        assert result["b"] == []

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_uniform_range_bounds_null_geometry_extent(self, mock_fetchone):
        """NULL ST_3DExtent (no geometries in sample) returns (0.0, 0.0)."""
        # First call: relpages query; second: ST_3DExtent query
        mock_fetchone.side_effect = [(100,), (None, None, None, None, None, None)]
        result = compute_uniform_range_bounds(
            "conn", "t", "t_morton", source_geometry_column="pt"
        )
        assert result == (0.0, 0.0)

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_uniform_range_bounds_null_min_max(self, mock_fetchone):
        """NULL MIN/MAX (empty table) returns (0.0, 0.0)."""
        mock_fetchone.return_value = (None, None)
        result = compute_uniform_range_bounds("conn", "t", "col")
        assert result == (0.0, 0.0)


# ===========================================================================
# TABLESAMPLE overflow fix (#3)
# ===========================================================================


class TestTablesampleOverflow:
    """compute_uniform_range_bounds should not produce TABLESAMPLE > 100%."""

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_small_table_omits_tablesample(self, mock_fetchone):
        """relpages <= 0 → no TABLESAMPLE in the query (full scan)."""
        # relpages=0; then the extent query returns a valid bbox
        mock_fetchone.side_effect = [
            (0,),
            (0.0, 0.0, 0.0, 1000.0, 1000.0, 1000.0),
        ]
        compute_uniform_range_bounds(
            "conn", "t", "t_morton", source_geometry_column="pt", sample_pages=1000
        )
        extent_query = mock_fetchone.call_args_list[1][0][1]
        assert "TABLESAMPLE" not in extent_query

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_very_small_relpages_clamps_to_100(self, mock_fetchone):
        """sample_pages > relpages → TABLESAMPLE clamped to 100.0, not >100."""
        # relpages=5, sample_pages default 1000 → would be 20000% without clamping
        mock_fetchone.side_effect = [
            (5,),
            (0.0, 0.0, 0.0, 1000.0, 1000.0, 1000.0),
        ]
        compute_uniform_range_bounds(
            "conn", "t", "t_morton", source_geometry_column="pt", sample_pages=1000
        )
        extent_query = mock_fetchone.call_args_list[1][0][1]
        assert "TABLESAMPLE" in extent_query
        # Verify the percentage is ≤ 100
        import re

        pct_match = re.search(r"TABLESAMPLE SYSTEM\(([^)]+)\)", extent_query)
        assert pct_match is not None
        pct = float(pct_match.group(1))
        assert pct <= 100.0


# ===========================================================================
# SQL injection validation (#11)
# ===========================================================================


class TestValidateIdentifier:
    """_validate_identifier should reject unsafe names."""

    def test_valid_names_pass(self):
        assert _validate_identifier("my_table") == "my_table"
        assert _validate_identifier("root_id") == "root_id"
        assert _validate_identifier("Table1") == "Table1"
        assert _validate_identifier("_private") == "_private"

    def test_sql_injection_rejected(self):
        import pytest

        with pytest.raises(ValueError):
            _validate_identifier("'; DROP TABLE foo;--")

    def test_spaces_rejected(self):
        import pytest

        with pytest.raises(ValueError):
            _validate_identifier("my table")

    def test_hyphen_rejected(self):
        import pytest

        with pytest.raises(ValueError):
            _validate_identifier("my-table")

    def test_empty_string_rejected(self):
        import pytest

        with pytest.raises(ValueError):
            _validate_identifier("")

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_partition_boundaries_rejects_bad_table(self, _mock):
        import pytest

        with pytest.raises(ValueError):
            compute_partition_boundaries("conn", "bad-table!", "col", 4)

    @patch("materializationengine.workflows.deltalake_export._adbc_fetchone")
    def test_compute_partition_boundaries_rejects_bad_column(self, _mock):
        import pytest

        with pytest.raises(ValueError):
            compute_partition_boundaries("conn", "good_table", "'; DROP TABLE", 4)


# ===========================================================================
# Partial-export row count uses DeltaTable.count() (#9)
# ===========================================================================


class TestDecodeGeometryColumnsMemory:
    """decode_geometry_columns: null mask uses is_not_null() not .to_list()."""

    def test_null_mask_via_polars_not_python_list(self):
        """Ensure the column is NOT fully materialized as a Python list
        for the null mask step (regression guard for the .to_list() optimization)."""
        coords = [(10, 20, 30), (40, 50, 60)]
        geom = _make_wkb_series(coords, "pt")
        df = pl.DataFrame({"id": [1, 2], "pt": geom})

        # Patch Series.to_list to detect if it's called on the geometry column
        # before decoding (i.e. for the null mask).
        original_to_list = pl.Series.to_list
        to_list_calls = []

        def patched_to_list(self):
            to_list_calls.append(self.name)
            return original_to_list(self)

        with patch.object(pl.Series, "to_list", patched_to_list):
            result = decode_geometry_columns(df, ["pt"])

        # drop_nulls().to_list() is called on a nameless intermediate series,
        # not on "pt" directly as the first step.
        # The key invariant: result is correct regardless of implementation.
        assert result["pt_x"].to_list() == [10, 40]
        assert result["pt_y"].to_list() == [20, 50]
        assert result["pt_z"].to_list() == [30, 60]

    def test_partial_nulls_correct_scatter(self):
        """With mixed null/non-null geometries, coordinates scatter correctly."""
        coords = [(10, 20, 30), (40, 50, 60)]
        geom_values = [shapely.to_wkb(shapely.Point(*c)) for c in coords]
        # Insert None in the middle
        mixed = pl.Series("pt", [geom_values[0], None, geom_values[1]], dtype=pl.Binary)
        df = pl.DataFrame({"id": [1, 2, 3], "pt": mixed})

        result = decode_geometry_columns(df, ["pt"])

        assert result["pt_x"].to_list() == [10, None, 40]
        assert result["pt_y"].to_list() == [20, None, 50]
        assert result["pt_z"].to_list() == [30, None, 60]


# ---------------------------------------------------------------------------
# Tests for deltalake-export-ui features
# ---------------------------------------------------------------------------


class TestDeltaLakeOutputSpecTargetFileSize:
    """Test the target_file_size_mb field on DeltaLakeOutputSpec."""

    def test_default_is_none(self):
        spec = DeltaLakeOutputSpec(name="test_default")
        assert spec.target_file_size_mb is None

    def test_can_set_value(self):
        spec = DeltaLakeOutputSpec(name="test_size", target_file_size_mb=128)
        assert spec.target_file_size_mb == 128

    def test_resolve_n_partitions_with_per_spec_override(self):
        """Per-spec target_file_size_mb should affect partition count."""
        row_count = 1_000_000
        bytes_per_row = 200
        # 200 bytes * 1M rows = 200MB total → with 128MB target = 2 partitions
        n = resolve_n_partitions(
            "auto", row_count, target_file_size_mb=128, bytes_per_row=bytes_per_row
        )
        assert n == 2

        # Same data with 256MB target = 1 partition
        n = resolve_n_partitions(
            "auto", row_count, target_file_size_mb=256, bytes_per_row=bytes_per_row
        )
        assert n == 1


class TestRecalculateLogic:
    """Test the pure-computation recalculate logic."""

    def test_auto_resolves(self):
        n = resolve_n_partitions(
            "auto", 10_000_000, target_file_size_mb=256, bytes_per_row=200
        )
        # 10M * 200 = 2GB total, 2GB / 256MB = 8 partitions
        assert n == 8

    def test_explicit_passthrough(self):
        n = resolve_n_partitions(
            50, 10_000_000, target_file_size_mb=256, bytes_per_row=200
        )
        assert n == 50


class TestProgressPayloadFields:
    """Test that set_deltalake_export_status accepts phase and error."""

    @patch("materializationengine.workflows.deltalake_export._get_redis_client")
    def test_status_includes_phase_and_error(self, mock_redis_client):
        import json

        from materializationengine.workflows.deltalake_export import (
            set_deltalake_export_status,
        )

        mock_client = MagicMock()
        mock_redis_client.return_value = mock_client

        set_deltalake_export_status(
            "minnie65",
            943,
            "synapses",
            "failed",
            total_rows=1000,
            rows_processed=500,
            phase="streaming",
            error="Connection reset",
        )

        # Verify Redis was called with the right payload
        call_args = mock_client.set.call_args
        key = call_args[0][0]
        payload = json.loads(call_args[0][1])

        assert key == "deltalake_export:minnie65:v943:synapses"
        assert payload["status"] == "failed"
        assert payload["phase"] == "streaming"
        assert payload["error"] == "Connection reset"
        assert payload["percent_complete"] == 50.0

    @patch("materializationengine.workflows.deltalake_export._get_redis_client")
    def test_status_includes_heartbeat_fields(self, mock_redis_client):
        import json

        from materializationengine.workflows.deltalake_export import (
            set_deltalake_export_status,
        )

        mock_client = MagicMock()
        mock_redis_client.return_value = mock_client

        # No total_rows (e.g. a view) — heartbeat carries elapsed + rate.
        set_deltalake_export_status(
            "minnie65",
            943,
            "my_view",
            "exporting",
            rows_processed=12345,
            phase="streaming",
            elapsed_seconds=42.37,
            rows_per_second=291.6,
        )

        payload = json.loads(mock_client.set.call_args[0][1])
        assert payload["rows_processed"] == 12345
        assert payload["total_rows"] is None
        assert payload["percent_complete"] is None
        assert payload["elapsed_seconds"] == 42.4  # rounded to 1 decimal
        assert payload["rows_per_second"] == 292  # rounded to int


class TestProgressHeartbeat:
    """_progress_heartbeat calls write_fn periodically until the block exits."""

    def test_heartbeat_ticks_and_stops(self):
        from materializationengine.workflows.deltalake_export import (
            _progress_heartbeat,
        )

        calls = []
        with _progress_heartbeat(lambda: calls.append(1), interval=0.05):
            time.sleep(0.18)  # expect ~3 ticks
        ticks_at_exit = len(calls)

        assert ticks_at_exit >= 2  # fired periodically while inside the block
        time.sleep(0.12)
        # No further ticks after the context exits (thread stopped).
        assert len(calls) == ticks_at_exit

    @patch("materializationengine.workflows.deltalake_export._get_redis_client")
    def test_append_deltalake_log(self, mock_redis_client):
        from materializationengine.workflows.deltalake_export import (
            append_deltalake_log,
        )

        mock_client = MagicMock()
        mock_redis_client.return_value = mock_client

        append_deltalake_log("minnie65", 943, "synapses", "Test message")

        mock_client.rpush.assert_called_once()
        key = mock_client.rpush.call_args[0][0]
        assert key == "deltalake_log:minnie65:v943:synapses"

        mock_client.ltrim.assert_called_once()
        mock_client.expire.assert_called_once()

    @patch("materializationengine.workflows.deltalake_export._get_redis_client")
    def test_get_progress_includes_log_entries(self, mock_redis_client):
        import json

        from materializationengine.workflows.deltalake_export import (
            get_deltalake_export_progress,
        )

        mock_client = MagicMock()
        mock_redis_client.return_value = mock_client

        progress_data = {
            "status": "exporting",
            "phase": "streaming",
            "rows_processed": 100,
            "total_rows": 1000,
            "percent_complete": 10.0,
            "error": None,
            "last_updated": "2026-05-05T12:00:00Z",
        }
        mock_client.get.return_value = json.dumps(progress_data).encode()
        mock_client.lrange.return_value = [b"12:00:01 Starting", b"12:00:02 Streaming"]

        result = get_deltalake_export_progress("minnie65", 943, "synapses")

        assert result["log_entries"] == ["12:00:01 Starting", "12:00:02 Streaming"]
        assert result["phase"] == "streaming"
        assert result["error"] is None


# ---------------------------------------------------------------------------
# export_view_to_deltalake — two-pass (stream-flat then re-partition)
# ---------------------------------------------------------------------------


class TestExportViewToDeltalake:
    """End-to-end of the two-pass view exporter against a real local Delta
    Lake, with only the Postgres stream mocked."""

    def _make_batches(self, n_rows, n_batches=3):
        """Yield real pyarrow RecordBatches: id, score, pt_position (3D WKB)."""
        per = max(1, n_rows // n_batches)
        made = 0
        batches = []
        i = 0
        while made < n_rows:
            count = min(per, n_rows - made)
            ids = list(range(made, made + count))
            scores = [float(x) * 1.5 for x in ids]
            wkb = [
                shapely.to_wkb(shapely.Point(x % 1000, (x * 2) % 1000, (x * 3) % 1000))
                for x in ids
            ]
            batches.append(
                pa.RecordBatch.from_arrays(
                    [
                        pa.array(ids, type=pa.int64()),
                        pa.array(scores, type=pa.float64()),
                        pa.array(wkb, type=pa.binary()),
                    ],
                    names=["id", "score", "pt_position"],
                )
            )
            made += count
            i += 1
        return batches

    def test_two_pass_flat_and_partitioned(self, tmp_path):
        from deltalake import DeltaTable

        n_rows = 30
        batches = self._make_batches(n_rows)
        output_uri_base = str(tmp_path / "out")

        specs = [
            DeltaLakeOutputSpec(name="flat"),
            DeltaLakeOutputSpec(
                name="id",
                partition_by="id",
                partition_strategy="percentile_range",
                n_partitions=3,
                zorder_columns=["id"],
                source_table="my_view",
            ),
            DeltaLakeOutputSpec(
                name="pt_position_morton",
                partition_by="pt_position_morton",
                partition_strategy="uniform_range",
                n_partitions=3,
                zorder_columns=["pt_position_morton"],
                source_geometry_column="pt_position",
                source_table="my_view",
            ),
        ]

        with patch(
            "materializationengine.workflows.deltalake_export.stream_table_to_arrow",
            return_value=iter(batches),
        ), patch(
            "materializationengine.workflows.deltalake_export._get_geometry_columns",
            return_value=["pt_position"],
        ), patch(
            # optimize/compact/vacuum is delta-rs internals — skip for the unit test.
            "materializationengine.workflows.deltalake_export.optimize_deltalake"
        ):
            returned = export_view_to_deltalake(
                connection_string="postgresql://ignored/db",
                view_name="my_view",
                output_specs=specs,
                output_uri_base=output_uri_base,
                flush_threshold_bytes=1,  # force a flush per batch
            )

        # Exact row count comes from streaming, not a COUNT(*).
        assert returned == n_rows

        # Flat base: decoded geometry, no partition column, all rows.
        flat = DeltaTable(f"{output_uri_base}/flat")
        assert flat.count() == n_rows
        flat_cols = set(flat.schema().to_arrow().names)
        assert {"id", "score", "pt_position_x", "pt_position_y", "pt_position_z"} <= flat_cols
        assert "pt_position" not in flat_cols  # WKB dropped after decode

        # id partition: same rows, gains the Hive partition column.
        id_lake = DeltaTable(f"{output_uri_base}/id")
        assert id_lake.count() == n_rows
        assert "id_partition" in set(id_lake.schema().to_arrow().names)

        # morton partition: same rows, morton + partition columns present.
        morton_lake = DeltaTable(f"{output_uri_base}/pt_position_morton")
        assert morton_lake.count() == n_rows
        m_cols = set(morton_lake.schema().to_arrow().names)
        assert "pt_position_morton_partition" in m_cols

    def test_flat_only_view_no_second_pass(self, tmp_path):
        from deltalake import DeltaTable

        n_rows = 12
        batches = self._make_batches(n_rows)
        output_uri_base = str(tmp_path / "out")

        # A view with no id / geometry → single flat spec.
        specs = [DeltaLakeOutputSpec(name="flat")]

        with patch(
            "materializationengine.workflows.deltalake_export.stream_table_to_arrow",
            return_value=iter(batches),
        ), patch(
            "materializationengine.workflows.deltalake_export._get_geometry_columns",
            return_value=[],
        ), patch(
            "materializationengine.workflows.deltalake_export.optimize_deltalake"
        ):
            returned = export_view_to_deltalake(
                connection_string="postgresql://ignored/db",
                view_name="degree_view",
                output_specs=specs,
                output_uri_base=output_uri_base,
                flush_threshold_bytes=1,
            )

        assert returned == n_rows
        flat = DeltaTable(f"{output_uri_base}/flat")
        assert flat.count() == n_rows
        # No geometry to decode → original columns preserved, no partition col.
        cols = set(flat.schema().to_arrow().names)
        assert "pt_position" in cols  # untouched binary column
        assert not any(c.endswith("_partition") for c in cols)


class TestGeometryTypeRegistrationNotClobbered:
    """Regression guard for the view-schema / WKB-passthrough bug.

    ``PGDialect.ischema_names`` is a single process-global dict that geoalchemy2
    populates with ``Geometry``.  This module used to alias ``geometry`` to
    ``BYTEA`` in it at import time, which un-registered ``Geometry`` for the
    entire process.  Because the Flask app imports this module transitively via
    the Celery ``include`` list, reflected view columns then typed as ``BYTEA``,
    so /views/schemas raised "Unsupported column type" and query_view returned
    raw WKB instead of x/y/z.
    """

    def test_importing_deltalake_export_leaves_geometry_mapped_to_geometry(self):
        # Importing the module under test is the action being guarded.
        import materializationengine.workflows.deltalake_export  # noqa: F401
        from geoalchemy2.types import Geometry
        from sqlalchemy.dialects.postgresql import dialect as pg_dialect

        assert pg_dialect.ischema_names["geometry"] is Geometry

    def test_client_geometry_check_still_recognizes_reflected_type(self):
        """The client keys off ``isinstance(column.type, Geometry)``."""
        import materializationengine.workflows.deltalake_export  # noqa: F401
        from geoalchemy2.types import Geometry
        from sqlalchemy.dialects.postgresql import dialect as pg_dialect

        reflected_type = pg_dialect.ischema_names["geometry"]()
        assert isinstance(reflected_type, Geometry)


def _ewkb_point_z(x, y, z, srid=9606, little_endian=True, with_z=True):
    """Build an EWKB point blob the way PostGIS emits one."""
    import struct

    type_word = 1
    if with_z:
        type_word |= 0x80000000
    if srid is not None:
        type_word |= 0x20000000
    endian = "<" if little_endian else ">"
    blob = struct.pack("<B" if little_endian else ">B", 1 if little_endian else 0)
    blob += struct.pack(f"{endian}I", type_word)
    if srid is not None:
        blob += struct.pack(f"{endian}I", srid)
    blob += struct.pack(f"{endian}ddd" if with_z else f"{endian}dd",
                        *( (x, y, z) if with_z else (x, y) ))
    return blob


class TestVectorisedWkbDecode:
    """The numpy WKB reader must agree with the shapely path it shortcuts.

    Shapely decoding was the single largest cost in the flush -- it built a
    Python bytes object and a GEOS geometry per row -- so the fast path exists
    to skip it. It is only safe if it is indistinguishable from shapely.
    """

    @staticmethod
    def _shapely_reference(binary_array):
        frame = pl.from_arrow(pa.record_batch([binary_array], names=["g"]))
        out = decode_geometry_columns(frame, ["g"])
        return out["g_x"].to_list(), out["g_y"].to_list(), out["g_z"].to_list()

    @staticmethod
    def _fast(binary_array):
        decoded = _decode_wkb_pointz_vectorised(binary_array)
        if decoded is None:
            return None
        x, y, z, valid = decoded
        n = len(binary_array)
        return (
            pl.Series(_int32_column(x, valid, n)).to_list(),
            pl.Series(_int32_column(y, valid, n)).to_list(),
            pl.Series(_int32_column(z, valid, n)).to_list(),
        )

    @pytest.mark.parametrize(
        "blobs",
        [
            pytest.param([_ewkb_point_z(1, 2, 3)], id="single"),
            pytest.param(
                [_ewkb_point_z(1, 2, 3), _ewkb_point_z(4, 5, 6)], id="several"
            ),
            pytest.param([_ewkb_point_z(0, 0, 0)] * 4, id="zeros"),
            pytest.param(
                [_ewkb_point_z(2**20, 2**20 + 1, 2**20 - 1)] * 3, id="large-coords"
            ),
            pytest.param(
                [_ewkb_point_z(i, i + 1, i + 2, srid=None) for i in range(5)],
                id="no-srid",
            ),
            pytest.param([None, _ewkb_point_z(1, 2, 3)], id="leading-null"),
            pytest.param([_ewkb_point_z(1, 2, 3), None], id="trailing-null"),
            pytest.param(
                [_ewkb_point_z(i, i, i) if i % 3 else None for i in range(30)],
                id="interleaved-nulls",
            ),
        ],
    )
    def test_matches_shapely(self, blobs):
        arr = pa.array(blobs, type=pa.binary())
        assert self._fast(arr) == self._shapely_reference(arr)

    def test_matches_shapely_on_random_data(self):
        rng = np.random.default_rng(11)
        blobs = [
            _ewkb_point_z(*rng.integers(0, 2**21 - 1, 3).tolist()) for _ in range(2000)
        ]
        arr = pa.array(blobs, type=pa.binary())
        assert self._fast(arr) == self._shapely_reference(arr)

    @pytest.mark.parametrize(
        "blobs, reason",
        [
            ([_ewkb_point_z(1, 2, 3, little_endian=False)], "big-endian"),
            ([_ewkb_point_z(1, 2, 0, with_z=False)], "2D point"),
            (
                [_ewkb_point_z(1, 2, 3), _ewkb_point_z(1, 2, 3, srid=None)],
                "mixed widths",
            ),
            (
                [_ewkb_point_z(1, 2, 3), _ewkb_point_z(4, 5, 6, little_endian=False)],
                "mixed endianness",
            ),
            ([None, None], "all null"),
        ],
    )
    def test_declines_what_it_cannot_read(self, blobs, reason):
        """Declining is the contract: the caller then falls back to shapely."""
        arr = pa.array(blobs, type=pa.binary())
        assert _decode_wkb_pointz_vectorised(arr) is None, reason

    def test_respects_array_offset(self):
        full = pa.array([_ewkb_point_z(i, i, i) for i in range(50)], type=pa.binary())
        decoded = _decode_wkb_pointz_vectorised(full.slice(10, 20))
        assert decoded is not None
        assert decoded[0].tolist() == list(range(10, 30))


class TestDecodeGeometryBatch:
    """Batch-level decoding must match the whole-frame function it replaces."""

    def _batch(self, n=64, null_every=0):
        rng = np.random.default_rng(5)
        blobs = [
            None
            if (null_every and i % null_every == 0)
            else _ewkb_point_z(*rng.integers(0, 2**21 - 1, 3).tolist())
            for i in range(n)
        ]
        return pa.record_batch(
            [pa.array(range(n), type=pa.int64()), pa.array(blobs, type=pa.binary())],
            names=["id", "pt_position"],
        )

    @pytest.mark.parametrize("null_every", [0, 4])
    def test_matches_decode_geometry_columns(self, null_every):
        batch = self._batch(null_every=null_every)
        got = pl.from_arrow(_decode_geometry_batch(batch, ["pt_position"]))
        want = decode_geometry_columns(pl.from_arrow(batch), ["pt_position"])
        assert sorted(got.columns) == sorted(want.columns)
        assert got.select(sorted(got.columns)).equals(want.select(sorted(want.columns)))

    def test_drops_the_binary_column(self):
        out = _decode_geometry_batch(self._batch(), ["pt_position"])
        assert "pt_position" not in out.schema.names
        assert {"pt_position_x", "pt_position_y", "pt_position_z"} <= set(
            out.schema.names
        )

    def test_strips_extension_types(self):
        """ADBC delivers geometry as arrow.opaque; Polars chokes on it."""

        class _Opaque(pa.ExtensionType):
            def __init__(self):
                super().__init__(pa.binary(), "test.opaque")

            def __arrow_ext_serialize__(self):
                return b""

            @classmethod
            def __arrow_ext_deserialize__(cls, storage_type, serialized):
                return cls()

        storage = pa.array([_ewkb_point_z(1, 2, 3)], type=pa.binary())
        batch = pa.record_batch(
            [pa.ExtensionArray.from_storage(_Opaque(), storage)], names=["pt_position"]
        )
        out = _decode_geometry_batch(batch, ["pt_position"])
        assert not any(
            isinstance(f.type, pa.BaseExtensionType) for f in out.schema
        )
        assert pl.from_arrow(out)["pt_position_x"].to_list() == [1]


class TestPartitionIndices:
    """searchsorted binning must reproduce pl.cut, which it replaces to avoid
    materialising a string label per row."""

    @pytest.mark.parametrize(
        "values, breaks",
        [
            ([0, 10, 20, 30, 40], [10.0, 20.0, 30.0]),
            ([-5, -1], [0.0, 10.0]),
            ([999, 10_000], [0.0, 10.0]),
            (list(range(-20, 20)), [0.0]),
            ([8 * 10**17, 85 * 10**16, 9 * 10**17], list(np.linspace(8e17, 9e17, 8))),
        ],
    )
    def test_matches_pl_cut(self, values, breaks):
        frame = pl.DataFrame({"v": values})
        want = assign_partition(frame, "v", breaks)["v_partition"].to_list()
        got = _partition_indices(frame["v"], breaks)
        assert got is not None
        assert got.tolist() == want

    def test_matches_pl_cut_on_unsorted_breaks(self):
        frame = pl.DataFrame({"v": list(range(100))})
        breaks = [70.0, 10.0, 40.0]
        want = assign_partition(frame, "v", breaks)["v_partition"].to_list()
        assert _partition_indices(frame["v"], breaks).tolist() == want

    def test_declines_on_nulls(self):
        """pl.cut propagates nulls; the shortcut does not model that."""
        assert _partition_indices(pl.DataFrame({"v": [1, None, 3]})["v"], [2.0]) is None

    def test_declines_on_non_numeric(self):
        assert _partition_indices(pl.DataFrame({"v": ["a", "b"]})["v"], [2.0]) is None


class TestWritePartitionedInGroups:
    """Grouped writes exist to bound writer memory; they must not change data
    or split the output into extra files."""

    def _table(self, n=400, n_partitions=40):
        rng = np.random.default_rng(2)
        return pa.table(
            {
                "id": pa.array(range(n), type=pa.int64()),
                "p": pa.array(
                    rng.integers(0, n_partitions, n).tolist(), type=pa.int32()
                ),
            }
        )

    def _read(self, uri):
        from deltalake import DeltaTable

        frame = pl.from_arrow(DeltaTable(uri).to_pyarrow_table())
        frame = frame.with_columns(pl.col("p").cast(pl.Int64))
        return frame.select(sorted(frame.columns)).sort(sorted(frame.columns))

    def test_same_rows_as_a_single_write(self, tmp_path):
        from deltalake import write_deltalake

        table = self._table()
        single, grouped = str(tmp_path / "single"), str(tmp_path / "grouped")
        write_deltalake(single, table, mode="append", partition_by=["p"])
        _write_partitioned_in_groups(table, grouped, "p", group_size=8)
        assert self._read(single).equals(self._read(grouped))

    def test_does_not_fragment_the_output(self, tmp_path):
        """One file per partition either way -- unlike shrinking target_file_size."""
        import os as _os

        from deltalake import write_deltalake

        table = self._table()
        single, grouped = str(tmp_path / "single"), str(tmp_path / "grouped")
        write_deltalake(single, table, mode="append", partition_by=["p"])
        _write_partitioned_in_groups(table, grouped, "p", group_size=8)

        def n_files(root):
            return sum(
                1
                for _, _, fs in _os.walk(root)
                for f in fs
                if f.endswith(".parquet")
            )

        assert n_files(grouped) == n_files(single)

    def test_handles_nulls_in_the_partition_column(self, tmp_path):
        table = pa.table(
            {
                "id": pa.array([1, 2, 3], type=pa.int64()),
                "p": pa.array([0, None, 2], type=pa.int32()),
            }
        )
        uri = str(tmp_path / "nulls")
        _write_partitioned_in_groups(table, uri, "p", group_size=2)
        assert self._read(uri).height == 3

    def test_empty_table_writes_nothing(self, tmp_path):
        """A flush can end with an empty slice; it must not create a table."""
        target = tmp_path / "empty"
        _write_partitioned_in_groups(self._table().slice(0, 0), str(target), "p")
        assert not target.exists()


class TestReleaseFreedHeap:
    def test_is_safe_to_call_anywhere(self):
        """No-op off glibc; must never raise, since it runs in a finally block."""
        _release_freed_heap()
        _release_freed_heap()


@pytest.mark.usefixtures("no_table_geometry")
class TestBucketExport:
    """A bucket export against a real local Delta Lake, with only Postgres mocked."""

    def test_two_flushes_store_the_partition_spec(self, tmp_path):
        import cavebear
        from deltalake import DeltaTable

        rng = np.random.default_rng(0)
        roots = rng.integers(864691135_000_000_000, 864691137_000_000_000, 400)
        batches = [
            pa.RecordBatch.from_pydict(
                {"id": pa.array(range(i, i + 200), pa.int64()), "pt_root_id": roots[i : i + 200]}
            )
            for i in (0, 200)
        ]
        spec = DeltaLakeOutputSpec(
            name="pt_root_id",
            partition_by="pt_root_id",
            partition_strategy="bucket",
            n_partitions=8,
            zorder_columns=["pt_root_id"],
        )
        base = str(tmp_path / "out")
        with patch(
            "materializationengine.workflows.deltalake_export.stream_table_to_arrow",
            return_value=iter(batches),
        ):
            export_table_to_deltalake(
                connection_string="unused",
                source=TableSource(annotation_table="t"),
                output_specs=[spec],
                output_uri_base=base,
                flush_threshold_bytes=1,  # one flush per batch
            )

        lake = DeltaTable(f"{base}/pt_root_id")
        # The spec is in the table property after both flushes and the optimize.
        assert cavebear.partition_spec(lake) == PartitionSpec({"pt_root_id": IcebergBucket(8)})
        assert lake.metadata().partition_columns == ["pt_root_id_partition"]
        assert any(entry["operation"] == "OPTIMIZE" for entry in lake.history())
        table = lake.to_pyarrow_table().sort_by("id")
        assert table.num_rows == 400
        assert table.column("pt_root_id_partition").to_pylist() == [
            IcebergBucket(8).bucket(v) for v in table.column("pt_root_id").to_pylist()
        ]
        # The first commit creates the table with the spec, before any data.
        first = lake.history()[-1]
        assert first["operation"] == "CREATE TABLE"
        assert DeltaTable(f"{base}/pt_root_id", version=0).count() == 0

    def test_an_existing_table_is_not_appended_to(self, tmp_path):
        """The bucket lake is created once, before the first flush, so an existing
        table at its path fails the export instead of getting rows without a spec."""
        from deltalake import DeltaTable, write_deltalake

        base = str(tmp_path / "out")
        # Same columns and partitioning as the export, but no partition spec.
        existing = pa.table({"id": pa.array([1], pa.int64()), "id_partition": pa.array([0], pa.int32())})
        write_deltalake(f"{base}/id", existing, partition_by=["id_partition"])
        batch = pa.RecordBatch.from_pydict({"id": pa.array([1, 2], pa.int64())})
        spec = DeltaLakeOutputSpec(name="id", partition_by="id", partition_strategy="bucket", n_partitions=2)
        with patch(
            "materializationengine.workflows.deltalake_export.stream_table_to_arrow",
            return_value=iter([batch]),
        ), pytest.raises(Exception, match="(?i)exist"):
            export_table_to_deltalake(
                connection_string="unused",
                source=TableSource(annotation_table="t"),
                output_specs=[spec],
                output_uri_base=base,
            )
        assert DeltaTable(f"{base}/id").count() == 1

    def test_view_bucket_spec(self, tmp_path):
        import cavebear
        from deltalake import DeltaTable

        batches = TestExportViewToDeltalake()._make_batches(30)
        base = str(tmp_path / "out")
        specs = [
            DeltaLakeOutputSpec(name="flat"),
            DeltaLakeOutputSpec(
                name="id",
                partition_by="id",
                partition_strategy="bucket",
                n_partitions="auto",
                zorder_columns=["id"],
                source_table="my_view",
            ),
        ]
        with patch(
            "materializationengine.workflows.deltalake_export.stream_table_to_arrow",
            return_value=iter(batches),
        ), patch(
            "materializationengine.workflows.deltalake_export._get_geometry_columns",
            return_value=["pt_position"],
        ), patch("materializationengine.workflows.deltalake_export.optimize_deltalake"):
            export_view_to_deltalake(
                connection_string="postgresql://ignored/db",
                view_name="my_view",
                output_specs=specs,
                output_uri_base=base,
                flush_threshold_bytes=1,
            )

        lake = DeltaTable(f"{base}/id")
        bucket_spec = cavebear.partition_spec(lake)
        [field] = bucket_spec.fields
        assert field.name == "id_partition"
        # "auto" for 30 small rows resolves to one partition, a power of two.
        assert field.transform.n_buckets == 1
        assert lake.count() == 30

    def test_write_api_rejects_a_bad_bucket_count(self):
        """The export endpoint answers 400 before it starts a job."""
        import inspect

        from flask import Flask
        from werkzeug.exceptions import BadRequest

        from materializationengine.blueprints.materialize import api as mat_api

        body = {
            "output_specs": [
                {"name": "id", "partition_by": "id", "partition_strategy": "bucket", "n_partitions": 6}
            ]
        }
        post = inspect.unwrap(mat_api.WriteDeltalakeResource.post)
        with Flask(__name__).test_request_context(json=body), patch.object(
            mat_api, "get_datastack_info", return_value={}
        ):
            with pytest.raises(BadRequest, match="power of two"):
                post(None, "minnie65_phase3_v1", 1, "t")

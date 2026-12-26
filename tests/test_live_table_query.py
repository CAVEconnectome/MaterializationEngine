"""LiveTableQuery (POST /datastack/<ds>/query) and the snapshot it is built on.

Runs after TestCreateFrozenVersion, which builds test_aligned_volume__mat1 from the production
table test_synapse_table. A fake chunkedgraph either keeps every root as it is, or merges two
of the version's roots into a new one after the version.
"""

import datetime
import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import sqlalchemy as sa

DATASTACK, TABLE = "test_aligned_volume", "test_synapse_table"
MERGED = 864691135999999999


class IdentityCG:
    """Roots never change."""

    def __init__(self, df=None):
        self.calls = []

    def is_latest_roots(self, root_ids, timestamp=None):
        self.calls.append(("is_latest_roots", len(root_ids)))
        return np.ones(len(root_ids), dtype=bool)

    def get_roots(self, svids, timestamp=None):
        self.calls.append(("get_roots", len(svids)))
        assert len(svids) == 0
        return np.empty(0, dtype=np.int64)

    def get_past_ids(self, root_ids, timestamp_past=None, timestamp_future=None):
        return {"past_id_map": {int(r): np.array([r]) for r in root_ids}, "future_id_map": {}}


class MergeCG(IdentityCG):
    """After the version, the roots in `merged` became MERGED."""

    def __init__(self, sv_to_root, merged):
        super().__init__()
        self.sv_to_root, self.merged = sv_to_root, set(merged)

    def is_latest_roots(self, root_ids, timestamp=None):
        self.calls.append(("is_latest_roots", len(root_ids)))
        return np.array([r == MERGED or r not in self.merged for r in root_ids], dtype=bool)

    def get_roots(self, svids, timestamp=None):
        self.calls.append(("get_roots", len(svids)))
        return np.array([MERGED if self.sv_to_root[int(s)] in self.merged else self.sv_to_root[int(s)]
                         for s in svids], dtype=np.int64)

    def get_past_ids(self, root_ids, timestamp_past=None, timestamp_future=None):
        return {"past_id_map": {int(r): np.array(sorted(self.merged) if r == MERGED else [r])
                                for r in root_ids}, "future_id_map": {}}


@pytest.fixture
def api(test_app, monkeypatch, mat_metadata):
    import middle_auth_client.decorators as auth
    import importlib

    from materializationengine.blueprints.client import api2

    monkeypatch.setattr(auth, "AUTH_DISABLED", True)
    info = lambda name: (DATASTACK, "test_pcg")  # noqa: E731
    modules = []
    for name in ("api2", "common", "datastack", "live_common", "live_snapshot"):
        try:
            modules.append(importlib.import_module(f"materializationengine.blueprints.client.{name}"))
        except ImportError:
            pass
    for module in modules:
        if hasattr(module, "get_relevant_datastack_info"):
            monkeypatch.setattr(module, "get_relevant_datastack_info", info)

    # the version the frozen-database tests made, made available as the workflow would
    # (the frozen-database tests leave materializedmetadata empty, which would make every live
    # query read production alone)
    engine = sa.create_engine(mat_metadata["sql_uri"])
    with engine.begin() as conn:
        old_ts = conn.execute(sa.text("SELECT time_stamp FROM analysisversion WHERE version = 1")).scalar()
        # the version's timestamp is taken at collection, before the session's rows are inserted,
        # yet the version holds them: move it after them so the version and production agree
        version_ts = conn.execute(sa.text(
            "UPDATE analysisversion SET valid = true, status = 'AVAILABLE', "
            "time_stamp = (SELECT max(last_modified) FROM annotation_table_metadata) + interval '1 second' "
            "WHERE version = 1 RETURNING time_stamp")).scalar()
    frozen_engine = sa.create_engine(f"{mat_metadata['sql_uri'].rsplit('/', 1)[0]}/{DATASTACK}__mat1")
    with frozen_engine.begin() as conn:
        conn.execute(sa.text(
            "INSERT INTO materializedmetadata (schema, table_name, row_count, materialized_timestamp, "
            "segmentation_source, is_merged) SELECT 'synapse', :t, count(*), :ts, 'test_pcg', true "
            f"FROM {TABLE}"), t=TABLE, ts=version_ts)

    client = test_app.application.test_client()
    client.version_ts = version_ts.replace(tzinfo=datetime.timezone.utc)

    def use_cg(cg):
        monkeypatch.setattr(api2.chunkedgraph_cache, "get_client", lambda pcg: cg)
        return cg

    client.use_cg = use_cg
    yield client
    with engine.begin() as conn:
        conn.execute(sa.text("UPDATE analysisversion SET time_stamp = :ts WHERE version = 1"), ts=old_ts)
    engine.dispose()
    with frozen_engine.begin() as conn:
        conn.execute(sa.text("DELETE FROM materializedmetadata WHERE table_name = :t"), t=TABLE)
    frozen_engine.dispose()


def live(api, payload, status=200):
    r = api.post(f"/materialize/api/v3/datastack/{DATASTACK}/query",
                 query_string={"return_pyarrow": "True", "arrow_format": "True", "split_positions": "True",
                               "direct_sql_pandas": "True"},
                 data=json.dumps({"table": TABLE, **payload}, default=str),
                 headers={"Content-Type": "application/json"})
    assert r.status_code == status, r.get_data()[:800]
    with pa.ipc.open_stream(r.get_data()) as reader:
        return reader.read_all().to_pandas(), r.headers.get_all("Warning")


def frozen(api):
    r = api.post(f"/materialize/api/v3/datastack/{DATASTACK}/version/1/table/{TABLE}/query",
                 query_string={"return_pyarrow": "True", "arrow_format": "True", "split_positions": "True",
                               "direct_sql_pandas": "True"},
                 data="{}", headers={"Content-Type": "application/json"})
    assert r.status_code == 200, r.get_data()[:800]
    with pa.ipc.open_stream(r.get_data()) as reader:
        return reader.read_all().to_pandas()


class TestLiveTableQuery:
    def test_unchanged_roots_give_the_version(self, api):
        cg = api.use_cg(IdentityCG())
        after = api.version_ts + datetime.timedelta(minutes=1)
        df, warnings = live(api, {"timestamp": after})
        want = frozen(api)
        cols = [c for c in want.columns if c in df.columns]
        assert set(want.columns) - set(df.columns) <= {"created", "deleted", "superceded_id", "valid"}
        pd.testing.assert_frame_equal(df[cols].sort_values("id").reset_index(drop=True),
                                      want[cols].sort_values("id").reset_index(drop=True), check_dtype=False)
        # one batched lookup for the whole query
        assert [c[0] for c in cg.calls] == ["is_latest_roots", "get_roots"]

    def test_merged_root_filter_finds_both_ancestors(self, api):
        want = frozen(api)
        sv_to_root = {}
        for side in ("pre", "post"):
            sv_to_root.update(zip(want[f"{side}_pt_supervoxel_id"], want[f"{side}_pt_root_id"]))
        merged = want["post_pt_root_id"].unique()[:2].tolist()
        api.use_cg(MergeCG(sv_to_root, merged))
        after = api.version_ts + datetime.timedelta(minutes=1)
        df, _ = live(api, {"timestamp": after, "filter_in_dict": {TABLE: {"post_pt_root_id": [MERGED]}}})
        assert sorted(df["id"]) == sorted(want[want["post_pt_root_id"].isin(merged)]["id"])
        assert set(df["post_pt_root_id"]) == {MERGED}

    def test_before_the_rows_were_made_there_are_none(self, api, mat_metadata):
        # goes back from the version through production's changes, which remove every row
        cg = api.use_cg(IdentityCG())
        engine = sa.create_engine(mat_metadata["sql_uri"])
        with engine.connect() as conn:
            first = conn.execute(sa.text(f"SELECT min(created) FROM {TABLE}")).scalar()
        engine.dispose()
        before = first.replace(tzinfo=datetime.timezone.utc) - datetime.timedelta(minutes=1)
        df, _ = live(api, {"timestamp": before})
        assert len(df) == 0
        # the version's rows and production's changes rerooted in one lookup
        assert [c[0] for c in cg.calls] == ["is_latest_roots", "get_roots"]

    def test_select_columns_drop_the_rest(self, api):
        api.use_cg(IdentityCG())
        after = api.version_ts + datetime.timedelta(minutes=1)
        df, _ = live(api, {"timestamp": after, "select_columns": {TABLE: ["id", "post_pt_root_id"]}})
        assert list(df.columns) == ["id", "post_pt_root_id"]

    def test_limit_warns(self, api):
        api.use_cg(IdentityCG())
        after = api.version_ts + datetime.timedelta(minutes=1)
        df, warnings = live(api, {"timestamp": after, "limit": 1})
        assert len(df) == 1
        assert any("equal or more         than limit of 1" in w for w in warnings)


class TestSnapshot:
    def test_max_rows_raises_rather_than_truncating(self, api, test_app):
        from materializationengine.blueprints.client.live_snapshot import SnapshotTooLarge, snapshot_table_at

        after = api.version_ts + datetime.timedelta(minutes=1)
        with test_app.application.app_context():
            with pytest.raises(SnapshotTooLarge):
                snapshot_table_at(DATASTACK, {"table": TABLE, "timestamp": after}, max_rows=1,
                                  cg_client=IdentityCG(), direct_sql_pandas=True)
            snap = snapshot_table_at(DATASTACK, {"table": TABLE, "timestamp": after}, max_rows=100,
                                     cg_client=IdentityCG(), direct_sql_pandas=True)
        assert len(snap.df) == len(frozen(api))
        assert snap.live_version.version == 1

    def test_frozen_source_contract(self, api, test_app):
        """What any FrozenSource returns for a version's table: every row, the id column named,
        positions split into _x/_y/_z."""
        from materializationengine.blueprints.client.live_common import resolve_live_version
        from materializationengine.blueprints.client.live_snapshot import PostgresFrozenSource

        after = api.version_ts + datetime.timedelta(minutes=1)
        user_data = {"table": TABLE, "timestamp": after, "desired_resolution": [4, 4, 40], "limit": 100}
        with test_app.application.app_context():
            lv = resolve_live_version(DATASTACK, user_data)
            df, names = PostgresFrozenSource(direct_sql_pandas=True).frozen_table(lv, user_data)
        want = frozen(api)
        assert sorted(df[names[TABLE]["id"]]) == sorted(want["id"])
        assert {"post_pt_position_x", "post_pt_position_y", "post_pt_position_z"} <= set(df.columns)
        assert "post_pt_supervoxel_id" in df.columns


class TestUpdateRootidsMany:
    def test_frames_share_one_lookup_and_keep_their_own_maps(self):
        from materializationengine.blueprints.client.new_query import RerootFrame, update_rootids_many

        # (supervoxel 1 means "not looked up yet")
        a = pd.DataFrame({"pt_supervoxel_id": [101, 102], "pt_root_id": [10, 20]})
        b = pd.DataFrame({"pt_supervoxel_id": [103, 101], "pt_root_id": [30, 10]})
        cg = MergeCG({101: 10, 102: 20, 103: 30}, [10, 30])
        (a2, wa), (none, wn), (b2, wb) = update_rootids_many(
            [RerootFrame(a, {20: 21}), RerootFrame(None), RerootFrame(b)], datetime.datetime.now(), cg)
        assert [c[0] for c in cg.calls] == ["is_latest_roots", "get_roots"]
        assert list(a2["pt_root_id"]) == [MERGED, 21] and none is None
        assert list(b2["pt_root_id"]) == [MERGED, MERGED]

    def test_missing_lookups_are_per_frame(self):
        from werkzeug.exceptions import NotAcceptable

        from materializationengine.blueprints.client.new_query import RerootFrame, update_rootids_many

        cg = IdentityCG()
        df = pd.DataFrame({"pt_supervoxel_id": [1, 5], "pt_root_id": [0, 50]})
        (got, warnings), = update_rootids_many([RerootFrame(df.copy(), None, True)], None, cg)
        assert list(got["pt_root_id"]) == [50] and "supervoxel lookups" in warnings[0]
        with pytest.raises(NotAcceptable):
            update_rootids_many([RerootFrame(df.copy(), None, False)], None, cg)

    def test_no_frames_no_lookup(self):
        from materializationengine.blueprints.client.new_query import RerootFrame, update_rootids_many

        cg = IdentityCG()
        assert update_rootids_many([RerootFrame(None)], None, cg) == [(None, [])]
        assert cg.calls == []

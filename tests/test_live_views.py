"""LiveViewQuery (POST /datastack/<ds>/views/<view>/query), the reroot path.

Two scratch databases stand in for a datastack: its production database and its frozen
version 1, each with a synapse table split from its segmentation table, a tag table, and the
same views over them. A fake chunkedgraph moves root ids between the version and the query
timestamp: roots A and B merge into C, and root D splits into E and F.
"""

import datetime
import json
import uuid

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import sqlalchemy as sa
from dynamicannotationdb import DynamicAnnotationInterface
from dynamicannotationdb.models import AnalysisVersion, AnalysisView
from sqlalchemy.engine.url import make_url

PCG = "test_pcg"
V1 = datetime.datetime(2026, 6, 1)  # the version's timestamp (naive UTC, as stored)
T = datetime.datetime(2026, 9, 1, tzinfo=datetime.timezone.utc)  # the query's

A, B, C, D, E, F, G = (864691135000000000 + i for i in range(1, 8))
# supervoxel -> root at the version, and at T
AT_V1 = {11: A, 12: A, 21: B, 41: D, 42: D, 71: G}
AT_T = {11: C, 12: C, 21: C, 41: E, 42: F, 71: G}
# synapse id -> (post supervoxel, size); every synapse's pre side is on G
SYNAPSES = {1: (11, 10.0), 2: (12, 20.0), 3: (21, 30.0), 4: (41, 40.0), 5: (42, 50.0)}

VIEWS = {
    # root columns only passed through, beside their supervoxel columns: reroot
    "syn_tagged": f"""
        SELECT s.id, s.size, s.ctr_pt_position, seg.pre_pt_supervoxel_id, seg.pre_pt_root_id,
               seg.post_pt_supervoxel_id, seg.post_pt_root_id, t.tag
        FROM syn s JOIN syn__{PCG} seg ON s.id = seg.id LEFT JOIN syn_tag t ON t.target_id = s.id""",
    # groups by root: recompute
    "syn_in_degree": f"""
        SELECT seg.post_pt_root_id AS root_id, count(*) AS n
        FROM syn s JOIN syn__{PCG} seg ON s.id = seg.id GROUP BY seg.post_pt_root_id""",
    # reroot-safe, but production's definition differs from version 1's (below)
    "syn_big": f"""
        SELECT s.id, seg.post_pt_supervoxel_id, seg.post_pt_root_id
        FROM syn s JOIN syn__{PCG} seg ON s.id = seg.id WHERE s.size > 25""",
    "syn_not_live": f"SELECT s.id FROM syn s",
}
FROZEN_DIFFERENT = {"syn_big": VIEWS["syn_big"].replace("> 25", "> 15")}
LIVE_COMPATIBLE = {"syn_tagged": True, "syn_in_degree": True, "syn_big": True, "syn_not_live": False}


def _fill(engine, datastack, views):
    with engine.begin() as conn:
        conn.execute("CREATE EXTENSION IF NOT EXISTS postgis")
        conn.execute("CREATE TABLE syn (id bigint PRIMARY KEY, created timestamp, deleted timestamp, "
                     "superceded_id bigint, valid boolean, ctr_pt_position geometry(PointZ), size float)")
        conn.execute(f"CREATE TABLE syn__{PCG} (id bigint PRIMARY KEY, pre_pt_supervoxel_id bigint, "
                     "pre_pt_root_id bigint, post_pt_supervoxel_id bigint, post_pt_root_id bigint)")
        conn.execute("CREATE TABLE syn_tag (id bigint PRIMARY KEY, created timestamp, deleted timestamp, "
                     "superceded_id bigint, valid boolean, target_id bigint, tag varchar)")
        for i, (sv, size) in SYNAPSES.items():
            conn.execute(sa.text("INSERT INTO syn (id, valid, ctr_pt_position, size) "
                                 "VALUES (:i, true, ST_GeomFromText(:p, 0), :s)"),
                         i=i, p=f"POINT Z ({i} {2 * i} {3 * i})", s=size)
            conn.execute(sa.text(f"INSERT INTO syn__{PCG} VALUES (:i, 71, :g, :sv, :r)"),
                         i=i, g=G, sv=sv, r=AT_V1[sv])
            conn.execute(sa.text("INSERT INTO syn_tag (id, valid, target_id, tag) VALUES (:i, true, :i, :t)"),
                         i=i, t=f"tag{i}")
        for name, sql in views.items():
            conn.execute(f"CREATE VIEW {name} AS {sql}")
            conn.execute(sa.insert(AnalysisView.__table__).values(
                table_name=name, description=name, datastack_name=datastack, voxel_resolution_x=4,
                voxel_resolution_y=4, voxel_resolution_z=40, live_compatible=LIVE_COMPATIBLE[name]))


@pytest.fixture(scope="module")
def datastack(mat_metadata):
    """(datastack name, production engine): production and its version 1, as two databases."""
    url = make_url(mat_metadata["sql_uri"])
    base = f"{url.drivername}://{url.username}:{url.password}@{url.host}:{url.port or 5432}"
    name = f"lvtest_{uuid.uuid4().hex[:8]}"
    dbs = [name, f"{name}__mat1"]
    for db in dbs:  # creates the database with the metadata tables (analysisversion, analysisviews, ...)
        DynamicAnnotationInterface(f"{base}/postgres", db)
    prod = sa.create_engine(f"{base}/{name}")
    frozen = sa.create_engine(f"{base}/{name}__mat1")
    _fill(prod, name, VIEWS)
    _fill(frozen, name, {**VIEWS, **FROZEN_DIFFERENT})
    with prod.begin() as conn:
        conn.execute(sa.insert(AnalysisVersion.__table__).values(
            datastack=name, version=1, time_stamp=V1, valid=True, status="AVAILABLE", is_merged=False))
    yield name
    prod.dispose()
    frozen.dispose()
    admin = sa.create_engine(f"{base}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        for db in dbs:
            conn.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
    admin.dispose()


class FakeCG:
    def __init__(self):
        self.past = {C: [A, B], E: [D], F: [D], G: [G]}

    def _at(self, timestamp):
        return AT_T if timestamp > datetime.datetime(2026, 7, 1, tzinfo=datetime.timezone.utc) else AT_V1

    def is_latest_roots(self, root_ids, timestamp=None):
        return np.isin(np.asarray(root_ids, dtype=np.int64), list(set(self._at(timestamp).values())))

    def get_roots(self, svids, timestamp=None):
        at = self._at(timestamp)
        return np.array([at[int(s)] for s in svids], dtype=np.int64)

    def get_past_ids(self, root_ids, timestamp_past=None, timestamp_future=None):
        return {"past_id_map": {int(r): np.array(self.past[int(r)], dtype=np.int64) for r in root_ids},
                "future_id_map": {}}


@pytest.fixture
def api(test_app, monkeypatch, datastack):
    import middle_auth_client.decorators as auth
    from materializationengine.blueprints.client import datastack as ds_module
    from materializationengine.blueprints.client import live_common, live_snapshot, live_views

    monkeypatch.setattr(auth, "AUTH_DISABLED", True)
    info = lambda name: (datastack, PCG)  # noqa: E731
    for module in (ds_module, live_common, live_snapshot, live_views):
        monkeypatch.setattr(module, "get_relevant_datastack_info", info)
    monkeypatch.setattr(live_views.chunkedgraph_cache, "get_client", lambda pcg: FakeCG())
    # nothing changed after the version unless a test says so
    modified = {}
    monkeypatch.setattr(live_views, "tables_last_modified",
                        lambda av, tables: {t: modified.get(t, V1 - datetime.timedelta(days=1)) for t in tables})
    # these tables have no annotation metadata, so the recompute engine can't read them here
    # (tests/test_view_recompute.py runs it for real): record that a query was sent to it
    client_recomputed = []

    def fake_recompute(ds, view, user_data, args, inputs, pcg, md, live_live, counts):
        client_recomputed.append((view, live_live))
        return pd.DataFrame({"recomputed": [1]}), {view: {"recomputed": "recomputed"}}, []

    monkeypatch.setattr(live_views, "recompute_view", fake_recompute)
    for cache in (live_views.production_view_inputs, live_views.frozen_view_definitions,
                  live_views.production_view_metadata):
        cache.cache.clear()
    client = test_app.application.test_client()
    client.modified = modified
    client.recomputed = client_recomputed
    return client


def query(api, datastack, view, payload, status=200):
    body = {"timestamp": T.isoformat(), **payload}
    r = api.post(f"/materialize/api/v3/datastack/{datastack}/views/{view}/query",
                 query_string={"return_pyarrow": "True", "arrow_format": "True", "split_positions": "True",
                               "direct_sql_pandas": "True"},
                 data=json.dumps(body), headers={"Content-Type": "application/json"})
    assert r.status_code == status, r.get_data()[:800]
    if status != 200:
        return r.get_json() or {}
    with pa.ipc.open_stream(r.get_data()) as reader:
        df = reader.read_all().to_pandas()
    df.attrs["warnings"] = " ".join(r.headers.get_all("Warning"))
    return df


class TestRerootPath:
    def test_merged_root_finds_rows_of_both_ancestors(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {"filter_equal_dict": {"syn_tagged": {"post_pt_root_id": C}}})
        assert sorted(df["id"]) == [1, 2, 3]
        assert set(df["post_pt_root_id"]) == {C}
        assert set(df["tag"]) == {"tag1", "tag2", "tag3"}

    def test_split_root_finds_only_its_half(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {"filter_in_dict": {"syn_tagged": {"post_pt_root_id": [E]}}})
        assert list(df["id"]) == [4] and list(df["post_pt_root_id"]) == [E]

    def test_unfiltered_rows_are_all_rerooted(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {})
        got = dict(zip(df["id"], df["post_pt_root_id"]))
        assert got == {i: AT_T[sv] for i, (sv, _) in SYNAPSES.items()}
        assert set(df["pre_pt_root_id"]) == {G}

    def test_out_filter_and_non_root_filters(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {"filter_out_dict": {"syn_tagged": {"post_pt_root_id": [C]}},
                                                  "filter_greater_dict": {"syn_tagged": {"size": 45}}})
        assert list(df["id"]) == [5]

    def test_select_columns(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {"select_columns": ["id", "post_pt_root_id"],
                                                  "filter_equal_dict": {"syn_tagged": {"post_pt_root_id": F}}})
        assert list(df.columns) == ["id", "post_pt_root_id"] and list(df["id"]) == [5]

    def test_live_live_without_changes_reroots(self, api, datastack):
        df = query(api, datastack, "syn_tagged", {"live_live": True})
        assert len(df) == 5


class TestRouting:
    def test_root_dependent_view_is_recomputed(self, api, datastack):
        df = query(api, datastack, "syn_in_degree", {})
        assert list(df.columns) == ["recomputed"] and api.recomputed == [("syn_in_degree", True)]
        assert "GROUP BY" in df.attrs["warnings"]

    def test_redefined_view_is_recomputed(self, api, datastack):
        df = query(api, datastack, "syn_big", {})
        assert "redefined" in df.attrs["warnings"]

    def test_changed_table_is_recomputed_only_for_live_live(self, api, datastack):
        api.modified["syn_tag"] = datetime.datetime(2026, 8, 1)
        df = query(api, datastack, "syn_tagged", {})
        assert "syn_tag" in df.attrs["warnings"] and api.recomputed == [("syn_tagged", True)]
        assert len(query(api, datastack, "syn_tagged", {"live_live": False})) == 5
        assert len(api.recomputed) == 1

    def test_view_not_live_compatible(self, api, datastack):
        r = query(api, datastack, "syn_not_live", {}, status=400)
        assert "live_compatible" in r["message"]

    def test_unknown_view(self, api, datastack):
        query(api, datastack, "nope", {}, status=404)

    def test_filters_must_name_the_view(self, api, datastack):
        r = query(api, datastack, "syn_tagged", {"filter_equal_dict": {"syn": {"id": 1}}}, status=400)
        assert "keyed by the view" in r["message"]


class TestApplyFilters:
    def test_out_filter_uses_its_own_values(self):
        # it used to read filter_in_dict's values for filter_out_dict
        from materializationengine.blueprints.client.live_common import apply_filters

        df = pd.DataFrame({"a": [1, 2, 3]})
        names = {"t": {"a": "a"}}
        got = apply_filters(df, {"filter_in_dict": {"t": {"a": [1, 2]}}, "filter_out_dict": {"t": {"a": [2]}}}, names)
        assert list(got["a"]) == [1]
        assert list(apply_filters(df, {"filter_out_dict": {"t": {"a": [3]}}}, names)["a"]) == [1, 2]
        assert list(apply_filters(df, {"filter_less_equal_dict": {"t": {"a": 2}}}, names)["a"]) == [1, 2]

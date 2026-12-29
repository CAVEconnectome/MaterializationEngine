"""Views recomputed at a timestamp (view_recompute): the pure pieces, then LiveViewQuery end to
end on the frozen test datastack (after TestCreateFrozenVersion, like test_live_table_query).
"""

import datetime
import json

import pandas as pd
import pyarrow as pa
import pytest
import sqlalchemy as sa

from tests.test_live_table_query import MERGED, IdentityCG, MergeCG, api, frozen  # noqa: F401

DATASTACK, TABLE, PCG = "test_aligned_volume", "test_synapse_table", "test_pcg"
VIEWS = {
    # groups by root: has to be recomputed
    "rc_in_degree": f"""SELECT seg.post_pt_root_id, count(*) AS n
        FROM {TABLE} s JOIN {TABLE}__{PCG} seg ON s.id = seg.id GROUP BY seg.post_pt_root_id""",
    # orig_root_id has no supervoxel column of its own: recomputed too
    "rc_orig": f"""SELECT s.id, s.post_pt_position, seg.post_pt_supervoxel_id, seg.post_pt_root_id,
               seg.post_pt_root_id AS orig_root_id
        FROM {TABLE} s JOIN {TABLE}__{PCG} seg ON s.id = seg.id""",
    # the tags are found by the synapses' ids
    "rc_tagged": f"""SELECT s.id, seg.post_pt_root_id, t.tag, seg.post_pt_root_id AS orig_root_id
        FROM {TABLE} s JOIN {TABLE}__{PCG} seg ON s.id = seg.id LEFT JOIN rc_tags t ON t.target_id = s.id""",
}
TAGS = {1: "one", 2: "two", 3: "three", 4: "four"}  # synapse id -> its tag


class TestPure:
    def test_lake_frame_fills_crud_columns_at_the_timestamp(self):
        from materializationengine.blueprints.client.view_recompute import lake_frame

        types = {"id": "bigint", "valid": "boolean", "deleted": "timestamp without time zone", "x": "bigint"}
        got = lake_frame(pd.DataFrame({"id": [1], "x": [2]}), types)
        assert list(got.columns) == ["id", "valid", "deleted", "x"]
        assert got["valid"].tolist() == [True] and got["deleted"].isna().all()
        assert len(lake_frame(None, {"id": "bigint", "pt_root_id": "bigint"})) == 0

    @pytest.mark.parametrize("rows", [0, 2])
    def test_a_column_without_values_keeps_its_postgres_type(self, rows):
        import duckdb

        from materializationengine.blueprints.client.view_recompute import lake_frame

        types = {"id": "bigint", "b": "boolean", "s": "character varying", "f": "double precision",
                 "d": "timestamp without time zone"}
        df = pd.DataFrame({"id": range(rows), **{c: [None] * rows for c in "bsfd"}})
        con = duckdb.connect()
        con.register("t", lake_frame(df, types))
        got = con.execute("SELECT coalesce(b, false), coalesce(s, 'x'), coalesce(f, 1.5), d IS NULL FROM t").fetchall()
        assert got == [(False, "x", 1.5, True)] * rows

    def test_run_view_sql(self):
        from materializationengine.blueprints.client.lake_views import lake_sql
        from materializationengine.blueprints.client.view_recompute import lake_frame, run_view_sql

        defs = {"deg": "SELECT t.pt_root_id, count(*) AS n FROM t GROUP BY t.pt_root_id"}
        lakes = {"t": ["id", "pt_supervoxel_id", "pt_root_id"]}
        view = lake_sql("deg", defs, lakes, PCG, set())
        df = run_view_sql(view, {"t": lake_frame(pd.DataFrame(
            {"id": [1, 2, 3], "pt_supervoxel_id": [5, 6, 7], "pt_root_id": [10, 10, 20]}), {c: "bigint" for c in lakes["t"]})})
        assert dict(zip(df["pt_root_id"], df["n"])) == {10: 2, 20: 1}

    def test_finish_filters_scales_selects_and_limits(self):
        from materializationengine.blueprints.client.view_recompute import finish_view_frame

        df = pd.DataFrame({"id": [1, 2, 3], "pt_position_x": [1, 5, 9], "pt_position_y": [1, 5, 9],
                           "pt_position_z": [1, 5, 9], "tag": ["a", "bb", "b"]})
        user = {"filter_spatial_dict": {"v": {"pt_position": [[0, 0, 0], [5, 5, 5]]}},
                "filter_regex_dict": {"v": {"tag": "^b"}}, "desired_resolution": [2, 2, 20],
                "select_columns": ["id", "pt_position"]}
        out, names, warnings = finish_view_frame(df, "v", user, {"pt_position"}, [4, 4, 40], 10)
        assert out["id"].tolist() == [2] and out["pt_position_x"].tolist() == [10]
        assert list(out.columns) == ["id", "pt_position_x", "pt_position_y", "pt_position_z"]
        assert names == {"v": {"id": "id", "pt_position": "pt_position"}} and not warnings
        out, _, warnings = finish_view_frame(df, "v", {"offset": 1}, set(), None, 1)
        assert out["id"].tolist() == [2] and "more than 1" in warnings[0]
        with pytest.raises(KeyError):
            finish_view_frame(df, "v", {"filter_equal_dict": {"v": {"nope": 1}}}, set(), None, 10)


@pytest.fixture
def tags(mat_metadata, database_uri, aligned_volume_name, setup_postgis_database):
    """rc_tags, a reference table on the synapses, in production and in version 1."""
    from dynamicannotationdb import DynamicAnnotationInterface

    interface = DynamicAnnotationInterface(database_uri, aligned_volume_name)
    interface.annotation.create_table(
        "rc_tags", "reference_tag", "tags", "foo@bar.com", voxel_resolution_x=4, voxel_resolution_y=4,
        voxel_resolution_z=40, table_metadata={"reference_table": TABLE, "track_target_id_updates": False})
    interface.annotation.insert_annotations(
        "rc_tags", [{"target_id": i, "tag": t} for i, t in TAGS.items()])
    prod = sa.create_engine(mat_metadata["sql_uri"])
    mat = sa.create_engine(f"{mat_metadata['sql_uri'].rsplit('/', 1)[0]}/{DATASTACK}__mat1")
    with prod.connect() as conn:
        rows = [dict(r) for r in conn.execute("SELECT id, created, valid, target_id, tag FROM rc_tags")]
    with mat.begin() as conn:
        conn.execute("CREATE TABLE rc_tags (id bigint PRIMARY KEY, created timestamp, deleted timestamp, "
                     "superceded_id bigint, valid boolean, target_id bigint, tag varchar)")
        conn.execute(sa.text("INSERT INTO rc_tags (id, created, valid, target_id, tag) "
                             "VALUES (:id, :created, :valid, :target_id, :tag)"), rows)
        conn.execute(sa.text("INSERT INTO materializedmetadata (schema, table_name, row_count, "
                             "materialized_timestamp) VALUES ('reference_tag', 'rc_tags', 4, now())"))
    yield prod
    # the suite keeps one app context open throughout, so the teardown that closes a request's
    # sessions never ran: theirs still hold locks on the table
    from materializationengine.database import dynamic_annotation_cache

    for db in (DATASTACK, f"{DATASTACK}__mat1"):
        dynamic_annotation_cache.get_db(db).database.close_session()
    with prod.begin() as conn:
        conn.execute("SET LOCAL lock_timeout = '10s'")
        conn.execute("DROP TABLE rc_tags CASCADE")
        conn.execute("DELETE FROM annotation_table_metadata WHERE table_name = 'rc_tags'")
    with mat.begin() as conn:
        conn.execute("SET LOCAL lock_timeout = '10s'")
        conn.execute("DROP TABLE rc_tags")
        conn.execute("DELETE FROM materializedmetadata WHERE table_name = 'rc_tags'")
    prod.dispose()
    mat.dispose()


@pytest.fixture
def views(tags, api, monkeypatch, mat_metadata, test_app):  # noqa: F811
    from materializationengine.blueprints.client import live_views

    monkeypatch.setattr(live_views, "get_relevant_datastack_info", lambda name: (DATASTACK, PCG))
    for cache in (live_views.production_view_inputs, live_views.frozen_view_definitions,
                  live_views.production_view_metadata):
        cache.cache.clear()
    res = [mat_metadata[f"voxel_resolution_{a}"] for a in "xyz"]
    engine = sa.create_engine(mat_metadata["sql_uri"])
    with engine.begin() as conn:
        for name, sql in VIEWS.items():
            conn.execute(f"CREATE VIEW {name} AS {sql}")
            conn.execute(sa.text(
                "INSERT INTO analysisviews (table_name, description, datastack_name, voxel_resolution_x, "
                "voxel_resolution_y, voxel_resolution_z, live_compatible) VALUES (:n, :n, :d, :x, :y, :z, true)"),
                n=name, d=DATASTACK, x=res[0], y=res[1], z=res[2])
    api.prod = engine
    yield api
    with engine.begin() as conn:
        for name in VIEWS:
            conn.execute(f"DROP VIEW IF EXISTS {name}")
            conn.execute(sa.text("DELETE FROM analysisviews WHERE table_name = :n"), n=name)
    engine.dispose()
    test_app.application.config.pop("VIEW_LIVE_FULL_FETCH_MAX_ROWS", None)


def read_sql(engine, sql):
    # (this pandas can't read through SQLAlchemy 1.3 engines)
    with engine.connect() as conn:
        result = conn.execute(sa.text(sql))
        return pd.DataFrame(result.fetchall(), columns=list(result.keys()))


def query(api, view, payload, status=200, **params):
    r = api.post(f"/materialize/api/v3/datastack/{DATASTACK}/views/{view}/query",
                 query_string={"return_pyarrow": "True", "arrow_format": "True", "split_positions": "True",
                               "direct_sql_pandas": "True", **params},
                 data=json.dumps(payload, default=str), headers={"Content-Type": "application/json"})
    assert r.status_code == status, r.get_data()[:800]
    if status != 200 or "explain" in params:
        return r.get_json()
    with pa.ipc.open_stream(r.get_data()) as reader:
        df = reader.read_all().to_pandas()
    df.attrs["warnings"] = " ".join(r.headers.get_all("Warning"))
    return df


class TestViewRecompute:
    def after(self, api):
        return api.version_ts + datetime.timedelta(minutes=1)

    def test_unchanged_roots_match_postgres(self, views):
        views.use_cg(IdentityCG())
        df = query(views, "rc_in_degree", {"timestamp": self.after(views)})
        assert "recomputed" in df.attrs["warnings"]
        want = read_sql(views.prod, "SELECT * FROM rc_in_degree")
        assert dict(zip(df["post_pt_root_id"], df["n"])) == dict(zip(want["post_pt_root_id"], want["n"]))

        df = query(views, "rc_orig", {"timestamp": self.after(views)}).sort_values("id")
        want = read_sql(views.prod, "SELECT id, ST_X(post_pt_position) AS x, ST_Y(post_pt_position) AS y, "
                           "ST_Z(post_pt_position) AS z, post_pt_root_id, orig_root_id FROM rc_orig ORDER BY id")
        assert df["id"].tolist() == want["id"].tolist()
        assert df["post_pt_position_x"].tolist() == want["x"].astype(int).tolist()
        assert df["post_pt_position_z"].tolist() == want["z"].astype(int).tolist()
        assert df["orig_root_id"].tolist() == want["orig_root_id"].tolist()

    def test_merged_roots_are_counted_together(self, views):
        want = frozen(views)
        sv_to_root = {}
        for side in ("pre", "post"):
            sv_to_root.update(zip(want[f"{side}_pt_supervoxel_id"], want[f"{side}_pt_root_id"]))
        merged = want["post_pt_root_id"].unique()[:2].tolist()
        views.use_cg(MergeCG(sv_to_root, merged))
        df = query(views, "rc_in_degree", {"timestamp": self.after(views)})
        got = dict(zip(df["post_pt_root_id"], df["n"]))
        assert got[MERGED] == int(want["post_pt_root_id"].isin(merged).sum())
        assert not set(merged) & set(got)

        df = query(views, "rc_orig", {"timestamp": self.after(views),
                                      "filter_equal_dict": {"rc_orig": {"orig_root_id": MERGED}}})
        assert sorted(df["id"]) == sorted(want[want["post_pt_root_id"].isin(merged)]["id"])

    def test_live_live_goes_back_through_production_changes(self, views):
        views.use_cg(IdentityCG())
        first = views.prod.execute(sa.text(f"SELECT min(created) FROM {TABLE}")).scalar()
        before = first.replace(tzinfo=datetime.timezone.utc) - datetime.timedelta(minutes=1)
        assert len(query(views, "rc_in_degree", {"timestamp": before})) == 0
        # live only: the version's rows, rerooted
        df = query(views, "rc_in_degree", {"timestamp": before, "live_live": False})
        assert df["n"].sum() == len(frozen(views))

    def test_too_large_table_is_refused_and_says_what_would_help(self, views, test_app):
        views.use_cg(IdentityCG())
        test_app.application.config["VIEW_LIVE_FULL_FETCH_MAX_ROWS"] = 2
        r = query(views, "rc_in_degree", {"timestamp": self.after(views)}, status=400)
        assert f"{TABLE} has 4 rows, more than the 2" in r["message"]
        assert "one of: post_pt_root_id" in r["message"]

    def one_root(self, views):
        """A root with two of the four synapses, and their ids."""
        roots = frozen(views).groupby("post_pt_root_id")["id"].apply(list)
        root = next(r for r, ids in roots.items() if len(ids) == 2)
        return int(root), sorted(int(i) for i in roots[root])

    def test_a_root_filter_reads_only_its_rows_of_large_tables(self, views, test_app):
        root, ids = self.one_root(views)
        views.use_cg(IdentityCG())
        test_app.application.config["VIEW_LIVE_FULL_FETCH_MAX_ROWS"] = 2  # both tables have 4
        where = {"timestamp": self.after(views), "filter_equal_dict": {"rc_tagged": {"post_pt_root_id": root}}}
        df = query(views, "rc_tagged", where)
        assert dict(zip(df["id"], df["tag"])) == {i: TAGS[i] for i in ids}

        plan = query(views, "rc_tagged", where, explain="True")
        assert plan["path"] == "recompute" and "orig_root_id" in plan["reason"] and "refused" not in plan
        assert plan["tables"] == [
            {"table": TABLE, "how": "filtered", "rows_in_version": 4,
             "filters": [{"post_pt_root_id": [{"n_values": 1, "values": [root]}]}]},
            {"table": "rc_tags", "how": "filtered", "rows_in_version": 4,
             "filters": [{"target_id": [{"keys_of": f"{TABLE}.id"}]}]}]

    def test_a_merged_root_is_followed_back_to_the_version(self, views, test_app):
        # the filter reaches the table as the roots MERGED was made of
        want = frozen(views)
        sv_to_root = {}
        for side in ("pre", "post"):
            sv_to_root.update(zip(want[f"{side}_pt_supervoxel_id"], want[f"{side}_pt_root_id"]))
        merged = want["post_pt_root_id"].unique()[:2].tolist()
        n = int(want["post_pt_root_id"].isin(merged).sum())
        views.use_cg(MergeCG(sv_to_root, merged))
        test_app.application.config["VIEW_LIVE_FULL_FETCH_MAX_ROWS"] = 3
        assert n <= 3 < len(want)
        df = query(views, "rc_in_degree", {"timestamp": self.after(views),
                                           "filter_in_dict": {"rc_in_degree": {"post_pt_root_id": [MERGED]}}})
        assert df["post_pt_root_id"].tolist() == [MERGED] and df["n"].tolist() == [n]

    def test_tags_changed_after_the_version_are_followed(self, views, tags, test_app):
        root, ids = self.one_root(views)
        views.use_cg(IdentityCG())
        test_app.application.config["VIEW_LIVE_FULL_FETCH_MAX_ROWS"] = 3
        later = (views.version_ts + datetime.timedelta(seconds=10)).replace(tzinfo=None)
        with tags.begin() as conn:
            conn.execute(sa.text("UPDATE rc_tags SET deleted = :t, valid = false WHERE target_id = :i"),
                         t=later, i=ids[0])
            conn.execute(sa.text("INSERT INTO rc_tags (id, created, valid, target_id, tag) "
                                 "VALUES (100, :t, true, :i, 'new')"), t=later, i=ids[0])
            conn.execute(sa.text("UPDATE annotation_table_metadata SET last_modified = :t "
                                 "WHERE table_name = 'rc_tags'"), t=later)
        where = {"timestamp": self.after(views), "filter_equal_dict": {"rc_tagged": {"post_pt_root_id": root}}}
        df = query(views, "rc_tagged", where)
        assert dict(zip(df["id"], df["tag"])) == {ids[0]: "new", ids[1]: TAGS[ids[1]]}
        df = query(views, "rc_tagged", {**where, "live_live": False})
        assert dict(zip(df["id"], df["tag"])) == {i: TAGS[i] for i in ids}

    @pytest.mark.parametrize("max_rows", [3, 100])  # read by the filter, or whole
    def test_a_root_that_is_no_longer_one_is_refused(self, views, test_app, max_rows):
        want = frozen(views)
        sv_to_root = {}
        for side in ("pre", "post"):
            sv_to_root.update(zip(want[f"{side}_pt_supervoxel_id"], want[f"{side}_pt_root_id"]))
        merged = want["post_pt_root_id"].unique()[:2].tolist()
        views.use_cg(MergeCG(sv_to_root, merged))
        test_app.application.config["VIEW_LIVE_FULL_FETCH_MAX_ROWS"] = max_rows
        old = {"timestamp": self.after(views), "filter_equal_dict": {"rc_in_degree": {"post_pt_root_id": merged[0]}}}
        assert str(merged[0]) in query(views, "rc_in_degree", old, status=400)["message"]
        df = query(views, "rc_in_degree", old, allow_invalid_root_ids="True")
        assert len(df) == 0 and str(merged[0]) in df.attrs["warnings"]
        # the valid roots of an in filter still count
        both = {"timestamp": self.after(views),
                "filter_in_dict": {"rc_in_degree": {"post_pt_root_id": [merged[0], MERGED]}}}
        df = query(views, "rc_in_degree", both, allow_invalid_root_ids="True")
        assert df["post_pt_root_id"].tolist() == [MERGED] and str(merged[0]) in df.attrs["warnings"]

    def test_unknown_column_is_refused(self, views):
        views.use_cg(IdentityCG())
        r = query(views, "rc_orig", {"timestamp": self.after(views), "select_columns": ["nope"]}, status=400)
        assert "nope" in r["message"]

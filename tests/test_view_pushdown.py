"""view_pushdown: which rows of each table a recomputed view reads. The plans for minnie's real
views, and the property the whole thing rests on: reading only what the plan asks for gives
exactly what reading everything gives. No database."""

import os
import random

import pandas as pd
import pytest

from materializationengine.blueprints.client import lake_views as lv
from materializationengine.blueprints.client import view_pushdown as vp
from materializationengine.blueprints.client.live_common import apply_filters
from materializationengine.blueprints.client.view_recompute import (
    TableTooLarge,
    fetch_lake,
    lake_frame,
    run_view_sql,
)
from tests.test_view_live_analysis import DEFS, EXPECTED, LAKES, PCG, POINTS

BIG = ("synapses_pni_2", "synapse_target_predictions_ssa", "synapse_target_predictions_ssa_v2")
ROWS = {t: 300_000_000 if t in BIG else 100_000 for t in LAKES}
MAX = 1_000_000
CASES = int(os.environ.get("PUSHDOWN_CASES", 20))  # random cases for each view


def plan(view, column, value=5, defs=DEFS, lakes=LAKES, rows=ROWS, points=POINTS):
    user = {"filter_equal_dict": {view: {column: value}}} if column else {}
    fetches = vp.plan_view(view, defs, lakes, PCG, points, user, rows, MAX).fetches
    return {f.table: f for f in fetches}


class TestMinniePlans:
    def test_connections_with_nuclei(self):
        got = plan("connections_with_nuclei", "pre_pt_root_id")
        assert got["synapses_pni_2"].filters == [{"pre_pt_root_id": [vp.Values((5,))]}]
        # nuclei are found through a COALESCEd root id, which can't be filtered on in the table
        assert {t for t, f in got.items() if f.how == vp.WHOLE} == {
            "nucleus_detection_v0", "nucleus_alternative_points", "nucleus_ref_neuron_svm"}

    def test_predictions_are_read_by_the_synapses_ids(self):
        got = plan("synapses_with_target_tags_v2", "post_pt_root_id")
        assert list(got) == ["synapses_pni_2", "synapse_target_predictions_ssa_v2"]  # in this order
        assert got["synapse_target_predictions_ssa_v2"].filters == [
            {"target_id": [vp.KeysOf("synapses_pni_2", "id")]}]

    def test_a_join_carries_a_root_to_both_sides(self):
        # in degree JOIN out degree: synapses onto the root, and synapses from it
        got = plan("synapses_pni_2_in_out_degree", "root_id")["synapses_pni_2"]
        assert sorted(map(str, got.filters)) == sorted(map(str, [
            {"post_pt_root_id": [vp.Values((5,))]}, {"pre_pt_root_id": [vp.Values((5,))]}]))

    def test_unfiltered_large_tables_are_refused_and_the_help_names_columns(self):
        got = plan("connections_with_nuclei", None)
        assert got["synapses_pni_2"].how == vp.REFUSED
        assert vp.filters_that_help("connections_with_nuclei", DEFS, LAKES, PCG, POINTS, ROWS, MAX) == [
            "pre_pt_root_id", "post_pt_root_id"]

    @pytest.mark.parametrize("view", [v for v in EXPECTED if v not in ("synapse_target_predictions_ssa_mv",)])
    def test_every_view_over_synapses_can_be_filtered_by_root(self, view):
        roots = [c for c in lv.lake_sql(view, DEFS, LAKES, PCG, POINTS).columns if c.endswith("root_id")]
        assert set(roots) <= set(vp.filters_that_help(view, DEFS, LAKES, PCG, POINTS, ROWS, MAX))

    def test_only_whole_numbers_on_id_columns_are_pushed(self):
        demand = vp.query_demand("v", {
            "filter_equal_dict": {"v": {"pt_root_id": 5, "tag": "x", "id": "7", "size": 3}},
            "filter_in_dict": {"v": {"target_id": [2, 1], "nuc_id": [1.5]}, "other": {"id": [1]}},
            "filter_greater_dict": {"v": {"id": 3}}})
        assert demand == {("pt_root_id", vp.Values((5,))), ("target_id", vp.Values((1, 2)))}


# --- synthetic views over three small tables, for SQL minnie's views don't have ---------------

T = {"a": ["id", "k_id", "pt_root_id", "x"], "b": ["id", "target_id", "pt_root_id", "x"],
     "c": ["id", "target_id", "pt_root_id", "x"]}
SYNTHETIC = {
    "left_right_side": "SELECT a.id, b.pt_root_id, b.target_id, a.x FROM a LEFT JOIN b ON a.id = b.target_id",
    "left_both_roots": "SELECT a.id, a.pt_root_id, b.id AS b_id FROM a LEFT JOIN b ON a.pt_root_id = b.pt_root_id",
    "left_missing": "SELECT a.id, b.id AS b_id FROM a LEFT JOIN b ON a.id = b.target_id WHERE b.id IS NULL",
    "left_on_left": """SELECT a.id, b.target_id, c.id AS c_id FROM a JOIN b ON a.id = b.target_id
                       LEFT JOIN c ON a.k_id = b.id AND c.target_id = a.id""",
    "left_nested": """SELECT a.id, b.id AS b_id, c.pt_root_id FROM a
                      LEFT JOIN (b JOIN c ON b.id = c.target_id) ON a.id = b.target_id""",
    "left_then_inner": """SELECT a.id, b.id AS b_id, c.id AS c_id FROM (a LEFT JOIN b ON a.id = b.target_id)
                          JOIN c ON b.id = c.target_id""",
    "right_join": "SELECT a.id, b.id AS b_id, a.pt_root_id FROM a RIGHT JOIN b ON a.id = b.target_id",
    "full_join": "SELECT a.id, b.id AS b_id, b.pt_root_id FROM a FULL JOIN b ON a.id = b.target_id",
    "comma_where": "SELECT a.id, b.id AS b_id, a.pt_root_id FROM a, b WHERE a.id = b.target_id AND a.x > 1",
    "or_where": "SELECT a.id, b.id AS b_id FROM a, b WHERE a.id = b.target_id OR a.x = b.x",
    "in_sub": "SELECT a.id, a.pt_root_id FROM a WHERE a.pt_root_id IN (SELECT b.pt_root_id FROM b WHERE b.x > 1)",
    "in_sub_keys": "SELECT a.id, a.k_id FROM a WHERE a.id IN (SELECT b.target_id FROM b)",
    "not_in_sub": """SELECT a.id, a.pt_root_id FROM a
                     WHERE a.pt_root_id NOT IN (SELECT b.pt_root_id FROM b WHERE b.pt_root_id IS NOT NULL)""",
    "not_in_nulls": "SELECT a.id, a.k_id FROM a WHERE NOT (a.k_id IN (SELECT b.target_id FROM b))",
    "in_or": "SELECT a.id FROM a WHERE a.id IN (SELECT b.target_id FROM b) OR a.x = 1",
    "exists_sub": "SELECT a.id, a.pt_root_id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.target_id = a.id)",
    "scalar_sub": "SELECT a.id, a.pt_root_id, (SELECT count(*) FROM b WHERE b.target_id = a.id) AS n FROM a",
    "grouped": "SELECT a.pt_root_id, count(*) AS n, max(a.id) AS id FROM a GROUP BY a.pt_root_id",
    "grouped_by_other": "SELECT a.x, max(a.pt_root_id) AS pt_root_id, count(*) AS n FROM a GROUP BY a.x",
    "grouped_left": """SELECT a.pt_root_id, count(b.id) AS n FROM a LEFT JOIN b ON a.id = b.target_id
                       GROUP BY a.pt_root_id HAVING count(b.id) < 2""",
    "global_count": "SELECT count(*) AS id FROM a JOIN b ON a.id = b.target_id",
    "rollup": "SELECT a.pt_root_id, count(*) AS n FROM a GROUP BY ROLLUP (a.pt_root_id)",
    "window_same": "SELECT a.id, a.pt_root_id, count(*) OVER (PARTITION BY a.pt_root_id) AS n FROM a",
    "window_other": "SELECT a.id, a.pt_root_id, count(*) OVER (PARTITION BY a.x) AS n FROM a",
    "window_named": "SELECT a.id, a.pt_root_id, count(*) OVER w AS n FROM a WINDOW w AS (PARTITION BY a.x)",
    "distinct_rows": "SELECT DISTINCT a.pt_root_id, a.x FROM a JOIN b ON a.pt_root_id = b.pt_root_id",
    "distinct_on": "SELECT DISTINCT ON (a.pt_root_id) a.pt_root_id, a.id FROM a ORDER BY a.pt_root_id, a.id DESC",
    "limited": "SELECT q.id, q.pt_root_id FROM (SELECT a.id, a.pt_root_id FROM a ORDER BY a.id LIMIT 5) q",
    "limited_join": "SELECT q.id, b.id AS b_id FROM (SELECT a.id FROM a ORDER BY a.id LIMIT 5) q JOIN b ON q.id = b.target_id",
    "unioned": """SELECT a.id, a.pt_root_id FROM a UNION ALL SELECT b.target_id, b.pt_root_id FROM b
                  UNION SELECT c.id, c.pt_root_id FROM c""",
    "excepted": "SELECT a.pt_root_id FROM a EXCEPT SELECT b.pt_root_id FROM b",
    "union_join": """SELECT u.id, c.id AS c_id FROM (SELECT a.id FROM a UNION ALL SELECT b.target_id FROM b) u
                     JOIN c ON u.id = c.target_id""",
    "coalesced": """SELECT a.id, COALESCE(b.pt_root_id, a.pt_root_id) AS pt_root_id
                    FROM a LEFT JOIN b ON a.id = b.target_id""",
    "cte_twice": """WITH q AS (SELECT a.id, a.k_id, a.pt_root_id FROM a)
                    SELECT p.id, r.id AS r_id, p.pt_root_id FROM q p JOIN q r ON p.id = r.k_id""",
    "self_join": "SELECT p.id, r.id AS r_id, r.pt_root_id FROM a p JOIN a r ON p.k_id = r.id",
    "chain": """SELECT a.pt_root_id, b.id, c.id AS c_id FROM a JOIN b ON a.id = b.target_id
                JOIN c ON b.id = c.target_id""",
    "count_beside": """WITH g AS (SELECT a.pt_root_id, count(*) AS n FROM a GROUP BY a.pt_root_id)
                       SELECT a.id, a.pt_root_id, g.n FROM a JOIN g ON a.pt_root_id = g.pt_root_id""",
    "text_cast": "SELECT a.id, b.id AS b_id FROM a JOIN b ON a.id::text = b.target_id::text",
    "bigint_cast": "SELECT a.id::bigint AS id, b.id AS b_id FROM a JOIN b ON a.id::bigint = b.target_id",
    "computed": "SELECT a.id + 1 AS id, a.pt_root_id FROM a",
    "shadowed": "SELECT a.k_id AS id, a.id AS k_id, a.pt_root_id FROM a",
}


def random_lakes(rng, columns, n):
    """Small tables of few distinct values, so joins, groups and nulls all happen."""
    out = {}
    for t, cols in columns.items():
        rows = rng.randint(0, n)
        data = {}
        for c in cols:
            if c == "id":
                data[c] = list(range(1, rows + 1))
            elif c.endswith("_id"):
                data[c] = [None if rng.random() < 0.1 else rng.randint(1, 8 if "root" in c else n) for _ in range(rows)]
            elif c in ("cell_type", "tag", "classification_system"):
                data[c] = [rng.choice(["neuron", "glia", "soma", "spine"]) for _ in range(rows)]
            elif c.startswith("status") or c == "valid":
                data[c] = [rng.random() < 0.5 for _ in range(rows)]
            elif c.startswith("strategy"):
                data[c] = [rng.choice(["s1", "s2"]) for _ in range(rows)]
            elif c in ("created", "deleted", "superceded_id"):
                data[c] = [None] * rows
            else:
                data[c] = [rng.randint(0, 3) for _ in range(rows)]
        df = pd.DataFrame(data, columns=cols)
        for c in cols:
            if c.endswith("_id"):
                df[c] = df[c].astype("Int64")
        out[t] = df
    return out


def type_of(column):
    """The Postgres type of a column random_lakes makes."""
    if column in ("cell_type", "tag", "classification_system") or column.startswith("strategy"):
        return "character varying"
    if column.startswith("status") or column == "valid":
        return "boolean"
    if column in ("created", "deleted"):
        return "timestamp without time zone"
    return "bigint"


def rows_of(df):
    return sorted(repr([None if pd.isna(v) else v for v in r]) for r in df.astype(object).itertuples(index=False))


def check(view, defs, columns, points, rng, n):
    """One random case. Returns how many rows the plan left unread, or None if it was refused."""
    lakes = random_lakes(rng, columns, n)
    sql = lv.lake_sql(view, defs, columns, PCG, points)
    # which tables count as too large to read whole is random too
    sizes = {t: rng.choice([1, 10]) for t in columns}
    ids = [c for c in sql.columns if c == "id" or c.endswith("_id")]
    user = {}
    for c in rng.sample(ids, min(len(ids), rng.choice([0, 1, 1, 1, 2]))):
        if rng.random() < 0.5:
            user.setdefault("filter_equal_dict", {}).setdefault(view, {})[c] = rng.randint(1, 8)
        else:
            user.setdefault("filter_in_dict", {}).setdefault(view, {})[c] = [rng.randint(1, 8) for _ in range(3)]
    fetch_plan = vp.plan_view(view, defs, columns, PCG, points, user, sizes, 5)
    if fetch_plan.refused:
        return None

    types = {t: {c: type_of(c) for c in cols} for t, cols in columns.items()}
    read = {}
    for fetch in fetch_plan.fetches:
        full = lakes[fetch.table]

        def snapshot(filter_in, full=full):
            for c, values in filter_in.items():
                full = full[full[c].isin(values)]
            return full

        read[fetch.table] = fetch_lake(fetch, read, types[fetch.table], snapshot, 1000, 5)
    names = {view: {c: c for c in sql.columns}}
    want = apply_filters(run_view_sql(sql, {t: lake_frame(lakes[t], types[t]) for t in sql.lakes}), user, names)
    got = apply_filters(run_view_sql(sql, read), user, names)
    assert rows_of(got) == rows_of(want), f"{view} {user}\n{[f.describe() for f in fetch_plan.fetches]}"
    return sum(len(lakes[t]) - len(read[t]) for t in read)


class TestReadingLessGivesTheSame:
    @pytest.mark.parametrize("view", list(SYNTHETIC))
    def test_synthetic(self, view):
        rng = random.Random(view)
        for _ in range(CASES):
            check(view, {view: SYNTHETIC[view]}, T, set(), rng, 14)

    @pytest.mark.parametrize("join, how", [("JOIN", vp.FILTERED), ("LEFT JOIN", vp.FILTERED),
                                           ("RIGHT JOIN", vp.REFUSED), ("FULL JOIN", vp.REFUSED)])
    def test_only_an_unpreserved_side_is_read_by_the_others_keys(self, join, how):
        sql = f"SELECT a.id, b.id AS b_id FROM a {join} b ON a.id = b.target_id"
        got = plan("v", None, defs={"v": sql}, lakes=T, rows={"a": 1, "b": 10 * MAX}, points=set())
        assert got["b"].how == how and got["a"].how == vp.WHOLE

    @pytest.mark.parametrize("view", list(EXPECTED))
    def test_minnie(self, view):
        rng = random.Random(view)
        for _ in range(max(1, CASES // 4)):
            check(view, DEFS, LAKES, POINTS, rng, 25)

    @pytest.mark.parametrize("view", ["left_right_side", "chain", "in_sub", "grouped", "window_same", "unioned",
                                      "cte_twice", "self_join", "count_beside", "distinct_on", "limited_join"])
    def test_and_does_read_less(self, view):
        rng = random.Random(view)
        assert any(check(view, {view: SYNTHETIC[view]}, T, set(), rng, 14) or 0 for _ in range(60))


class TestFetchLake:
    COLS = {"id": "bigint", "target_id": "bigint"}

    def fetch(self, filters, rows=10):
        return vp.Fetch("b", vp.FILTERED, filters, rows)

    def test_too_many_keys_reads_a_small_table_whole_and_refuses_a_large_one(self):
        lakes = {"a": pd.DataFrame({"id": [1, 2, 3]})}
        b = pd.DataFrame({"id": [1, 2], "target_id": [3, 9]})
        asked = []
        fetch = self.fetch([{"target_id": [vp.KeysOf("a", "id")]}])
        got = fetch_lake(fetch, lakes, self.COLS, lambda f: asked.append(f) or b, 2, 100)
        assert asked == [{}] and len(got) == 2
        with pytest.raises(TableTooLarge, match="3 ids"):
            fetch_lake(self.fetch(fetch.filters, 1000), lakes, self.COLS, lambda f: b, 2, 100)

    def test_no_keys_reads_nothing(self):
        lakes = {"a": pd.DataFrame({"id": pd.array([], dtype="Int64")})}
        got = fetch_lake(self.fetch([{"target_id": [vp.KeysOf("a", "id")]}]), lakes, self.COLS,
                         lambda f: pytest.fail("asked for rows"), 2, 100)
        assert len(got) == 0 and list(got.columns) == list(self.COLS)

    def test_a_row_wanted_twice_is_read_once(self):
        b = pd.DataFrame({"id": [1, 2], "target_id": [3, 9]})
        got = fetch_lake(self.fetch([{"id": [vp.Values((1,))]}, {"target_id": [vp.Values((3,))]}]), {}, self.COLS,
                         lambda f: b[b[list(f)[0]].isin(list(f.values())[0])], 2, 100)
        assert got["id"].tolist() == [1]

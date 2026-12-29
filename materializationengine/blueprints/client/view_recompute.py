"""A view recomputed at a timestamp: its SQL run over every table under it, each moved to the
timestamp first.

lake_sql turns production's definition of the view into one DuckDB statement over the
tables' "lakes" (annotation and segmentation columns together, points as <col>_x/_y/_z).
Here each lake is a snapshot of the table at the timestamp (snapshot_table_at: the frozen
version's rows, production's changes for a live-live query, root ids looked up again), so
every column the view derives from root ids (a GROUP BY, a join, a count) is right at the
timestamp. The query's filters run on the result.

A table is read only as far as the query needs: view_pushdown works out from the view's SQL
which rows a filter on the view leaves relevant. A table it can't narrow is read whole, or
refused if it has more rows than VIEW_LIVE_FULL_FETCH_MAX_ROWS.

run_view_sql and finish_view_frame are pure (DataFrames in, DataFrame out) so they can run
wherever the snapshots come from; recompute_view is the server's orchestration.
"""

from functools import partial
from typing import Callable, Dict, List, Optional, Set, Tuple

import duckdb
import numpy as np
import pandas as pd

from materializationengine.blueprints.client.lake_views import AXES, LakeView, ViewNotSupported, lake_sql
from materializationengine.blueprints.client.live_common import apply_filters
from materializationengine.blueprints.client.view_pushdown import (
    FILTERED,
    Fetch,
    FetchPlan,
    KeysOf,
    Values,
    filters_that_help,
    plan_view,
)

# columns production's tables have that a snapshot no longer carries: every row of a
# snapshot is alive at its timestamp
_CRUD_AT_T = {"valid": True, "deleted": None, "superceded_id": None, "created": None}


class TableTooLarge(Exception):
    """The query needs too many rows of a table under the view."""


def _dtype(postgres_type: str) -> Optional[str]:
    """The pandas type for a Postgres one, or None to leave a column as it came."""
    t = postgres_type.lower()
    if t in ("bigint", "integer", "smallint"):
        return "Int64"
    if t in ("double precision", "real") or t.startswith("numeric"):
        return "Float64"
    if t == "boolean":
        return "boolean"
    if t == "text" or t.startswith("character"):
        return "string"
    if t.startswith("timestamp"):
        return "datetime64[ns, UTC]" if t.endswith("with time zone") else "datetime64[ns]"
    return None


def lake_frame(df: Optional[pd.DataFrame], types: Dict[str, str]) -> pd.DataFrame:
    """A snapshot as the lake the view's SQL reads: exactly the lake's columns ({column:
    Postgres type}), in order. A column the snapshot lacks is a CRUD column (its value at the
    timestamp) or null. A column with no values gets its type from Postgres: DuckDB would
    otherwise guess one, and refuse e.g. COALESCE(status, false)."""
    if df is None:
        df = pd.DataFrame()
    out = {}
    for c, postgres_type in types.items():
        col = df[c] if c in df.columns else pd.Series([_CRUD_AT_T.get(c)] * len(df), index=df.index, dtype=object)
        dtype = _dtype(postgres_type)
        if dtype and col.isna().all():
            col = pd.Series([None] * len(df), index=df.index, dtype=dtype)
        out[c] = col
    return pd.DataFrame(out, index=df.index).reset_index(drop=True)


def run_view_sql(view: LakeView, lakes: Dict[str, pd.DataFrame]) -> pd.DataFrame:
    """The view's statement run over the lakes, keyed by table name."""
    con = duckdb.connect()
    try:
        for name, df in lakes.items():
            con.register(name, df)
        return con.execute(view.sql).df()
    finally:
        con.close()


def view_column_names(view_name: str, columns: List[str], points: Set[str]) -> Dict[str, Dict[str, str]]:
    """{view: {column: df column}} for the result's columns, a point's three axis columns
    named once (as QueryManager names them)."""
    names: Dict[str, str] = {}
    cols = set(columns)
    for c in columns:
        base = c[:-2] if len(c) > 2 and c[-2] == "_" and c[-1] in AXES else None
        if base and base in points and all(f"{base}_{a}" in cols for a in AXES):
            names.setdefault(base, base)
        else:
            names[c] = c
    return {view_name: names}


def _spatial(df: pd.DataFrame, filters: dict, names: Dict[str, str]) -> pd.DataFrame:
    for col, (lo, hi) in filters.items():
        if col not in names:
            raise KeyError(col)
        for a, mn, mx in zip(AXES, lo, hi):
            v = df[f"{names[col]}_{a}"]
            df = df[(v >= mn) & (v <= mx)]
    return df


def finish_view_frame(df: pd.DataFrame, view_name: str, user_data: dict, points: Set[str],
                      view_resolution, limit: int) -> Tuple[pd.DataFrame, Dict, List[str]]:
    """The query's filters, offset, limit, positions and select_columns on a recomputed view:
    (df, column_names, warnings). Spatial filters are in the view's own voxels, as Postgres
    compares them; positions are then scaled to user_data["desired_resolution"]."""
    column_names = view_column_names(view_name, list(df.columns), points)
    names = column_names[view_name]
    for key in ("filter_in_dict", "filter_out_dict", "filter_equal_dict", "filter_greater_dict",
                "filter_less_dict", "filter_greater_equal_dict", "filter_less_equal_dict"):
        for col in (user_data.get(key) or {}).get(view_name, {}):
            if col not in names:
                raise KeyError(col)
    df = apply_filters(df, user_data, column_names)
    df = _spatial(df, (user_data.get("filter_spatial_dict") or {}).get(view_name, {}), names)
    for col, regex in (user_data.get("filter_regex_dict") or {}).get(view_name, {}).items():
        if col not in names:
            raise KeyError(col)
        df = df[df[names[col]].astype("string").str.contains(regex, regex=True, na=False)]

    warnings = []
    df = df.iloc[user_data.get("offset", 0) or 0:]
    if len(df) > limit:
        warnings.append(f"result has more than {limit} entries; only the first {limit} are shown")
        df = df.iloc[:limit]

    desired = user_data.get("desired_resolution")
    if desired is not None and view_resolution is not None:
        ratio = np.asarray(view_resolution, dtype=float) / np.asarray(desired, dtype=float)
        if not np.all(ratio == 1):
            df = df.copy()
            for col in names:
                if col in points:
                    for a, r in zip(AXES, ratio):
                        df[f"{col}_{a}"] = df[f"{col}_{a}"] * r

    select = user_data.get("select_columns")
    if select:
        unknown = [c for c in select if c not in names]
        if unknown:
            raise KeyError(unknown[0])
        drop = []
        for c in names:
            if c not in select:
                drop += [f"{c}_{a}" for a in AXES] if c in points else [c]
        df = df.drop(columns=drop)
        column_names = {view_name: {c: n for c, n in names.items() if c in select}}
    return df.reset_index(drop=True), column_names, warnings


def fetch_lake(fetch: Fetch, lakes: Dict[str, pd.DataFrame], types: Dict[str, str],
               snapshot: Callable[[dict], Optional[pd.DataFrame]], max_keys: int,
               max_rows: int) -> pd.DataFrame:
    """The rows of one table that its Fetch asks for, as a lake. lakes: the tables read so far,
    whose keys the fetch may use. snapshot({column: values}) -> the table's rows at the
    timestamp that match ({} for all of them)."""
    frames = []
    for wanted in fetch.filters if fetch.how == FILTERED else [{}]:
        filter_in: Dict[str, List[int]] = {}
        for column, limits in wanted.items():
            sets = [set(x.values) if isinstance(x, Values)
                    else set(lakes[x.table][x.column].dropna().astype("int64").unique().tolist())
                    for x in limits]
            filter_in[column] = sorted(set.intersection(*sets))
        if any(not v for v in filter_in.values()):
            continue  # nothing can match
        most = max((len(v) for v in filter_in.values()), default=0)
        by_keys = any(isinstance(x, KeysOf) for limits in wanted.values() for x in limits)
        if by_keys and most > max_keys:
            # too long a list to send: every row will do as well, if there aren't too many
            if (fetch.rows or 0) > max_rows:
                raise TableTooLarge(f"the query joins {fetch.table} ({fetch.rows} rows) on {most} ids, more than "
                                    f"the {max_keys} allowed; filter it further")
            frames = [snapshot({})]
            break
        frames.append(snapshot(filter_in))
    frames = [f for f in frames if f is not None and len(f)]
    if not frames:
        return lake_frame(None, types)
    df = frames[0] if len(frames) == 1 else pd.concat(frames, ignore_index=True).drop_duplicates("id")
    return lake_frame(df, types)


def plan_recompute(view_name: str, user_data: dict, inputs, pcg: str, frozen_row_counts,
                   max_rows: int) -> FetchPlan:
    """How each table under the view would be read. frozen_row_counts(tables) -> {table: rows in
    the version} (a table missing from the version is left out)."""
    tables = lake_sql(view_name, inputs.definitions, inputs.lake_columns, pcg, inputs.points).lakes
    return plan_view(view_name, inputs.definitions, inputs.lake_columns, pcg, inputs.points, user_data,
                     frozen_row_counts(sorted(tables)), max_rows)


def refusal(view_name: str, plan: FetchPlan, inputs, pcg: str, max_rows: int) -> str:
    """Why a plan with refused tables can't run, and what would let it."""
    tables = ", ".join(f"{f.table} has {f.rows} rows, more than the {max_rows} that can be read" for f in plan.refused)
    help_ = filters_that_help(view_name, inputs.definitions, inputs.lake_columns, pcg, inputs.points,
                              {f.table: f.rows for f in plan.fetches}, max_rows)
    return tables + (f"; filter the view (equal or in) on one of: {', '.join(help_)}" if help_
                     else "; no filter on this view's columns narrows it down")


def recompute_view(datastack_name: str, view_name: str, user_data: dict, args: dict, inputs, pcg: str,
                   md: dict, live_live: bool, frozen_row_counts) -> Tuple[pd.DataFrame, Dict, List[str]]:
    """The view's rows at user_data["timestamp"], recomputed: (df, column_names, warnings).

    inputs: production's ViewInputs. The query's root ids must be valid at the timestamp.
    Raises TableTooLarge or ViewNotSupported."""
    from flask import current_app

    from materializationengine.blueprints.client.live_snapshot import SnapshotTooLarge, snapshot_table_at

    max_rows = current_app.config.get("VIEW_LIVE_FULL_FETCH_MAX_ROWS", 1_000_000)
    max_keys = current_app.config.get("VIEW_LIVE_MAX_JOIN_KEYS", 100_000)
    view = lake_sql(view_name, inputs.definitions, inputs.lake_columns, pcg, inputs.points)
    plan = plan_recompute(view_name, user_data, inputs, pcg, frozen_row_counts, max_rows)
    if plan.refused:
        raise TableTooLarge(refusal(view_name, plan, inputs, pcg, max_rows))

    lakes: Dict[str, pd.DataFrame] = {}
    warnings: List[str] = []

    def snapshot(table: str, filter_in: dict) -> Optional[pd.DataFrame]:
        # native resolution: the view's SQL sees the positions Postgres stores
        table_query = {"table": table, "timestamp": user_data["timestamp"]}
        if filter_in:
            table_query["filter_in_dict"] = {table: filter_in}
        try:
            snap = snapshot_table_at(
                datastack_name, table_query,
                allow_missing_lookups=args.get("allow_missing_lookups", True),
                direct_sql_pandas=args.get("direct_sql_pandas", False),
                live_live=live_live, max_rows=max_rows, allow_empty=True)
        except SnapshotTooLarge as e:
            raise TableTooLarge(f"the query needs more than {max_rows} rows of {table}; filter it further") from e
        warnings.extend(w for w in snap.mat_warnings + snap.prod_warnings + snap.remap_warnings
                        if not w.startswith("Query was executed using streaming"))
        return snap.df

    for fetch in plan.fetches:
        lakes[fetch.table] = fetch_lake(fetch, lakes, inputs.lake_types[fetch.table],
                                        partial(snapshot, fetch.table), max_keys, max_rows)

    df = run_view_sql(view, lakes)
    view_resolution = [md["voxel_resolution_x"], md["voxel_resolution_y"], md["voxel_resolution_z"]]
    df, column_names, finish_warnings = finish_view_frame(
        df, view_name, user_data, inputs.points, view_resolution, user_data["limit"])
    return df, column_names, list(dict.fromkeys(warnings)) + finish_warnings


__all__ = ["TableTooLarge", "ViewNotSupported", "fetch_lake", "finish_view_frame", "lake_frame",
           "plan_recompute", "recompute_view", "refusal", "run_view_sql", "view_column_names"]

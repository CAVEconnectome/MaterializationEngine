"""Views queried at a timestamp (LiveViewQuery, POST /datastack/<ds>/views/<view>/query).

The view's definition and its analysisviews row come from production: that is the view as it
is now, and `live_compatible` there is the admin's opt-in. view_live_analysis then says how
the view can be moved to the timestamp:

- reroot: its root columns are only passed through, each beside its supervoxel column. The
  frozen version's copy of the view is queried with the root filters mapped to the version
  (remap_query), its root ids are looked up again at the timestamp (update_rootids), and the
  filters applied to the result (apply_filters), as the table live query does.
- recompute: the view's SQL run in DuckDB over every table under it, each moved to the
  timestamp (view_recompute). Large tables are read only where the query's filters reach
  them (view_pushdown), and the query is refused (400) if they don't.

The reroot path is only right when the frozen copy says what production's definition says
(definitions_equivalent), and, for a live-live query, when no table under the view changed
after the version: those cases go to recompute too.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

import numpy as np
import pytz
from cachetools import LRUCache, TTLCache, cached
from flask import abort, current_app
from sqlalchemy.orm.exc import NoResultFound

from materializationengine.blueprints.client import view_live_analysis as va
from materializationengine.blueprints.client.lake_views import point_names
from materializationengine.blueprints.client.live_common import (
    LiveVersion,
    apply_filters,
    resolve_live_version,
)
from materializationengine.blueprints.client.new_query import remap_query, update_rootids
from materializationengine.blueprints.client.query_manager import QueryManager
from materializationengine.blueprints.client.utils import update_notice_text_warnings
from materializationengine.blueprints.client.view_defs import lake_types, table_columns, view_definitions
from materializationengine.blueprints.client.view_recompute import (
    TableTooLarge,
    ViewNotSupported,
    plan_recompute,
    recompute_view,
    refusal,
)
from materializationengine.chunkedgraph_gateway import chunkedgraph_cache
from materializationengine.database import db_manager
from materializationengine.info_client import get_relevant_datastack_info
from materializationengine.models import MaterializedMetadata
from materializationengine.request_db import request_db_session

FILTER_KEYS = (
    "filter_in_dict",
    "filter_out_dict",
    "filter_equal_dict",
    "filter_greater_dict",
    "filter_less_dict",
    "filter_greater_equal_dict",
    "filter_less_equal_dict",
    "filter_spatial_dict",
    "filter_regex_dict",
)



class ViewInputs:
    """A database's view definitions and its base tables' columns, as the analysis takes them."""

    def __init__(self, definitions: Dict[str, str], view_columns: Dict[str, List[Dict]],
                 types: Dict[str, Dict[str, str]]):
        self.definitions = definitions
        self.view_columns = view_columns
        self.lake_types = types  # table -> {column: Postgres type}
        self.lake_columns = {t: list(cols) for t, cols in types.items()}
        self.points = point_names(view_columns, self.lake_columns)


# production changes (views get redefined, tables added): read it again every few minutes
@cached(cache=TTLCache(maxsize=32, ttl=300))
def production_view_inputs(aligned_volume: str, pcg: str) -> ViewInputs:
    engine = db_manager.get_engine(aligned_volume)
    defs, cols = view_definitions(engine)
    return ViewInputs(defs, cols, lake_types(table_columns(engine), pcg))


# a frozen version doesn't change
@cached(cache=LRUCache(maxsize=64))
def frozen_view_definitions(mat_db_name: str) -> Dict[str, str]:
    defs, _ = view_definitions(db_manager.get_engine(mat_db_name))
    return defs


@cached(cache=TTLCache(maxsize=256, ttl=300))
def production_view_metadata(aligned_volume: str, datastack_name: str, view_name: str) -> Optional[dict]:
    with request_db_session(aligned_volume) as db:
        try:
            return db.database.get_view_metadata(datastack_name, view_name)
        except NoResultFound:
            return None


def tables_last_modified(aligned_volume: str, tables) -> Dict[str, object]:
    """Each table's last_modified (naive UTC), read fresh: it decides whether a live-live
    query must include changes made after the version."""
    out = {}
    with request_db_session(aligned_volume) as db:
        for table in tables:
            md = db.database.get_table_metadata(table)
            out[table] = md.get("last_modified") if md else None
    return out


def frozen_row_counts(mat_db_name: str, tables) -> Dict[str, Optional[int]]:
    """Rows of each table in the frozen version (tables it lacks are left out)."""
    with db_manager.session_scope(mat_db_name) as session:
        rows = (session.query(MaterializedMetadata.table_name, MaterializedMetadata.row_count)
                .filter(MaterializedMetadata.table_name.in_(list(tables))).all())
    return {t: n for t, n in rows}


def _changed_tables(aligned_volume: str, tables, live_version: LiveVersion, timestamp) -> List[str]:
    """Tables under the view changed after the version or the query timestamp (the table live
    query's test for reading production)."""
    changed = []
    for table, modified in tables_last_modified(aligned_volume, sorted(tables)).items():
        if modified is None:
            continue
        modified = pytz.utc.localize(modified) if modified.tzinfo is None else modified
        if modified > live_version.timestamp_utc or modified > timestamp:
            changed.append(table)
    return changed


def choose_path(profile: va.ViewLiveProfile, inputs: ViewInputs, live_version: LiveVersion, pcg: str,
                aligned_volume: str, timestamp, live_live: bool) -> Tuple[str, str]:
    """(va.REROOT or va.RECOMPUTE, why) for this query."""
    if profile.mode != va.REROOT:
        return va.RECOMPUTE, profile.reason
    frozen = frozen_view_definitions(live_version.mat_db_name)
    if profile.name not in frozen:
        return va.RECOMPUTE, f"version {live_version.version} has no copy of the view"
    if not va.definitions_equivalent(profile.name, inputs.definitions, frozen, inputs.lake_columns, pcg,
                                     inputs.points):
        return va.RECOMPUTE, f"the view was redefined after version {live_version.version}"
    if live_live:
        changed = _changed_tables(aligned_volume, profile.tables, live_version, timestamp)
        if changed:
            return va.RECOMPUTE, f"tables under the view changed after version {live_version.version}: " \
                                 + ", ".join(changed)
    return va.REROOT, profile.reason


def _check_filter_tables(user_data: dict, view_name: str) -> None:
    for key in FILTER_KEYS:
        for table in (user_data.get(key) or {}):
            if table != view_name:
                abort(400, f"{key} names {table}; filters of a view query are keyed by the view's name, {view_name}")


def _check_roots(user_data: dict, view_name: str, cg_client, allow_invalid: bool) -> List[str]:
    """Refuse root ids that aren't current at the timestamp, as the table live query does, or
    (allow_invalid) drop them from the equal and in filters: no row has them. Returns warnings."""
    found = {}
    for key in ("filter_in_dict", "filter_equal_dict"):  # equal last: see below
        for column, value in ((user_data.get(key) or {}).get(view_name) or {}).items():
            if column.endswith(va.ROOT_SUFFIX):
                found[key, column] = list(value) if isinstance(value, (list, tuple)) else [value]
    roots = np.unique([int(r) for values in found.values() for r in values]).astype(np.int64)
    if not len(roots):
        return []
    invalid = roots[~np.asarray(cg_client.is_latest_roots(roots, timestamp=user_data["timestamp"]), dtype=bool)]
    if not len(invalid):
        return []
    message = f"Some root_ids passed are not valid at the query timestamp: {invalid.tolist()}"
    if not allow_invalid:
        abort(400, message)
    gone = set(invalid.tolist())
    for (key, column), values in found.items():
        kept = [r for r in values if int(r) not in gone]
        if len(kept) == len(values):
            continue
        user_data[key][view_name].pop(column)
        # an equal filter on an invalid root matches nothing, whatever the in filter says
        user_data.setdefault("filter_in_dict", {}).setdefault(view_name, {})[column] = kept
    return [message]


@dataclass
class _Prepared:
    """A checked query and how it will be answered."""

    path: str
    why: str
    md: dict
    pcg: str
    inputs: ViewInputs
    profile: va.ViewLiveProfile
    live_version: LiveVersion
    live_live: bool


def _prepare(datastack_name: str, view_name: str, user_data: dict) -> _Prepared:
    """Check the query, fill in its defaults (in place), and choose its path."""
    if "filter_notin_dict" in user_data and "filter_out_dict" not in user_data:
        user_data["filter_out_dict"] = user_data.pop("filter_notin_dict")
    _check_filter_tables(user_data, view_name)
    aligned_volume, pcg = get_relevant_datastack_info(datastack_name)

    md = production_view_metadata(aligned_volume, datastack_name, view_name)
    if md is None:
        abort(404, f"view {view_name} not found in datastack {datastack_name}")
    if not md.get("live_compatible"):
        abort(400, f"view {view_name} is not enabled for timestamp queries (live_compatible is false)")

    max_limit = current_app.config.get("QUERY_LIMIT_SIZE", 200000)
    user_data["limit"] = min(max_limit, user_data.get("limit", max_limit))
    if not user_data.get("desired_resolution"):
        user_data["desired_resolution"] = [md["voxel_resolution_x"], md["voxel_resolution_y"],
                                           md["voxel_resolution_z"]]

    inputs = production_view_inputs(aligned_volume, pcg)
    profile = va.analyze_view(view_name, inputs.definitions, inputs.lake_columns, pcg, inputs.points)
    if profile.mode == va.UNSUPPORTED:
        abort(400, f"view {view_name} can't be queried at a timestamp: {profile.reason}")

    live_version = resolve_live_version(datastack_name, user_data)
    live_live = user_data.get("live_live", True)
    path, why = choose_path(profile, inputs, live_version, pcg, aligned_volume, user_data["timestamp"], live_live)
    return _Prepared(path, why, md, pcg, inputs, profile, live_version, live_live)


def explain_live_view(datastack_name: str, view_name: str, user_data: dict) -> dict:
    """How the query would be answered, without reading any rows: the path and why, and for a
    recomputed view how each table under it would be read."""
    q = _prepare(datastack_name, view_name, user_data)
    out = {"view": view_name, "path": q.path, "reason": q.why, "version": q.live_version.version,
           "timestamp": user_data["timestamp"].isoformat(), "live_live": q.live_live}
    if q.path == va.REROOT:
        return out
    max_rows = current_app.config.get("VIEW_LIVE_FULL_FETCH_MAX_ROWS", 1_000_000)
    try:
        plan = plan_recompute(view_name, user_data, q.inputs, q.pcg,
                              lambda tables: frozen_row_counts(q.live_version.mat_db_name, tables), max_rows)
    except ViewNotSupported as e:
        abort(400, f"view {view_name} can't be recomputed at a timestamp: {e}")
    out["tables"] = [f.describe() for f in plan.fetches]
    if plan.refused:
        out["refused"] = refusal(view_name, plan, q.inputs, q.pcg, max_rows)
    return out


def assemble_live_view_dataframe(datastack_name: str, view_name: str, user_data: dict, args: dict):
    """The view's rows at user_data["timestamp"]: (df, column_names, warnings)."""
    q = _prepare(datastack_name, view_name, user_data)
    md, pcg, inputs, live_version, live_live, why = q.md, q.pcg, q.inputs, q.live_version, q.live_live, q.why
    if q.path == va.REROOT:
        return _rerooted_view(view_name, user_data, args, q.profile, live_version, md)
    root_warnings = _check_roots(user_data, view_name, chunkedgraph_cache.get_client(live_version.pcg_table_name),
                                 args.get("allow_invalid_root_ids", False))
    try:
        df, column_names, warnings = recompute_view(
            datastack_name, view_name, user_data, args, inputs, pcg, md, live_live,
            lambda tables: frozen_row_counts(live_version.mat_db_name, tables))
    except TableTooLarge as e:
        abort(400, f"view {view_name} has to be recomputed at the timestamp ({why}), but {e}")
    except ViewNotSupported as e:
        abort(400, f"view {view_name} can't be recomputed at a timestamp: {e}")
    except KeyError as e:
        abort(400, f"column {e.args[0]} is not in view {view_name}")
    warnings = root_warnings + warnings
    warnings.append(f"view {view_name} was recomputed at the timestamp: {why}")
    return df, column_names, update_notice_text_warnings(md, warnings, view_name)


def _rerooted_view(view_name, user_data, args, profile, live_version: LiveVersion, md):
    cg_client = chunkedgraph_cache.get_client(live_version.pcg_table_name)
    modified, query_map, remap_warnings = remap_query(
        user_data, live_version.timestamp_utc, cg_client, args.get("allow_invalid_root_ids", False))

    direct_sql_pandas = args.get("direct_sql_pandas", False)
    qm = QueryManager(
        live_version.mat_db_name,
        segmentation_source=live_version.pcg_table_name,
        split_mode=False,
        limit=user_data["limit"],
        offset=user_data.get("offset", 0),
        direct_sql_pandas=direct_sql_pandas,
    )
    qm.add_view(live_version.datastack, view_name)
    qm.apply_filter(modified.get("filter_in_dict", None), qm.apply_isin_filter)
    # excluding a root at the timestamp can't be said in the version's ids (a version-era
    # root may now be part of another), so root out-filters only run after the reroot
    out = {t: {c: v for c, v in f.items() if not c.endswith("root_id")}
           for t, f in (user_data.get("filter_out_dict") or {}).items()}
    qm.apply_filter({t: f for t, f in out.items() if f} or None, qm.apply_notin_filter)
    qm.apply_filter(modified.get("filter_equal_dict", None), qm.apply_equal_filter)
    qm.apply_filter(modified.get("filter_greater_dict", None), qm.apply_greater_filter)
    qm.apply_filter(modified.get("filter_less_dict", None), qm.apply_less_filter)
    qm.apply_filter(modified.get("filter_greater_equal_dict", None), qm.apply_greater_equal_filter)
    qm.apply_filter(modified.get("filter_less_equal_dict", None), qm.apply_less_equal_filter)
    qm.apply_filter(modified.get("filter_spatial_dict", None), qm.apply_spatial_filter)
    qm.apply_filter(modified.get("filter_regex_dict", None), qm.apply_regex_filter)
    # every column: the supervoxel columns drive the reroot and the filters need theirs
    qm.select_all_columns(view_name)
    df, column_names = qm.execute_query(desired_resolution=user_data["desired_resolution"])
    df.drop(columns=["deleted", "superceded"], inplace=True, errors="ignore")
    queried = len(df)

    df, reroot_warnings = update_rootids(df, user_data["timestamp"], query_map, cg_client,
                                         sv_columns=list(profile.root_pairs.values()))
    df = apply_filters(df, user_data, column_names)

    select = user_data.get("select_columns")
    if select:
        unknown = [c for c in select if c not in column_names.get(view_name, {})]
        if unknown:
            abort(400, f"columns {unknown} are not in view {view_name}")
        drop = [column_names[view_name][c] for c in column_names[view_name] if c not in select]
        # a point column comes back as <col>_x/_y/_z when positions are split
        drop += [f"{c}_{a}" for c in drop for a in "xyz"]
        df = df.drop(columns=drop, errors="ignore")
        column_names = {view_name: {c: n for c, n in column_names[view_name].items() if c in select}}

    warnings = list(remap_warnings or []) + list(reroot_warnings or [])
    if queried >= user_data["limit"]:
        warnings.append(f"result has {queried} entries, which is equal or more than limit of "
                        f"{user_data['limit']} there may be more results which are not shown")
    warnings = update_notice_text_warnings(md, warnings, view_name)
    return df.reset_index(drop=True), column_names, warnings

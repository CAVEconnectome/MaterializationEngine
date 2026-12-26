import datetime
import numpy as np
from flask import abort
from copy import deepcopy
import pandas as pd
import logging
from typing import Iterable
from collections import defaultdict


def update_rootids(
    df: pd.DataFrame,
    timestamp: datetime.datetime,
    future_map: dict,
    cg_client,
    allow_missing_lookups: bool = False,
    sv_columns=None,
):
    """Every `<prefix>root_id` of df looked up again at timestamp from its
    `<prefix>supervoxel_id`. future_map: root ids replaced outright first. sv_columns: the
    supervoxel columns to follow; by default every column ending in supervoxel_id."""
    (df, warnings), = update_rootids_many(
        [RerootFrame(df, future_map, allow_missing_lookups, sv_columns)], timestamp, cg_client)
    return df, warnings


class RerootFrame:
    """One DataFrame to reroot, with how (see update_rootids)."""

    def __init__(self, df, future_map=None, allow_missing_lookups=False, sv_columns=None):
        self.df = df
        self.future_map = future_map
        self.allow_missing_lookups = allow_missing_lookups
        self.sv_columns = sv_columns


def update_rootids_many(frames, timestamp: datetime.datetime, cg_client):
    """update_rootids for several DataFrames at once: one is_latest_roots call and one
    get_roots call for all of them, instead of a pair per frame. Returns [(df, warnings)]."""
    if all(frame.df is None for frame in frames):
        return [(None, []) for _ in frames]
    prepared = []
    all_root_ids = [np.empty(0, dtype=np.int64)]
    for frame in frames:
        df, warnings = frame.df, []
        if df is None:
            prepared.append((None, [], [], warnings))
            continue
        future_map = frame.future_map if frame.future_map else None
        sv_columns = frame.sv_columns
        if sv_columns is None:
            sv_columns = [c for c in df.columns if c.endswith("supervoxel_id")]
        for sv_col in sv_columns:
            num_ones = np.sum(df[sv_col] == 1)
            if num_ones > 0:
                msg = f"There are {num_ones} annotations that need supervoxel lookups, wait till new annotation ingest is done or pick an less recent timestamp"
                if frame.allow_missing_lookups:
                    warnings.append(msg)
                    df = df[df[sv_col] != 1]
                else:
                    abort(406, msg)
            root_id_col = sv_col[: -len("supervoxel_id")] + "root_id"
            # use the future map to update rootIDs
            if future_map is not None:
                df[root_id_col].replace(future_map, inplace=True)
            all_root_ids.append(df[root_id_col].values.copy())
        prepared.append((df, sv_columns, [], warnings))

    uniq_root_ids = np.unique(np.concatenate(all_root_ids).astype(np.int64))
    uniq_root_ids = uniq_root_ids[uniq_root_ids != 0]
    is_latest_root = cg_client.is_latest_roots(uniq_root_ids, timestamp=timestamp)
    latest_root_ids = np.concatenate([[0], uniq_root_ids[is_latest_root]])

    # collect the supervoxels whose root is out of date, frame by frame and column by column
    all_svids = [np.empty(0, dtype=np.int64)]
    for df, sv_columns, stale, _ in prepared:
        if df is None:
            continue
        for sv_col in sv_columns:
            root_id_col = sv_col[: -len("supervoxel_id")] + "root_id"
            is_latest = np.isin(df[root_id_col], latest_root_ids)
            stale.append(is_latest)
            svids = df[sv_col].values[~is_latest]
            logging.info(f"{sv_col} has {len(svids)} to update")
            all_svids.append(svids)
    all_svids = np.concatenate(all_svids)
    updated_root_ids = cg_client.get_roots(all_svids, timestamp=timestamp)
    del all_svids

    results, k = [], 0
    for df, sv_columns, stale, warnings in prepared:
        if df is None:
            results.append((None, warnings))
            continue
        for is_latest, sv_col in zip(stale, sv_columns):
            root_id_col = sv_col[: -len("supervoxel_id")] + "root_id"
            n_svids = int(np.sum(~is_latest))
            root_ids = df[root_id_col].values.copy()
            root_ids[~is_latest] = updated_root_ids[k: k + n_svids]
            k += n_svids
            # ran into an isssue with pyarrow producing read only columns
            df[root_id_col] = None
            df[root_id_col] = root_ids
        results.append((df, warnings))
    return results


def strip_root_id_filters(user_data):
    modified_user_data = deepcopy(user_data)

    def strip_filter(filter):
        to_pop = []
        if modified_user_data.get(filter, None):
            for table in modified_user_data.get(filter):
                for k in modified_user_data[filter][table]:
                    if k.endswith("_root_id"):
                        to_pop.append((table, k))
        for table, k in to_pop:
            modified_user_data[filter][table].pop(k)

    strip_filter("filter_in_dict")
    strip_filter("filter_out_dict")
    strip_filter("filter_equal_dict")
    strip_filter("filter_greater_dict")
    strip_filter("filter_less_dict")
    strip_filter("filter_greater_equal_dict")
    strip_filter("filter_less_equal_dict")
    return modified_user_data


def remap_query(user_data, mat_timestamp, cg_client, allow_invalid_root_ids=False):

    query_timestamp = user_data["timestamp"]

    # map filters from the user timestamp to the materialized timestamp
    new_filters, query_map, warnings = map_filters(
        [
            user_data.get("filter_in_dict", None),
            user_data.get("filter_out_dict", None),
            user_data.get("filter_equal_dict", None),
            user_data.get("filter_greater_dict", None),
            user_data.get("filter_less_dict", None),
            user_data.get("filter_greater_equal_dict", None),
            user_data.get("filter_less_equal_dict", None),
        ],
        query_timestamp,
        mat_timestamp,
        cg_client,
        allow_invalid_root_ids,
    )

    new_filter_in_dict, new_filter_out_dict, new_equal_dict, new_greater_dict, new_less_dict, new_greater_equal_dict, new_less_equal_dict = new_filters
    if new_equal_dict is not None:
        if new_filter_in_dict is None:
            new_filter_in_dict = defaultdict(lambda: None)
        # when doing a filter equal in the past
        # we translate it to a filter_in, as 1 ID might
        # be multiple IDs in the past.
        # so we want to update the filter_in dict
        for table, filter in new_equal_dict.items():
            cols = [col for col in filter.keys()]
            for col in cols:
                if col.endswith("root_id"):
                    # if col is iterable move it over
                    if isinstance(new_equal_dict[table][col], Iterable):
                        if new_filter_in_dict[table] is None:
                            new_filter_in_dict[table] = defaultdict(lambda: None)
                        new_filter_in_dict[table][col] = new_equal_dict[table].pop(col)
            if len(new_equal_dict[table]) == 0:
                new_equal_dict = None

    modified_user_data = deepcopy(user_data)
    modified_user_data["filter_equal_dict"] = new_equal_dict
    modified_user_data["filter_greater_dict"] = new_greater_dict
    modified_user_data["filter_less_dict"] = new_less_dict
    modified_user_data["filter_greater_equal_dict"] = new_greater_equal_dict
    modified_user_data["filter_less_equal_dict"] = new_less_equal_dict
    modified_user_data["filter_in_dict"] = new_filter_in_dict
    modified_user_data["filter_out_dict"] = new_filter_out_dict

    return modified_user_data, query_map, warnings


def map_filters(
    filters,
    timestamp_query: datetime,
    timestamp_mat: datetime,
    cg_client,
    allow_invalid_root_ids=False,
):
    """translate a list of filter dictionaries
       from a point in the future, to a point in the past

    Args:
        filters (list[dict]): filter dictionaries with
        timestamp ([datetime.datetime]): timestamp you want to query with
        timestamp_past ([datetime.datetime]): timestamp rootids are passed in

    Returns:
        new_filters: list[dict]
            filters translated to timestamp past
        future_id_map: dict
            mapping from passed IDs to the IDs in the past
    """

    new_filters = []
    root_ids = []
    for filter in filters:
        if filter is not None:
            for table, filter_dict in filter.items():
                if filter_dict is not None:
                    for col, val in filter_dict.items():
                        if col.endswith("root_id"):
                            if not isinstance(val, (Iterable, np.ndarray)):
                                root_ids.append([val])
                            else:
                                root_ids.append(val)

    # if there are no root_ids then we can safely return now
    if len(root_ids) == 0:
        return filters, {}, []
    root_ids = np.unique(np.concatenate(root_ids))
    is_valid_at_query = cg_client.is_latest_roots(root_ids, timestamp=timestamp_query)
    warnings = []
    invalid_roots = root_ids[~is_valid_at_query]
    if not np.all(is_valid_at_query):
        if not allow_invalid_root_ids:
            abort(
                400,
                f"Some root_ids passed are not valid at the query timestamp: {invalid_roots}",
            )
        else:
            warnings.append(
                f"Some root_ids passed are not valid at the query timestamp: {invalid_roots}"
            )
            root_ids = root_ids[is_valid_at_query]

    # is_valid_at_mat = cg_client.is_latest_roots(root_ids, timestamp=timestamp_mat)
    if len(root_ids) == 0:
        raise ValueError(
            f"ALL root id filters passed ({invalid_roots}) \
                         were invalid at timestamp {timestamp_query}. \
                         At least one root id must be valid when using \
                         `allow_invalid_root_ids=True`"
        )
    if timestamp_mat < timestamp_query:
        id_mapping = cg_client.get_past_ids(
            root_ids, timestamp_past=timestamp_mat, timestamp_future=timestamp_query
        )
        mat_map_str = "past_id_map"
        query_map_str = "future_id_map"

    elif timestamp_mat > timestamp_query:
        # The query asks for a moment BEFORE the materialized version. This happens whenever the
        # requested timestamp predates every available version: get_closest_versions then finds no
        # `past_ver` and falls back to `future_ver`. pcg_meshwork(timestamp=root_ts) does exactly
        # this for an object retired before the oldest surviving version.
        #
        # This branch's condition used to read `timestamp_query > timestamp_mat`, the same
        # expression as the branch above, so it was unreachable: every such query fell through to
        # `else` and was never remapped. The caller's id went straight into SQL against a table
        # that does not contain it, silently returning zero rows -- measured on minniev7
        # 2026-08-18, a query below the cliff returned 0 rows where the answer was 10,701.
        #
        # The forward mapping cannot come from get_past_ids: the server never populates
        # future_id_map (verified empty for every combination tried, including ones where a forward
        # id demonstrably exists), and caveclient documents timestamp_future as "Not implemented on
        # the server currently". get_latest_roots answers the same question -- "which ids at time T
        # contain parts of this object" -- and does work.
        #
        # NOTE get_latest_roots takes a SCALAR root_id. Passing a list silently returns the
        # expansion of the first one only, so this must loop. That is one chunkedgraph call per
        # filtered root id, where the branch above needs a single call for all of them; worth
        # batching if multi-root filters become common on this path.
        future_id_map = {}
        for rid in root_ids:
            rid = int(rid)
            mat_ids = np.asarray(
                cg_client.get_latest_roots(rid, timestamp=timestamp_mat), dtype=np.int64
            )
            if len(mat_ids) == 0:
                warnings.append(
                    f"root_id {rid} has no corresponding ids at the materialized timestamp "
                    f"{timestamp_mat}; results for it will be empty"
                )
            future_id_map[rid] = mat_ids
        id_mapping = {
            "future_id_map": future_id_map,
            # Deliberately empty. This is returned as `query_map` and applied by update_rootids via
            # pandas .replace(), which needs scalar->scalar -- but a materialized-era id can map
            # back to several query-era ids, so no such mapping exists in general. It does not need
            # to: update_rootids corrects result root ids by re-looking up every supervoxel at the
            # query timestamp (get_roots(svids, timestamp=timestamp)). The branch above already
            # depends on exactly that, since its future_id_map is always empty too.
            "past_id_map": {},
        }
        mat_map_str = "future_id_map"
        query_map_str = "past_id_map"
    else:
        # Equal timestamps: the materialized table already stores query-time ids.
        return filters, {}, warnings

    if len(id_mapping[mat_map_str]) == 0:
        return filters, {}, warnings

    for filter in filters:
        if filter is not None:
            new_filter = defaultdict(lambda: None)
            for table, filter_dict in filter.items():
                if filter_dict is None:
                    new_filter[table] = defaultdict(lambda: None)
                else:
                    new_filter[table] = defaultdict(lambda: None)
                    for col, root_ids_filt in filter_dict.items():
                        if allow_invalid_root_ids:
                            root_ids_filt = np.array(root_ids_filt)[
                                np.isin(root_ids_filt, root_ids)
                            ]
                        if col.endswith("root_id"):
                            if not isinstance(root_ids_filt, (Iterable, np.ndarray)):
                                new_filter[table][col] = id_mapping[mat_map_str].get(
                                    root_ids_filt, np.empty(dtype=np.int64, shape=0)
                                )
                            else:
                                new_filter[table][col] = np.concatenate(
                                    [
                                        id_mapping[mat_map_str].get(
                                            v, np.empty(dtype=np.int64, shape=0)
                                        )
                                        for v in root_ids_filt
                                    ],
                                )
                        else:
                            new_filter[table][col] = root_ids_filt
            new_filters.append(new_filter)
        else:
            new_filters.append(None)
    return new_filters, id_mapping[query_map_str], warnings

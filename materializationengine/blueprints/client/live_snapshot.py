"""A table as it was at a timestamp: the starting point of the table live query, and of
every base table a recomputed view reads.

snapshot_table_at:
1. picks the frozen version (resolve_live_version);
2. maps the query's root-id filters to the version's ids (remap_query);
3. reads the version's matching rows from a FrozenSource;
4. for a live-live query, reads the annotation changes made between the version and the
   timestamp from production;
5. looks up every root id of both again at the timestamp, in one batch (update_rootids_many);
6. combines them (combine_queries) and applies the filters to the result.

A FrozenSource reads a frozen version's rows. PostgresFrozenSource reads the frozen database;
a source over the version's Delta lakes can implement the same interface later. Production's
changes always come from the production database.
"""

import datetime
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pytz
from dynamicannotationdb.models import AnalysisVersion
from flask import abort, current_app

from materializationengine.blueprints.client.common import sql_query_warning
from materializationengine.blueprints.client.live_common import (
    LiveVersion,
    apply_filters,
    resolve_live_version,
)
from materializationengine.blueprints.client.new_query import (
    RerootFrame,
    remap_query,
    strip_root_id_filters,
    update_rootids_many,
)
from materializationengine.blueprints.client.query_manager import QueryManager
from materializationengine.blueprints.client.utils import collect_crud_columns
from materializationengine.chunkedgraph_gateway import chunkedgraph_cache
from materializationengine.database import db_manager
from materializationengine.info_client import get_relevant_datastack_info
from materializationengine.models import MaterializedMetadata
from materializationengine.request_db import request_db_session


class SnapshotTooLarge(Exception):
    """A snapshot asked for at most max_rows rows matched more: using it truncated would be
    wrong (a recomputed view would aggregate a partial table)."""


class FrozenSource(ABC):
    """Reads a frozen version's rows of a table."""

    @abstractmethod
    def frozen_table(self, live_version: LiveVersion, user_data: dict,
                     random_sample: Optional[float] = None) -> Tuple[Optional[pd.DataFrame], Dict]:
        """The version's rows of user_data["table"] that match user_data's filters, with root
        ids as of the version: (df, {table: {column: df column}}), or (None, {}) if the table
        has no rows. Positions come back as <col>_x/_y/_z, scaled to
        user_data["desired_resolution"]; at most user_data["limit"] rows."""


class PostgresFrozenSource(FrozenSource):
    """The frozen version's database."""

    def __init__(self, direct_sql_pandas: bool = False):
        self.direct_sql_pandas = direct_sql_pandas

    def frozen_table(self, live_version, user_data, random_sample=None):
        datastack = live_version.datastack
        mat_version = live_version.version
        aligned_volume = live_version.aligned_volume
        pcg_table_name = live_version.pcg_table_name
        split_mode = not live_version.is_merged
        direct_sql_pandas = self.direct_sql_pandas
        mat_db_name = f"{datastack}__mat{mat_version}"
        with db_manager.session_scope(mat_db_name) as session:    
            mat_row_count = (
                session.query(MaterializedMetadata.row_count)
                .filter(MaterializedMetadata.table_name == user_data["table"])
                .scalar()
            )
            # Validate random_sample to prevent TABLESAMPLE errors
            if random_sample is not None:
                if not np.isfinite(random_sample) or random_sample <= 0:
                    print(f"WARNING: Invalid random_sample: {random_sample}, setting to None")
                    random_sample = None
                elif mat_row_count <= 0:
                    print(f"WARNING: Invalid mat_row_count: {mat_row_count}, setting random_sample to None")
                    random_sample = None
                elif random_sample >= mat_row_count:
                    random_sample = None
                else:
                    percentage = (100.0 * random_sample) / mat_row_count
                    if not np.isfinite(percentage) or percentage <= 0:
                        print(f"WARNING: Invalid percentage calculation: {percentage}, setting random_sample to None")
                        random_sample = None
                    elif percentage > 100.0:
                        print(f"WARNING: Percentage > 100%: {percentage}, setting random_sample to None")
                        random_sample = None
                    else:
                        random_sample = percentage

            if mat_row_count:
                # Decide between TABLESAMPLE and hash-based sampling based on sample size
                hash_config = user_data.get("hash_sampling_config")
                use_hash_sampling = False
                use_random_sample = random_sample
            
                if hash_config and hash_config.get("enabled"):
                    # Use QUERY_LIMIT_SIZE from Flask config instead of parameter
                    max_points = current_app.config.get("PRECOMPUTED_OVERVIEW_MAX_SIZE", 50000)
                
                    # Get configurable threshold for switching from TABLESAMPLE to hash sampling
                    hash_sampling_threshold = current_app.config.get("HASH_SAMPLING_THRESHOLD_PERCENT", 5.0)
                    volume_fraction = hash_config.get("volume_fraction", 1.0)
                
                    # Validate volume_fraction to prevent invalid calculations
                    if not np.isfinite(volume_fraction) or volume_fraction <= 0:
                        print(f"WARNING: Invalid volume_fraction in hash_config: {volume_fraction}, using 1.0")
                        volume_fraction = 1.0
                    elif volume_fraction > 1.0:
                        print(f"WARNING: volume_fraction > 1.0 in hash_config: {volume_fraction}, capping at 1.0")
                        volume_fraction = 1.0
                    
                    # Calculate what percentage of the table we need to sample
                    if mat_row_count > 0 and volume_fraction > 0:
                        sample_percentage = (max_points * 100.0) / (mat_row_count * volume_fraction)
                    else:
                        print(f"WARNING: Invalid values for percentage calculation: mat_row_count={mat_row_count}, volume_fraction={volume_fraction}")
                        sample_percentage = 100.0  # Fallback to no sampling
                
                    if sample_percentage >= 100.0:  # Table is small enough - show all points
                        # No sampling needed, table has fewer rows than QUERY_LIMIT_SIZE
                        use_hash_sampling = False
                        use_random_sample = None
                    elif sample_percentage < hash_sampling_threshold:  # Less than threshold - use TABLESAMPLE
                        # Calculate percentage needed (with some buffer to account for randomness)
                        use_random_sample = sample_percentage
                        # Validate that use_random_sample is valid for TABLESAMPLE
                        if not np.isfinite(use_random_sample) or use_random_sample <= 0:
                            print(f"WARNING: Invalid use_random_sample: {use_random_sample}, switching to hash sampling")
                            use_hash_sampling = True
                            use_random_sample = None
                        elif use_random_sample > 100.0:
                            print(f"WARNING: use_random_sample > 100%: {use_random_sample}, capping at 100%")
                            use_random_sample = 100.0
                            use_hash_sampling = False
                        else:
                            use_hash_sampling = False
                    else:  # Threshold to 100% of table - use hash-based sampling
                        use_hash_sampling = True
                        use_random_sample = None  # Don't use TABLESAMPLE when using hash sampling
            
                # setup a query manager
                qm = QueryManager(
                    mat_db_name,
                    segmentation_source=pcg_table_name,
                    meta_db_name=aligned_volume,
                    split_mode=split_mode,
                    random_sample=use_random_sample,
                    direct_sql_pandas=direct_sql_pandas
                )
                qm.configure_query(user_data)
                qm.apply_filter({user_data["table"]: {"valid": True}}, qm.apply_equal_filter)
            
                # Apply hash-based sampling if determined above
                if use_hash_sampling:
                    qm.add_hash_spatial_sampling(
                        table_name=hash_config["table_name"],
                        spatial_column=hash_config["spatial_column"], 
                        max_points=max_points,  # Use the max_points from QUERY_LIMIT_SIZE
                        total_row_count=mat_row_count
                    )
            
                # return the result
                df, column_names = qm.execute_query(
                    desired_resolution=user_data["desired_resolution"]
                )
                return df, column_names
        return None, {}


def production_changes(aligned_volume_name: str, segmentation_source: str, user_data: dict,
                       chosen_timestamp: datetime.datetime, direct_sql_pandas: bool = False):
    """The rows of user_data["table"] created or deleted between the version and the query
    timestamp, from production, with their created/deleted/superceded_id columns and root ids
    as production has them: (df, column_names)."""
    user_timestamp = user_data["timestamp"]
    if chosen_timestamp < user_timestamp:
        start_time = chosen_timestamp
        end_time = user_timestamp
    elif chosen_timestamp > user_timestamp:
        start_time = user_timestamp
        end_time = chosen_timestamp
    else:
        abort(400, "do not use live live query to query a materialized timestamp")

    # setup a query manager on production database with split tables
    qm = QueryManager(
        aligned_volume_name,
        segmentation_source,
        split_mode=True,
        split_mode_outer=True,
        direct_sql_pandas=direct_sql_pandas
    )
    user_data_modified = strip_root_id_filters(user_data)

    qm.configure_query(user_data_modified)
    qm.select_column(user_data["table"], "created")
    qm.select_column(user_data["table"], "deleted")
    qm.select_column(user_data["table"], "superceded_id")
    qm.apply_table_crud_filter(user_data["table"], start_time, end_time)
    df, column_names = qm.execute_query(
        desired_resolution=user_data["desired_resolution"]
    )

    return df, column_names


@dataclass
class Snapshot:
    df: Optional[pd.DataFrame]
    column_names: Dict[str, Dict[str, str]]
    live_version: LiveVersion
    mat_warnings: List[str] = field(default_factory=list)
    prod_warnings: List[str] = field(default_factory=list)
    remap_warnings: List[str] = field(default_factory=list)


def _limit_warning(df, user_data, indent):
    # the indent is the table live query's warning text exactly, as it always read (its
    # source string was continued over a line)
    return (f"result has {len(df)} entries, which is equal or more {indent}"
            f"than limit of {user_data['limit']} there may be more results which are not shown")


def snapshot_table_at(datastack_name: str, user_data: dict, *, allow_invalid_root_ids: bool = False,
                      allow_missing_lookups: bool = True, random_sample: Optional[float] = None,
                      direct_sql_pandas: bool = False, live_live: bool = True,
                      source: Optional[FrozenSource] = None, max_rows: Optional[int] = None,
                      cg_client=None, allow_empty: bool = False) -> Snapshot:
    """user_data["table"]'s rows at user_data["timestamp"] that match user_data's filters.

    user_data is a table live query's payload (V2QuerySchema). live_live: include production's
    changes after the version. max_rows: raise SnapshotTooLarge rather than return a
    truncated table (user_data["limit"] is then ignored). allow_empty: a table with no rows at
    all (not in the version, nothing in production) gives a Snapshot whose df is None, where
    the table live query answers 400."""
    source = source or PostgresFrozenSource(direct_sql_pandas=direct_sql_pandas)
    if max_rows is not None:
        user_data["limit"] = max_rows + 1
    live_version = resolve_live_version(datastack_name, user_data)
    if cg_client is None:
        cg_client = chunkedgraph_cache.get_client(live_version.pcg_table_name)

    meta_db_aligned_volume, _ = get_relevant_datastack_info(datastack_name)
    with request_db_session(meta_db_aligned_volume) as meta_db:
        md = meta_db.database.get_table_metadata(user_data["table"])
        if not user_data.get("desired_resolution", None):
            user_data["desired_resolution"] = [
                md["voxel_resolution_x"],
                md["voxel_resolution_y"],
                md["voxel_resolution_z"],
            ]

    modified_user_data, query_map, remap_warnings = remap_query(
        user_data, live_version.timestamp_utc, cg_client, allow_invalid_root_ids)
    mat_df, column_names = source.frozen_table(live_version, modified_user_data, random_sample=random_sample)

    prod_df, column_names_prod = None, {}
    last_modified = pytz.utc.localize(md["last_modified"])
    if live_live and (last_modified > live_version.timestamp_utc or last_modified > user_data["timestamp"]):
        prod_aligned_volume, prod_pcg_table_name = get_relevant_datastack_info(datastack_name)
        cg_for_prod = cg_client
        if live_version.pcg_table_name != prod_pcg_table_name:
            cg_for_prod = chunkedgraph_cache.get_client(prod_pcg_table_name)
        prod_df, column_names_prod = production_changes(
            prod_aligned_volume, prod_pcg_table_name, user_data, live_version.timestamp_utc,
            direct_sql_pandas=direct_sql_pandas)
        if mat_df is None and prod_df is not None:
            column_names = column_names_prod
    else:
        cg_for_prod = cg_client

    if max_rows is not None:
        for df in (mat_df, prod_df):
            if df is not None and len(df) > max_rows:
                raise SnapshotTooLarge(f"{user_data['table']} has more than {max_rows} matching rows")

    if allow_empty and mat_df is None and prod_df is None:
        return Snapshot(None, {}, live_version)

    # one reroot for both, when they share a segmentation (they do unless a public
    # datastack's version reads its private parent's)
    frames = [RerootFrame(mat_df, query_map), RerootFrame(prod_df, {}, allow_missing_lookups)]
    if cg_for_prod is cg_client:
        (mat_df, mat_warnings), (prod_df, prod_warnings) = update_rootids_many(
            frames, user_data["timestamp"], cg_client)
    else:
        (mat_df, mat_warnings), = update_rootids_many(frames[:1], user_data["timestamp"], cg_client)
        (prod_df, prod_warnings), = update_rootids_many(frames[1:], user_data["timestamp"], cg_for_prod)
    if mat_df is not None:
        if "limit" in user_data and len(mat_df) >= user_data["limit"]:
            mat_warnings.append(_limit_warning(mat_df, user_data, "        "))
        if not direct_sql_pandas:
            mat_warnings.append(sql_query_warning)
    if prod_df is not None and "limit" in user_data and len(prod_df) >= user_data["limit"]:
        prod_warnings.append(_limit_warning(prod_df, user_data, "    "))

    df = combine_queries(mat_df, prod_df, live_version, user_data, column_names, column_names_prod)
    df = apply_filters(df, user_data, column_names)
    remap_warnings = remap_warnings if isinstance(remap_warnings, list) else (
        [remap_warnings] if remap_warnings else [])
    return Snapshot(df, column_names, live_version, mat_warnings, prod_warnings, remap_warnings)

def combine_queries(
    mat_df: pd.DataFrame,
    prod_df: pd.DataFrame,
    chosen_version: AnalysisVersion,
    user_data: dict,
    column_names: dict,
    column_names_prod: dict,
) -> pd.DataFrame:
    """combine a materialized query with an production query
       will remove deleted rows from materialized query,
       strip deleted entries from prod_df remove any CRUD columns
       and then append the two dataframes together to be a coherent
       result.

    Args:
        mat_df (pd.DataFrame): _description_
        prod_df (pd.DataFrame): _description_
        user_data (dict): _description_
        

    Returns:
        pd.DataFrame: _description_
    """
    crud_columns, created_columns = collect_crud_columns(column_names=column_names_prod)
    if mat_df is not None:
        if len(mat_df) == 0:
            if prod_df is None:
                return mat_df.drop(columns=crud_columns, axis=1, errors="ignore")
            else:
                mat_df = None
    user_timestamp = user_data["timestamp"]
    chosen_timestamp = pytz.utc.localize(chosen_version.time_stamp)
    table = user_data["table"]
    if mat_df is not None:
        mat_df = mat_df.set_index(column_names[table]["id"])
    if prod_df is not None:
        prod_df = prod_df.set_index(column_names[table]["id"])
    if (prod_df is None) and (mat_df is None):
        abort(400, f"This query on table {user_data['table']} returned no results")

    # if there is nothing to combine, just return the prod table to reflect 
    # schema with no rows
    if (mat_df is None) and len(prod_df)==0:
        cut_prod_df = prod_df.drop(crud_columns, axis=1,errors="ignore")
        if len(created_columns) > 0:
            cut_prod_df = cut_prod_df.drop(created_columns, axis=1,errors="ignore")
        return cut_prod_df.reset_index()

    if prod_df is not None:
        # if we are moving forward in time
        if chosen_timestamp < user_timestamp:
            deleted_between = (
                prod_df[column_names_prod[table]["deleted"]] > chosen_timestamp
            ) & (prod_df[column_names_prod[table]["deleted"]] < user_timestamp)
            created_between = (
                prod_df[column_names_prod[table]["created"]] > chosen_timestamp
            ) & (prod_df[column_names_prod[table]["created"]] < user_timestamp)

            to_delete_in_mat = deleted_between & ~created_between
            to_add_in_mat = created_between & ~deleted_between
            if len(prod_df[deleted_between].index) > 0:
                cut_prod_df = prod_df.drop(prod_df[deleted_between].index, axis=0)
            else:
                cut_prod_df = prod_df
        else:
            deleted_between = (
                prod_df[column_names_prod[table]["deleted"]] > user_timestamp
            ) & (prod_df[column_names_prod[table]["deleted"]] < chosen_timestamp)
            created_between = (
                prod_df[column_names_prod[table]["created"]] > user_timestamp
            ) & (prod_df[column_names_prod[table]["created"]] < chosen_timestamp)
            to_delete_in_mat = created_between & ~deleted_between
            to_add_in_mat = deleted_between & ~created_between
            if len(prod_df[created_between].index) > 0:
                cut_prod_df = prod_df.drop(prod_df[created_between].index, axis=0)
            else:
                cut_prod_df = prod_df
        # # delete those rows from materialized dataframe

        cut_prod_df = cut_prod_df.drop(crud_columns, axis=1)

        if mat_df is not None:
            created_columns = [c for c in created_columns if c not in mat_df]
            if len(created_columns) > 0:
                cut_prod_df = cut_prod_df.drop(created_columns, axis=1)

            if len(prod_df[to_delete_in_mat].index) > 0:
                mat_df = mat_df.drop(
                    prod_df[to_delete_in_mat].index, axis=0, errors="ignore"
                )
            comb_df = pd.concat([cut_prod_df, mat_df])
        else:
            comb_df = prod_df[to_add_in_mat].drop(
                columns=crud_columns, axis=1, errors="ignore"
            )
    else:
        comb_df = mat_df.drop(columns=crud_columns, axis=1, errors="ignore")

    return comb_df.reset_index()



"""Pieces shared by the live (timestamp) query paths for tables and for views.

- get_closest_versions / resolve_live_version: which frozen version a timestamp query starts
  from (the newest valid one at or before the timestamp, else the oldest after it), with a
  public datastack's version mapped to its private parent.
- apply_filters: a query's filters applied to a DataFrame, after its root ids were moved to
  the query timestamp.
"""

import datetime
from dataclasses import dataclass

import pytz
from dynamicannotationdb.models import AnalysisVersion
from flask import abort, current_app

from materializationengine.database import db_manager
from materializationengine.info_client import get_relevant_datastack_info
from materializationengine.schemas import AnalysisVersionSchema


def get_closest_versions(datastack_name: str, timestamp: datetime.datetime):
    avn, _ = get_relevant_datastack_info(datastack_name)
    analysis_version_schema = AnalysisVersionSchema()

    with db_manager.session_scope(avn) as session:
        # the valid version closest to the timestamp while still older than it
        past_version = (
            session.query(AnalysisVersion)
            .filter(AnalysisVersion.datastack == datastack_name)
            .filter(AnalysisVersion.valid == True)  # noqa: E712
            .filter(AnalysisVersion.time_stamp <= timestamp)
            .order_by(AnalysisVersion.time_stamp.desc())
            .first()
        )
        past_v_data = analysis_version_schema.dump(past_version) if past_version else None

        # the valid version closest to the timestamp while still newer than it
        future_version = (
            session.query(AnalysisVersion)
            .filter(AnalysisVersion.datastack == datastack_name)
            .filter(AnalysisVersion.valid == True)  # noqa: E712
            .filter(AnalysisVersion.time_stamp >= timestamp)
            .order_by(AnalysisVersion.time_stamp.asc())
            .first()
        )
        future_v_data = analysis_version_schema.dump(future_version) if future_version else None
    return past_v_data, future_v_data, avn


@dataclass
class LiveVersion:
    """The frozen version a live query starts from."""

    version: int
    time_stamp: datetime.datetime  # naive UTC, as AnalysisVersion stores it
    timestamp_utc: datetime.datetime
    is_merged: bool
    datastack: str  # the datastack whose frozen database is queried (a public one's private parent)
    aligned_volume: str  # that datastack's aligned volume
    pcg_table_name: str  # and its segmentation

    @property
    def mat_db_name(self) -> str:
        return f"{self.datastack}__mat{self.version}"


def resolve_live_version(datastack_name: str, user_data: dict) -> LiveVersion:
    """The frozen version a query at user_data["timestamp"] starts from.

    A public datastack's versions are views of its private parent's: the parent's frozen
    database is queried, and a timestamp after the parent's newest version is clamped to it
    (user_data["timestamp"] is updated in place)."""
    past_ver, future_ver, aligned_vol = get_closest_versions(datastack_name, user_data["timestamp"])
    if (past_ver is None) and (future_ver is None):
        abort(400, "there is no future or past version for this timestamp, is materialization broken?")
    chosen_version = past_ver if past_ver is not None else future_ver

    time_stamp = chosen_version["time_stamp"]
    if isinstance(time_stamp, str):
        time_stamp = datetime.datetime.fromisoformat(time_stamp)
    parent_version_id = chosen_version.get("parent_version")

    effective_datastack = datastack_name
    # map public version datastacks to their private versions
    if parent_version_id is not None:
        with db_manager.session_scope(aligned_vol) as session:
            parent = session.query(AnalysisVersion).filter(AnalysisVersion.id == parent_version_id).one_or_none()
            if parent:
                effective_datastack = parent.datastack
                newest_in_parent = (
                    session.query(AnalysisVersion)
                    .filter(AnalysisVersion.datastack == effective_datastack)
                    .order_by(AnalysisVersion.time_stamp.desc())
                    .first()
                )
                if newest_in_parent and user_data["timestamp"] > pytz.utc.localize(newest_in_parent.time_stamp):
                    user_data["timestamp"] = pytz.utc.localize(newest_in_parent.time_stamp)
            else:
                current_app.logger.warning(
                    f"Parent version ID {parent_version_id} not found in DB {aligned_vol} "
                    f"for datastack {chosen_version['datastack']}")

    aligned_volume, pcg_table_name = get_relevant_datastack_info(effective_datastack)
    return LiveVersion(
        version=chosen_version["version"],
        time_stamp=time_stamp,
        timestamp_utc=pytz.utc.localize(time_stamp),
        is_merged=chosen_version["is_merged"],
        datastack=effective_datastack,
        aligned_volume=aligned_volume,
        pcg_table_name=pcg_table_name,
    )


_COMPARISONS = (
    ("filter_equal_dict", lambda s, v: s == v),
    ("filter_greater_dict", lambda s, v: s > v),
    ("filter_less_dict", lambda s, v: s < v),
    ("filter_greater_equal_dict", lambda s, v: s >= v),
    ("filter_less_equal_dict", lambda s, v: s <= v),
)


def apply_filters(df, user_data, column_names):
    """Keep the rows of df that pass the query's in/out/equal/comparison filters.
    column_names maps {table: {column: df column}}."""
    filter_in_dict = user_data.get("filter_in_dict", None)
    filter_out_dict = user_data.get("filter_out_dict", None)

    if filter_in_dict:
        for table, filter in filter_in_dict.items():
            for col, val in filter.items():
                df = df[df[column_names[table][col]].isin(val)]
    if filter_out_dict:
        for table, filter in filter_out_dict.items():
            for col, val in filter.items():
                df = df[~df[column_names[table][col]].isin(val)]
    for key, keep in _COMPARISONS:
        for table, filter in (user_data.get(key, None) or {}).items():
            for col, val in filter.items():
                colname = column_names[table][col]
                df = df[keep(df[colname], val)]
    return df

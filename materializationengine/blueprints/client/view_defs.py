"""View definitions and base-table columns, read from a database.

The inputs the pure modules (lake_views, view_live_analysis) need, from production or from a
frozen version: every view's SQL (pg_get_viewdef) and columns, and every annotation table's
columns as a snapshot of it holds them (points as <col>_x/_y/_z, its segmentation table's
columns alongside).
"""

import json
from typing import Dict, List, Tuple

from sqlalchemy import text

_SYSTEM_VIEWS = ("geography_columns", "geometry_columns", "raster_columns", "raster_overviews")


def view_definitions(engine) -> Tuple[Dict[str, str], Dict[str, List[Dict]]]:
    """Every view's definition (pg_get_viewdef) and columns ({"name", "type"}), by name."""
    rows = engine.execute(text("""
        SELECT c.relname, pg_get_viewdef(c.oid, true),
               (SELECT json_agg(json_build_object('name', a.attname, 'type', format_type(a.atttypid, a.atttypmod))
                                ORDER BY a.attnum)
                FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind IN ('v', 'm')
          AND c.relname NOT IN :system
    """), system=_SYSTEM_VIEWS).fetchall()
    defs, cols = {}, {}
    for name, definition, columns in rows:
        defs[name] = definition
        cols[name] = json.loads(columns) if isinstance(columns, str) else (columns or [])
    return defs, cols


def table_columns(engine) -> Dict[str, List[Dict]]:
    """Every ordinary table's columns ({"name", "type"}), by name."""
    rows = engine.execute(text("""
        SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')
        ORDER BY c.relname, a.attnum
    """)).fetchall()
    out: Dict[str, List[Dict]] = {}
    for table, column, type_ in rows:
        out.setdefault(table, []).append({"name": column, "type": type_})
    return out


def lake_types(tables: Dict[str, List[Dict]], pcg: str) -> Dict[str, Dict[str, str]]:
    """Each annotation table's columns as a snapshot holds them, in order, with their Postgres
    types: its own columns, points split into <col>_x/_y/_z integers, then its segmentation
    table's (<table>__<pcg>) columns but id. A frozen version's merged tables already hold the
    segmentation columns."""
    out = {}
    for table, cols in tables.items():
        if table.endswith(f"__{pcg}") or table in ("spatial_ref_sys",):
            continue
        types: Dict[str, str] = {}
        for c in cols:
            if c["type"].startswith("geometry"):
                types.update({f"{c['name']}_{a}": "integer" for a in ("x", "y", "z")})
            else:
                types[c["name"]] = c["type"]
        for c in tables.get(f"{table}__{pcg}", []):
            if c["name"] != "id":
                types.setdefault(c["name"], c["type"])
        out[table] = types
    return out


def lake_columns(tables: Dict[str, List[Dict]], pcg: str) -> Dict[str, List[str]]:
    """The names alone (lake_types), as the view analysis takes them."""
    return {table: list(types) for table, types in lake_types(tables, pcg).items()}

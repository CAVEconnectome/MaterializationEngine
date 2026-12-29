"""Which way a CAVE view can be queried at an arbitrary timestamp, read from its SQL.

A frozen version stores root ids as of the version. Moving a table to another moment means
re-looking-up each `<prefix>root_id` from its `<prefix>supervoxel_id` (update_rootids). For a
view that works only if the view never *uses* a root id: every root column must reach the
output untouched (selected, or COALESCEd), next to a supervoxel column that came from the same
rows in the same way, so rerooting the view's rows gives what the view would say at T. A view
that joins, groups, filters, deduplicates or computes on root ids (single_neurons counts the
neurons on each root; connections_with_nuclei groups synapses by root pair) gives different
rows at T, so it has to be recomputed from base tables rerooted at T instead.

analyze_view expands the view to base tables (lake_views.expand_view), qualifies it with
sqlglot, follows every output column back to base-table columns, and finds every place a root
column is used other than being passed through. classify turns that into a mode:

- REROOT: query the frozen view and reroot its rows.
- RECOMPUTE: run the view's SQL over base tables rerooted at T.
- UNSUPPORTED: the SQL can't be expanded or analyzed (reason says why).

Pure functions of view definitions and column lists: no database, request or app, so the
module can move to a shared (client and server) package unchanged.
"""

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set, Tuple

import sqlglot
from sqlglot import exp
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope, traverse_scope

from materializationengine.blueprints.client import lake_views as lv

REROOT = "reroot"
RECOMPUTE = "recompute"
UNSUPPORTED = "unsupported"

# sqlglot renamed Union scopes to set operations (UNION, INTERSECT, EXCEPT) in v26
SetOperation = getattr(exp, "SetOperation", exp.Union)


def _branches(scope: Scope) -> List[Scope]:
    return getattr(scope, "set_operation_scopes", None) or getattr(scope, "union_scopes", None) or []


ROOT_SUFFIX = "root_id"
SV_SUFFIX = "supervoxel_id"


@dataclass(frozen=True)
class Source:
    """One base-table column, on one appearance of the table in the expanded view."""

    table: str
    column: str
    instance: int  # identity of the table's appearance (a table can be read several times)

    @property
    def is_root(self) -> bool:
        return self.column.endswith(ROOT_SUFFIX)


@dataclass(frozen=True)
class Lineage:
    """Where a column's values come from.

    passthrough: one base column, unchanged (casts allowed). coalesce: the first non-null of
    base columns, in order. union: a UNION ALL's column, one lineage per branch. derived:
    anything else, computed from `sources`."""

    kind: str
    sources: Tuple[Source, ...]
    branches: Tuple["Lineage", ...] = ()  # kind "union": the column in each branch of a UNION ALL

    @property
    def roots(self) -> List[Source]:
        return [s for s in self.sources if s.is_root]


@dataclass
class ViewLiveProfile:
    name: str
    mode: str
    reason: str = ""
    tables: Set[str] = field(default_factory=set)
    columns: Dict[str, Lineage] = field(default_factory=dict)
    root_pairs: Dict[str, str] = field(default_factory=dict)  # output root column -> its supervoxel column
    unpaired_roots: List[str] = field(default_factory=list)
    root_logic: List[str] = field(default_factory=list)  # where root ids are used, as SQL snippets


# --- lineage --------------------------------------------------------------------------------


def _strip(e: exp.Expression) -> exp.Expression:
    while isinstance(e, (exp.Alias, exp.Paren, exp.Cast, exp.TryCast)):
        e = e.this
    return e


def _columns_in_scope(e: exp.Expression) -> Iterable[exp.Column]:
    """Columns of `e` that belong to its own scope: not those inside a subquery."""
    stack = [e]
    while stack:
        node = stack.pop()
        if isinstance(node, exp.Column):
            yield node
            continue
        if node is not e and isinstance(node, (exp.Subquery, exp.Select, SetOperation)):
            continue
        for child in node.iter_expressions():
            stack.append(child)


def _projection(select: exp.Expression, name: str) -> Optional[exp.Expression]:
    for e in select.expressions:
        if e.alias_or_name == name:
            return e
    return None


class _Lineages:
    def __init__(self):
        self._memo: Dict[Tuple[int, str], Lineage] = {}

    def column(self, col: exp.Column, scope: Scope) -> Lineage:
        source = scope.sources.get(col.table)
        if isinstance(source, exp.Table):
            return Lineage("passthrough", (Source(source.name, col.name, id(source)),))
        if isinstance(source, Scope):
            return self.output(source, col.name)
        return Lineage("derived", ())  # a correlated or unknown reference: no base columns

    def output(self, scope: Scope, name: str) -> Lineage:
        key = (id(scope.expression), name)
        if key in self._memo:
            return self._memo[key]
        if _branches(scope):
            # a UNION's columns take the first branch's names; match the others by position
            names = scope.expression.named_selects
            idx = names.index(name) if name in names else None
            parts = []
            for branch in _branches(scope):
                if idx is not None and isinstance(branch.expression, exp.Select) \
                        and idx < len(branch.expression.selects):
                    parts.append(self.expression(branch.expression.selects[idx], branch))
                else:
                    parts.append(self.output(branch, name))
            sources = tuple(src for p in parts for src in p.sources)
            dedup = bool(scope.expression.args.get("distinct"))  # UNION, not UNION ALL
            if not dedup and all(p.kind in ("passthrough", "coalesce", "union") for p in parts):
                result = Lineage("union", sources, tuple(parts))
            else:
                result = Lineage("derived", sources)
        else:
            proj = _projection(scope.expression, name)
            result = Lineage("derived", ()) if proj is None else self.expression(proj, scope)
        self._memo[key] = result
        return result

    def expression(self, e: exp.Expression, scope: Scope) -> Lineage:
        inner = _strip(e)
        if isinstance(inner, exp.Column):
            return self.column(inner, scope)
        if isinstance(inner, exp.Coalesce):
            parts = [self.expression(a, scope) for a in [inner.this, *inner.expressions]]
            if all(p.kind in ("passthrough", "coalesce") for p in parts):
                return Lineage("coalesce", tuple(s for p in parts for s in p.sources))
            return Lineage("derived", tuple(s for p in parts for s in p.sources))
        sources = []
        for col in _columns_in_scope(inner):
            sources.extend(self.column(col, scope).sources)
        return Lineage("derived", tuple(sources))


# --- where roots are used -------------------------------------------------------------------


def _null_test(col: exp.Column) -> bool:
    """`col IS [NOT] NULL`: rerooting never changes whether a root id is null."""
    parent = col.parent
    return isinstance(parent, exp.Is) and isinstance(parent.expression, exp.Null)


def _roots_in(e: exp.Expression, scope: Scope, lineages: _Lineages) -> List[Source]:
    out = []
    for col in _columns_in_scope(e):
        if _null_test(col):
            continue
        out.extend(lineages.column(col, scope).roots)
    return out


def _root_logic(scope: Scope, lineages: _Lineages) -> List[str]:
    """Places in one scope where a root id decides rows or values."""
    found = []
    select = scope.expression
    if not isinstance(select, exp.Select):
        if isinstance(select, exp.Union) and select.args.get("distinct"):  # UNION, not UNION ALL
            names = select.named_selects
            if any(lineages.output(scope, n).roots for n in names):
                found.append(f"UNION (deduplicating) over root ids: {select.sql()[:120]}")
        return found

    def check(label: str, e: Optional[exp.Expression]):
        if e is not None and _roots_in(e, scope, lineages):
            found.append(f"{label}: {e.sql()[:160]}")

    check("WHERE", select.args.get("where"))
    check("HAVING", select.args.get("having"))
    check("QUALIFY", select.args.get("qualify"))
    check("GROUP BY", select.args.get("group"))
    if select.args.get("limit") or select.args.get("offset"):
        check("ORDER BY with LIMIT", select.args.get("order"))
    for join in select.args.get("joins") or []:
        check("JOIN", join.args.get("on"))
        for ident in join.args.get("using") or []:
            for alias in (join.this.alias_or_name, *(s for s in scope.selected_sources if s != join.this.alias_or_name)):
                lin = lineages.column(exp.column(ident.name, table=alias), scope)
                if lin.roots:
                    found.append(f"JOIN USING ({ident.name})")
                    break
    distinct = select.args.get("distinct")
    for proj in select.expressions:
        lin = lineages.expression(proj, scope)
        if lin.kind == "derived" and lin.roots:
            found.append(f"computed from a root id: {proj.sql()[:160]}")
        elif distinct and lin.roots:
            found.append(f"DISTINCT over a root id: {proj.alias_or_name}")
        for window in proj.find_all(exp.Window):
            check("window", window.args.get("partition_by") and exp.Tuple(expressions=window.args["partition_by"]))
            check("window ORDER BY", window.args.get("order"))
    return found


# --- pairing --------------------------------------------------------------------------------


def _parallel(root: Lineage, sv: Lineage) -> bool:
    """The supervoxel column comes from the same rows, the same way, as the root column."""
    if root.kind != sv.kind or root.kind == "derived" or len(root.sources) != len(sv.sources):
        return False
    if root.kind == "union":
        return len(root.branches) == len(sv.branches) and all(
            _parallel(r, s) for r, s in zip(root.branches, sv.branches))
    for r, s in zip(root.sources, sv.sources):
        if r.instance != s.instance or not r.is_root or not s.column.endswith(SV_SUFFIX):
            return False
        if r.column[: -len(ROOT_SUFFIX)] != s.column[: -len(SV_SUFFIX)]:
            return False
    return True


def _pairs(columns: Dict[str, Lineage]) -> Tuple[Dict[str, str], List[str]]:
    pairs, unpaired = {}, []
    for name, lin in columns.items():
        if not lin.roots:
            continue
        if lin.kind == "derived":  # computed from a root: not a root id any more, and can't be rerooted
            unpaired.append(name)
            continue
        sv = name[: -len(ROOT_SUFFIX)] + SV_SUFFIX if name.endswith(ROOT_SUFFIX) else None
        if sv in columns and _parallel(lin, columns[sv]):
            pairs[name] = sv
        else:
            unpaired.append(name)
    return pairs, unpaired


# --- entry points ---------------------------------------------------------------------------


def _schema(lake_columns: Dict[str, Iterable[str]]) -> Dict[str, Dict[str, str]]:
    return {t: {c: "BIGINT" for c in cols} for t, cols in lake_columns.items()}


def qualified_view(name: str, definitions: Dict[str, str], lake_columns: Dict[str, Iterable[str]], pcg: str,
                   points: Set[str]) -> Tuple[exp.Expression, Set[str]]:
    """The view expanded to base tables with every column qualified by its source, and those
    tables. Raises lake_views.ViewNotSupported or a sqlglot error."""
    tree, tables = lv.expand_view(name, definitions, lake_columns, pcg, points)
    return qualify(tree, schema=_schema(lake_columns), dialect="duckdb", quote_identifiers=False,
                   validate_qualify_columns=True), tables


def analyze_view(name: str, definitions: Dict[str, str], lake_columns: Dict[str, Iterable[str]], pcg: str,
                 points: Optional[Set[str]] = None) -> ViewLiveProfile:
    """The view's live profile. definitions: every view's pg_get_viewdef text, by name.
    lake_columns: each base table's columns as a snapshot holds them (annotation columns,
    points as <col>_x/_y/_z, segmentation columns, CRUD columns where present). points: the
    names of point columns (lake_views.point_names with the views' columns, so a view's own
    point columns count); derived from lake_columns alone if omitted."""
    if name not in definitions:
        return ViewLiveProfile(name, UNSUPPORTED, f"no definition for view {name}")
    if points is None:
        points = lv.point_names({}, lake_columns)
    try:
        tree, tables = qualified_view(name, definitions, lake_columns, pcg, points)
        root = build_scope(tree)
    except lv.ViewNotSupported as e:
        return ViewLiveProfile(name, UNSUPPORTED, str(e))
    except (sqlglot.errors.SqlglotError, KeyError, ValueError) as e:
        return ViewLiveProfile(name, UNSUPPORTED, f"could not analyze the view's SQL: {e}")
    if root is None:
        return ViewLiveProfile(name, UNSUPPORTED, "could not analyze the view's SQL")

    lineages = _Lineages()
    columns = {n: lineages.output(root, n) for n in tree.named_selects}
    logic = []
    for scope in traverse_scope(tree):
        logic.extend(_root_logic(scope, lineages))
    pairs, unpaired = _pairs(columns)
    profile = ViewLiveProfile(name, REROOT, tables=set(tables), columns=columns, root_pairs=pairs,
                              unpaired_roots=unpaired, root_logic=logic)
    return classify(profile)


def classify(profile: ViewLiveProfile) -> ViewLiveProfile:
    if profile.mode == UNSUPPORTED:
        return profile
    reasons = []
    if profile.root_logic:
        reasons.append("the view uses root ids: " + "; ".join(profile.root_logic[:3]))
    if profile.unpaired_roots:
        reasons.append("root columns without a matching supervoxel column: " + ", ".join(profile.unpaired_roots))
    if reasons:
        profile.mode, profile.reason = RECOMPUTE, " / ".join(reasons)
    elif profile.root_pairs:
        profile.mode, profile.reason = REROOT, "root columns are only passed through, each with its supervoxel column"
    else:
        profile.mode, profile.reason = REROOT, "the view has no root columns"
    return profile


def definitions_equivalent(name: str, definitions_a: Dict[str, str], definitions_b: Dict[str, str],
                           lake_columns: Dict[str, Iterable[str]], pcg: str,
                           points: Optional[Set[str]] = None) -> bool:
    """Whether two databases' definitions of a view (nested views included) say the same thing
    over the same base tables: e.g. production's against a frozen version's copy, which can
    differ in spelling (split tables against merge views) but not in meaning."""
    if points is None:
        points = lv.point_names({}, lake_columns)
    try:
        a, _ = lv.expand_view(name, definitions_a, lake_columns, pcg, points)
        b, _ = lv.expand_view(name, definitions_b, lake_columns, pcg, points)
        schema = _schema(lake_columns)
        a = qualify(a, schema=schema, dialect="duckdb", canonicalize_table_aliases=True)
        b = qualify(b, schema=schema, dialect="duckdb", canonicalize_table_aliases=True)
    except (lv.ViewNotSupported, sqlglot.errors.SqlglotError, KeyError, ValueError):
        return False
    return a.sql(dialect="duckdb", normalize=True) == b.sql(dialect="duckdb", normalize=True)

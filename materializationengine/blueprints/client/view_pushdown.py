"""Which rows of each table a recomputed view needs, so a large table isn't read whole.

view_recompute runs a view's SQL over a snapshot of every table under it, then applies the
query's filters to the result. A snapshot may leave out any row that can't affect the
filtered result. plan_view finds such rows from the view's SQL:

A *demand* on a query block says "only output rows whose column c is in V matter". It moves
down to the blocks and tables the block reads when it still holds there:

- c is an unchanged column of a source: the source's rows with that column in V. (Not
  through COALESCE or anything computed.)
- `x = y`, in WHERE or an inner join's ON: a demand on either side holds for the other. In a
  LEFT JOIN's ON it only passes from the left side to the joined side, unless a demand is
  already on the joined side: unmatched (null) rows then don't matter, as in an inner join.
- `x IN (SELECT y ...)` as a condition of the WHERE: from x to y.
- GROUP BY, window functions, DISTINCT ON: only if c is a group key, in every PARTITION BY,
  in the ON list. LIMIT/OFFSET stops everything.
- UNION, INTERSECT, EXCEPT: to each branch, by position.

V is either values the query gave (Values), or every value of a column of another table's
snapshot (KeysOf): a semi-join, from the same equalities. `s.id = p.target_id` with s
filtered by root needs only p's rows whose target_id is an id in s's snapshot.

A block read in several places gets one set of demands for each; a table is then fetched once
for each and the rows put together, extra rows being harmless by the rule above. If any place
needs all of a table it is read whole, when it is small enough.

Pure functions of view definitions, filters and row counts: no database, request or app.
"""

from dataclasses import dataclass, field
from typing import Dict, FrozenSet, Iterable, List, Optional, Set, Tuple, Union

from sqlglot import exp
from sqlglot.optimizer.scope import Scope, build_scope

from materializationengine.blueprints.client.view_live_analysis import (
    ROOT_SUFFIX,
    SV_SUFFIX,
    SetOperation,
    _branches,
    qualified_view,
)

FILTERED = "filtered"
WHOLE = "whole"
REFUSED = "refused"

# different ways one block is demanded before giving up on filtering it
_MAX_ALTERNATIVES = 16


@dataclass(frozen=True)
class Values:
    """Values the query's filters gave."""

    values: Tuple[int, ...]


@dataclass(frozen=True)
class KeysOf:
    """Every value of a column in another table's snapshot."""

    table: str
    column: str


Limit = Union[Values, KeysOf]
Demand = FrozenSet[Tuple[str, Limit]]  # all of them hold: (column, what it must be in)
Node = Tuple[str, str]  # (source alias, column) in one block


@dataclass
class Fetch:
    """How one table is read. filters: a row is needed if it passes any of them, each being
    {column: limits}, all of which hold."""

    table: str
    how: str
    filters: List[Dict[str, List[Limit]]] = field(default_factory=list)
    rows: Optional[int] = None  # in the frozen version, unfiltered

    def describe(self) -> dict:
        def say(limit: Limit):
            if isinstance(limit, KeysOf):
                return {"keys_of": f"{limit.table}.{limit.column}"}
            return {"n_values": len(limit.values), "values": list(limit.values[:10])}

        return {"table": self.table, "how": self.how, "rows_in_version": self.rows,
                "filters": [{c: [say(x) for x in limits] for c, limits in f.items()} for f in self.filters]}


@dataclass
class FetchPlan:
    fetches: List[Fetch]  # in the order to run: a table after those whose keys it uses

    @property
    def refused(self) -> List[Fetch]:
        return [f for f in self.fetches if f.how == REFUSED]


# --- SQL helpers ------------------------------------------------------------------------------


def _is_query(node: exp.Expression) -> bool:
    return isinstance(node, (exp.Select, SetOperation))


def _local(node: exp.Expression) -> Iterable[exp.Expression]:
    """The nodes of one block: everything but the insides of its subqueries and CTEs."""
    stack = [node]
    while stack:
        n = stack.pop()
        yield n
        stack.extend(c for c in n.iter_expressions() if not _is_query(c) and not isinstance(c, exp.With))


def _bare(e: Optional[exp.Expression]) -> Optional[exp.Expression]:
    """e without aliases, parentheses and casts to BIGINT. No other cast: an id through text or
    a float isn't compared as the id."""
    while isinstance(e, (exp.Alias, exp.Paren)) or (
            isinstance(e, exp.Cast) and e.to.this == exp.DataType.Type.BIGINT):
        e = e.this
    return e


def _node(e: Optional[exp.Expression], sources: dict) -> Optional[Node]:
    e = _bare(e)
    return (e.table, e.name) if isinstance(e, exp.Column) and e.table in sources else None


def _conjuncts(e: Optional[exp.Expression]) -> Iterable[exp.Expression]:
    while isinstance(e, exp.Paren):
        e = e.this
    if isinstance(e, exp.And):
        yield from _conjuncts(e.left)
        yield from _conjuncts(e.right)
    elif e is not None:
        yield e


def _is_key(column: str) -> bool:
    """A column that names annotations (id, target_id), so can drive a semi-join. Root ids
    can't: each would have to be mapped to the version, and root 0 can't be asked for."""
    return _is_id(column) and not column.endswith((ROOT_SUFFIX, SV_SUFFIX))


def _is_id(column: str) -> bool:
    return (column == "id" or column.endswith("_id")) and column != "superceded_id"


# --- demands ----------------------------------------------------------------------------------


class _Block:
    """One SELECT: what its rows need of its sources."""

    def __init__(self, scope: Scope):
        self.scope = scope
        self.select = scope.expression
        self.sources: Dict[str, object] = {a: s for a, (_, s) in scope.selected_sources.items()}
        self.local = list(_local(self.select))
        self.where_in: Dict[int, str] = {}  # an IN's subquery -> the alias it goes by here
        subqueries = {id(s.expression): s for s in scope.subquery_scopes}
        self.always: List[Tuple[Node, Node]] = []  # equalities every row passes
        where = self.select.args.get("where")
        for c in _conjuncts(where.this if where else None):
            if isinstance(c, exp.EQ):
                self._equality(c, self.always)
            elif isinstance(c, exp.In) and c.args.get("query") is not None:
                query = c.args["query"].unnest()
                sub, x = subqueries.get(id(query)), _node(c.this, self.sources)
                if sub is not None and x is not None and len(query.named_selects) == 1:
                    alias = f"<in {len(self.where_in)}>"
                    self.where_in[id(query)] = alias
                    self.sources[alias] = sub
                    self.always.append((x, (alias, query.named_selects[0])))
        self.joins: List[Tuple[Set[str], bool, List[Tuple[Node, Node]]]] = []
        self.joins_understood = True
        for join in (n for n in self.local if isinstance(n, exp.Join)):
            if join.side not in ("", "LEFT") or join.kind not in ("", "INNER", "CROSS", "OUTER") or join.method:
                self.joins_understood = False
            joined = {n.alias_or_name for n in _local(join.this)
                      if isinstance(n, (exp.Table, exp.Subquery, exp.Lateral)) and n.alias_or_name}
            equalities: List[Tuple[Node, Node]] = []
            for c in _conjuncts(join.args.get("on")):
                if isinstance(c, exp.EQ):
                    self._equality(c, equalities)
            self.joins.append((joined, join.side == "LEFT", equalities))
        if not self.joins_understood:  # RIGHT, FULL, ...: use no equality at all
            self.always, self.joins = [], []

    def _equality(self, e: exp.EQ, out: list) -> None:
        x, y = _node(e.left, self.sources), _node(e.right, self.sources)
        if x and y:
            out.append((x, y))

    def output(self, name: str) -> Optional[Node]:
        """The source column that output `name` is, if a demand on it holds before the block's
        grouping, windows and limits."""
        s = self.select
        if s.args.get("limit") or s.args.get("offset") or s.args.get("fetch"):
            return None
        proj = next((e for e in s.expressions if e.alias_or_name == name), None)
        node = _node(proj, self.sources)
        if node is None:
            return None

        def among(exprs) -> bool:
            return any(_node(e, self.sources) == node for e in exprs or [])

        group = s.args.get("group")
        if group is not None:
            if any(group.args.get(k) for k in ("grouping_sets", "cube", "rollup", "totals", "all")) \
                    or not among(group.expressions):
                return None
        elif any(isinstance(n, exp.AggFunc) and not isinstance(n.parent, exp.Window) for n in self.local):
            return None  # one row over everything
        if any(isinstance(n, exp.Window) and not among(n.args.get("partition_by")) for n in self.local):
            return None
        distinct = s.args.get("distinct")
        if distinct is not None and distinct.args.get("on") is not None \
                and not among(_bare(distinct.args["on"]).expressions or [distinct.args["on"]]):
            return None
        return node

    def source_demands(self, demand: Demand) -> Dict[str, Demand]:
        """What `demand` on the output, and the block's own joins, ask of each source."""
        limits: Dict[Node, Set[Limit]] = {}
        for name, limit in demand:
            node = self.output(name)
            if node:
                limits.setdefault(node, set()).add(limit)
        demanded = {alias for alias, _ in limits}

        edges: List[Tuple[Node, Node]] = []
        for x, y in self.always:
            edges += [(x, y), (y, x)]
        for joined, left, equalities in self.joins:
            inner = not left or joined & demanded
            for x, y in equalities:
                if inner or (x[0] in joined and y[0] in joined):
                    edges += [(x, y), (y, x)]
                elif y[0] in joined:
                    edges.append((x, y))
                elif x[0] in joined:
                    edges.append((y, x))
                # neither side is the joined table: the ON decides nothing about them

        for x, y in edges:
            base = _base_column(self.sources[x[0]], x[1])
            if base and _is_key(base[1]):
                limits.setdefault(y, set()).add(KeysOf(*base))
        changed = True
        while changed:
            changed = False
            for x, y in edges:
                new = limits.get(x, set()) - limits.get(y, set())
                if new:
                    limits.setdefault(y, set()).update(new)
                    changed = True

        out: Dict[str, Set[Tuple[str, Limit]]] = {alias: set() for alias in self.sources}
        for (alias, column), found in limits.items():
            out[alias] |= {(column, limit) for limit in found}
        return {alias: frozenset(d) for alias, d in out.items()}


def _base_column(source, column: str) -> Optional[Tuple[str, str]]:
    """(table, column) whose values are all the values `column` of a source can have (or null)."""
    while isinstance(source, Scope):
        select = source.expression
        if not isinstance(select, exp.Select):
            return None
        proj = next((e for e in select.expressions if e.alias_or_name == column), None)
        sources = {a: s for a, (_, s) in source.selected_sources.items()}
        node = _node(proj, sources)
        if node is None:
            return None
        source, column = sources[node[0]], node[1]
    return (source.name, column) if isinstance(source, exp.Table) else None


def _table_demands(tree: exp.Expression, tables: Set[str], demand: Demand) -> Dict[str, Set[Demand]]:
    """Every table's demands, one for each place it is read ({} asks for all of it)."""
    everything: Demand = frozenset()
    out: Dict[str, Set[Demand]] = {t: set() for t in tables}
    root = build_scope(tree)
    if root is None:
        return {t: {everything} for t in tables}

    asked: Dict[int, Set[Demand]] = {id(root.expression): {demand}}
    reached: Set[int] = set()  # table references seen

    def ask(source, d: Demand) -> None:
        if isinstance(source, Scope):
            asked.setdefault(id(source.expression), set()).add(d)
        elif isinstance(source, exp.Table) and source.name in out:
            reached.add(id(source))
            out[source.name].add(d)

    # a block comes after everything it reads: reversed, all of a block's readers come first
    for scope in reversed(list(root.traverse())):
        demands = asked.get(id(scope.expression)) or {everything}
        if len(demands) > _MAX_ALTERNATIVES or everything in demands:
            demands = {everything}
        if _branches(scope):
            names = scope.expression.named_selects
            limited = scope.expression.args.get("limit") or scope.expression.args.get("offset")
            for d in demands:
                for branch in _branches(scope):
                    own = branch.expression.named_selects
                    positions = {} if limited or len(own) != len(names) else dict(zip(names, own))
                    ask(branch, frozenset((positions[c], x) for c, x in d if c in positions))
            for sub in scope.subquery_scopes:
                ask(sub, everything)
        elif isinstance(scope.expression, exp.Select):
            block = _Block(scope)
            for d in demands:
                for alias, wanted in block.source_demands(d).items():
                    ask(block.sources[alias], wanted)
            for sub in scope.subquery_scopes:
                if id(sub.expression) not in block.where_in:
                    ask(sub, everything)

    # a reference the walk didn't see (inside something it doesn't model) needs all its rows
    ctes = {cte.alias for cte in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        if table.name in out and table.name not in ctes and id(table) not in reached:
            out[table.name].add(everything)
    return out


# --- the plan ---------------------------------------------------------------------------------


def query_demand(view_name: str, user_data: dict) -> Demand:
    """The query's equal and in filters on id columns. Others are only applied to the result."""
    out = set()
    for key in ("filter_equal_dict", "filter_in_dict"):
        for column, value in ((user_data.get(key) or {}).get(view_name) or {}).items():
            values = value if isinstance(value, (list, tuple, set)) else [value]
            if _is_id(column) or column.endswith(ROOT_SUFFIX):
                if all(isinstance(v, int) and not isinstance(v, bool) for v in values):
                    out.add((column, Values(tuple(sorted(set(values))))))
    return frozenset(out)


def _usable(table: str, demand: Demand) -> Tuple[Dict[str, List[Limit]], Dict[str, List[KeysOf]]]:
    """A demand's limits a snapshot of the table can be filtered by: (values, keys)."""
    values: Dict[str, List[Limit]] = {}
    keys: Dict[str, List[KeysOf]] = {}
    for column, limit in sorted(demand, key=repr):
        if isinstance(limit, Values) and _is_id(column):
            values.setdefault(column, []).append(limit)
        elif isinstance(limit, KeysOf) and _is_key(column) and limit.table != table:
            keys.setdefault(column, []).append(limit)
    return values, keys


def order_fetches(demands: Dict[str, Set[Demand]], row_counts: Dict[str, Optional[int]],
                  max_rows: int) -> FetchPlan:
    """Tables the query's own values reach first, then those reached by the keys of a table
    already read. A table nothing reaches is read whole if it has at most max_rows rows
    (which may let its keys reach others), else refused."""
    usable = {t: [_usable(t, d) for d in sorted(ds or {frozenset()}, key=repr)] for t, ds in demands.items()}
    left = sorted(usable)
    fetches: List[Fetch] = []

    def small(t):
        return (row_counts.get(t) or 0) <= max_rows

    def filters(t, read: Set[str]) -> Optional[List[Dict[str, List[Limit]]]]:
        out = []
        for values, keys in usable[t]:
            f = values or {c: [k for k in ks if k.table in read] for c, ks in keys.items()}
            f = {c: limits for c, limits in f.items() if limits}
            if not f:
                return None
            if f not in out:
                out.append(f)
        return out

    def take(t, how, found=()):
        left.remove(t)
        fetches.append(Fetch(t, how, list(found), row_counts.get(t)))

    while left:
        narrowed = {f.table for f in fetches if f.how == FILTERED}
        read = {f.table for f in fetches}
        ready = [(t, f) for t in left for f in [filters(t, narrowed)] if f] \
            or [(t, f) for t in left if not small(t) for f in [filters(t, read)] if f]
        if ready:
            for t, f in ready:
                take(t, FILTERED, f)
            continue
        whole = [t for t in left if small(t)]
        if not whole:
            break
        for t in whole:
            take(t, WHOLE)
    for t in list(left):
        take(t, REFUSED)
    return FetchPlan(fetches)


def plan_view(name: str, definitions: Dict[str, str], lake_columns: Dict[str, Iterable[str]], pcg: str,
              points: Set[str], user_data: dict, row_counts: Dict[str, Optional[int]],
              max_rows: int) -> FetchPlan:
    """How to read each table under the view for this query. row_counts: rows of each table in
    the frozen version."""
    tree, tables = qualified_view(name, definitions, lake_columns, pcg, points)
    return order_fetches(_table_demands(tree, tables, query_demand(name, user_data)), row_counts, max_rows)


def filters_that_help(name: str, definitions: Dict[str, str], lake_columns: Dict[str, Iterable[str]], pcg: str,
                      points: Set[str], row_counts: Dict[str, Optional[int]], max_rows: int) -> List[str]:
    """The view's columns that, filtered on alone, leave no table refused."""
    tree, tables = qualified_view(name, definitions, lake_columns, pcg, points)
    out = []
    for column in tree.named_selects:
        demand = query_demand(name, {"filter_equal_dict": {name: {column: 1}}})
        if demand and not order_fetches(_table_demands(tree, tables, demand), row_counts, max_rows).refused:
            out.append(column)
    return out

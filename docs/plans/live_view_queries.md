# Plan: time-travel (live / live-live) queries on CAVE views

> **Status:** in progress; each phase's section says where it stands. A living document: agents and people working on any phase
> should update its section here (status, deviations, decisions) in the same PR.
>
> **Decisions so far**
> - fcollman: build on master and port `lake_views.py`; a new live view endpoint; views that
>   aren't reroot-safe go to a recompute engine; `AnalysisView.live_compatible` is an opt-in gate;
>   **view definitions for live queries come from the current production database.**
> - bdpedigo: how Delta lakes fit into this system isn't settled yet, so the design must leave
>   room for them (see "Leaving room for Delta lakes").
>
> **Open questions:** see the end of "Leaving room for Delta lakes".


## Context

Tables can be queried at any timestamp (`LiveTableQuery`, `/datastack/<ds>/query`): `assemble_live_query_dataframe` (api2.py:1644) picks the nearest valid frozen version, maps root-id filters to that version's ids (`remap_query`/`map_filters`, new_query.py:120), queries the frozen table over-completely, re-roots every `*_supervoxel_id`/`*_root_id` pair at T (`update_rootids`, new_query.py:11), merges in annotation CRUD from the production DB (`execute_production_query` + `combine_queries`), then applies root filters after the fact (`apply_filters`).

Views have none of this. `ViewQuery` (api2.py:3370) only runs against a frozen version (or version 0, the live DB) through `QueryManager.add_view`. The goal is `timestamp=T` queries on views.

### What the code and minnie's real views show

I ran the 24 minnie v1966 view definitions (fixture `tests/test_data/minnie65_views_v1966.json` on `view-pilot`) through the analysis. They fall into three classes:

1. **Reroot-safe.** Every root column is selected as is, or COALESCEd, with a matching supervoxel column, and root ids are never used in join, where, group, having or window clauses. Examples: `synapses_pni_2_v1_filtered_view`, `synapse_target_predictions_ssa_join`, `synapses_with_target_tags_v2`. Querying the frozen view and then rerooting is correct, as you proposed.
2. **Root-dependent.** These join, group or filter on root_id: `single_neurons` (count of neurons per root = 1), `connections_with_nuclei`, `soma_counts`, `synapses_pni_2_in/out_degree`, `aibs_cell_info` (joins proofreading on `pt_root_id`). Rerooting their frozen output gives the wrong rows and the wrong aggregates. They must be recomputed from base tables rerooted at T.
3. **Partial.** `nucleus_detection_lookup_v1` (your nucleus/alternative-points example) is reroot-safe for `pt_root_id`/`pt_supervoxel_id`. But `orig_root_id` has no matching supervoxel column, so the frozen view can't update it. This one goes to recompute (decided).

### The creative piece for live-live: run the view SQL in DuckDB

`view-pilot` already has `blueprints/client/lake_views.py:lake_sql`. It takes a view's `pg_get_viewdef`, expands nested views recursively down to base tables (`<table>__<pcg>_merge` is treated as the table's annotation+segmentation rows), splits points into `_x/_y/_z`, and emits one DuckDB statement. Tests show it matches Postgres exactly on minnie's views. For live-live, we feed DuckDB **base-table snapshots at T** instead of lakes. These are produced by the existing table live-query machinery: over-complete fetch, then reroot, then CRUD merge. The same view SQL then runs over data that is consistent at T, so every derived column is correct, `orig_root_id` included. The user's filters are applied to the result.

That is sound as long as each base snapshot is a **superset of the rows that can affect the filtered output**. Pushing a root filter down is valid through:
- passthrough projections,
- `GROUP BY root` (a filter on the group key commutes with aggregation),
- equi-joins on root (the equality carries the filter across),
- `root IN (subquery keyed on root)`,
- `PARTITION BY root`,
- `WHERE a.root <> b.root`.

It is not valid through COALESCE or computed expressions. Tables reached only by an id join (`s.id = p.target_id`) get a semi-join: fetch them filtered on the keys already fetched. Small tables (nucleus, cell types) can simply be fetched whole. A plan that would need a whole large table (synapses) is refused with a clear error.

Experiment: sqlglot's built-in `pushdown_predicates` does not push a root filter into `GROUP BY` CTEs or across LEFT JOINs (tried on `connections_with_nuclei`). So the pushdown analysis is our own code, built on sqlglot's `qualify` and scopes.

### Decisions (from you)
- Branch off **master** and port `lake_views.py` plus its deps there. Don't depend on `view-pilot`.
- A **new endpoint**: `POST /datastack/<ds>/views/<view>/query`, `timestamp` in the body, mirroring `LiveTableQuery`. The versioned `ViewQuery` is unchanged.
- Views that aren't reroot-safe, or that have unpaired root columns, go to the **recompute engine**.
- `AnalysisView.live_compatible` is an **opt-in gate**. The server picks the path automatically from the SQL, and refuses with a reason if it can't.
- View SQL for live queries comes from `pg_get_viewdef` in the **current production (aligned-volume) database**, along with its `analysisviews` row (`live_compatible`, voxel resolution). The view must exist there; whether the chosen frozen version has it doesn't matter. `view-pilot`'s views stage already reads production definitions, so `lake_sql` handles their shape (split tables joined `USING (id)`). Consequences:
  - **Reroot path (Phase 2):** valid only if the frozen version's copy of the view matches production. Compare normalized sqlglot trees after expanding nested views. If the copy is missing or differs, route to recompute.
  - **Recompute path:** a base table the production definition reads may not exist in the chosen version (created afterwards). Its snapshot then comes from production alone, the same way `combine_queries` handles `mat_df is None`.
  - Production definitions may refer to CRUD columns (`valid`, `deleted`, `created`). Snapshots provide them where the SQL references them. They carry the values at T: a row alive at T is `valid` at T.

### Leaving room for Delta lakes (bdpedigo)
We haven't settled how Delta lakes will fit into this system, so nothing here should assume frozen data lives only in Postgres.
- **Frozen data behind an interface.** Phase 3 defines `FrozenSource` with `frozen_table(version, table, filters, columns) -> pyarrow.Table`, and optionally `frozen_view(version, view, filters, columns)`. The only implementation for now is `PostgresFrozenSource` (the frozen DB through `QueryManager`). A `DeltaLakeFrozenSource` (the version's table lakes, and views the lake export materialized) can be added later without touching the engine or the endpoint. The production CRUD merge stays separate: it always reads the production DB.
- **Lake format everywhere.** Snapshots, the engine's inputs and its outputs all use the format the lake export writes: Arrow, points as `_x/_y/_z`, segmentation columns null when an annotation has no segmentation row. `lake_sql` already produces this. Points are rebuilt only at the response boundary. DuckDB can read Parquet/Delta directly, so a lake-backed source plugs in.
- **Reroot path through the interface too.** It calls `FrozenSource.frozen_view`, so a view materialized as a lake can serve it later. The equivalence check compares production SQL against the SQL the frozen copy came from: pg_get_viewdef for Postgres, the definition recorded in `deltalake_catalog` for lakes.
- **Nothing Postgres-only.** No temp tables, no server-side view evaluation, no `QueryManager` types outside `PostgresFrozenSource`. Phase 3 adds a contract test that any `FrozenSource` must pass, run against Postgres now and reusable for a lake source.
- **Code that could also run on the client.** In a lake future, a client could read the lakes directly and do some of this work itself. Where shared code lives is not decided: [cavebear](https://github.com/CAVEconnectome/cavebear) is one candidate. To keep that option open, the pure modules (`lake_views.py`, `view_live_analysis.py`, `view_pushdown.py`, and the DuckDB step of `view_recompute.py`) import no Flask, SQLAlchemy or app configuration. They take definitions, column lists and Arrow tables as arguments and return plans or Arrow tables. A later move to a shared package then needs no rewrite. The server-only parts stay in this repo: auth, the production CRUD merge, row budgets and limits, and `PostgresFrozenSource`.
- **Open questions to settle with the lake design:** whether pushdown filters map onto the lakes' per-`*_root_id` sorted copies; whether materialized view lakes replace recompute for the version itself; who owns the definition-hash bookkeeping; which steps are allowed client-side and which must stay on the server, and whether the shared modules move to cavebear. These are listed here so other agents can update the plan as that design firms up.

### "Live" vs "live-live" in this plan
- **live**: rows as of the chosen frozen version, roots rerooted at T. No annotation CRUD after the version.
- **live-live**: also merges production CRUD between the version and T. This is what `LiveTableQuery` does for tables, and it is the endpoint's default. Mode is a body flag (`live_live: true|false`, default true).

Routing: reroot-safe and live → frozen view + reroot (Phase 2). Everything else → recompute engine (Phases 4–5): its base snapshots are mat-only for live, mat+prod for live-live.

---

## Phases (each a separate PR, ~500–1000 LOC with tests)

### Phase 0: Check this plan into the repo
- Copy this plan to `docs/plans/live_view_queries.md` on a new branch off master (`live-view-plan`) and commit it, so other people's agents can read and edit it. Each later phase's PR updates its section (status, deviations, decisions).
- Add a short header saying who decided what (fcollman: production definitions, routing, endpoint, `live_compatible` gate; bdpedigo: room for lakes), plus an "Open questions" list.
- Push the branch and ask before opening a PR.

### Phase 1: Port lake_views and add a view live-analysis library (pure, no DB)
**Status:** implemented on branch `live-views/1-analysis`. Deviations and findings:
- `lake_views` gained `expand_view` (the expanded tree without engine rewrites) and `_fold_segmentation_joins`: any view joining `t` and `t__pcg` on id, in either order, now reads `t`'s lake. Before, `bdp_proofreading_status_and_strategy` (segmentation table first) was refused.
- Fixed a latent `lake_views` bug: the shortcut that replaces a merge view with `SELECT *` from the lake applied to any `FROM t JOIN t__pcg` view, silently dropping a narrower select list. It now applies only to views named `<t>__<pcg>_merge` whose select list is plain columns.
- `UNION ALL` views are reroot-safe when every branch pairs its root and supervoxel columns; `UNION` (deduplicating) over roots is root logic, like `DISTINCT`.
- Minnie v1966 classification: reroot = `synapses_pni_2_v1_filtered_view`, `synapse_target_predictions_ssa_join`, `synapses_with_target_tags_v2`, `bdp_proofreading_status_and_strategy`, and the six cell-type views with no root columns. Recompute = the other 11. None unsupported.
- Found later by phase 5's property test and fixed here: `count(*) OVER (...)` was rewritten into invalid SQL by `lake_sql`, and a recursive CTE gave broken SQL (now refused as unsupported).
- `view_defs.py` also has `table_columns` / `lake_columns`, which read base-table columns from the database.

**Deliverables**
- Port `lake_views.py`, `tests/test_lake_views.py` and `tests/test_data/minnie65_views_v1966.json` from `view-pilot`. Add `duckdb>=1.1` and `sqlglot>=25` to `pyproject.toml`; master has neither, and Daft isn't needed. Port `view_definitions(engine)` (pg_get_viewdef plus columns; `view-pilot:workflows/lake_views_stage.py:140`) into a small `blueprints/client/view_defs.py`. Add `definitions_equivalent(prod_defs, frozen_defs, view)`, which compares normalized expanded sqlglot trees; the reroot path uses it. Add fixture tests where production has split tables and the frozen copy has `_merge` views. They are equivalent, and a definition that really changed is not.
- New `blueprints/client/view_live_analysis.py`:
  - `analyze_view(name, definitions, table_columns, pcg) -> ViewLiveProfile`:
    - base tables read (`LakeView.lakes`);
    - per output column, its lineage: `Passthrough(table, col)` | `Coalesce([...])` | `Derived`;
    - root/supervoxel pairs, by shared prefix, checked so both sides have parallel lineage (COALESCE of the same sources in the same order);
    - every place a root column appears outside a projection (join, where, group, having, window, aggregate argument).
  - `classify(profile) -> REROOT | RECOMPUTE | UNSUPPORTED(reason)`.
- Golden tests: each of the 24 minnie views → expected class and pairs, e.g. `nucleus_detection_lookup_v1` = RECOMPUTE because `orig_root_id` is unpaired; `synapses_with_target_tags_v2` = REROOT. Plus synthetic edge cases: window over root, COALESCE with mismatched sv/root order, UNION.

**Review focus:** the lineage and classification rules. Nothing touches the API.

### Phase 2: Live view endpoint, reroot-safe path
**Status:** implemented on branch `live-views/2-reroot`. Deviations and findings:
- Shared pieces moved to `blueprints/client/live_common.py`: `get_closest_versions`, `apply_filters` (with the `filter_out_dict` fix), and a new `resolve_live_version`, which `assemble_live_query_dataframe` now uses for its version and parent-version block.
- Root out-filters (`filter_out_dict` on a `*_root_id`) are applied only after the reroot: excluding a root at T has no equivalent in the version's ids. Other out-filters use a new `QueryManager.apply_notin_filter`. The existing table and view paths still send `col != [list]` for out-filters with lists, which Postgres rejects; that pre-existing bug is left for a separate fix.
- The client namespace's error handlers turn every HTTP error into a 500 (a re-raised 400 included). `LiveViewQuery` returns its own 400/404/501 responses so callers can tell "needs recompute" (501) apart from failures.
- `update_rootids` takes an optional `sv_columns`, so only the analyzer's root/supervoxel pairs are rerooted.
- Base-table read permissions are not checked, matching the existing versioned view endpoint.

**Why a separate reroot path (fcollman, decided):** recompute would be correct for every view, but passthrough views are useful enough to ship first, before the recompute engine exists. The reroot path is also expected to be faster: one indexed query against the frozen view, rerooting only the output rows. Once Phase 4 lands, benchmark both paths on minnie (`synapses_with_target_tags_v2` and `nucleus_detection_lookup_v1` filtered by root) and record the numbers here.

**Deliverables**
- New `LiveViewQuery` resource, `POST /datastack/<ds>/views/<view>/query`. Body: `timestamp`, `live_live`, filters keyed by view name, `select_columns`, `limit`, `desired_resolution`. Same decorators and response as `LiveTableQuery`.
- New `blueprints/client/live_views.py:assemble_live_view_dataframe`:
  1. Load the view's definition and `analysisviews` row from production. 404 if it's missing; 403/400 if `live_compatible` is false.
  2. `get_closest_versions` → chosen version. Run `analyze_view` on the production definition (cached with a short TTL, keyed on the definition's hash) → route. The reroot path also requires the frozen copy to match production (see Decisions). RECOMPUTE returns 501 until Phase 4.
  3. `remap_query` on root filters.
  4. Query the frozen view through `QueryManager.add_view` with the remapped filters, always selecting the paired sv columns.
  5. `update_rootids`.
  6. `apply_filters`.
  7. Drop the columns the user didn't select.
  - With `live_live=true` on this path: Phase 2 only accepts it if no base table changed between the version and T (`last_modified` from table metadata, as `assemble_live_query_dataframe` already checks). Otherwise route to recompute (501 until Phase 4).
- Generalize `apply_filters` (api2.py:566) for the view column mapping. Fix its existing bug: the `filter_out_dict` branch loops over `filter_in_dict` (api2.py:581). Factor out the version-resolution and parent-version block of `assemble_live_query_dataframe` (api2.py:1664–1710) into a helper both paths share.
- Tests (PostGIS via the documented test setup):
  - a reroot-safe view at T equal to the version timestamp equals `ViewQuery` at that version;
  - with a mocked chunkedgraph that splits/merges a root, root filters return the right rows (patterned on the existing live-query tests);
  - a refused view returns 501 with its reason.

### Phase 3: Reusable base-table snapshot provider (refactor)
**Status:** implemented on branch `live-views/3-snapshot`. Deviations and findings:
- New `blueprints/client/live_snapshot.py`. It holds `FrozenSource` / `PostgresFrozenSource`, `production_changes`, `snapshot_table_at` and `combine_queries`, moved out of api2 (`execute_materialized_query` and `execute_production_query` lose their reroot step, which now happens once for both in `snapshot_table_at`). `assemble_live_query_dataframe` keeps only the permission check, the limit clamp, and dropping unselected columns.
- `snapshot_table_at` takes the table live query's payload (V2QuerySchema) and returns a `Snapshot` (DataFrame, column names, the `LiveVersion` used, and the three warning lists). It does not return a `pyarrow.Table` yet: the DataFrame already has positions split into `_x/_y/_z`, and Phase 4 can convert it at the DuckDB boundary. `live_live=False` skips production's changes. With `max_rows` set it fetches up to `max_rows + 1` rows and raises `SnapshotTooLarge` if it gets more.
- `FrozenSource.frozen_table(live_version, user_data, random_sample)` returns `(df, column_names)`, or `(None, {})` when the table isn't in the version. Same Postgres-only caveat as before: nothing outside `PostgresFrozenSource` uses `QueryManager`.
- `update_rootids` is now a wrapper over `update_rootids_many([RerootFrame(...)])`. A live-live table query now makes one `is_latest_roots` call and one `get_roots` call instead of two of each. Neither is called when no frame has rows.
- Behavior check: the new `tests/test_live_table_query.py` (end to end on the frozen test datastack) passes on the code before this refactor too, except for the call count it asserts. The warning texts, including their odd inner spacing, are unchanged.
- Test data caveat: the frozen-database tests give version 1 a timestamp from before the session's rows were inserted and leave `materializedmetadata` empty. The new test's fixture corrects both for its own run, then restores them.
- Pre-existing bug, left alone: when the version has no rows for the table and production supplies them, `select_columns` fails with a 500 (`'deleted' not found`), because the column names include production's CRUD columns that `combine_queries` drops.

**Deliverables**
- Define the `FrozenSource` interface and `PostgresFrozenSource` (see "Leaving room for Delta lakes"), with a reusable contract test.
- Extract from `assemble_live_query_dataframe` the function `snapshot_table_at(datastack, table, T, filters, mode={'mat','live_live'}, max_rows, source: FrozenSource) -> pyarrow.Table` in lake format:
  - `id`, annotation columns, `*_supervoxel_id`/`*_root_id`, points split into `_x/_y/_z`;
  - rows with no segmentation row keep null segmentation columns;
  - CRUD columns kept only if the view needs them (some views select `created`/`deleted`).
- Raise, never truncate silently, when a fetch hits `max_rows`; a truncated base table would corrupt aggregates. `QUERY_LIMIT_SIZE` keeps applying only to the final result.
- `update_rootids_many(frames, T, cg_client)`: one `is_latest_roots` call and one `get_roots` call across all frames, instead of one round per table.
- `LiveTableQuery` calls the new function internally. Its behavior must not change, checked by `tests/test_query_endpoint_parity.py` and the existing live-query tests.

**Review focus:** behavior-preserving refactor of the hottest endpoint (SkeletonService saturates it). Kept separate so it can be reviewed and rolled back alone.

### Phase 4: Recompute engine, small tables fetched whole
**Status:** implemented on branch `live-views/4-recompute`. Deviations and findings:
- New `blueprints/client/view_recompute.py`. `run_view_sql` (DuckDB over DataFrames), `lake_frame` and `finish_view_frame` are pure; `recompute_view` handles the server side. `live_views` sends every RECOMPUTE route there; the 501 is gone. A recomputed response carries a `Warning` saying why the view was recomputed.
- Snapshots are read at each table's own resolution, so the view's SQL sees the positions Postgres stores. Spatial filters compare in the view's voxels, as Postgres does; positions are then scaled from the view's `analysisviews` resolution to `desired_resolution`.
- The size check runs before any fetch, against the version's `materializedmetadata.row_count`. `snapshot_table_at(max_rows=...)` is a second guard (it catches tables added after the version). Both answer 400 naming the table. `VIEW_LIVE_FULL_FETCH_MAX_ROWS` (env var as well, default 1,000,000) sets the limit.
- `snapshot_table_at(allow_empty=True)`: a table with no rows yet gives an empty lake instead of the table query's 400.
- A snapshot doesn't carry the CRUD columns. In the lake, `valid` is true and `deleted` and `superceded_id` are null, which is their value at T for a row alive at T. **`created` is null**: neither the frozen merged tables nor `combine_queries` keep it. A view whose SQL uses `created` will be wrong on this path. Not seen in minnie's views.
- Each table is rerooted in its own snapshot (one batched lookup per table, not one for the whole view); this can be batched across tables later.
- A column with no values (an empty table, or all nulls) gets its Postgres type from `ViewInputs.lake_types`. DuckDB would otherwise guess one, and e.g. `COALESCE(status, false)` failed. Found by phase 5's property test and fixed here.
- Root ids in equal and in filters are checked against the query timestamp before recomputing: 400, or a warning with `allow_invalid_root_ids`, as in the table live query. At first this path returned no rows without saying why.
- Base-table read permissions are still not checked, as in Phase 2.
- Tests: pure unit tests, plus `tests/test_view_recompute.py`, which runs end to end on the frozen test datastack:
  - parity with the production Postgres view at the version, for a GROUP BY view and a view with an unpaired `orig_root_id`;
  - merged roots counted together;
  - a live-live query going back through production's changes, versus a live-only one;
  - the size refusal.
- The Phase 2 routing tests now stub the engine and check the reason for recomputing.

**Deliverables**
- New `blueprints/client/view_recompute.py`:
  1. `lake_sql(view, prod_defs, columns, pcg, points, dialect="duckdb")`, with definitions and column lists from production. A base table missing from the chosen version is snapshotted from production alone.
  2. For each base table, check its frozen row count (`MaterializedMetadata`) against a new config value, `VIEW_LIVE_FULL_FETCH_MAX_ROWS` (default ~1M).
  3. Snapshot each base table in full at T (Phase 3, mat or live_live).
  4. Register the snapshots in an in-process DuckDB.
  5. Run the SQL, rebuild point columns from `_x/_y/_z`, then `apply_filters`, `select_columns` and `limit`.
  6. A plan that needs a large table → 400 naming the table and suggesting a root filter (unblocked in Phase 5).
- Route RECOMPUTE views here, plus reroot-safe views under live-live once base tables have changed since the version.
- Tests:
  - Parity: recompute at T equal to the version timestamp, with an identity chunkedgraph, gives exactly the Postgres view's rows for `nucleus_detection_lookup_v1`, `single_neurons` and `soma_counts`. Reuse the `test_lake_views` fixture approach.
  - Time travel: a mocked merge of two roots, each with one neuron nucleus, drops both from `single_neurons` at T; `orig_root_id` is rerooted.
  - Live-live: a nucleus added after the version shows up.

### Phase 5: Filter pushdown and semi-join planner (large tables)
**Status:** implemented on branch `live-views/5-pushdown`. Deviations and findings:
- New `blueprints/client/view_pushdown.py` (pure). Its docstring states the rules. A filter on the view becomes a *demand* on a query block ("only rows with this column in these values matter") that moves down to the tables. It doesn't use equivalence classes: a LEFT JOIN carries a demand one way only, which a class can't express.
- A table read in several places is fetched once per distinct demand, and the rows are put together by id. If any place needs every row, the table is read whole (when it has at most `VIEW_LIVE_FULL_FETCH_MAX_ROWS` rows).
- Order of fetches: tables reached by the query's own values, then those reached by the keys of a table already narrowed, then small tables whole, then large tables by the keys of those. What is left is refused with a 400 that names the view columns that would help.
- Pushed: equal and in filters with integer values on `id` and `*_id` columns. All other filters still run on the result only.
- Semi-joins use annotation ids (`id`, `target_id`), never root ids: each root would have to be mapped to the version, and root 0 can't be asked for. At most `VIEW_LIVE_MAX_JOIN_KEYS` (default 100,000) ids are sent. Past that a small table is read whole and a large one refused.
- `?explain=true` returns json: path, reason, version, and how each table would be read. It reads no rows.
- With minnie's definitions, and synapses and the target predictions taken as too large to read whole, every view with a root column can be filtered on each of its root columns. `synapse_target_predictions_ssa_mv` can't be recomputed: no filter on it narrows the predictions table. It has no root columns, so it normally takes the reroot path.
- The bugs the property test found in earlier phases are fixed in those phases (see their notes).
- Existing trap in `map_filters`, left alone: with `allow_invalid_root_ids` it also filters *non-root* columns' values against the root list. The recompute path avoids it by checking roots first.
- Tests: `tests/test_view_pushdown.py` compares reading by plan with reading everything, on random data and filters, for minnie's 21 views and 41 synthetic ones. `PUSHDOWN_CASES` sets the number of cases.
- Not measured yet: speed against a real minnie database.

**Deliverables**
- New `blueprints/client/view_pushdown.py`. It works on the expanded, `qualify`'d tree:
  - Build root equivalence classes, using the rules in Context: passthrough, GROUP BY key, equi-join on root, IN-subquery on root, PARTITION BY, `<>` filters. Stop at COALESCE and computed expressions.
  - Turn the user's root, `id` and `target_id` filters into per-base-table `filter_in` sets. The snapshot provider then remaps them to the version and post-filters them as usual.
  - Turn id-like equi-joins (`s.id = p.target_id`) into semi-joins: order fetches as a DAG and fetch table B with `filter_in` on the keys from table A's snapshot.
  - Tables left without a constraint: fetched whole if small (Phase 4 rule), otherwise refused.
- Explainable plans: a `?explain=true` option returns the fetch plan (table, filter, est. rows) without running it. Useful for review and for users.
- Tests:
  - Unit tests of the plans for `connections_with_nuclei`: filter on `pre_pt_root_id` → synapses filtered on pre root, nucleus tables fetched whole. And for `synapses_with_target_tags_v2`: filter on `post_pt_root_id` → predictions semi-joined on `target_id`.
  - **Property test**: on the small fixture, for random root/id filters, the pushdown plan's result equals the Phase 4 whole-fetch result. This is the main correctness guard.

### Phase 6: Productionization and client
**Deliverables**
- Expose `live_mode` (reroot | recompute | unsupported + reason) in the view metadata endpoints, so caveclient and users can see it.
- TTL cache of whole snapshots of small tables keyed by (datastack, table, T, mode), sized by config. Batch users repeat the same T across many roots.
- Statement-timeout, row-budget and metric hooks on the engine, following `query.py:statement_timeout_ms`.
- caveclient PR (separate repo): `live_live_query_view(view, timestamp, ...)`, and `table_manager` view classes get `live_query` when `live_mode != unsupported`.
- Optional, later: read frozen base snapshots from the version's Delta lakes instead of Postgres for large tables (the lakes are sorted by each `*_root_id`, which suits root-filtered fetches).

---

## Critical files
- `materializationengine/blueprints/client/api2.py`: `assemble_live_query_dataframe`, `apply_filters`, `combine_queries`, `ViewQuery`, `assemble_view_dataframe`; the new route goes here or in a new module registered on `client_bp`.
- `materializationengine/blueprints/client/new_query.py`: `remap_query`, `map_filters`, `update_rootids` (reused; `update_rootids_many` added).
- `materializationengine/blueprints/client/query_manager.py`: `add_view`.
- `materializationengine/blueprints/client/cache.py`: `get_cached_view_metadata` (gains a cached analysis).
- New: `lake_views.py` (ported), `view_defs.py`, `view_live_analysis.py`, `live_views.py`, `view_recompute.py`, `view_pushdown.py`.
- `pyproject.toml`: duckdb, sqlglot.

## Verification
- Every phase: `pytest` with a fresh PostGIS, following `MaterializationEngine-queued/CLAUDE.md` / `scripts/run_tests_with_compose.sh`.
- Phases 1, 4, 5 are anchored to minnie's real view SQL fixture. The parity tests (recompute at the version timestamp equals Postgres) and the property test (pushdown equals whole fetch) are the main correctness evidence.
- Phase 3: the existing live-query and endpoint-parity tests must pass unchanged.
- After Phases 2, 4 and 5, run a manual check against a dev deployment on minnie with a recent T:
  - `nucleus_detection_lookup_v1` filtered by a recently edited `pt_root_id`, compared against `client.materialize.live_live_query` on `nucleus_detection_v0`/`nucleus_alternative_points` combined by hand;
  - `connections_with_nuclei` filtered by `pre_pt_root_id`, compared against synapses from `live_live_query` aggregated by hand.

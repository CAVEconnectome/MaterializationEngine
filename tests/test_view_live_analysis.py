"""view_live_analysis: which minnie views can be rerooted and which must be recomputed, read
from their real definitions (pg_get_viewdef from v1966). No database."""

import json
import os

import pytest

from materializationengine.blueprints.client import lake_views as lv
from materializationengine.blueprints.client import view_live_analysis as va

PCG = "minnie3_v1"
VIEWS = json.load(open(os.path.join(os.path.dirname(__file__), "test_data", "minnie65_views_v1966.json")))["views"]
DEFS = {v["name"]: v["definition"] for v in VIEWS}
COLS = {v["name"]: v["columns"] for v in VIEWS}

CRUD = ["id", "created", "deleted", "superceded_id", "valid"]


def _pt(name):
    return [f"{name}_{a}" for a in "xyz"]


REF = CRUD + ["target_id", "classification_system", "cell_type"]
LAKES = {
    "synapses_pni_2": CRUD + _pt("pre_pt_position") + _pt("ctr_pt_position") + _pt("post_pt_position")
    + ["size", "pre_pt_supervoxel_id", "pre_pt_root_id", "post_pt_supervoxel_id", "post_pt_root_id"],
    "nucleus_detection_v0": CRUD + _pt("pt_position") + _pt("bb_start_position") + _pt("bb_end_position")
    + ["volume", "pt_supervoxel_id", "pt_root_id"],
    "nucleus_alternative_points": CRUD + ["target_id"] + _pt("pt_position") + ["pt_supervoxel_id", "pt_root_id"],
    "proofreading_status_and_strategy": CRUD + _pt("pt_position")
    + ["status_axon", "status_dendrite", "strategy_axon", "strategy_dendrite", "pt_supervoxel_id", "pt_root_id"],
    "nucleus_functional_area_assignment": CRUD + ["target_id", "tag"],
    "synapse_target_predictions_ssa": CRUD + ["target_id", "tag"],
    "synapse_target_predictions_ssa_v2": CRUD + ["target_id", "tag", "value"],
    **{t: REF for t in [
        "aibs_column_nonneuronal_ref", "aibs_metamodel_celltypes_v661", "aibs_metamodel_celltypes_v661_corrections",
        "aibs_metamodel_mtypes_v661_v2", "aibs_metamodel_mtypes_v661_v2_corrections", "allen_column_mtypes_v2",
        "allen_v1_column_types_slanted_ref", "baylor_log_reg_cell_type_coarse_v1", "cell_type_multifeature_combo",
        "nucleus_ref_neuron_svm"]},
}
POINTS = lv.point_names(COLS, LAKES)

SYN_PAIRS = {"pre_pt_root_id": "pre_pt_supervoxel_id", "post_pt_root_id": "post_pt_supervoxel_id"}
PT_PAIR = {"pt_root_id": "pt_supervoxel_id"}

# view -> (mode, root pairs, unpaired root columns)
EXPECTED = {
    # root columns only passed through, each beside its supervoxel column
    "synapses_pni_2_v1_filtered_view": (va.REROOT, SYN_PAIRS, []),
    "synapse_target_predictions_ssa_join": (va.REROOT, SYN_PAIRS, []),
    "synapses_with_target_tags_v2": (va.REROOT, SYN_PAIRS, []),
    "bdp_proofreading_status_and_strategy": (va.REROOT, PT_PAIR, []),
    # no root columns at all: nothing to reroot
    "aibs_broad_types_merged": (va.REROOT, {}, []),
    "aibs_cell_types_merged": (va.REROOT, {}, []),
    "aibs_manual_cell_types": (va.REROOT, {}, []),
    "aibs_mtypes_merged": (va.REROOT, {}, []),
    "aibs_metamodel_celltypes_v661_mv": (va.REROOT, {}, []),
    "synapse_target_predictions_ssa_mv": (va.REROOT, {}, []),
    # pt_root_id pairs with pt_supervoxel_id through the same COALESCE; orig_root_id has no pair
    "nucleus_detection_lookup_v1": (va.RECOMPUTE, PT_PAIR, ["orig_root_id"]),
    # use root ids: join, group, filter or deduplicate on them
    "single_neurons": (va.RECOMPUTE, PT_PAIR, []),
    "soma_counts": (va.RECOMPUTE, PT_PAIR, []),
    "aibs_cell_info": (va.RECOMPUTE, PT_PAIR, []),
    "aibs_cell_info_pos": (va.RECOMPUTE, PT_PAIR, []),
    "connections_with_nuclei": (va.RECOMPUTE, {}, ["pre_pt_root_id", "post_pt_root_id"]),
    "synapses_pni_2_in_degree": (va.RECOMPUTE, {}, ["root_id"]),
    "synapses_pni_2_out_degree": (va.RECOMPUTE, {}, ["root_id"]),
    "synapses_pni_2_in_out_degree": (va.RECOMPUTE, {}, ["root_id"]),
    "synapse_target_predictions_ssa_count_by_pre": (va.RECOMPUTE, {}, ["pre_pt_root_id"]),
    "synapse_target_predictions_ssa_count_by_post": (va.RECOMPUTE, {}, ["post_pt_root_id"]),
}


def _analyze(name, defs=DEFS, lakes=LAKES, points=POINTS):
    return va.analyze_view(name, defs, lakes, PCG, points)


class TestMinnieViews:
    def test_every_minnie_view_is_covered(self):
        views = {v["name"] for v in VIEWS if not v["name"].endswith("_merge")}
        assert views == set(EXPECTED)

    @pytest.mark.parametrize("view", sorted(EXPECTED))
    def test_mode_and_pairs(self, view):
        mode, pairs, unpaired = EXPECTED[view]
        p = _analyze(view)
        assert (p.mode, p.root_pairs, sorted(p.unpaired_roots)) == (mode, pairs, sorted(unpaired)), p.reason

    def test_root_logic_says_where(self):
        p = _analyze("single_neurons")
        assert any(s.startswith("GROUP BY") for s in p.root_logic)
        assert any(s.startswith("WHERE") and " IN " in s for s in p.root_logic)
        p = _analyze("aibs_cell_info")
        assert any(s.startswith("JOIN") for s in p.root_logic)
        assert any(s.startswith("DISTINCT") for s in p.root_logic)

    def test_lineage_of_coalesced_columns(self):
        p = _analyze("nucleus_detection_lookup_v1")
        root, sv = p.columns["pt_root_id"], p.columns["pt_supervoxel_id"]
        assert root.kind == sv.kind == "coalesce"
        assert [s.table for s in root.sources] == ["nucleus_alternative_points", "nucleus_detection_v0"]
        assert p.columns["orig_root_id"].kind == "passthrough"
        assert p.tables == {"nucleus_detection_v0", "nucleus_alternative_points"}

    def test_a_view_over_a_table_without_columns_is_unsupported(self):
        p = _analyze("synapses_with_target_tags_v2", lakes={"synapses_pni_2": LAKES["synapses_pni_2"]})
        assert p.mode == va.UNSUPPORTED and "no lake" in p.reason

    def test_an_unknown_view_is_unsupported(self):
        assert _analyze("nope").mode == va.UNSUPPORTED


T = {"t": CRUD + _pt("pt_position") + ["pt_supervoxel_id", "pt_root_id", "x"],
     "u": CRUD + ["pt_supervoxel_id", "pt_root_id", "target_id", "y"]}


def _synthetic(sql, lakes=T):
    return va.analyze_view("v", {"v": sql}, lakes, PCG)


class TestRules:
    def test_passthrough_with_casts_and_renames_of_both(self):
        p = _synthetic("SELECT id, pt_root_id::bigint AS a_root_id, pt_supervoxel_id AS a_supervoxel_id FROM t")
        assert p.mode == va.REROOT and p.root_pairs == {"a_root_id": "a_supervoxel_id"}

    def test_root_renamed_away_from_the_convention_is_unpaired(self):
        p = _synthetic("SELECT pt_root_id AS cell, pt_supervoxel_id FROM t")
        assert p.mode == va.RECOMPUTE and p.unpaired_roots == ["cell"]

    def test_supervoxel_from_another_table_is_not_a_pair(self):
        p = _synthetic("SELECT t.pt_root_id, u.pt_supervoxel_id FROM t JOIN u ON t.id = u.target_id")
        assert p.mode == va.RECOMPUTE and p.unpaired_roots == ["pt_root_id"]

    def test_coalesce_in_a_different_order_is_not_a_pair(self):
        p = _synthetic("SELECT COALESCE(u.pt_root_id, t.pt_root_id) AS pt_root_id, "
                       "COALESCE(t.pt_supervoxel_id, u.pt_supervoxel_id) AS pt_supervoxel_id "
                       "FROM t LEFT JOIN u ON t.id = u.target_id")
        assert p.mode == va.RECOMPUTE

    def test_null_tests_on_roots_are_not_logic(self):
        p = _synthetic("SELECT pt_root_id, pt_supervoxel_id FROM t WHERE pt_root_id IS NOT NULL AND x > 3")
        assert p.mode == va.REROOT

    def test_comparing_a_root_is_logic(self):
        assert _synthetic("SELECT pt_root_id, pt_supervoxel_id FROM t WHERE pt_root_id <> 0").mode == va.RECOMPUTE

    def test_window_over_roots_is_logic(self):
        p = _synthetic("SELECT pt_root_id, pt_supervoxel_id, "
                       "row_number() OVER (PARTITION BY pt_root_id ORDER BY id) AS n FROM t")
        assert p.mode == va.RECOMPUTE and any(s.startswith("window") for s in p.root_logic)

    def test_computing_on_a_root_is_logic(self):
        p = _synthetic("SELECT pt_root_id, pt_supervoxel_id, CASE WHEN pt_root_id = 0 THEN 'none' END AS s FROM t")
        assert p.mode == va.RECOMPUTE

    def test_union_all_passes_through_but_union_dedups(self):
        sql = "SELECT pt_root_id, pt_supervoxel_id FROM t {} SELECT pt_root_id, pt_supervoxel_id FROM u"
        # each row of a UNION ALL comes from one branch, with that branch's root and supervoxel
        all_ = _synthetic(sql.format("UNION ALL"))
        assert all_.mode == va.REROOT and all_.root_pairs == {"pt_root_id": "pt_supervoxel_id"}
        dedup = _synthetic(sql.format("UNION"))
        assert dedup.mode == va.RECOMPUTE and any(s.startswith("UNION") for s in dedup.root_logic)

    def test_nested_views_are_followed(self):
        defs = {"inner_v": "SELECT id, pt_root_id, pt_supervoxel_id FROM t",
                "v": "SELECT i.pt_root_id, i.pt_supervoxel_id, u.y FROM inner_v i JOIN u ON i.id = u.target_id"}
        p = va.analyze_view("v", defs, T, PCG)
        assert p.mode == va.REROOT and p.tables == {"t", "u"}


class TestEquivalence:
    def test_split_tables_and_a_merge_view_say_the_same(self):
        # production spells the join out; a frozen copy reads the version's merge view
        lakes = {"synapses_pni_2": LAKES["synapses_pni_2"]}
        prod = {"v": "SELECT s.id, s.size, seg.pre_pt_root_id, seg.pre_pt_supervoxel_id "
                     f"FROM synapses_pni_2 s JOIN synapses_pni_2__{PCG} seg ON s.id = seg.id"}
        frozen = {"v": "SELECT m.id, m.size, m.pre_pt_root_id, m.pre_pt_supervoxel_id "
                       f"FROM synapses_pni_2__{PCG}_merge m",
                  f"synapses_pni_2__{PCG}_merge": DEFS[f"synapses_pni_2__{PCG}_merge"]}
        assert va.definitions_equivalent("v", prod, frozen, lakes, PCG)
        changed = {"v": prod["v"] + " WHERE s.size > 10"}
        assert not va.definitions_equivalent("v", prod, changed, lakes, PCG)

    def test_identical_definitions_are_equivalent(self):
        assert va.definitions_equivalent("single_neurons", DEFS, dict(DEFS), LAKES, PCG, POINTS)

    def test_a_changed_nested_view_is_not(self):
        changed = dict(DEFS)
        changed["nucleus_detection_lookup_v1"] = changed["nucleus_detection_lookup_v1"].replace("LEFT JOIN", "JOIN")
        assert not va.definitions_equivalent("single_neurons", DEFS, changed, LAKES, PCG, POINTS)

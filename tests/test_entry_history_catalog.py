import json
import sys
from pathlib import Path


DBBUILD_DIR = Path(__file__).resolve().parents[1] / "server" / "dbBuild"
if str(DBBUILD_DIR) not in sys.path:
    sys.path.insert(0, str(DBBUILD_DIR))

import entry_history_catalog


def test_snapshot_delta_projects_only_changed_achievement_records(tmp_path):
    path = "ExcelBinOutput/AchievementExcelConfigData.json"
    before = {"id": 71, "titleTextMapHash": 700, "descTextMapHash": 701}
    after = {"id": 71, "titleTextMapHash": 700, "descTextMapHash": 702}

    def changed_records(changed_path, *, identity):
        assert changed_path == path
        assert callable(identity)
        return [before], [after]

    def read_blob(*_args):
        raise AssertionError("independent records should require no dependency scan")

    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path, "old", "new", [path], read_blob, changed_records
    )

    key = json.dumps([23, 71], separators=(",", ":"))
    assert not gaps
    assert list(old_rows) == [key]
    assert old_rows[key]["textHashes"] == [701, 700]
    assert list(new_rows) == [key]
    assert new_rows[key]["textHashes"] == [702, 700]


def test_snapshot_delta_resolves_material_codex_for_candidate_material_only(tmp_path):
    path = "ExcelBinOutput/MaterialCodexExcelConfigData.json"
    before_codex = {"materialId": 42, "descTextMapHash": 200}
    after_codex = {"materialId": 42, "descTextMapHash": 201}
    blobs = {
        ("old", "ExcelBinOutput/MaterialExcelConfigData.json"): json.dumps([
            {"id": 42, "materialType": "MATERIAL_NONE", "nameTextMapHash": 100, "descTextMapHash": 101},
            {"id": 999, "materialType": "MATERIAL_NONE", "nameTextMapHash": 900, "descTextMapHash": 901},
        ]).encode(),
        ("new", "ExcelBinOutput/MaterialExcelConfigData.json"): json.dumps([
            {"id": 42, "materialType": "MATERIAL_NONE", "nameTextMapHash": 100, "descTextMapHash": 101},
            {"id": 999, "materialType": "MATERIAL_NONE", "nameTextMapHash": 900, "descTextMapHash": 901},
        ]).encode(),
        ("old", path): json.dumps([before_codex]).encode(),
        ("new", path): json.dumps([after_codex]).encode(),
    }

    def read_blob(commit, blob_path):
        return blobs.get((commit, blob_path))

    def changed_records(changed_path, *, identity):
        assert changed_path == path
        assert identity(before_codex) == "42"
        return [before_codex], [after_codex]

    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path, "old", "new", [path], read_blob, changed_records
    )

    key = json.dumps([13, 42], separators=(",", ":"))
    assert not gaps
    assert old_rows[key]["textHashes"] == [101, 200]
    assert new_rows[key]["textHashes"] == [101, 201]
    assert all(row["entityId"] != 999 for row in (*old_rows.values(), *new_rows.values()))


def test_snapshot_delta_withholds_rows_when_targeted_dependency_is_malformed(tmp_path):
    path = "ExcelBinOutput/MaterialCodexExcelConfigData.json"
    row = {"materialId": 42, "descTextMapHash": 200}

    def read_blob(commit, blob_path):
        if blob_path == "ExcelBinOutput/MaterialExcelConfigData.json" and commit == "new":
            return b"{ malformed"
        if blob_path == "ExcelBinOutput/MaterialCodexExcelConfigData.json":
            return json.dumps([row]).encode()
        return None

    def changed_records(_changed_path, *, identity):
        return [row], [row]

    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path, "old", "new", [path], read_blob, changed_records
    )

    assert old_rows == new_rows == {}
    assert any(gap.startswith("catalog:dependency:") for gap in gaps)


def test_snapshot_delta_uses_changed_text_hashes_to_select_entity_rows_only(tmp_path):
    material_path = "ExcelBinOutput/MaterialExcelConfigData.json"
    material = {
        "id": 42,
        "materialType": "MATERIAL_NONE",
        "nameTextMapHash": 100,
        "descTextMapHash": 701,
    }
    unrelated = {
        "id": 999,
        "materialType": "MATERIAL_NONE",
        "nameTextMapHash": 900,
        "descTextMapHash": 901,
    }

    def read_blob(_commit, path):
        if path == material_path:
            return json.dumps([material, unrelated]).encode()
        return None

    def changed_records(*_args, **_kwargs):
        raise AssertionError("TextMap-only changes must use targeted hash candidates")

    textmap_path = "TextMap/TextMapCHS.json"
    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path,
        "old",
        "new",
        [textmap_path],
        read_blob,
        changed_records,
        changed_hashes=[701],
    )

    key = json.dumps([13, 42], separators=(",", ":"))
    assert not gaps
    assert list(old_rows) == [key]
    assert list(new_rows) == [key]


def test_snapshot_delta_resolves_avatar_skill_dependencies_by_candidate_depot(tmp_path):
    path = "ExcelBinOutput/AvatarExcelConfigData.json"
    avatar = {"id": 1, "skillDepotId": 10}
    blobs = {
        (commit, "ExcelBinOutput/AvatarExcelConfigData.json"): json.dumps([
            avatar,
            {"id": 2, "skillDepotId": 20},
        ]).encode()
        for commit in ("old", "new")
    }
    for commit in ("old", "new"):
        blobs[(commit, "ExcelBinOutput/AvatarSkillDepotExcelConfigData.json")] = json.dumps([
            {"id": 10, "skills": [100]},
            {"id": 20, "skills": [200]},
        ]).encode()
        blobs[(commit, "ExcelBinOutput/AvatarSkillExcelConfigData.json")] = json.dumps([
            {"id": 100, "nameTextMapHash": 1000, "descTextMapHash": 1001},
            {"id": 200, "nameTextMapHash": 2000, "descTextMapHash": 2001},
        ]).encode()

    def read_blob(commit, blob_path):
        return blobs.get((commit, blob_path))

    def changed_records(changed_path, *, identity):
        assert changed_path == path
        return [avatar], [avatar]

    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path, "old", "new", [path], read_blob, changed_records
    )

    key = json.dumps([18, 100], separators=(",", ":"))
    assert not gaps
    assert list(old_rows) == [key]
    assert list(new_rows) == [key]


def test_snapshot_delta_resolves_gcg_skill_changes_back_to_one_material_card(tmp_path):
    path = "ExcelBinOutput/GCGSkillExcelConfigData.json"
    before = {"id": 11, "nameTextMapHash": 111, "descTextMapHash": 112}
    after = {"id": 11, "nameTextMapHash": 111, "descTextMapHash": 113}
    blobs = {}
    for commit in ("old", "new"):
        blobs[(commit, "ExcelBinOutput/GCGSkillExcelConfigData.json")] = json.dumps([
            before if commit == "old" else after,
            {"id": 99, "nameTextMapHash": 991, "descTextMapHash": 992},
        ]).encode()
        blobs[(commit, "ExcelBinOutput/GCGCharExcelConfigData.json")] = json.dumps([
            {"id": 7, "skillList": [11]},
            {"id": 8, "skillList": [99]},
        ]).encode()
        blobs[(commit, "ExcelBinOutput/MaterialExcelConfigData.json")] = json.dumps([
            {
                "id": 42,
                "materialType": "MATERIAL_GCG_CARD",
                "nameTextMapHash": 420,
                "itemUse": [{"useOp": "ITEM_USE_GAIN_GCG_CARD", "useParam": ["7"]}],
            },
            {
                "id": 84,
                "materialType": "MATERIAL_GCG_CARD",
                "nameTextMapHash": 840,
                "itemUse": [{"useOp": "ITEM_USE_GAIN_GCG_CARD", "useParam": ["8"]}],
            },
        ]).encode()

    def read_blob(commit, blob_path):
        return blobs.get((commit, blob_path))

    def changed_records(changed_path, *, identity):
        assert changed_path == path
        assert identity(before) == "11"
        return [before], [after]

    old_rows, new_rows, gaps = entry_history_catalog.snapshot_delta(
        tmp_path, "old", "new", [path], read_blob, changed_records
    )

    key = json.dumps([15, 42], separators=(",", ":"))
    assert not gaps
    assert list(old_rows) == [key]
    assert list(new_rows) == [key]
    assert old_rows[key]["textHashes"] != new_rows[key]["textHashes"]

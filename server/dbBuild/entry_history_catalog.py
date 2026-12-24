"""Project catalog entries selected by an AnimeGameData Git diff."""

from collections import defaultdict
import json
from pathlib import Path
from typing import Any, Callable, Collection, Hashable, Iterable, Mapping

from entity_constants import SOURCE_TYPE_MAP_AREA, SOURCE_TYPE_MAP_MARK, _source_type_const_name
from entitySourceImport import _build_rows_iter, _load_overrides
from genshin_data_core.hall import get_hall_facility_style_id


_FIELD_LABELS = {1: "描述", 2: "效果", 3: "特殊", 4: "类型", 5: "标题", 6: "图鉴描述", 7: "技能效果"}


_ENTITY_DATA_KEYS = {
    "MaterialExcelConfigData.json": "materials",
    "HomeWorldFurnitureExcelConfigData.json": "furnitures",
    "BeyondCostumeExcelConfigData.json": "costumes",
    "BeyondCostumeSuitExcelConfigData.json": "suits",
    "BeyondEmojiExcelConfigData.json": "emojis",
    "BeyondPoseExcelConfigData.json": "poses",
    "BeyondTransferEffectExcelConfigData.json": "effects",
    "BeyondHallExcelConfigData.json": "halls",
    "BeyondHallFacilityExcelConfigData.json": "hall_facilities",
    "AvatarExcelConfigData.json": "avatars",
    "AvatarSkillDepotExcelConfigData.json": "avatar_skill_depots",
    "AvatarSkillExcelConfigData.json": "avatar_skills",
    "AvatarCostumeExcelConfigData.json": "avatar_costumes",
    "WeaponExcelConfigData.json": "weapons",
    "TpsWeaponExcelConfigData.json": "tps_weapons",
    "TpsWeaponAccessoryExcelConfigData.json": "tps_weapon_accessories",
    "ReliquaryExcelConfigData.json": "reliquaries",
    "AnimalCodexExcelConfigData.json": "codex",
    "AchievementExcelConfigData.json": "achievements",
    "ViewCodexExcelConfigData.json": "viewpoints",
    "DungeonExcelConfigData.json": "dungeons",
    "LoadingTipsExcelConfigData.json": "loading_tips",
    "GCGCardExcelConfigData.json": "gcg_cards",
    "GCGCharExcelConfigData.json": "gcg_chars",
    "GCGSkillExcelConfigData.json": "gcg_skills",
    "GCGKeywordExcelConfigData.json": "gcg_keywords",
    "GCGElementExcelConfigData.json": "gcg_elements",
    "WorldAreaConfigData.json": "world_areas",
    "MapTagDataConfigData.json": "map_tags",
    "MapCrossSceneConfigData.json": "map_cross_scenes",
    "MapLayerFloorExcelConfigData.json": "map_layer_floors",
    "CityConfigData.json": "cities",
    "ManualTextMapConfigData.json": "manual_text_maps",
    "AnimalDescribeExcelConfigData.json": "animal_describes",
    "MonsterDescribeExcelConfigData.json": "monster_describes",
    "MaterialCodexExcelConfigData.json": "material_codex",
}

_DATA_LIST_KEYS = tuple(sorted(set(_ENTITY_DATA_KEYS.values())))
CATALOG_INPUT_FILES = frozenset({
    *_ENTITY_DATA_KEYS.keys(),
    "GCGKeywordExcelConfigData.json",
    "GCGElementExcelConfigData.json",
})
_IDENTITY_FIELDS = {
    "MaterialExcelConfigData.json": ("id",),
    "HomeWorldFurnitureExcelConfigData.json": ("id",),
    "BeyondCostumeExcelConfigData.json": ("costumeId",),
    "BeyondCostumeSuitExcelConfigData.json": ("suitId",),
    "BeyondEmojiExcelConfigData.json": ("id",),
    "BeyondPoseExcelConfigData.json": ("id",),
    "BeyondTransferEffectExcelConfigData.json": ("id",),
    "BeyondHallExcelConfigData.json": ("styleId", "id"),
    "BeyondHallFacilityExcelConfigData.json": ("id",),
    "AvatarExcelConfigData.json": ("id",),
    "AvatarSkillDepotExcelConfigData.json": ("id",),
    "AvatarSkillExcelConfigData.json": ("id",),
    "AvatarCostumeExcelConfigData.json": ("skinId",),
    "WeaponExcelConfigData.json": ("id",),
    "TpsWeaponExcelConfigData.json": ("id",),
    "TpsWeaponAccessoryExcelConfigData.json": ("id", "AHKKBDMFJCL", "PGBPCKKBEFL", "KOHCBGDKMPG", "MFJCLHGDLBP"),
    "ReliquaryExcelConfigData.json": ("id",),
    "AnimalCodexExcelConfigData.json": ("id",),
    "AchievementExcelConfigData.json": ("id",),
    "ViewCodexExcelConfigData.json": ("id",),
    "DungeonExcelConfigData.json": ("id",),
    "LoadingTipsExcelConfigData.json": ("id",),
    "GCGCardExcelConfigData.json": ("id",),
    "GCGCharExcelConfigData.json": ("id",),
    "GCGSkillExcelConfigData.json": ("id",),
    "GCGKeywordExcelConfigData.json": ("id",),
    "GCGElementExcelConfigData.json": ("id",),
    "WorldAreaConfigData.json": ("id",),
    "MapTagDataConfigData.json": ("id", "Id", "ID"),
    "MapCrossSceneConfigData.json": ("id", "Id", "ID"),
    "MapLayerFloorExcelConfigData.json": ("id", "Id", "ID"),
    "CityConfigData.json": ("cityId", "CityId"),
    "ManualTextMapConfigData.json": ("textMapId", "TextMapId"),
    "AnimalDescribeExcelConfigData.json": ("id",),
    "MonsterDescribeExcelConfigData.json": ("id",),
    "MaterialCodexExcelConfigData.json": ("materialId",),
}

_HASH_FIELDS_BY_BASENAME = {
    "MaterialExcelConfigData.json": (
        "nameTextMapHash", "descTextMapHash", "effectDescTextMapHash",
        "specialDescTextMapHash", "typeDescTextMapHash",
    ),
    "HomeWorldFurnitureExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "BeyondCostumeExcelConfigData.json": ("nameTextMapHash", "descriptionTextMapHash"),
    "BeyondCostumeSuitExcelConfigData.json": ("nameTextMapHash", "descriptionTextMapHash"),
    "BeyondEmojiExcelConfigData.json": ("nameTextMapHash", "descriptionTextMapHash"),
    "BeyondPoseExcelConfigData.json": ("nameTextMapHash", "descriptionTextMapHash"),
    "BeyondTransferEffectExcelConfigData.json": ("nameTextMapHash", "descriptionTextMapHash"),
    "BeyondHallExcelConfigData.json": (
        "CIOKMIHOKIN", "FBMNAICIKLB", "NOBNAHLBFEG", "MDCHMLFLPID", "LDCAAIEKMOE",
        "KMMKMJLOFGC", "CAMAHAEKAIH", "AOGCNHLHJMJ",
        "JENEADLCDEP", "NDGJCBJKAAG", "HOCAJGPPDII", "JMPHKBBFCDB", "BPKNEMEJEPF",
        "DKBHBHOOGAP", "PEODHMPDKNF", "PPOAOFDNLDJ",
    ),
    "BeyondHallFacilityExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "AvatarSkillExcelConfigData.json": (
        "nameTextMapHash", "descTextMapHash", "extraDescTextMapHash",
    ),
    "AvatarCostumeExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "WeaponExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "TpsWeaponExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "TpsWeaponAccessoryExcelConfigData.json": (
        "nameTextMapHash", "descTextMapHash", "unlockDescTextMapHash",
    ),
    "ReliquaryExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "AnimalCodexExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "AnimalDescribeExcelConfigData.json": ("nameTextMapHash",),
    "MonsterDescribeExcelConfigData.json": ("nameTextMapHash",),
    "AchievementExcelConfigData.json": ("titleTextMapHash", "descTextMapHash"),
    "ViewCodexExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "DungeonExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "MaterialCodexExcelConfigData.json": ("descTextMapHash",),
    "LoadingTipsExcelConfigData.json": ("tipsTitleTextMapHash", "tipsDescTextMapHash"),
    "GCGCardExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "GCGCharExcelConfigData.json": ("nameTextMapHash",),
    "GCGSkillExcelConfigData.json": ("nameTextMapHash", "descTextMapHash"),
    "GCGKeywordExcelConfigData.json": ("titleTextMapHash",),
    "WorldAreaConfigData.json": (
        "areaNameTextMapHash", "AreaNameTextMapHash",
        "HKEHIAOLGCO", "OOCGHJKMLAJ", "GEBLJONICEL", "ENDJIAGANPH", "CHHHPLMAABB",
    ),
    "MapTagDataConfigData.json": (
        "nameTextMapHash", "NameTextMapHash",
        "nameWithRubyTextTextMapHash", "NameWithRubyTextTextMapHash",
    ),
    "MapCrossSceneConfigData.json": (
        "HAIBDKNMJAL", "IMPBCOAAPBJ", "MAJLOFMPNLD", "FIMEFPCAEMB", "FIKLPBFHENK",
    ),
    "MapLayerFloorExcelConfigData.json": (
        "CDKCHANGMAK", "CAMMHAFAMLA", "KGGGIELJAEE", "AKCPHEFJCOO", "ILOCEKGKKAN", "GBFCGEKBBKC",
        "KLBOCIDBMGM", "CHMMFNIHJHG", "BGNMBLPLPCO", "GNIAPKFLFBD", "AGDNCFLNIPF", "OCHNBEBHGMB",
    ),
    "CityConfigData.json": (
        "cityNameTextMapHash", "CityNameTextMapHash", "EADBOJNODHN", "CCOHMABLMMK", "KILFEDNMHFL", "HMCCGNFEKDA",
        "cityGoddnessNameTextMapHash", "CityGoddnessNameTextMapHash", "PKPJDMJDLAI", "KBHJDHJBDLB", "OMGGIDBJBCG", "NPJLEAAGPDD",
        "cityGoddnessDescTextMapHash", "CityGoddnessDescTextMapHash", "FBDHBMAJOOP", "CEBILCKGEDP", "OOJFANJDMFG", "JHMMPPKGNGA",
    ),
    "ManualTextMapConfigData.json": ("textMapContentTextMapHash", "TextMapContentTextMapHash"),
}


class _CatalogCandidateError(RuntimeError):
    pass


def _rows_from_sparse(value: Any) -> list[dict[str, Any]]:
    """Normalize the diff reader's object/list result without loading snapshots."""
    if isinstance(value, Mapping):
        values = value.values()
    elif isinstance(value, list):
        values = value
    else:
        return []
    return [dict(row) for row in values if isinstance(row, Mapping)]


def _candidate_id(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed or None


def _candidate_ids(rows: Iterable[Mapping[str, Any]], *fields: str) -> set[int]:
    result: set[int] = set()
    for row in rows:
        for field in fields:
            value = _candidate_id(row.get(field))
            if value is not None:
                result.add(value)
    return result


def _list_candidate_ids(rows: Iterable[Mapping[str, Any]], *fields: str) -> set[int]:
    result: set[int] = set()
    for row in rows:
        for field in fields:
            value = row.get(field)
            if isinstance(value, list):
                result.update(
                    parsed for item in value if (parsed := _candidate_id(item)) is not None
                )
            else:
                parsed = _candidate_id(value)
                if parsed is not None:
                    result.add(parsed)
    return result


def _record_identity(path: str) -> Callable[[dict[str, Any]], Hashable | None]:
    fields = _IDENTITY_FIELDS.get(path.rsplit("/", 1)[-1], ("id",))

    def identity(row: dict[str, Any]) -> Hashable | None:
        for field in fields:
            value = row.get(field)
            if value not in (None, ""):
                return str(value)
        # A stable content key still lets the diff helper reconcile records
        # that have no recognized primary-key field without using a shared
        # ``None`` identity for otherwise unrelated rows.
        return json.dumps(row, sort_keys=True, ensure_ascii=False, default=str)

    return identity


def _id_list(data: dict[str, list[dict[str, Any]]], key: str) -> list[dict[str, Any]]:
    return data.setdefault(key, [])


def _append_unique(
    data: dict[str, list[dict[str, Any]]],
    key: str,
    rows: Iterable[Mapping[str, Any]],
) -> None:
    target = _id_list(data, key)
    seen = {json.dumps(row, sort_keys=True, ensure_ascii=False, default=str) for row in target}
    for row in rows:
        normalized = dict(row)
        marker = json.dumps(normalized, sort_keys=True, ensure_ascii=False, default=str)
        if marker not in seen:
            seen.add(marker)
            target.append(normalized)


def _field_key(value: Any) -> str | int | None:
    numeric = _candidate_id(value)
    if numeric is not None:
        return numeric
    if isinstance(value, str) and value:
        return value
    return None


def _target_keys(ids: Collection[Any]) -> frozenset:
    """Normalize the sought IDs once instead of for every compared row."""
    return frozenset(key for value in ids if (key := _field_key(value)) is not None)


def _id_fields_match(row: Mapping[str, Any], fields: Collection[str], targets: Collection[Any]) -> bool:
    for field in fields:
        value = row.get(field)
        values = value if isinstance(value, list) else (value,)
        if any(_field_key(item) in targets for item in values):
            return True
    return False


def _targeted_rows(
    commit: str | None,
    path: str,
    *,
    read_blob,
    fields: Collection[str],
    ids: Collection[Any],
    accept: Callable[[dict[str, Any]], bool] | None = None,
) -> list[dict[str, Any]]:
    """Decode records that mention candidate IDs, using the diff JSON scanner."""
    if not commit or not ids:
        return []
    raw = read_blob(commit, path)
    if raw is None:
        return []
    try:
        from entry_history_diff import HistoryDiffDataError, identify_json_records
    except ImportError as exc:
        raise _CatalogCandidateError("entry_history_diff.identify_json_records is unavailable") from exc
    targets = _target_keys(ids)
    try:
        selected = identify_json_records(
            raw,
            lambda row: (not fields or _id_fields_match(row, fields, targets))
            and (accept(row) if accept else True),
            literals=tuple(str(value).encode("utf-8") for value in ids),
        )
    except (HistoryDiffDataError, TypeError) as exc:
        raise _CatalogCandidateError(f"invalid dependency JSON {path}: {exc}") from exc
    return _rows_from_sparse(selected)


def _empty_data() -> dict[str, Any]:
    data: dict[str, Any] = {key: [] for key in _DATA_LIST_KEYS}
    data["codex_desc_map"] = {}
    data["describe_title_map"] = {}
    return data


def _material_card_id(row: Mapping[str, Any]) -> int | None:
    uses = row.get("itemUse")
    if not isinstance(uses, list):
        return None
    for use in uses:
        if not isinstance(use, Mapping) or use.get("useOp") != "ITEM_USE_GAIN_GCG_CARD":
            continue
        params = use.get("useParam")
        if isinstance(params, list) and params:
            return _candidate_id(params[0])
    return None


def _avatar_depot_ids(rows: Iterable[Mapping[str, Any]]) -> set[int]:
    result = set()
    for row in rows:
        if str(row.get("useType") or "").strip() == "AVATAR_TEST":
            continue
        for field in ("skillDepotId", "candSkillDepotIds"):
            values = row.get(field)
            values = values if isinstance(values, list) else (values,)
            result.update(parsed for value in values if (parsed := _candidate_id(value)) is not None)
    return result


def _depot_skill_ids(rows: Iterable[Mapping[str, Any]]) -> set[int]:
    result = set()
    for row in rows:
        for field in ("skills", "subSkills", "energySkill", "attackModeSkill"):
            values = row.get(field)
            values = values if isinstance(values, list) else (values,)
            result.update(parsed for value in values if (parsed := _candidate_id(value)) is not None)
    return result


def _cross_scene_tag_ids(row: Mapping[str, Any]) -> set[int]:
    aliases = ("JIIJAFMHPMA", "BEFAEFHLNFI", "PMPIEKJHLKM", "BOJFBILMMKA", "ENFBGPMPALA")
    values = {_candidate_id(row.get(field)) for field in aliases}
    return {value for value in values if value is not None}


def _manual_map_siblings(rows: Iterable[Mapping[str, Any]]) -> set[str]:
    result: set[str] = set()
    for row in rows:
        text_map_id = str(row.get("textMapId") or row.get("TextMapId") or "").strip()
        if not text_map_id:
            continue
        result.add(text_map_id)
        if text_map_id.endswith("_TITLE"):
            result.add(text_map_id[:-6] + "_DESC")
        elif text_map_id.endswith("_DESC"):
            result.add(text_map_id[:-5] + "_TITLE")
        elif text_map_id in {"UI_ROLE_COMBAT_MAPMARK_MAGIC_BOOK", "UI_ROLE_COMBAT_MAPMARK_MAGIC_BOOK_DESC"}:
            result.update({"UI_ROLE_COMBAT_MAPMARK_MAGIC_BOOK", "UI_ROLE_COMBAT_MAPMARK_MAGIC_BOOK_DESC"})
    return result


def _catalog_projection(data: dict[str, Any]) -> dict[str, dict[str, Any]]:
    from entitySourceImport import _build_codex_desc_map, _build_describe_title_map

    # The importer skips facilities without a style, a field that 7.0 confused
    # with another one. The history only needs their texts.
    data["hall_facilities"] = [
        row if get_hall_facility_style_id(row) is not None else {**row, "GCABMKJNPCK": 1}
        for row in data.get("hall_facilities", [])
    ]
    data["codex_desc_map"] = _build_codex_desc_map(data.get("material_codex", []))
    data["describe_title_map"] = _build_describe_title_map(
        data.get("animal_describes", []), data.get("monster_describes", [])
    )
    rows_by_entity: dict[tuple[int, int], set[tuple[int, int, int, int]]] = defaultdict(set)
    for text_hash, source_code, entity_id, title_hash, extra, sub_category in _build_rows_iter(
        data, _load_overrides()[0]
    ):
        if source_code is None or entity_id is None:
            continue
        rows_by_entity[int(source_code), int(entity_id)].add(
            (int(extra or 0), int(text_hash), int(title_hash), int(sub_category or 0))
        )

    result: dict[str, dict[str, Any]] = {}
    for (source_code, entity_id), rows in rows_by_entity.items():
        source_type = (
            "map" if SOURCE_TYPE_MAP_AREA <= source_code <= SOURCE_TYPE_MAP_MARK
            else _source_type_const_name(source_code).removeprefix("SOURCE_TYPE_").lower()
        )
        ordered = sorted(rows)
        result[json.dumps([source_code, entity_id], separators=(",", ":"))] = {
            "sourceTypeCode": source_code,
            "entityId": entity_id,
            "titleHash": min(row[2] for row in ordered),
            "textHashes": list(dict.fromkeys(row[1] for row in ordered)),
            "subCategory": min(row[3] for row in ordered),
            "extra": [_FIELD_LABELS.get(row[0] & 0xFF, "描述") for row in ordered],
            "sourceType": source_type,
        }
    return result


def snapshot_delta(
    repo: Path,
    old_commit: str | None,
    new_commit: str,
    changed_paths: Collection[str],
    read_blob,
    changed_records,
    *,
    changed_hashes: Collection[int] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], list[str]]:
    """Project only catalog entities reached from changed JSON diff records.

    The result contains sparse before/after catalog maps and explicit coverage
    gaps. Related records are fetched by IDs referenced from the diff.
    If a changed or required dependency blob is malformed, the whole catalog
    delta is withheld so the caller cannot infer removals from incomplete data.
    """
    del repo  # The object reader and diff callback own access to immutable Git blobs.
    paths = sorted(set(changed_paths))
    hash_values = {
        parsed for raw_hash in (changed_hashes or ())
        if (parsed := _candidate_id(raw_hash)) is not None
    }
    gaps: list[str] = []
    if not paths and not hash_values:
        return {}, {}, gaps

    direct_by_side: dict[str, dict[str, list[dict[str, Any]]]] = {
        "old": defaultdict(list),
        "new": defaultdict(list),
    }
    mapped_paths: list[str] = []
    ignored = {"GCGKeywordExcelConfigData.json", "GCGElementExcelConfigData.json"}
    for path in paths:
        basename = path.rsplit("/", 1)[-1]
        data_key = _ENTITY_DATA_KEYS.get(basename)
        if data_key is None:
            if basename in ignored:
                continue
            if path.startswith("ExcelBinOutput/"):
                gaps.append(f"catalog:unsupported:{path}")
            continue
        try:
            old_value, new_value = changed_records(path, identity=_record_identity(path))
            old_rows = _rows_from_sparse(old_value)
            new_rows = _rows_from_sparse(new_value)
        except Exception as exc:  # explicit gap; do not synthesize absent-side rows
            gaps.append(f"catalog:diff:{path}:{exc}")
            return {}, {}, sorted(set(gaps))
        direct_by_side["old"][data_key].extend(old_rows)
        direct_by_side["new"][data_key].extend(new_rows)
        mapped_paths.append(path)
        if data_key in {"gcg_keywords", "gcg_elements"}:
            gaps.append(f"catalog:dependency:unresolved-gcg-synthetic-text:{path}")

    commits = {"old": old_commit, "new": new_commit}
    data_by_side = {side: _empty_data() for side in commits}
    for side in commits:
        for key, rows in direct_by_side[side].items():
            _append_unique(data_by_side[side], key, rows)

    if hash_values:
        for basename, data_key in _ENTITY_DATA_KEYS.items():
            hash_fields = _HASH_FIELDS_BY_BASENAME.get(basename)
            if not hash_fields:
                continue
            path = f"ExcelBinOutput/{basename}"
            for side in commits:
                try:
                    rows = _targeted_rows(
                        commits[side],
                        path,
                        read_blob=read_blob,
                        fields=(),
                        ids=hash_values,
                        accept=lambda row, fields=hash_fields: any(
                            _candidate_id(row.get(field)) in hash_values for field in fields
                        ),
                    )
                except _CatalogCandidateError as exc:
                    gaps.append(f"catalog:hash-dependency:{path}:{exc}")
                    return {}, {}, sorted(set(gaps))
                if rows:
                    _append_unique(direct_by_side[side], data_key, rows)
                    _append_unique(data_by_side[side], data_key, rows)
                    if path not in mapped_paths:
                        mapped_paths.append(path)
                    if data_key == "gcg_keywords":
                        gaps.append(
                            "catalog:hash-reference:unresolved-gcg-synthetic-text:"
                            f"{path}"
                        )

    if not mapped_paths:
        return {}, {}, sorted(set(gaps))

    def direct_union(key: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for side in ("old", "new"):
            result.extend(direct_by_side[side].get(key, []))
        return result

    def add_targeted(
        side: str,
        key: str,
        path: str,
        fields: Collection[str],
        values: Collection[Any],
        accept: Callable[[dict[str, Any]], bool] | None = None,
    ) -> list[dict[str, Any]]:
        rows = _targeted_rows(
            commits[side], path, read_blob=read_blob, fields=fields, ids=values, accept=accept
        )
        _append_unique(data_by_side[side], key, rows)
        return rows

    try:
        # Materials, codex descriptions, TPS accessories, and GCG card text all
        # resolve to material entities. Every reverse lookup is constrained by
        # IDs found in changed rows or their immediate dependency records.
        material_rows = direct_union("materials")
        material_ids = _candidate_ids(material_rows, "id")
        material_ids.update(_candidate_ids(direct_union("material_codex"), "materialId"))
        tps_rows = direct_union("tps_weapon_accessories")
        material_ids.update(_candidate_ids(
            tps_rows, "AHKKBDMFJCL", "PGBPCKKBEFL", "KOHCBGDKMPG", "MFJCLHGDLBP"
        ))

        card_ids = {
            card_id for row in material_rows if (card_id := _material_card_id(row)) is not None
        }
        card_ids.update(_candidate_ids(direct_union("gcg_cards"), "id"))
        card_ids.update(_candidate_ids(direct_union("gcg_chars"), "id"))
        skill_ids = _candidate_ids(direct_union("gcg_skills"), "id")

        for side in commits:
            # A changed skill affects only characters listing that skill, then
            # only materials whose use-op points at one of those card IDs.
            gcg_char_rows = direct_by_side[side].get("gcg_chars", [])
            if skill_ids:
                gcg_char_rows += add_targeted(
                    side,
                    "gcg_chars",
                    "ExcelBinOutput/GCGCharExcelConfigData.json",
                    (),
                    skill_ids,
                    lambda row: _id_fields_match(
                        row, ("skillList",), skill_ids
                    ) or _id_fields_match(row, ("skills",), skill_ids),
                )
            card_ids.update(_candidate_ids(gcg_char_rows, "id"))
            side_materials = direct_by_side[side].get("materials", [])
            if card_ids:
                side_materials += add_targeted(
                    side,
                    "materials",
                    "ExcelBinOutput/MaterialExcelConfigData.json",
                    (),
                    card_ids,
                    lambda row: _material_card_id(row) in card_ids,
                )
            material_ids.update(_candidate_ids(side_materials, "id"))

        for side in commits:
            add_targeted(
                side,
                "materials",
                "ExcelBinOutput/MaterialExcelConfigData.json",
                ("id",),
                material_ids,
            )
            material_ids.update(_candidate_ids(data_by_side[side]["materials"], "id"))
            add_targeted(
                side,
                "material_codex",
                "ExcelBinOutput/MaterialCodexExcelConfigData.json",
                ("materialId",),
                material_ids,
            )
            linked_card_ids = {
                card_id for row in data_by_side[side]["materials"]
                if (card_id := _material_card_id(row)) is not None
            }
            linked_card_ids.update(card_ids)
            add_targeted(
                side,
                "gcg_cards",
                "ExcelBinOutput/GCGCardExcelConfigData.json",
                ("id",),
                linked_card_ids,
            )
            add_targeted(
                side,
                "gcg_chars",
                "ExcelBinOutput/GCGCharExcelConfigData.json",
                ("id",),
                linked_card_ids,
            )
            side_skill_ids = _depot_skill_ids(data_by_side[side]["gcg_chars"])
            side_skill_ids.update(skill_ids)
            add_targeted(
                side,
                "gcg_skills",
                "ExcelBinOutput/GCGSkillExcelConfigData.json",
                ("id",),
                side_skill_ids,
            )
            codex_ids = _candidate_ids(data_by_side[side]["material_codex"], "materialId")
            if codex_ids:
                data_by_side[side]["codex_desc_map"] = {
                    int(row["materialId"]): int(row["descTextMapHash"])
                    for row in data_by_side[side]["material_codex"]
                    if _candidate_id(row.get("materialId")) is not None
                    and _candidate_id(row.get("descTextMapHash")) is not None
                }

            # TPS accessory descriptions are attached to their consumed
            # material item; only rows naming a candidate material are read.
            add_targeted(
                side,
                "tps_weapon_accessories",
                "ExcelBinOutput/TpsWeaponAccessoryExcelConfigData.json",
                ("AHKKBDMFJCL", "PGBPCKKBEFL", "KOHCBGDKMPG", "MFJCLHGDLBP"),
                material_ids,
            )

        # Avatar skill descriptions depend on avatar -> skill depot -> skill
        # links. Reverse scans use only changed depot/skill IDs.
        avatar_ids = _candidate_ids(direct_union("avatars"), "id")
        depot_ids = _candidate_ids(direct_union("avatar_skill_depots"), "id")
        skill_ids = _candidate_ids(direct_union("avatar_skills"), "id")
        for side in commits:
            if skill_ids:
                depots_for_skill = add_targeted(
                    side,
                    "avatar_skill_depots",
                    "ExcelBinOutput/AvatarSkillDepotExcelConfigData.json",
                    (),
                    skill_ids,
                    lambda row: _id_fields_match(
                        row, ("skills", "subSkills", "energySkill", "attackModeSkill"), skill_ids
                    ),
                )
                depot_ids.update(_candidate_ids(depots_for_skill, "id"))
            if depot_ids:
                avatars_for_depot = add_targeted(
                    side,
                    "avatars",
                    "ExcelBinOutput/AvatarExcelConfigData.json",
                    (),
                    depot_ids,
                    lambda row: _id_fields_match(row, ("skillDepotId", "candSkillDepotIds"), depot_ids),
                )
                avatar_ids.update(_candidate_ids(avatars_for_depot, "id"))
            add_targeted(
                side,
                "avatars",
                "ExcelBinOutput/AvatarExcelConfigData.json",
                ("id",),
                avatar_ids,
            )
            side_depot_ids = _avatar_depot_ids(data_by_side[side]["avatars"])
            side_depot_ids.update(depot_ids)
            add_targeted(
                side,
                "avatar_skill_depots",
                "ExcelBinOutput/AvatarSkillDepotExcelConfigData.json",
                ("id",),
                side_depot_ids,
            )
            side_skill_ids = _depot_skill_ids(data_by_side[side]["avatar_skill_depots"])
            side_skill_ids.update(skill_ids)
            add_targeted(
                side,
                "avatar_skills",
                "ExcelBinOutput/AvatarSkillExcelConfigData.json",
                ("id",),
                side_skill_ids,
            )

        # Codex entries use describe IDs to find their displayed title. A
        # changed describe row is reverse-mapped only to codex records naming
        # one of those IDs.
        codex_ids = _candidate_ids(direct_union("codex"), "id")
        describe_ids = _candidate_ids(
            direct_union("animal_describes") + direct_union("monster_describes"), "id"
        )
        for side in commits:
            if describe_ids:
                related_codex = add_targeted(
                    side,
                    "codex",
                    "ExcelBinOutput/AnimalCodexExcelConfigData.json",
                    ("describeId",),
                    describe_ids,
                )
                codex_ids.update(_candidate_ids(related_codex, "id"))
            add_targeted(
                side,
                "codex",
                "ExcelBinOutput/AnimalCodexExcelConfigData.json",
                ("id",),
                codex_ids,
            )
            side_describe_ids = _candidate_ids(data_by_side[side]["codex"], "describeId")
            side_describe_ids.update(describe_ids)
            for key, path in (
                ("animal_describes", "ExcelBinOutput/AnimalDescribeExcelConfigData.json"),
                ("monster_describes", "ExcelBinOutput/MonsterDescribeExcelConfigData.json"),
            ):
                add_targeted(side, key, path, ("id",), side_describe_ids)

        # Map-tag cross-scene descriptions are selected by explicit aliases or
        # by the same obfuscated scalar IDs the established parser recognizes.
        from entitySourceImport import _is_obfuscated_key

        map_tag_ids = _candidate_ids(direct_union("map_tags"), "id", "Id", "ID")
        for row in direct_union("map_cross_scenes"):
            map_tag_ids.update(_cross_scene_tag_ids(row))
            for field, value in row.items():
                if _is_obfuscated_key(field):
                    parsed = _candidate_id(value)
                    if parsed is not None:
                        map_tag_ids.add(parsed)
        for side in commits:
            add_targeted(
                side,
                "map_tags",
                "ExcelBinOutput/MapTagDataConfigData.json",
                ("id", "Id", "ID"),
                map_tag_ids,
            )
            add_targeted(
                side,
                "map_cross_scenes",
                "ExcelBinOutput/MapCrossSceneConfigData.json",
                (),
                map_tag_ids,
                lambda row: any(
                    _candidate_id(value) in map_tag_ids
                    for field, value in row.items()
                    if _is_obfuscated_key(field)
                ) or bool(_cross_scene_tag_ids(row) & map_tag_ids),
            )

        # Manual map marks form title/description pairs. Resolve just the
        # sibling keys of changed records so an unchanged half is preserved.
        manual_ids = _manual_map_siblings(direct_union("manual_text_maps"))
        for side in commits:
            add_targeted(
                side,
                "manual_text_maps",
                "ExcelBinOutput/ManualTextMapConfigData.json",
                ("textMapId", "TextMapId"),
                manual_ids,
            )

    except _CatalogCandidateError as exc:
        gaps.append(f"catalog:dependency:{exc}")
        return {}, {}, sorted(set(gaps))

    before = _catalog_projection(data_by_side["old"])
    after = _catalog_projection(data_by_side["new"])
    return before, after, sorted(set(gaps))

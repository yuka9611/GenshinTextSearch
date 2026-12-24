import os
import hashlib
import re
import sys
from pathlib import PurePosixPath
from lightweight_progress import LightweightProgress

from DBConfig import conn, DATA_PATH
from import_utils import (
    DEFAULT_BATCH_SIZE,
    executemany_batched,
    load_json_file,
    normalize_unique_ints,
    print_skip_summary as _print_skip_summary,
    print_summary as _print_issue_summary,
)
from quest_free_talk import (
    ensure_inferred_column as _ensure_inferred_column,
    refresh_inferred_quest_talks,
)
from quest_hash_map_utils import (
    TALK_DIALOGUE_CONTENT_TABLE as _TALK_DIALOGUE_CONTENT_TABLE,
    ensure_quest_hash_map_schema as _ensure_quest_hash_map_schema,
    ensure_talk_dialogue_link_schema as _ensure_talk_dialogue_link_schema,
    refresh_dialogue_hash_map_for_quest_ids as _refresh_dialogue_hash_map_for_quest_ids,
    refresh_dialogue_hash_map_for_talk_ids as _refresh_dialogue_hash_map_for_talk_ids,
    refresh_quest_hash_map_for_quest_ids as _refresh_quest_hash_map_for_quest_ids,
    refresh_quest_hash_map_for_talk_ids as _refresh_quest_hash_map_for_talk_ids,
    stated_links_only_sql as _stated_links_only_sql,
)
from quest_version_provenance import (
    QUEST_CREATED_VERSION_OVERRIDE_TABLE,
    ensure_quest_version_provenance_schema,
    refresh_quest_text_versions,
)
from genshin_data_core.access import FilesystemGameDataAccess
from genshin_data_core.quest import GTS_QUEST_PARSER
from genshin_data_core.sources import (
    ANECDOTE_SOURCE_STATUS_MAPPING_MISS,
    SOURCE_TYPE_ANECDOTE,
    SOURCE_TYPE_HANGOUT,
    QuestSourceResolver,
    iter_subquest_talk_rows,
)
from genshin_data_core.talk import (
    extract_talk_dialogue_payload_with_schema,
    is_non_dialog_talk_obj,
    normalize_talk_dialogue_rows,
)
from version_control import backfill_quest_created_version_from_textmap as _backfill_quest_created_version_from_textmap
from version_control import (
    _build_version_preference_case_sql,
    get_current_version,
    get_or_create_version_id,
    should_update_version,
)
from server_import import import_server_module

quest_text_filters = import_server_module("quest_text_filters")
build_quest_text_excluded_sql = quest_text_filters.build_quest_text_excluded_sql
build_quest_text_not_excluded_sql = quest_text_filters.build_quest_text_not_excluded_sql
get_quest_text_filter_lang_id = quest_text_filters.get_quest_text_filter_lang_id
sanitize_quest_text_hash = quest_text_filters.sanitize_quest_text_hash


_MAIN_QUEST_DESC_HASH_BY_ID: dict[int, int | None] | None = None
_MAIN_QUEST_CHAPTER_ID_BY_ID: dict[int, int | None] | None = None
_HAS_TALK_DIALOGUE_LINKS: bool | None = None
_QUEST_SOURCE_DATA_PATH: str | None = None
_QUEST_SOURCE_RESOLVER: QuestSourceResolver | None = None
QUEST_TALK_NORMAL_COOP_ID = 0
QUEST_TALK_SCOPE_ALL = "all"
QUEST_TALK_SCOPE_NORMAL = "normal"
QUEST_TALK_SCOPE_COOP = "coop"
_QUEST_META_SELECT_SQL = (
    "SELECT titleTextMapHash, descTextMapHash, longDescTextMapHash, chapterId, source_type, source_code_raw "
    "FROM quest WHERE questId=?"
)

extract_quest_id = GTS_QUEST_PARSER.extract_quest_id
extract_quest_row = GTS_QUEST_PARSER.extract_quest_row
extract_quest_talk_ids = GTS_QUEST_PARSER.extract_quest_talk_ids
build_step_title_hash_by_talk_id = GTS_QUEST_PARSER.build_step_title_hash_by_talk_id
get_quest_subquests = GTS_QUEST_PARSER.get_quest_subquests
get_step_talk_ids = GTS_QUEST_PARSER.get_step_talk_ids


def _get_quest_source_resolver() -> QuestSourceResolver:
    global _QUEST_SOURCE_DATA_PATH, _QUEST_SOURCE_RESOLVER
    normalized_path = os.path.abspath(DATA_PATH)
    if _QUEST_SOURCE_RESOLVER is None or _QUEST_SOURCE_DATA_PATH != normalized_path:
        _QUEST_SOURCE_DATA_PATH = normalized_path
        _QUEST_SOURCE_RESOLVER = QuestSourceResolver(
            FilesystemGameDataAccess(normalized_path),
            parser=GTS_QUEST_PARSER,
        )
    return _QUEST_SOURCE_RESOLVER


def _reset_quest_source_caches() -> None:
    global _QUEST_SOURCE_DATA_PATH, _QUEST_SOURCE_RESOLVER
    _QUEST_SOURCE_DATA_PATH = None
    _QUEST_SOURCE_RESOLVER = None


def _load_json_dict(path: str) -> dict | None:
    obj = load_json_file(path)
    if isinstance(obj, dict):
        return obj
    return None


def _normalize_talk_rel_path(rel_path: str) -> str:
    text = str(rel_path or "").strip().replace("\\", "/")
    if not text:
        return ""
    parts = [
        part
        for part in PurePosixPath(text).parts
        if part not in ("", "/", ".")
    ]
    return "/".join(parts)


def _resolve_talk_file_path(rel_path: str) -> str:
    normalized = _normalize_talk_rel_path(rel_path)
    parts = [
        part
        for part in PurePosixPath(normalized).parts
        if part not in ("", "/")
    ]
    return os.path.join(DATA_PATH, "BinOutput", "Talk", *parts)


def _set_talk_dialogue_link_presence(value: bool | None):
    global _HAS_TALK_DIALOGUE_LINKS
    _HAS_TALK_DIALOGUE_LINKS = value


def _has_any_talk_dialogue_links(cursor) -> bool:
    global _HAS_TALK_DIALOGUE_LINKS
    if _HAS_TALK_DIALOGUE_LINKS is None:
        row = cursor.execute("SELECT 1 FROM talk_dialogue_link LIMIT 1").fetchone()
        _HAS_TALK_DIALOGUE_LINKS = row is not None
    return bool(_HAS_TALK_DIALOGUE_LINKS)


def _has_any_talk_dialogue_content_rows(cursor) -> bool:
    try:
        row = cursor.execute(
            f"SELECT 1 FROM {_TALK_DIALOGUE_CONTENT_TABLE} LIMIT 1"
        ).fetchone()
    except Exception:
        return False
    return row is not None


def _extract_talk_scope_id_from_file_name(file_name: str) -> int:
    coop_match = re.match(r"^Coop[\\/]([0-9]+)_[0-9]+.json$", file_name)
    if not coop_match:
        return QUEST_TALK_NORMAL_COOP_ID
    return _normalize_coop_quest_id(coop_match.group(1))


def _delete_talk_scope_rows(
    cursor,
    talk_id: int,
    coop_quest_id: int | None,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> list[int]:
    normalized_coop_quest_id = _normalize_coop_quest_id(coop_quest_id)
    rows = cursor.execute(
        "SELECT dialogueId FROM talk_dialogue_link WHERE talkId=? AND coopQuestId=? ORDER BY dialogueId",
        (talk_id, normalized_coop_quest_id),
    ).fetchall()
    dialogue_ids = [int(row[0]) for row in rows if row and row[0] is not None]

    cursor.execute(
        "DELETE FROM talk_dialogue_link WHERE talkId=? AND coopQuestId=?",
        (talk_id, normalized_coop_quest_id),
    )
    cursor.execute(
        f"DELETE FROM {_TALK_DIALOGUE_CONTENT_TABLE} WHERE talkId=? AND coopQuestId=?",
        (talk_id, normalized_coop_quest_id),
    )

    if dialogue_ids:
        placeholders = ",".join("?" for _ in dialogue_ids)
        cursor.execute(
            f"""
            DELETE FROM dialogue
            WHERE dialogueId IN ({placeholders})
              AND NOT EXISTS (
                  SELECT 1
                  FROM talk_dialogue_link tdl
                  WHERE tdl.dialogueId = dialogue.dialogueId
              )
            """,
            tuple(dialogue_ids),
        )
        cursor.execute(
            f"""
            UPDATE dialogue
            SET talkId = (
                    SELECT tdl.talkId
                    FROM talk_dialogue_link tdl
                    WHERE tdl.dialogueId = dialogue.dialogueId
                    ORDER BY tdl.coopQuestId, tdl.talkId
                    LIMIT 1
                ),
                coopQuestId = (
                    SELECT CASE
                               WHEN tdl.coopQuestId = 0 THEN NULL
                               ELSE tdl.coopQuestId
                           END
                    FROM talk_dialogue_link tdl
                    WHERE tdl.dialogueId = dialogue.dialogueId
                    ORDER BY tdl.coopQuestId, tdl.talkId
                    LIMIT 1
                )
            WHERE dialogueId IN ({placeholders})
              AND EXISTS (
                  SELECT 1
                  FROM talk_dialogue_link tdl
                  WHERE tdl.dialogueId = dialogue.dialogueId
              )
            """,
            tuple(dialogue_ids),
        )
    else:
        if normalized_coop_quest_id > 0:
            cursor.execute(
                "DELETE FROM dialogue WHERE talkId=? AND coopQuestId=?",
                (talk_id, normalized_coop_quest_id),
            )
        else:
            cursor.execute(
                "DELETE FROM dialogue WHERE talkId=? AND coopQuestId IS NULL",
                (talk_id,),
            )

    remaining_row = cursor.execute("SELECT 1 FROM talk_dialogue_link LIMIT 1").fetchone()
    _set_talk_dialogue_link_presence(remaining_row is not None)
    return dialogue_ids


def deleteTalkScope(
    talk_id: int,
    coop_quest_id: int | None,
    *,
    cursor=None,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> list[int]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)
    deleted_dialogue_ids = _delete_talk_scope_rows(
        cursor,
        int(talk_id),
        coop_quest_id,
        batch_size=batch_size,
    )
    if own_cursor:
        cursor.close()
        if commit:
            conn.commit()
    return deleted_dialogue_ids


def _build_quest_upsert_sql(*, with_created_version: bool = False) -> str:
    if with_created_version:
        return (
            "INSERT INTO quest(questId, titleTextMapHash, descTextMapHash, longDescTextMapHash, chapterId, source_type, source_code_raw, created_version_id) "
            "VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(questId) DO UPDATE SET "
            "titleTextMapHash=excluded.titleTextMapHash, "
            "descTextMapHash=excluded.descTextMapHash, "
            "longDescTextMapHash=excluded.longDescTextMapHash, "
            "chapterId=excluded.chapterId, "
            "source_type=excluded.source_type, "
            "source_code_raw=excluded.source_code_raw, "
            "created_version_id=CASE WHEN EXISTS ("
            f"SELECT 1 FROM {QUEST_CREATED_VERSION_OVERRIDE_TABLE} locked "
            "WHERE locked.questId=quest.questId) THEN quest.created_version_id ELSE "
            + _build_version_preference_case_sql(
                existing_expr="quest.created_version_id",
                candidate_expr="excluded.created_version_id",
                is_created=True,
            )
            + " END"
            + " "
            "WHERE "
            "NOT (quest.titleTextMapHash IS excluded.titleTextMapHash) "
            "OR NOT (quest.descTextMapHash IS excluded.descTextMapHash) "
            "OR NOT (quest.longDescTextMapHash IS excluded.longDescTextMapHash) "
            "OR NOT (quest.chapterId IS excluded.chapterId) "
            "OR NOT (quest.source_type IS excluded.source_type) "
            "OR NOT (quest.source_code_raw IS excluded.source_code_raw) "
            "OR quest.created_version_id IS NULL"
        )
    return (
        "INSERT INTO quest(questId, titleTextMapHash, descTextMapHash, longDescTextMapHash, chapterId, source_type, source_code_raw) "
        "VALUES (?,?,?,?,?,?,?) "
        "ON CONFLICT(questId) DO UPDATE SET "
        "titleTextMapHash=excluded.titleTextMapHash, "
        "descTextMapHash=excluded.descTextMapHash, "
        "longDescTextMapHash=excluded.longDescTextMapHash, "
        "chapterId=excluded.chapterId, "
        "source_type=excluded.source_type, "
        "source_code_raw=excluded.source_code_raw "
        "WHERE "
        "NOT (quest.titleTextMapHash IS excluded.titleTextMapHash) "
        "OR NOT (quest.descTextMapHash IS excluded.descTextMapHash) "
        "OR NOT (quest.longDescTextMapHash IS excluded.longDescTextMapHash) "
        "OR NOT (quest.chapterId IS excluded.chapterId) "
        "OR NOT (quest.source_type IS excluded.source_type) "
        "OR NOT (quest.source_code_raw IS excluded.source_code_raw)"
    )


def _is_hidden_quest_obj(obj: object) -> bool:
    quest_type = None
    if isinstance(obj, dict):
        if "showType" in obj:
            quest_type = obj.get("showType")
        elif "FAPKBAGMFND" in obj:
            quest_type = obj.get("FAPKBAGMFND")
        elif "questType" in obj:
            quest_type = obj.get("questType")
        elif "NCDLPENPKKC" in obj:
            quest_type = obj.get("NCDLPENPKKC")
        elif "OIJGOOIJBCH" in obj:
            quest_type = obj.get("OIJGOOIJBCH")
        elif "OOBHMECAOMO" in obj:
            quest_type = obj.get("OOBHMECAOMO")
    return quest_type == "QUEST_HIDDEN"


def _ensure_quest_version_tables(cursor):
    _ensure_talk_dialogue_link_schema(cursor)
    ensure_quest_version_provenance_schema(cursor)
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS quest_text_signature (
            questId INTEGER PRIMARY KEY,
            titleTextMapHash INTEGER,
            dialogue_signature TEXT NOT NULL
        )
        """
    )
    quest_columns = {row[1] for row in cursor.execute("PRAGMA table_info(quest)").fetchall()}
    if "descTextMapHash" not in quest_columns:
        cursor.execute("ALTER TABLE quest ADD COLUMN descTextMapHash INTEGER")
    if "longDescTextMapHash" not in quest_columns:
        cursor.execute("ALTER TABLE quest ADD COLUMN longDescTextMapHash INTEGER")
    if "git_created_version_id" not in quest_columns:
        cursor.execute("ALTER TABLE quest ADD COLUMN git_created_version_id INTEGER")
    if "source_type" not in quest_columns:
        cursor.execute("ALTER TABLE quest ADD COLUMN source_type TEXT")
    if "source_code_raw" not in quest_columns:
        cursor.execute("ALTER TABLE quest ADD COLUMN source_code_raw TEXT")
    quest_talk_columns = {row[1] for row in cursor.execute("PRAGMA table_info(questTalk)").fetchall()}
    if "stepTitleTextMapHash" not in quest_talk_columns:
        cursor.execute("ALTER TABLE questTalk ADD COLUMN stepTitleTextMapHash INTEGER")
    if "coopQuestId" not in quest_talk_columns:
        cursor.execute("ALTER TABLE questTalk ADD COLUMN coopQuestId INTEGER NOT NULL DEFAULT 0")
        cursor.execute("UPDATE questTalk SET coopQuestId = 0 WHERE coopQuestId IS NULL")
    _ensure_inferred_column(cursor)
    cursor.execute("DROP INDEX IF EXISTS questTalk_questId_talkId_uindex")
    cursor.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS questTalk_questId_talkId_coopQuestId_uindex "
        "ON questTalk(questId, talkId, coopQuestId)"
    )
    cursor.execute(
        "CREATE INDEX IF NOT EXISTS questTalk_talkId_coopQuestId_index ON questTalk(talkId, coopQuestId)"
    )
    cursor.execute("CREATE INDEX IF NOT EXISTS quest_source_type_index ON quest(source_type)")
    _ensure_quest_hash_map_schema(cursor)


def _get_existing_quest_meta_row(cursor, quest_id: int):
    return cursor.execute(_QUEST_META_SELECT_SQL, (quest_id,)).fetchone()


def _quest_row_changed(
    existing_row,
    *,
    title_text_map_hash,
    desc_text_map_hash,
    long_desc_text_map_hash,
    chapter_id,
    source_type,
    source_code_raw,
) -> bool:
    return (
        existing_row is None
        or existing_row[0] != title_text_map_hash
        or existing_row[1] != desc_text_map_hash
        or existing_row[2] != long_desc_text_map_hash
        or existing_row[3] != chapter_id
        or existing_row[4] != source_type
        or existing_row[5] != source_code_raw
    )


def _normalize_coop_quest_id(value) -> int:
    try:
        coop_quest_id = int(value)
    except Exception:
        return QUEST_TALK_NORMAL_COOP_ID
    return coop_quest_id if coop_quest_id > 0 else QUEST_TALK_NORMAL_COOP_ID


def _normalize_quest_talk_rows(rows) -> list[tuple[int, int | None, int]]:
    normalized: list[tuple[int, int | None, int]] = []
    seen: set[tuple[int, int]] = set()
    for row in rows or []:
        if not isinstance(row, (tuple, list)):
            continue
        if len(row) == 2:
            talk_id, step_hash = row
            coop_quest_id = QUEST_TALK_NORMAL_COOP_ID
        elif len(row) >= 3:
            talk_id, step_hash, coop_quest_id = row[:3]
        else:
            continue
        try:
            talk_id = int(talk_id)
        except Exception:
            continue
        if talk_id <= 0:
            continue
        normalized_coop_id = _normalize_coop_quest_id(coop_quest_id)
        key = (talk_id, normalized_coop_id)
        if key in seen:
            continue
        seen.add(key)
        normalized.append((talk_id, step_hash, normalized_coop_id))
    normalized.sort(key=lambda item: (item[2], item[0]))
    return normalized


def _filter_quest_talk_rows_by_available_dialogues(cursor, talk_rows):
    normalized_rows = _normalize_quest_talk_rows(talk_rows)
    has_scoped_content = _has_any_talk_dialogue_content_rows(cursor)
    if not normalized_rows or (
        not has_scoped_content and not _has_any_talk_dialogue_links(cursor)
    ):
        return normalized_rows

    talk_ids = [talk_id for talk_id, _step_hash, _coop_quest_id in normalized_rows]
    placeholders = ",".join("?" for _ in talk_ids)
    scope_table = _TALK_DIALOGUE_CONTENT_TABLE if has_scoped_content else "talk_dialogue_link"
    rows = cursor.execute(
        f"""
        SELECT talkId, coopQuestId
        FROM {scope_table}
        WHERE talkId IN ({placeholders})
        GROUP BY talkId, coopQuestId
        ORDER BY talkId, coopQuestId
        """,
        tuple(talk_ids),
    ).fetchall()

    available_scopes_by_talk_id: dict[int, set[int]] = {}
    for talk_id, coop_quest_id in rows:
        try:
            normalized_talk_id = int(talk_id)
        except Exception:
            continue
        available_scopes_by_talk_id.setdefault(normalized_talk_id, set()).add(
            _normalize_coop_quest_id(coop_quest_id)
        )

    filtered_rows: list[tuple[int, int | None, int]] = []
    seen_pairs: set[tuple[int, int]] = set()
    for talk_id, step_hash, coop_quest_id in normalized_rows:
        available_scopes = available_scopes_by_talk_id.get(talk_id)
        if not available_scopes:
            continue

        resolved_coop_quest_id: int | None = None
        if coop_quest_id in available_scopes:
            resolved_coop_quest_id = coop_quest_id
        elif coop_quest_id > 0 and len(available_scopes) == 1:
            resolved_coop_quest_id = next(iter(available_scopes))

        if resolved_coop_quest_id is None:
            continue

        key = (talk_id, resolved_coop_quest_id)
        if key in seen_pairs:
            continue
        seen_pairs.add(key)
        filtered_rows.append((talk_id, step_hash, resolved_coop_quest_id))

    filtered_rows.sort(key=lambda item: (item[2], item[0]))
    return filtered_rows


def _collect_anecdote_mapping_misses(
    payload: dict,
    *,
    mapping_miss_collector: list[str] | None = None,
):
    if mapping_miss_collector is not None:
        mapping_miss_collector.extend(payload.get("mapping_miss_refs") or [])


def _filter_subquest_talk_rows_by_available_dialogues(cursor, rows):
    grouped_rows: dict[int, list[tuple[int, int | None, int]]] = {}
    ordered_main_quest_ids: list[int] = []
    for row in rows or []:
        if not isinstance(row, (tuple, list)) or len(row) < 4:
            continue
        main_quest_id, talk_id, step_hash, coop_quest_id = row[:4]
        try:
            normalized_main_quest_id = int(main_quest_id)
        except Exception:
            continue
        if normalized_main_quest_id <= 0:
            continue
        if normalized_main_quest_id not in grouped_rows:
            grouped_rows[normalized_main_quest_id] = []
            ordered_main_quest_ids.append(normalized_main_quest_id)
        grouped_rows[normalized_main_quest_id].append((talk_id, step_hash, coop_quest_id))

    filtered_rows: list[tuple[int, int, int | None, int]] = []
    for main_quest_id in ordered_main_quest_ids:
        for talk_id, step_hash, coop_quest_id in _filter_quest_talk_rows_by_available_dialogues(
            cursor,
            grouped_rows[main_quest_id],
        ):
            filtered_rows.append((main_quest_id, talk_id, step_hash, coop_quest_id))
    return filtered_rows


def _build_quest_talk_insert_sql(*, upsert_step_title: bool = False) -> str:
    sql = "INSERT INTO questTalk(questId, talkId, stepTitleTextMapHash, coopQuestId) VALUES (?,?,?,?)"
    if upsert_step_title:
        sql += (
            " ON CONFLICT(questId, talkId, coopQuestId) DO UPDATE SET "
            "stepTitleTextMapHash=coalesce(excluded.stepTitleTextMapHash, questTalk.stepTitleTextMapHash), "
            "isInferred=0 "
            "WHERE questTalk.isInferred=1 OR (excluded.stepTitleTextMapHash IS NOT NULL "
            "AND NOT (questTalk.stepTitleTextMapHash IS excluded.stepTitleTextMapHash))"
        )
    return sql


def _quest_talk_scope_where(scope: str) -> tuple[str, tuple]:
    if scope == QUEST_TALK_SCOPE_NORMAL:
        return " AND coalesce(coopQuestId, 0) = 0", tuple()
    if scope == QUEST_TALK_SCOPE_COOP:
        return " AND coalesce(coopQuestId, 0) > 0", tuple()
    return "", tuple()


def _fetch_existing_quest_talk_rows(cursor, quest_id: int, *, scope: str = QUEST_TALK_SCOPE_ALL):
    where_sql, params = _quest_talk_scope_where(scope)
    return cursor.execute(
        "SELECT talkId, stepTitleTextMapHash, coalesce(coopQuestId, 0) "
        "FROM questTalk WHERE questId=?"
        + where_sql
        + _stated_links_only_sql(cursor)
        + " ORDER BY coalesce(coopQuestId, 0), talkId",
        (quest_id, *params),
    ).fetchall()


def _delete_quest_talk_rows(cursor, quest_id: int, *, scope: str = QUEST_TALK_SCOPE_ALL):
    where_sql, params = _quest_talk_scope_where(scope)
    cursor.execute(
        "DELETE FROM questTalk WHERE questId=?"
        + where_sql,
        (quest_id, *params),
    )


def _insert_quest_talk_rows(cursor, quest_id: int, talk_rows):
    normalized_rows = _normalize_quest_talk_rows(talk_rows)
    if not normalized_rows:
        return
    cursor.executemany(
        _build_quest_talk_insert_sql(),
        (
            (quest_id, talk_id, step_hash, coop_quest_id)
            for talk_id, step_hash, coop_quest_id in normalized_rows
        ),
    )


def _replace_quest_talk_rows(cursor, quest_id: int, talk_rows, *, scope: str = QUEST_TALK_SCOPE_ALL):
    _delete_quest_talk_rows(cursor, quest_id, scope=scope)
    _insert_quest_talk_rows(cursor, quest_id, talk_rows)


def _load_main_quest_desc_hash_by_id() -> dict[int, int | None]:
    global _MAIN_QUEST_DESC_HASH_BY_ID
    if _MAIN_QUEST_DESC_HASH_BY_ID is not None:
        return _MAIN_QUEST_DESC_HASH_BY_ID

    mapping: dict[int, int | None] = {}
    path = os.path.join(DATA_PATH, "ExcelBinOutput", "MainQuestExcelConfigData.json")
    if os.path.isfile(path):
        try:
            rows = load_json_file(path)
        except Exception:
            rows = []
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                quest_id = row.get("id")
                if not isinstance(quest_id, int):
                    continue
                desc_hash = row.get("descTextMapHash")
                mapping[quest_id] = desc_hash if isinstance(desc_hash, int) and desc_hash != 0 else None

    _MAIN_QUEST_DESC_HASH_BY_ID = mapping
    return mapping


def _get_quest_desc_text_map_hash(quest_id: int | None) -> int | None:
    if not isinstance(quest_id, int):
        return None
    return _load_main_quest_desc_hash_by_id().get(quest_id)


def _load_main_quest_chapter_id_by_id() -> dict[int, int | None]:
    global _MAIN_QUEST_CHAPTER_ID_BY_ID
    if _MAIN_QUEST_CHAPTER_ID_BY_ID is not None:
        return _MAIN_QUEST_CHAPTER_ID_BY_ID

    mapping: dict[int, int | None] = {}
    path = os.path.join(DATA_PATH, "ExcelBinOutput", "MainQuestExcelConfigData.json")
    if os.path.isfile(path):
        try:
            rows = load_json_file(path)
        except Exception:
            rows = []
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                quest_id = row.get("id")
                if not isinstance(quest_id, int):
                    continue
                chapter_id = row.get("chapterId")
                mapping[quest_id] = chapter_id if isinstance(chapter_id, int) and chapter_id != 0 else None

    _MAIN_QUEST_CHAPTER_ID_BY_ID = mapping
    return mapping


def _get_import_chapter_id(quest_id: int | None, quest_chapter_id: int | None) -> int | None:
    main_chapter_id = (
        _load_main_quest_chapter_id_by_id().get(quest_id)
        if isinstance(quest_id, int)
        else None
    )
    return GTS_QUEST_PARSER.resolve_chapter_values(main_chapter_id, quest_chapter_id)


def _collect_quest_talk_ids(obj: dict) -> list[int]:
    talk_ids: list[int] = []
    talk_ids.extend(extract_quest_talk_ids(obj))
    for step in get_quest_subquests(obj):
        talk_ids.extend(get_step_talk_ids(step))
    return normalize_unique_ints(talk_ids, positive_only=True)


def _build_quest_talk_rows(obj: dict, talk_ids: list[int]) -> list[tuple[int, int | None, int]]:
    step_title_hash_by_talk_id = build_step_title_hash_by_talk_id(obj)
    rows: list[tuple[int, int | None, int]] = []
    for talk_id in sorted(normalize_unique_ints(talk_ids)):
        rows.append((talk_id, step_title_hash_by_talk_id.get(talk_id), QUEST_TALK_NORMAL_COOP_ID))
    return _normalize_quest_talk_rows(rows)


def _build_quest_dialogue_signature(cursor, talk_rows):
    normalized_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, talk_rows)
    if not normalized_rows:
        return ""
    has_scoped_content = _has_any_talk_dialogue_content_rows(cursor)
    filter_lang_id = get_quest_text_filter_lang_id(cursor)
    linked_filter_sql = ""
    direct_filter_sql = ""
    filter_params: tuple[object, ...] = tuple()
    if filter_lang_id is not None:
        not_excluded_sql, not_excluded_params = build_quest_text_not_excluded_sql("tm.content")
        linked_filter_sql = (
            " AND ("
            "NOT EXISTS (SELECT 1 FROM textMap tm WHERE tm.hash = d.textHash AND tm.lang = ?)"
            " OR EXISTS (SELECT 1 FROM textMap tm WHERE tm.hash = d.textHash AND tm.lang = ? AND "
            + not_excluded_sql
            + ")"
            ")"
        )
        direct_filter_sql = (
            " AND ("
            "NOT EXISTS (SELECT 1 FROM textMap tm WHERE tm.hash = dialogue.textHash AND tm.lang = ?)"
            " OR EXISTS (SELECT 1 FROM textMap tm WHERE tm.hash = dialogue.textHash AND tm.lang = ? AND "
            + not_excluded_sql
            + ")"
            ")"
        )
        filter_params = (filter_lang_id, filter_lang_id, *not_excluded_params)
    if has_scoped_content or _has_any_talk_dialogue_links(cursor):
        conditions: list[str] = []
        params: list[int] = []
        for talk_id, _step_hash, coop_quest_id in normalized_rows:
            alias = "d" if has_scoped_content else "tdl"
            conditions.append(f"({alias}.talkId = ? AND {alias}.coopQuestId = ?)")
            params.extend((talk_id, coop_quest_id))
        source_sql = (
            f"FROM {_TALK_DIALOGUE_CONTENT_TABLE} d"
            if has_scoped_content
            else "FROM talk_dialogue_link tdl JOIN dialogue d ON d.dialogueId = tdl.dialogueId"
        )
        rows = cursor.execute(
            f"""
            SELECT d.textHash, COUNT(*)
            {source_sql}
            WHERE (
            """
            + " OR ".join(conditions)
            + """
            )
              AND d.textHash IS NOT NULL
              AND d.textHash <> 0
            """
            + linked_filter_sql
            + """
            GROUP BY d.textHash
            ORDER BY d.textHash
            """,
            tuple(params) + filter_params,
        ).fetchall()
    else:
        conditions = []
        params = []
        for talk_id, _step_hash, coop_quest_id in normalized_rows:
            if coop_quest_id > 0:
                conditions.append("(talkId = ? AND coopQuestId = ?)")
                params.extend((talk_id, coop_quest_id))
            else:
                conditions.append("(talkId = ? AND coopQuestId IS NULL)")
                params.append(talk_id)
        rows = cursor.execute(
            """
            SELECT textHash, COUNT(*)
            FROM dialogue
            WHERE (
            """
            + " OR ".join(conditions)
            + """
            )
              AND textHash IS NOT NULL
              AND textHash <> 0
            """
            + direct_filter_sql
            + """
            GROUP BY textHash
            ORDER BY textHash
            """,
            tuple(params) + filter_params,
        ).fetchall()
    payload = "|".join(f"{text_hash}:{count}" for text_hash, count in rows)
    return hashlib.sha1(payload.encode("utf-8")).hexdigest()


def _sanitize_quest_title_text_map_hash(cursor, title_text_map_hash):
    return sanitize_quest_text_hash(cursor, title_text_map_hash)


def _upsert_quest_text_signature(cursor, quest_id, title_text_map_hash, dialogue_signature):
    sanitized_title_hash = _sanitize_quest_title_text_map_hash(cursor, title_text_map_hash)
    cursor.execute(
        "INSERT INTO quest_text_signature(questId, titleTextMapHash, dialogue_signature) VALUES (?,?,?) "
        "ON CONFLICT(questId) DO UPDATE SET "
        "titleTextMapHash=excluded.titleTextMapHash, "
        "dialogue_signature=excluded.dialogue_signature "
        "WHERE "
        "NOT (quest_text_signature.titleTextMapHash IS excluded.titleTextMapHash) "
        "OR NOT (quest_text_signature.dialogue_signature IS excluded.dialogue_signature)",
        (quest_id, sanitized_title_hash, dialogue_signature),
    )


def _normalize_target_quest_ids(quest_ids) -> list[int]:
    return normalize_unique_ints(quest_ids or [])


def refresh_quest_text_signatures(
    cursor,
    quest_ids,
) -> int:
    normalized_ids = _normalize_target_quest_ids(quest_ids)
    if not normalized_ids:
        return 0
    refreshed = 0
    for quest_id in normalized_ids:
        row = cursor.execute(
            "SELECT titleTextMapHash FROM quest WHERE questId=?",
            (quest_id,),
        ).fetchone()
        if row is None:
            continue
        talk_rows = _fetch_existing_quest_talk_rows(cursor, quest_id, scope=QUEST_TALK_SCOPE_NORMAL)
        dialogue_signature = _build_quest_dialogue_signature(cursor, talk_rows)
        _upsert_quest_text_signature(cursor, quest_id, row[0], dialogue_signature)
        refreshed += 1
    return refreshed


def collect_quests_with_excluded_test_texts(cursor, quest_ids=None) -> set[int]:
    normalized_ids = _normalize_target_quest_ids(quest_ids)
    target_filter_sql = ""
    target_params: tuple[object, ...] = tuple()
    if normalized_ids:
        placeholders = ",".join("?" for _ in normalized_ids)
        target_filter_sql = f" AND q.questId IN ({placeholders})"
        target_params = tuple(normalized_ids)

    filter_lang_id = get_quest_text_filter_lang_id(cursor)
    if filter_lang_id is None:
        return set(normalized_ids)

    excluded_match_sql, excluded_params = build_quest_text_excluded_sql("tm.content")

    has_scoped_content = _has_any_talk_dialogue_content_rows(cursor)
    dialogue_join_sql = (
        f"JOIN {_TALK_DIALOGUE_CONTENT_TABLE} d "
        "ON d.talkId = qt.talkId AND d.coopQuestId = coalesce(qt.coopQuestId, 0)"
        if has_scoped_content
        else (
            "JOIN talk_dialogue_link tdl "
            "ON tdl.talkId = qt.talkId AND tdl.coopQuestId = coalesce(qt.coopQuestId, 0) "
            "JOIN dialogue d ON d.dialogueId = tdl.dialogueId"
            if _has_any_talk_dialogue_links(cursor)
            else "JOIN dialogue d ON d.talkId = qt.talkId "
            "AND (((coalesce(qt.coopQuestId, 0) = 0) AND d.coopQuestId IS NULL) "
            "OR (coalesce(qt.coopQuestId, 0) > 0 AND d.coopQuestId = qt.coopQuestId))"
        )
    )
    queries = (
        (
            "SELECT q.questId "
            "FROM quest q JOIN textMap tm ON tm.hash = q.titleTextMapHash "
            "WHERE tm.lang=? AND "
            + excluded_match_sql
            + target_filter_sql,
            (filter_lang_id, *excluded_params, *target_params),
        ),
        (
            "SELECT q.questId "
            "FROM quest q JOIN textMap tm ON tm.hash = q.descTextMapHash "
            "WHERE tm.lang=? AND "
            + excluded_match_sql
            + target_filter_sql,
            (filter_lang_id, *excluded_params, *target_params),
        ),
        (
            "SELECT q.questId "
            "FROM quest q JOIN textMap tm ON tm.hash = q.longDescTextMapHash "
            "WHERE tm.lang=? AND "
            + excluded_match_sql
            + target_filter_sql,
            (filter_lang_id, *excluded_params, *target_params),
        ),
        (
            "SELECT DISTINCT qt.questId "
            "FROM questTalk qt "
            "JOIN textMap tm ON tm.hash = qt.stepTitleTextMapHash "
            "JOIN quest q ON q.questId = qt.questId "
            "WHERE tm.lang=? AND "
            + excluded_match_sql
            + target_filter_sql,
            (filter_lang_id, *excluded_params, *target_params),
        ),
        (
            "SELECT DISTINCT qt.questId "
            "FROM questTalk qt "
            + dialogue_join_sql
            + "JOIN textMap tm ON tm.hash = d.textHash "
            "JOIN quest q ON q.questId = qt.questId "
            "WHERE tm.lang=? AND "
            + excluded_match_sql
            + target_filter_sql,
            (filter_lang_id, *excluded_params, *target_params),
        ),
    )
    affected: set[int] = set()
    for sql, params in queries:
        rows = cursor.execute(sql, params).fetchall()
        for row in rows:
            try:
                affected.add(int(row[0]))
            except Exception:
                continue
    return affected


def repair_excluded_quest_test_texts(
    *,
    cursor=None,
    quest_ids=None,
    batch_size: int = DEFAULT_BATCH_SIZE,
    commit: bool = True,
) -> dict[str, int]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    target_quest_ids = collect_quests_with_excluded_test_texts(cursor, quest_ids=quest_ids)
    stats = {
        "affected_quests": len(target_quest_ids),
        "refreshed_hash_map_quests": 0,
        "refreshed_signatures": 0,
        "created_rows": 0,
        "updated_rows": 0,
    }
    if target_quest_ids:
        stats["refreshed_hash_map_quests"] = _refresh_quest_hash_map_for_quest_ids(
            cursor,
            target_quest_ids,
            batch_size=batch_size,
        )
        stats["refreshed_signatures"] = refresh_quest_text_signatures(cursor, target_quest_ids)
        created_rows, updated_rows = _backfill_quest_created_version_from_textmap(
            cursor,
            quest_ids=target_quest_ids,
            overwrite_existing=True,
            overwrite_updated_existing=True,
            authoritative=True,
            with_stats=True,
        )
        stats["created_rows"] = int(created_rows)
        stats["updated_rows"] = int(updated_rows)
    if own_cursor:
        cursor.close()
        if commit:
            conn.commit()
    return stats


def importQuest(
    fileName: str,
    *,
    cursor=None,
    skip_collector: list[str] | None = None,
    log_skip: bool = True,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)
    obj = _load_json_dict(os.path.join(DATA_PATH, "BinOutput", "Quest", fileName))
    if obj is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return None, False

    sql1 = _build_quest_upsert_sql(with_created_version=False)
    sql2 = _build_quest_talk_insert_sql()

    quest_row = extract_quest_row(obj) if isinstance(obj, dict) else None
    if quest_row is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return None, False

    questId, titleTextMapHash, chapterId = quest_row
    chapterId = _get_import_chapter_id(questId, chapterId)
    descTextMapHash = _get_quest_desc_text_map_hash(questId)
    longDescTextMapHash = None
    source_type, source_code_raw = _get_quest_source_resolver().resolve_quest_source_fields(questId)
    if titleTextMapHash in (None, 0):
        titleTextMapHash = None
        if not _is_hidden_quest_obj(obj):
            if missing_title_collector is not None:
                missing_title_collector.append(f"{questId} ({fileName})")
            else:
                print("questId {} don't have TitleTextMapHash!".format(questId))
    talk_ids = _collect_quest_talk_ids(obj)
    raw_talk_rows = _build_quest_talk_rows(obj, talk_ids)
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, raw_talk_rows)
    if not talk_ids or not new_talk_rows:
        if no_talk_collector is not None:
            no_talk_collector.append(f"{questId} ({fileName})")
        else:
            print("questId {} don't have talk!".format(questId))

    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)
    existing_quest_row = _get_existing_quest_meta_row(cursor, questId)
    is_new_quest = existing_quest_row is None
    quest_changed = _quest_row_changed(
        existing_quest_row,
        title_text_map_hash=titleTextMapHash,
        desc_text_map_hash=descTextMapHash,
        long_desc_text_map_hash=longDescTextMapHash,
        chapter_id=chapterId,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )

    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, questId, scope=QUEST_TALK_SCOPE_NORMAL)
    talk_links_changed = old_talk_rows != new_talk_rows

    if quest_changed:
        cursor.execute(
            sql1,
            (
                questId,
                titleTextMapHash,
                descTextMapHash,
                longDescTextMapHash,
                chapterId,
                source_type,
                source_code_raw,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, questId, scope=QUEST_TALK_SCOPE_NORMAL)
        cursor.executemany(sql2, ((questId, talkId, step_hash, coop_quest_id) for talkId, step_hash, coop_quest_id in new_talk_rows))

    _upsert_quest_text_signature(cursor, questId, titleTextMapHash, new_signature)

    if own_cursor:
        cursor.close()
    return questId, is_new_quest


def importQuestForDiff(
    fileName: str,
    current_version: str,
    *,
    cursor=None,
    skip_collector: list[str] | None = None,
    log_skip: bool = True,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)
    obj = _load_json_dict(os.path.join(DATA_PATH, "BinOutput", "Quest", fileName))
    if obj is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return None, False

    version = current_version or get_current_version()
    get_or_create_version_id(version)
    sql1 = _build_quest_upsert_sql(with_created_version=True)
    sql2 = _build_quest_talk_insert_sql()

    quest_row = extract_quest_row(obj)
    if quest_row is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return None, False

    questId, titleTextMapHash, chapterId = quest_row
    chapterId = _get_import_chapter_id(questId, chapterId)
    descTextMapHash = _get_quest_desc_text_map_hash(questId)
    longDescTextMapHash = None
    source_type, source_code_raw = _get_quest_source_resolver().resolve_quest_source_fields(questId)
    if titleTextMapHash in (None, 0):
        titleTextMapHash = None
        if not _is_hidden_quest_obj(obj):
            if missing_title_collector is not None:
                missing_title_collector.append(f"{questId} ({fileName})")
            else:
                print("questId {} don't have TitleTextMapHash!".format(questId))
    talk_ids = _collect_quest_talk_ids(obj)
    raw_talk_rows = _build_quest_talk_rows(obj, talk_ids)
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, raw_talk_rows)
    if not talk_ids or not new_talk_rows:
        if no_talk_collector is not None:
            no_talk_collector.append(f"{questId} ({fileName})")
        else:
            print("questId {} don't have talk!".format(questId))

    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)
    old_signature_row = cursor.execute(
        "SELECT dialogue_signature FROM quest_text_signature WHERE questId=?",
        (questId,),
    ).fetchone()
    dialogue_changed = old_signature_row is None or old_signature_row[0] != new_signature

    sanitized_title_hash = _sanitize_quest_title_text_map_hash(cursor, titleTextMapHash)
    old_title_hash_row = cursor.execute(
        "SELECT titleTextMapHash FROM quest_text_signature WHERE questId=?",
        (questId,),
    ).fetchone()
    old_sanitized_title_hash = old_title_hash_row[0] if old_title_hash_row else None
    title_changed = old_sanitized_title_hash != sanitized_title_hash

    text_changed = dialogue_changed or title_changed

    old_quest_meta_row = _get_existing_quest_meta_row(cursor, questId)
    quest_row_changed = _quest_row_changed(
        old_quest_meta_row,
        title_text_map_hash=titleTextMapHash,
        desc_text_map_hash=descTextMapHash,
        long_desc_text_map_hash=longDescTextMapHash,
        chapter_id=chapterId,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )

    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, questId, scope=QUEST_TALK_SCOPE_NORMAL)
    talk_links_changed = old_talk_rows != new_talk_rows

    old_version_row = cursor.execute(
        "SELECT created_version_id FROM quest WHERE questId=?",
        (questId,),
    ).fetchone()
    is_new_quest = old_version_row is None

    old_created_version = old_version_row[0] if old_version_row else None
    # A new quest (or a legacy row whose creation version is still NULL) must
    # receive the version of the diff being imported.  Leaving this as the
    # old NULL value makes the subsequent history replay treat a newly added
    # quest as unresolved even when its source_file_version and TextMap rows
    # both prove that it first appears in the target release.
    created_version = (
        old_created_version
        if old_created_version is not None
        else get_or_create_version_id(version)
    )
    created_version_changed = should_update_version(old_created_version, created_version, is_created=True)

    if is_new_quest or quest_row_changed or text_changed or talk_links_changed or created_version_changed:
        cursor.execute(
            sql1,
            (
                questId,
                titleTextMapHash,
                descTextMapHash,
                longDescTextMapHash,
                chapterId,
                source_type,
                source_code_raw,
                created_version,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, questId, scope=QUEST_TALK_SCOPE_NORMAL)
        cursor.executemany(sql2, ((questId, talkId, step_hash, coop_quest_id) for talkId, step_hash, coop_quest_id in new_talk_rows))

    _upsert_quest_text_signature(cursor, questId, titleTextMapHash, new_signature)

    if own_cursor:
        cursor.close()
    return questId, is_new_quest


def importAllQuests(
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    _reset_quest_source_caches()
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)

    quest_folder = os.path.join(DATA_PATH, "BinOutput", "Quest")
    files = os.listdir(quest_folder)
    imported_quest_ids = set()
    new_quest_ids = set()
    skipped_quest_files: list[str] = []
    missing_title_quests: list[str] = []
    no_talk_quests: list[str] = []

    try:
        with LightweightProgress(len(files), desc="Quest files", unit="files") as pbar:
            for fileName in files:
                quest_id, is_new_quest = importQuest(
                    fileName,
                    cursor=cursor,
                    skip_collector=skipped_quest_files,
                    log_skip=False,
                    missing_title_collector=missing_title_quests,
                    no_talk_collector=no_talk_quests,
                )
                if quest_id is not None:
                    imported_quest_ids.add(quest_id)
                if is_new_quest and quest_id is not None:
                    new_quest_ids.add(quest_id)
                pbar.update()

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                params = (SOURCE_TYPE_ANECDOTE, *tuple(imported_quest_ids))
                delete_target_sql = (
                    f"SELECT questId FROM quest "
                    f"WHERE coalesce(source_type, '') <> ? AND questId NOT IN ({placeholders})"
                )
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", params)
            else:
                cursor.execute("DELETE FROM questTalk WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_text_signature WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_hash_map WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest WHERE coalesce(source_type, '') <> ?", (SOURCE_TYPE_ANECDOTE,))

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
        else:
            refreshed_hash_map_quests = 0

        conn.commit()
    except Exception as e:
        print(f"Error in importAllQuests: {e}")
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("quest", skipped_quest_files)
    _print_issue_summary("quest missing titleTextMapHash", missing_title_quests)
    _print_issue_summary("quest without talk ids", no_talk_quests)
    return {
        "files_total": len(files),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "skipped_file_count": len(skipped_quest_files),
        "skipped_file_samples": skipped_quest_files[:10],
        "missing_title_count": len(missing_title_quests),
        "no_talk_count": len(no_talk_quests),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def importAllQuestsForDiff(
    current_version: str,
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    _reset_quest_source_caches()
    version = current_version or get_current_version()
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)

    quest_folder = os.path.join(DATA_PATH, "BinOutput", "Quest")
    files = os.listdir(quest_folder)
    imported_quest_ids = set()
    new_quest_ids = set()
    skipped_quest_files: list[str] = []
    missing_title_quests: list[str] = []
    no_talk_quests: list[str] = []

    try:
        with LightweightProgress(len(files), desc="Quest files", unit="files") as pbar:
            for fileName in files:
                quest_id, is_new_quest = importQuestForDiff(
                    fileName,
                    version,
                    cursor=cursor,
                    skip_collector=skipped_quest_files,
                    log_skip=False,
                    missing_title_collector=missing_title_quests,
                    no_talk_collector=no_talk_quests,
                )
                if quest_id is not None:
                    imported_quest_ids.add(quest_id)
                if is_new_quest and quest_id is not None:
                    new_quest_ids.add(quest_id)
                pbar.update()

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                params = (SOURCE_TYPE_ANECDOTE, *tuple(imported_quest_ids))
                delete_target_sql = (
                    f"SELECT questId FROM quest "
                    f"WHERE coalesce(source_type, '') <> ? AND questId NOT IN ({placeholders})"
                )
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", params)
            else:
                cursor.execute("DELETE FROM questTalk WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_text_signature WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_hash_map WHERE questId IN (SELECT questId FROM quest WHERE coalesce(source_type, '') <> ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest WHERE coalesce(source_type, '') <> ?", (SOURCE_TYPE_ANECDOTE,))

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
        else:
            refreshed_hash_map_quests = 0

        if imported_quest_ids:
            _backfill_quest_created_version_from_textmap(
                cursor,
                quest_ids=imported_quest_ids,
                overwrite_existing=False,
                authoritative=True,
            )

        conn.commit()
    except Exception as e:
        print(f"Error in importAllQuestsForDiff: {e}")
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("quest", skipped_quest_files)
    _print_issue_summary("quest missing titleTextMapHash", missing_title_quests)
    _print_issue_summary("quest without talk ids", no_talk_quests)
    return {
        "files_total": len(files),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "skipped_file_count": len(skipped_quest_files),
        "skipped_file_samples": skipped_quest_files[:10],
        "missing_title_count": len(missing_title_quests),
        "no_talk_count": len(no_talk_quests),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def backfillQuestMetadata(*, commit: bool = True, batch_size: int = DEFAULT_BATCH_SIZE):
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)

    quest_folder = os.path.join(DATA_PATH, "BinOutput", "Quest")
    quest_files = sorted(os.listdir(quest_folder)) if os.path.isdir(quest_folder) else []
    quest_meta_rows: list[tuple[int | None, int | None, int | None, int]] = []
    quest_talk_rows: list[tuple[int | None, int, int, int]] = []
    skipped_quest_files: list[str] = []

    brief_folder = os.path.join(DATA_PATH, "BinOutput", "QuestBrief")
    brief_files = sorted(os.listdir(brief_folder)) if os.path.isdir(brief_folder) else []
    skipped_brief_files: list[str] = []

    try:
        cursor.execute("UPDATE quest SET descTextMapHash = NULL WHERE descTextMapHash IS NOT NULL")
        if "longDescTextMapHash" in {row[1] for row in cursor.execute("PRAGMA table_info(quest)").fetchall()}:
            cursor.execute(
                "UPDATE quest SET longDescTextMapHash = NULL "
                "WHERE coalesce(source_type, '') <> ? AND longDescTextMapHash IS NOT NULL",
                (SOURCE_TYPE_ANECDOTE,),
            )
        cursor.execute("UPDATE questTalk SET stepTitleTextMapHash = NULL WHERE stepTitleTextMapHash IS NOT NULL")

        with LightweightProgress(len(quest_files), desc="Quest metadata", unit="files") as pbar:
            for fileName in quest_files:
                try:
                    obj = _load_json_dict(os.path.join(quest_folder, fileName))
                except Exception:
                    skipped_quest_files.append(fileName)
                    pbar.update()
                    continue
                if obj is None:
                    skipped_quest_files.append(fileName)
                    pbar.update()
                    continue

                quest_row = extract_quest_row(obj)
                if quest_row is None:
                    skipped_quest_files.append(fileName)
                    pbar.update()
                    continue

                quest_id = int(quest_row[0])
                quest_meta_rows.append(
                    (
                        quest_row[1],
                        _get_quest_desc_text_map_hash(quest_id),
                        _get_import_chapter_id(quest_id, quest_row[2]),
                        quest_id,
                    )
                )
                for talk_id, step_hash, coop_quest_id in _filter_quest_talk_rows_by_available_dialogues(
                    cursor,
                    _build_quest_talk_rows(obj, _collect_quest_talk_ids(obj)),
                ):
                    quest_talk_rows.append((step_hash, quest_id, talk_id, coop_quest_id))
                pbar.update()

        brief_talk_rows: list[tuple[int | None, int, int, int]] = []
        if brief_files:
            with LightweightProgress(len(brief_files), desc="QuestBrief metadata", unit="files") as pbar:
                for fileName in brief_files:
                    if not fileName.endswith(".json"):
                        pbar.update()
                        continue
                    try:
                        obj = _load_json_dict(os.path.join(brief_folder, fileName))
                    except Exception:
                        skipped_brief_files.append(fileName)
                        pbar.update()
                        continue
                    if obj is None:
                        skipped_brief_files.append(fileName)
                        pbar.update()
                        continue
                    quest_id = extract_quest_id(obj)
                    brief_talk_rows.extend(
                        (step_hash, main_quest_id, talk_id, coop_quest_id)
                        for main_quest_id, talk_id, step_hash, coop_quest_id in _filter_subquest_talk_rows_by_available_dialogues(
                            cursor,
                            list(
                                iter_subquest_talk_rows(
                                    obj,
                                    quest_id,
                                    normal_coop_id=QUEST_TALK_NORMAL_COOP_ID,
                                )
                            ),
                        )
                    )
                    pbar.update()

        executemany_batched(
            cursor,
            "UPDATE quest SET titleTextMapHash=?, descTextMapHash=?, chapterId=? WHERE questId=?",
            quest_meta_rows,
            batch_size=batch_size,
        )
        executemany_batched(
            cursor,
            "UPDATE questTalk SET stepTitleTextMapHash=? WHERE questId=? AND talkId=? AND coalesce(coopQuestId, 0)=?",
            quest_talk_rows,
            batch_size=batch_size,
        )
        if brief_talk_rows:
            executemany_batched(
                cursor,
                "UPDATE questTalk SET stepTitleTextMapHash=coalesce(?, stepTitleTextMapHash) "
                "WHERE questId=? AND talkId=? AND coalesce(coopQuestId, 0)=?",
                brief_talk_rows,
                batch_size=batch_size,
            )
        refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
            cursor,
            (quest_id for _title_hash, _desc_hash, _chapter_id, quest_id in quest_meta_rows),
            batch_size=batch_size,
        )

        if commit:
            conn.commit()
    except Exception:
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("quest metadata", skipped_quest_files)
    _print_skip_summary("quest brief metadata", skipped_brief_files)
    return {
        "quest_file_count": len(quest_files),
        "quest_desc_row_count": len(quest_meta_rows),
        "quest_talk_row_count": len(quest_talk_rows),
        "quest_brief_row_count": len(brief_talk_rows),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
        "skipped_quest_file_count": len(skipped_quest_files),
        "skipped_brief_file_count": len(skipped_brief_files),
    }


def importAnecdote(
    row: dict,
    *,
    cursor=None,
    talk_excel_map: dict[int, list[int]] | None = None,
    storyboard_file_by_talk_id: dict[int, str] | None = None,
    skip_collector: list[str] | None = None,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
    mapping_miss_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)

    payload = _get_quest_source_resolver().extract_anecdote_payload(
        row,
        talk_excel_map=talk_excel_map,
        storyboard_file_by_talk_id=storyboard_file_by_talk_id,
        normal_coop_id=QUEST_TALK_NORMAL_COOP_ID,
    )
    if payload is None:
        if skip_collector is not None:
            skip_collector.append(str(row.get("DBGCFNMLHAJ", "unknown")))
        if own_cursor:
            cursor.close()
        return None, False

    quest_id = payload["quest_id"]
    title_text_map_hash = payload["title_text_map_hash"]
    desc_text_map_hash = payload["desc_text_map_hash"]
    long_desc_text_map_hash = payload["long_desc_text_map_hash"]
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, payload["talk_rows"])
    _collect_anecdote_mapping_misses(
        payload,
        mapping_miss_collector=mapping_miss_collector,
    )
    source_type = payload["source_type"]
    source_code_raw = payload["source_code_raw"]

    if title_text_map_hash is None and missing_title_collector is not None:
        missing_title_collector.append(str(quest_id))
    if (
        not new_talk_rows
        and payload["source_status"] != ANECDOTE_SOURCE_STATUS_MAPPING_MISS
        and no_talk_collector is not None
    ):
        no_talk_collector.append(str(quest_id))

    sql1 = _build_quest_upsert_sql(with_created_version=False)
    sql2 = _build_quest_talk_insert_sql()
    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)

    existing_quest_row = _get_existing_quest_meta_row(cursor, quest_id)
    is_new_quest = existing_quest_row is None
    quest_changed = _quest_row_changed(
        existing_quest_row,
        title_text_map_hash=title_text_map_hash,
        desc_text_map_hash=desc_text_map_hash,
        long_desc_text_map_hash=long_desc_text_map_hash,
        chapter_id=None,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )
    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, quest_id)
    talk_links_changed = old_talk_rows != new_talk_rows

    if quest_changed:
        cursor.execute(
            sql1,
            (
                quest_id,
                title_text_map_hash,
                desc_text_map_hash,
                long_desc_text_map_hash,
                None,
                source_type,
                source_code_raw,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, quest_id)
        cursor.executemany(
            sql2,
            ((quest_id, talk_id, step_hash, coop_quest_id) for talk_id, step_hash, coop_quest_id in new_talk_rows),
        )

    _upsert_quest_text_signature(cursor, quest_id, title_text_map_hash, new_signature)

    if own_cursor:
        cursor.close()
    return quest_id, is_new_quest


def importAnecdoteForDiff(
    row: dict,
    current_version: str,
    *,
    cursor=None,
    talk_excel_map: dict[int, list[int]] | None = None,
    storyboard_file_by_talk_id: dict[int, str] | None = None,
    skip_collector: list[str] | None = None,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
    mapping_miss_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)

    version = current_version or get_current_version()
    get_or_create_version_id(version)

    payload = _get_quest_source_resolver().extract_anecdote_payload(
        row,
        talk_excel_map=talk_excel_map,
        storyboard_file_by_talk_id=storyboard_file_by_talk_id,
        normal_coop_id=QUEST_TALK_NORMAL_COOP_ID,
    )
    if payload is None:
        if skip_collector is not None:
            skip_collector.append(str(row.get("DBGCFNMLHAJ", "unknown")))
        if own_cursor:
            cursor.close()
        return None, False

    quest_id = payload["quest_id"]
    title_text_map_hash = payload["title_text_map_hash"]
    desc_text_map_hash = payload["desc_text_map_hash"]
    long_desc_text_map_hash = payload["long_desc_text_map_hash"]
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, payload["talk_rows"])
    _collect_anecdote_mapping_misses(
        payload,
        mapping_miss_collector=mapping_miss_collector,
    )
    source_type = payload["source_type"]
    source_code_raw = payload["source_code_raw"]

    if title_text_map_hash is None and missing_title_collector is not None:
        missing_title_collector.append(str(quest_id))
    if (
        not new_talk_rows
        and payload["source_status"] != ANECDOTE_SOURCE_STATUS_MAPPING_MISS
        and no_talk_collector is not None
    ):
        no_talk_collector.append(str(quest_id))

    sql1 = _build_quest_upsert_sql(with_created_version=True)
    sql2 = _build_quest_talk_insert_sql()
    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)
    old_signature_row = cursor.execute(
        "SELECT dialogue_signature FROM quest_text_signature WHERE questId=?",
        (quest_id,),
    ).fetchone()
    dialogue_changed = old_signature_row is None or old_signature_row[0] != new_signature

    title_changed = False
    if title_text_map_hash:
        current_title_content = cursor.execute(
            "SELECT content FROM textMap WHERE hash=? LIMIT 1",
            (title_text_map_hash,),
        ).fetchone()
        old_title_hash_row = cursor.execute(
            "SELECT titleTextMapHash FROM quest WHERE questId=?",
            (quest_id,),
        ).fetchone()
        if old_title_hash_row and old_title_hash_row[0]:
            old_title_content = cursor.execute(
                "SELECT content FROM textMap WHERE hash=? LIMIT 1",
                (old_title_hash_row[0],),
            ).fetchone()
            current_content = current_title_content[0] if current_title_content else None
            old_content = old_title_content[0] if old_title_content else None
            title_changed = current_content != old_content
        else:
            title_changed = True

    text_changed = dialogue_changed or title_changed
    old_quest_meta_row = _get_existing_quest_meta_row(cursor, quest_id)
    quest_row_changed = _quest_row_changed(
        old_quest_meta_row,
        title_text_map_hash=title_text_map_hash,
        desc_text_map_hash=desc_text_map_hash,
        long_desc_text_map_hash=long_desc_text_map_hash,
        chapter_id=None,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )
    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, quest_id)
    talk_links_changed = old_talk_rows != new_talk_rows

    old_version_row = cursor.execute(
        "SELECT created_version_id FROM quest WHERE questId=?",
        (quest_id,),
    ).fetchone()
    is_new_quest = old_version_row is None
    old_created_version = old_version_row[0] if old_version_row else None
    created_version = old_created_version
    created_version_changed = should_update_version(old_created_version, created_version, is_created=True)

    if is_new_quest or quest_row_changed or text_changed or talk_links_changed or created_version_changed:
        cursor.execute(
            sql1,
            (
                quest_id,
                title_text_map_hash,
                desc_text_map_hash,
                long_desc_text_map_hash,
                None,
                source_type,
                source_code_raw,
                created_version,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, quest_id)
        cursor.executemany(
            sql2,
            ((quest_id, talk_id, step_hash, coop_quest_id) for talk_id, step_hash, coop_quest_id in new_talk_rows),
        )

    _upsert_quest_text_signature(cursor, quest_id, title_text_map_hash, new_signature)

    if own_cursor:
        cursor.close()
    return quest_id, is_new_quest


def importAllAnecdotes(
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    anecdote_path = os.path.join(DATA_PATH, "ExcelBinOutput", "AnecdoteExcelConfigData.json")
    if not os.path.isfile(anecdote_path):
        cursor.close()
        return {
            "anecdote_row_count": 0,
            "imported_quest_count": 0,
            "new_quest_count": 0,
            "missing_title_count": 0,
            "no_talk_count": 0,
            "mapping_miss_count": 0,
            "hash_map_refreshed_quest_count": 0,
        }

    rows = load_json_file(anecdote_path)
    if not isinstance(rows, list):
        rows = []
    talk_excel_map = _get_quest_source_resolver().load_storyboard_talk_excel_by_quest_id()
    storyboard_file_by_talk_id = _get_quest_source_resolver().load_storyboard_file_by_talk_id()
    imported_quest_ids: set[int] = set()
    new_quest_ids: set[int] = set()
    skipped_rows: list[str] = []
    missing_title_rows: list[str] = []
    no_talk_rows: list[str] = []
    mapping_miss_rows: list[str] = []

    try:
        with LightweightProgress(len(rows), desc="Anecdote rows", unit="rows") as pbar:
            for row in rows:
                quest_id, is_new_quest = importAnecdote(
                    row,
                    cursor=cursor,
                    talk_excel_map=talk_excel_map,
                    storyboard_file_by_talk_id=storyboard_file_by_talk_id,
                    skip_collector=skipped_rows,
                    missing_title_collector=missing_title_rows,
                    no_talk_collector=no_talk_rows,
                    mapping_miss_collector=mapping_miss_rows,
                )
                if quest_id is not None:
                    imported_quest_ids.add(quest_id)
                if is_new_quest and quest_id is not None:
                    new_quest_ids.add(quest_id)
                pbar.update()

        if sync_delete and not imported_quest_ids and rows:
            raise RuntimeError(
                f"Anecdote import: all {len(rows)} rows were skipped "
                f"(skipped={len(skipped_rows)}, skipped_samples={skipped_rows[:10]}); "
                f"aborting to avoid deleting all existing ANECDOTE quests. "
                f"Check field mapping in extract_anecdote_core_fields / extract_anecdote_payload."
            )

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                params = tuple(imported_quest_ids)
                delete_target_sql = (
                    f"SELECT questId FROM quest WHERE source_type = ? AND questId NOT IN ({placeholders})"
                )
                delete_params = (SOURCE_TYPE_ANECDOTE, *params)
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", delete_params)
            else:
                cursor.execute("DELETE FROM questTalk WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_text_signature WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_hash_map WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest WHERE source_type = ?", (SOURCE_TYPE_ANECDOTE,))

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
        else:
            refreshed_hash_map_quests = 0

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("anecdote", skipped_rows)
    _print_issue_summary("anecdote missing titleTextMapHash", missing_title_rows)
    _print_issue_summary("anecdote without importable talk rows", no_talk_rows)
    _print_issue_summary("anecdote source mapping miss", mapping_miss_rows)
    return {
        "anecdote_row_count": len(rows),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "skipped_row_count": len(skipped_rows),
        "missing_title_count": len(missing_title_rows),
        "no_talk_count": len(no_talk_rows),
        "mapping_miss_count": len(mapping_miss_rows),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def importAllAnecdotesForDiff(
    current_version: str,
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    version = current_version or get_current_version()
    get_or_create_version_id(version)
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    anecdote_path = os.path.join(DATA_PATH, "ExcelBinOutput", "AnecdoteExcelConfigData.json")
    if not os.path.isfile(anecdote_path):
        cursor.close()
        return {
            "anecdote_row_count": 0,
            "imported_quest_count": 0,
            "new_quest_count": 0,
            "missing_title_count": 0,
            "no_talk_count": 0,
            "mapping_miss_count": 0,
            "hash_map_refreshed_quest_count": 0,
        }

    rows = load_json_file(anecdote_path)
    if not isinstance(rows, list):
        rows = []
    talk_excel_map = _get_quest_source_resolver().load_storyboard_talk_excel_by_quest_id()
    storyboard_file_by_talk_id = _get_quest_source_resolver().load_storyboard_file_by_talk_id()
    imported_quest_ids: set[int] = set()
    new_quest_ids: set[int] = set()
    skipped_rows: list[str] = []
    missing_title_rows: list[str] = []
    no_talk_rows: list[str] = []
    mapping_miss_rows: list[str] = []

    try:
        with LightweightProgress(len(rows), desc="Anecdote rows", unit="rows") as pbar:
            for row in rows:
                quest_id, is_new_quest = importAnecdoteForDiff(
                    row,
                    version,
                    cursor=cursor,
                    talk_excel_map=talk_excel_map,
                    storyboard_file_by_talk_id=storyboard_file_by_talk_id,
                    skip_collector=skipped_rows,
                    missing_title_collector=missing_title_rows,
                    no_talk_collector=no_talk_rows,
                    mapping_miss_collector=mapping_miss_rows,
                )
                if quest_id is not None:
                    imported_quest_ids.add(quest_id)
                if is_new_quest and quest_id is not None:
                    new_quest_ids.add(quest_id)
                pbar.update()

        if sync_delete and not imported_quest_ids and rows:
            raise RuntimeError(
                f"Anecdote diff import: all {len(rows)} rows were skipped "
                f"(skipped={len(skipped_rows)}, skipped_samples={skipped_rows[:10]}); "
                f"aborting to avoid deleting all existing ANECDOTE quests. "
                f"Check field mapping in extract_anecdote_core_fields / extract_anecdote_payload."
            )

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                params = tuple(imported_quest_ids)
                delete_target_sql = (
                    f"SELECT questId FROM quest WHERE source_type = ? AND questId NOT IN ({placeholders})"
                )
                delete_params = (SOURCE_TYPE_ANECDOTE, *params)
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", delete_params)
            else:
                cursor.execute("DELETE FROM questTalk WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_text_signature WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest_hash_map WHERE questId IN (SELECT questId FROM quest WHERE source_type = ?)", (SOURCE_TYPE_ANECDOTE,))
                cursor.execute("DELETE FROM quest WHERE source_type = ?", (SOURCE_TYPE_ANECDOTE,))

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
            _backfill_quest_created_version_from_textmap(
                cursor,
                quest_ids=imported_quest_ids,
                overwrite_existing=False,
                authoritative=True,
            )
        else:
            refreshed_hash_map_quests = 0

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("anecdote", skipped_rows)
    _print_issue_summary("anecdote missing titleTextMapHash", missing_title_rows)
    _print_issue_summary("anecdote without importable talk rows", no_talk_rows)
    _print_issue_summary("anecdote source mapping miss", mapping_miss_rows)
    return {
        "anecdote_row_count": len(rows),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "skipped_row_count": len(skipped_rows),
        "missing_title_count": len(missing_title_rows),
        "no_talk_count": len(no_talk_rows),
        "mapping_miss_count": len(mapping_miss_rows),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def importHangout(
    quest_id: int,
    *,
    cursor=None,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
    missing_coop_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)

    existing_quest_row = cursor.execute(
        _QUEST_META_SELECT_SQL,
        (quest_id,),
    ).fetchone()
    payload = _get_quest_source_resolver().build_hangout_payload(
        quest_id,
        existing_quest_row=existing_quest_row,
        missing_coop_collector=missing_coop_collector,
    )
    if payload is None:
        if own_cursor:
            cursor.close()
        return None, False

    title_text_map_hash = payload["title_text_map_hash"]
    desc_text_map_hash = payload["desc_text_map_hash"]
    long_desc_text_map_hash = payload["long_desc_text_map_hash"]
    chapter_id = payload["chapter_id"]
    source_type = payload["source_type"]
    source_code_raw = payload["source_code_raw"]
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, payload["talk_rows"])
    is_real_existing_quest = payload["is_real_existing_quest"]
    existing_quest_row = payload["existing_quest_row"]

    if title_text_map_hash is None and missing_title_collector is not None:
        missing_title_collector.append(str(quest_id))
    if not new_talk_rows and no_talk_collector is not None:
        no_talk_collector.append(str(quest_id))

    sql1 = _build_quest_upsert_sql(with_created_version=False)
    sql2 = _build_quest_talk_insert_sql()
    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)

    is_new_quest = existing_quest_row is None
    quest_changed = _quest_row_changed(
        existing_quest_row,
        title_text_map_hash=title_text_map_hash,
        desc_text_map_hash=desc_text_map_hash,
        long_desc_text_map_hash=long_desc_text_map_hash,
        chapter_id=chapter_id,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )
    compare_scope = QUEST_TALK_SCOPE_COOP if is_real_existing_quest else QUEST_TALK_SCOPE_ALL
    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, quest_id, scope=compare_scope)
    talk_links_changed = old_talk_rows != new_talk_rows

    if quest_changed:
        cursor.execute(
            sql1,
            (
                quest_id,
                title_text_map_hash,
                desc_text_map_hash,
                long_desc_text_map_hash,
                chapter_id,
                source_type,
                source_code_raw,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, quest_id, scope=compare_scope)
        cursor.executemany(
            sql2,
            ((quest_id, talk_id, step_hash, coop_quest_id) for talk_id, step_hash, coop_quest_id in new_talk_rows),
        )

    _upsert_quest_text_signature(cursor, quest_id, title_text_map_hash, new_signature)

    if own_cursor:
        cursor.close()
    return quest_id, is_new_quest


def importHangoutForDiff(
    quest_id: int,
    current_version: str,
    *,
    cursor=None,
    missing_title_collector: list[str] | None = None,
    no_talk_collector: list[str] | None = None,
    missing_coop_collector: list[str] | None = None,
) -> tuple[int | None, bool]:
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
        _ensure_quest_version_tables(cursor)

    version = current_version or get_current_version()
    get_or_create_version_id(version)
    existing_quest_row = cursor.execute(
        _QUEST_META_SELECT_SQL,
        (quest_id,),
    ).fetchone()
    payload = _get_quest_source_resolver().build_hangout_payload(
        quest_id,
        existing_quest_row=existing_quest_row,
        missing_coop_collector=missing_coop_collector,
    )
    if payload is None:
        if own_cursor:
            cursor.close()
        return None, False

    title_text_map_hash = payload["title_text_map_hash"]
    desc_text_map_hash = payload["desc_text_map_hash"]
    long_desc_text_map_hash = payload["long_desc_text_map_hash"]
    chapter_id = payload["chapter_id"]
    source_type = payload["source_type"]
    source_code_raw = payload["source_code_raw"]
    new_talk_rows = _filter_quest_talk_rows_by_available_dialogues(cursor, payload["talk_rows"])
    is_real_existing_quest = payload["is_real_existing_quest"]

    if title_text_map_hash is None and missing_title_collector is not None:
        missing_title_collector.append(str(quest_id))
    if not new_talk_rows and no_talk_collector is not None:
        no_talk_collector.append(str(quest_id))

    sql1 = _build_quest_upsert_sql(with_created_version=True)
    sql2 = _build_quest_talk_insert_sql()
    new_signature = _build_quest_dialogue_signature(cursor, new_talk_rows)
    old_signature_row = cursor.execute(
        "SELECT dialogue_signature FROM quest_text_signature WHERE questId=?",
        (quest_id,),
    ).fetchone()
    dialogue_changed = old_signature_row is None or old_signature_row[0] != new_signature

    title_changed = False
    if title_text_map_hash:
        current_title_content = cursor.execute(
            "SELECT content FROM textMap WHERE hash=? LIMIT 1",
            (title_text_map_hash,),
        ).fetchone()
        old_title_hash_row = cursor.execute(
            "SELECT titleTextMapHash FROM quest WHERE questId=?",
            (quest_id,),
        ).fetchone()
        if old_title_hash_row and old_title_hash_row[0]:
            old_title_content = cursor.execute(
                "SELECT content FROM textMap WHERE hash=? LIMIT 1",
                (old_title_hash_row[0],),
            ).fetchone()
            current_content = current_title_content[0] if current_title_content else None
            old_content = old_title_content[0] if old_title_content else None
            title_changed = current_content != old_content
        else:
            title_changed = True

    text_changed = dialogue_changed or title_changed
    old_quest_meta_row = _get_existing_quest_meta_row(cursor, quest_id)
    quest_row_changed = _quest_row_changed(
        old_quest_meta_row,
        title_text_map_hash=title_text_map_hash,
        desc_text_map_hash=desc_text_map_hash,
        long_desc_text_map_hash=long_desc_text_map_hash,
        chapter_id=chapter_id,
        source_type=source_type,
        source_code_raw=source_code_raw,
    )
    compare_scope = QUEST_TALK_SCOPE_COOP if is_real_existing_quest else QUEST_TALK_SCOPE_ALL
    old_talk_rows = _fetch_existing_quest_talk_rows(cursor, quest_id, scope=compare_scope)
    talk_links_changed = old_talk_rows != new_talk_rows

    old_version_row = cursor.execute(
        "SELECT created_version_id FROM quest WHERE questId=?",
        (quest_id,),
    ).fetchone()
    is_new_quest = old_version_row is None
    old_created_version = old_version_row[0] if old_version_row else None
    created_version = old_created_version
    created_version_changed = should_update_version(old_created_version, created_version, is_created=True)

    if is_new_quest or quest_row_changed or text_changed or talk_links_changed or created_version_changed:
        cursor.execute(
            sql1,
            (
                quest_id,
                title_text_map_hash,
                desc_text_map_hash,
                long_desc_text_map_hash,
                chapter_id,
                source_type,
                source_code_raw,
                created_version,
            ),
        )
    if talk_links_changed:
        _delete_quest_talk_rows(cursor, quest_id, scope=compare_scope)
        cursor.executemany(
            sql2,
            ((quest_id, talk_id, step_hash, coop_quest_id) for talk_id, step_hash, coop_quest_id in new_talk_rows),
        )

    _upsert_quest_text_signature(cursor, quest_id, title_text_map_hash, new_signature)

    if own_cursor:
        cursor.close()
    return quest_id, is_new_quest


def importAllHangouts(
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    _reset_quest_source_caches()
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    quest_ids = sorted(_get_quest_source_resolver().load_main_coop_ids_by_quest_id().keys())
    imported_quest_ids: set[int] = set()
    new_quest_ids: set[int] = set()
    missing_title_rows: list[str] = []
    no_talk_rows: list[str] = []
    missing_coop_rows: list[str] = []

    try:
        with LightweightProgress(len(quest_ids), desc="Hangout rows", unit="rows") as pbar:
            for quest_id in quest_ids:
                imported_quest_id, is_new_quest = importHangout(
                    quest_id,
                    cursor=cursor,
                    missing_title_collector=missing_title_rows,
                    no_talk_collector=no_talk_rows,
                    missing_coop_collector=missing_coop_rows,
                )
                if imported_quest_id is not None:
                    imported_quest_ids.add(imported_quest_id)
                if is_new_quest and imported_quest_id is not None:
                    new_quest_ids.add(imported_quest_id)
                pbar.update()

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                delete_target_sql = (
                    "SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ? "
                    f"AND questId NOT IN ({placeholders})"
                )
                delete_params = (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT, *tuple(imported_quest_ids))
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", delete_params)
            else:
                cursor.execute(
                    "DELETE FROM questTalk WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest_text_signature WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest_hash_map WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest WHERE source_type = ? AND source_code_raw = ?",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
        else:
            refreshed_hash_map_quests = 0

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_issue_summary("hangout missing titleTextMapHash", missing_title_rows)
    _print_issue_summary("hangout without talk ids", no_talk_rows)
    _print_issue_summary("hangout missing coop cfg", missing_coop_rows)
    return {
        "hangout_row_count": len(quest_ids),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "missing_title_count": len(missing_title_rows),
        "no_talk_count": len(no_talk_rows),
        "missing_coop_count": len(missing_coop_rows),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def importAllHangoutsForDiff(
    current_version: str,
    sync_delete: bool = False,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    _reset_quest_source_caches()
    version = current_version or get_current_version()
    get_or_create_version_id(version)
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    quest_ids = sorted(_get_quest_source_resolver().load_main_coop_ids_by_quest_id().keys())
    imported_quest_ids: set[int] = set()
    new_quest_ids: set[int] = set()
    missing_title_rows: list[str] = []
    no_talk_rows: list[str] = []
    missing_coop_rows: list[str] = []

    try:
        with LightweightProgress(len(quest_ids), desc="Hangout rows", unit="rows") as pbar:
            for quest_id in quest_ids:
                imported_quest_id, is_new_quest = importHangoutForDiff(
                    quest_id,
                    version,
                    cursor=cursor,
                    missing_title_collector=missing_title_rows,
                    no_talk_collector=no_talk_rows,
                    missing_coop_collector=missing_coop_rows,
                )
                if imported_quest_id is not None:
                    imported_quest_ids.add(imported_quest_id)
                if is_new_quest and imported_quest_id is not None:
                    new_quest_ids.add(imported_quest_id)
                pbar.update()

        if sync_delete:
            if imported_quest_ids:
                placeholders = ",".join(["?"] * len(imported_quest_ids))
                delete_target_sql = (
                    "SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ? "
                    f"AND questId NOT IN ({placeholders})"
                )
                delete_params = (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT, *tuple(imported_quest_ids))
                cursor.execute(f"DELETE FROM questTalk WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_text_signature WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest_hash_map WHERE questId IN ({delete_target_sql})", delete_params)
                cursor.execute(f"DELETE FROM quest WHERE questId IN ({delete_target_sql})", delete_params)
            else:
                cursor.execute(
                    "DELETE FROM questTalk WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest_text_signature WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest_hash_map WHERE questId IN "
                    "(SELECT questId FROM quest WHERE source_type = ? AND source_code_raw = ?)",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )
                cursor.execute(
                    "DELETE FROM quest WHERE source_type = ? AND source_code_raw = ?",
                    (SOURCE_TYPE_HANGOUT, SOURCE_TYPE_HANGOUT),
                )

        if imported_quest_ids:
            refreshed_hash_map_quests = _refresh_quest_hash_map_for_quest_ids(
                cursor,
                imported_quest_ids,
                batch_size=batch_size,
            )
            _backfill_quest_created_version_from_textmap(
                cursor,
                quest_ids=imported_quest_ids,
                overwrite_existing=False,
                authoritative=True,
            )
        else:
            refreshed_hash_map_quests = 0

        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()

    _print_issue_summary("hangout missing titleTextMapHash", missing_title_rows)
    _print_issue_summary("hangout without talk ids", no_talk_rows)
    _print_issue_summary("hangout missing coop cfg", missing_coop_rows)
    return {
        "hangout_row_count": len(quest_ids),
        "imported_quest_count": len(imported_quest_ids),
        "new_quest_count": len(new_quest_ids),
        "missing_title_count": len(missing_title_rows),
        "no_talk_count": len(no_talk_rows),
        "missing_coop_count": len(missing_coop_rows),
        "hash_map_refreshed_quest_count": int(refreshed_hash_map_quests or 0),
    }


def _list_talk_files() -> list[str]:
    talk_root = os.path.join(DATA_PATH, "BinOutput", "Talk")
    if not os.path.isdir(talk_root):
        return []
    paths: list[str] = []
    for root, dirs, files in os.walk(talk_root):
        dirs.sort()
        for file_name in sorted(files):
            if file_name.endswith(".json"):
                paths.append(
                    _normalize_talk_rel_path(
                        os.path.relpath(os.path.join(root, file_name), talk_root)
                    )
                )
    return paths


def _collect_normalized_talk_scopes(
    talk_files: list[str],
    skipped_files: list[str],
    *,
    valid_text_hashes: set[int] | None = None,
) -> dict[tuple[int, int], list[tuple[Any, int, Any, Any]]]:
    """Read all source files and normalize them once per logical scope."""
    candidates: dict[tuple[int, int], list[tuple[int, list[tuple[Any, Any, Any, Any]]]]] = {}
    for file_name in talk_files:
        obj = _load_json_dict(_resolve_talk_file_path(file_name))
        if obj is None:
            skipped_files.append(file_name)
            continue
        if is_non_dialog_talk_obj(obj):
            continue
        parsed = extract_talk_dialogue_payload_with_schema(obj)
        if parsed is None:
            skipped_files.append(file_name)
            continue
        schema_rank, talk_id, rows = parsed
        scope = (int(talk_id), _extract_talk_scope_id_from_file_name(file_name))
        candidates.setdefault(scope, []).append((schema_rank, rows))

    return {
        scope: normalize_talk_dialogue_rows(
            scope_candidates,
            valid_text_hashes=valid_text_hashes,
        )
        for scope, scope_candidates in candidates.items()
    }


def _current_text_hashes(cursor) -> set[int] | None:
    """Return current TextMap hashes when the table has usable data."""
    try:
        rows = cursor.execute(
            "SELECT DISTINCT hash FROM textMap WHERE hash IS NOT NULL AND hash<>0"
        ).fetchall()
    except Exception:
        return None
    return {int(row[0]) for row in rows}


def _write_talk_scope_rows(
    cursor,
    talk_id: int,
    talk_scope_id: int,
    dialogue_payload: list[tuple[Any, int, Any, Any]],
    *,
    batch_size: int,
    preserve_existing_dialogue: bool,
    touched_talk_collector: set[int] | None,
) -> int:
    if not dialogue_payload:
        if touched_talk_collector is not None:
            touched_talk_collector.add(talk_id)
        return 0

    if preserve_existing_dialogue:
        sql = (
            "INSERT OR IGNORE INTO dialogue "
            "(dialogueId, talkerId, talkerType, talkId, textHash, coopQuestId) "
            "VALUES (?,?,?,?,?,?)"
        )
    else:
        sql = (
            "INSERT INTO dialogue(dialogueId, talkerId, talkerType, talkId, textHash, coopQuestId) "
            "VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(dialogueId) DO UPDATE SET "
            "talkerId=excluded.talkerId, talkerType=excluded.talkerType, "
            "talkId=excluded.talkId, textHash=excluded.textHash, "
            "coopQuestId=excluded.coopQuestId "
            "WHERE NOT (dialogue.talkerId IS excluded.talkerId) "
            "OR NOT (dialogue.talkerType IS excluded.talkerType) "
            "OR NOT (dialogue.talkId IS excluded.talkId) "
            "OR NOT (dialogue.textHash IS excluded.textHash) "
            "OR NOT (dialogue.coopQuestId IS excluded.coopQuestId)"
        )

    legacy_coop_id = None if talk_scope_id == QUEST_TALK_NORMAL_COOP_ID else talk_scope_id
    rows = [
        (dialogue_id, talker_id, talker_type, talk_id, text_hash, legacy_coop_id)
        for dialogue_id, text_hash, talker_id, talker_type in dialogue_payload
    ]
    link_rows = [(talk_id, talk_scope_id, row[0]) for row in dialogue_payload]
    content_rows = [
        (talk_id, talk_scope_id, dialogue_id, text_hash, talker_id, talker_type)
        for dialogue_id, text_hash, talker_id, talker_type in dialogue_payload
    ]
    executemany_batched(
        cursor,
        "INSERT OR IGNORE INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        link_rows,
        batch_size=batch_size,
    )
    _set_talk_dialogue_link_presence(True)
    executemany_batched(cursor, sql, rows, batch_size=batch_size)
    executemany_batched(
        cursor,
        f"""
        INSERT INTO {_TALK_DIALOGUE_CONTENT_TABLE}
            (talkId, coopQuestId, dialogueId, textHash, talkerId, talkerType)
        VALUES (?,?,?,?,?,?)
        ON CONFLICT(talkId, coopQuestId, dialogueId, textHash) DO UPDATE SET
            talkerId=excluded.talkerId, talkerType=excluded.talkerType
        """,
        content_rows,
        batch_size=batch_size,
    )
    if touched_talk_collector is not None:
        touched_talk_collector.add(talk_id)
    return len(rows)


def importTalk(
    fileName: str,
    *,
    cursor=None,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
    skip_collector: list[str] | None = None,
    log_skip: bool = True,
    refresh_hash_map: bool = True,
    touched_talk_collector: set[int] | None = None,
    replace_scope: bool = True,
    preserve_existing_dialogue: bool = False,
) -> int:
    fileName = _normalize_talk_rel_path(fileName)
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)
    obj = _load_json_dict(_resolve_talk_file_path(fileName))
    if obj is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return 0
    if is_non_dialog_talk_obj(obj):
        if own_cursor:
            cursor.close()
        return 0

    parsed = extract_talk_dialogue_payload_with_schema(obj)
    if parsed is None:
        if skip_collector is not None:
            skip_collector.append(fileName)
        elif log_skip:
            print("Skipping " + fileName)
        if own_cursor:
            cursor.close()
        return 0

    schema_rank, normalized_talk_id, dialogue_payload = parsed
    dialogue_payload = normalize_talk_dialogue_rows(((schema_rank, dialogue_payload),))

    talk_scope_id = _extract_talk_scope_id_from_file_name(fileName)
    if replace_scope:
        _delete_talk_scope_rows(
            cursor,
            normalized_talk_id,
            talk_scope_id,
            batch_size=batch_size,
        )

    if not dialogue_payload:
        if touched_talk_collector is not None:
            touched_talk_collector.add(normalized_talk_id)
        if refresh_hash_map:
            _refresh_quest_hash_map_for_talk_ids(cursor, [normalized_talk_id], batch_size=batch_size)
        if own_cursor:
            cursor.close()
            if commit:
                conn.commit()
        return 0

    imported_rows = _write_talk_scope_rows(
        cursor,
        normalized_talk_id,
        talk_scope_id,
        dialogue_payload,
        batch_size=batch_size,
        preserve_existing_dialogue=preserve_existing_dialogue,
        touched_talk_collector=touched_talk_collector,
    )
    if refresh_hash_map:
        _refresh_quest_hash_map_for_talk_ids(cursor, [normalized_talk_id], batch_size=batch_size)

    if own_cursor:
        cursor.close()
        if commit:
            conn.commit()
    return imported_rows


def importAllTalkItems(
    *,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    talk_root = os.path.join(DATA_PATH, "BinOutput", "Talk")
    if not os.path.isdir(talk_root):
        print("Talk folder not found, skipping.")
        return 0

    imported_rows = 0
    talk_files = _list_talk_files()
    skipped_files: list[str] = []
    touched_talk_ids: set[int] = set()

    print(f"importing talk files ({len(talk_files)})")
    cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)

    # 謇ｹ驥丞､・炊莨伜喧・壼㍼蟆台ｺ句苅謠蝉ｺ､谺｡謨ｰ
    try:
        cursor.execute("DELETE FROM talk_dialogue_link")
        cursor.execute(f"DELETE FROM {_TALK_DIALOGUE_CONTENT_TABLE}")
        cursor.execute("DELETE FROM dialogue")
        _set_talk_dialogue_link_presence(False)
        normalized_scopes = _collect_normalized_talk_scopes(
            talk_files,
            skipped_files,
        )
        with LightweightProgress(len(talk_files), desc="Talk files", unit="files") as pbar:
            for file_name in talk_files:
                pbar.update()
        for (talk_id, scope_id), dialogue_payload in sorted(normalized_scopes.items()):
            imported_rows += _write_talk_scope_rows(
                cursor,
                talk_id,
                scope_id,
                dialogue_payload,
                batch_size=batch_size,
                preserve_existing_dialogue=False,
                touched_talk_collector=touched_talk_ids,
            )

        # 謇ｹ驥乗峩譁ｰ蜩亥ｸ梧丐蟆・ｼ悟㍼蟆第焚謐ｮ蠎捺桃菴・        if touched_talk_ids:
            _refresh_quest_hash_map_for_talk_ids(
                cursor,
                touched_talk_ids,
                batch_size=batch_size,
            )

        if commit:
            conn.commit()
    except Exception as e:
        print(f"Error in importAllTalkItems: {e}")
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("talk", skipped_files)
    return imported_rows


def mergeAllTalkItems(
    *,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    """Merge the current Talk source tree without deleting historical rows.

    ``importAllTalkItems`` is intentionally a full-source rebuild for a fresh
    database.  A repair of an already populated database must use this path:
    the source tree can omit older Talk rows, while the runtime database must
    retain those rows and add the source-scoped payloads that are present now.
    Duplicate logical scopes are merged through ``talk_dialogue_content`` and
    ``talk_dialogue_link``; the legacy global ``dialogue`` row remains a
    compatibility projection only.
    """
    talk_root = os.path.join(DATA_PATH, "BinOutput", "Talk")
    if not os.path.isdir(talk_root):
        print("Talk folder not found, skipping.")
        return 0

    talk_files = _list_talk_files()

    imported_rows = 0
    skipped_files: list[str] = []
    touched_talk_ids: set[int] = set()
    print(f"merging talk files ({len(talk_files)})")
    cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)
    try:
        cursor.execute(
            "CREATE TEMP TABLE IF NOT EXISTS _talk_repair_existing_qhm AS "
            "SELECT questId, hash, source_type FROM quest_hash_map WHERE 0"
        )
        cursor.execute("DELETE FROM _talk_repair_existing_qhm")
        cursor.execute(
            "INSERT INTO _talk_repair_existing_qhm(questId, hash, source_type) "
            "SELECT questId, hash, source_type FROM quest_hash_map"
        )
        cursor.execute(
            "CREATE TEMP TABLE IF NOT EXISTS _talk_repair_existing_qtv AS "
            "SELECT questId, hash, created_version_id, relation_types, "
            "alignment_status, textmap_row_count, "
            "textmap_created_version_row_count, textmap_version_count, "
            "textmap_unresolved_row_count, aligned_at "
            "FROM quest_text_version WHERE 0"
        )
        cursor.execute("DELETE FROM _talk_repair_existing_qtv")
        cursor.execute(
            "INSERT INTO _talk_repair_existing_qtv "
            "SELECT questId, hash, created_version_id, relation_types, "
            "alignment_status, textmap_row_count, "
            "textmap_created_version_row_count, textmap_version_count, "
            "textmap_unresolved_row_count, aligned_at "
            "FROM quest_text_version"
        )
        normalized_scopes = _collect_normalized_talk_scopes(
            talk_files,
            skipped_files,
            valid_text_hashes=_current_text_hashes(cursor),
        )
        actual_scopes: dict[tuple[int, int], set[tuple[Any, int, Any, Any]]] = {}
        for row in cursor.execute(
            f"SELECT talkId, coopQuestId, dialogueId, textHash, talkerId, talkerType "
            f"FROM {_TALK_DIALOGUE_CONTENT_TABLE}"
        ).fetchall():
            talk_id, scope_id, dialogue_id, text_hash, talker_id, talker_type = row
            actual_scopes.setdefault((int(talk_id), int(scope_id)), set()).add(
                (dialogue_id, int(text_hash), talker_id, talker_type)
            )
        changed_scopes = []
        for scope, payload in normalized_scopes.items():
            expected = set(payload)
            if actual_scopes.get(scope, set()) != expected:
                changed_scopes.append((scope, payload))
        print(f"Talk scopes requiring replacement: {len(changed_scopes)}")
        with LightweightProgress(len(talk_files), desc="Talk merge", unit="files") as pbar:
            for _file_name in talk_files:
                pbar.update()

        for (talk_id, scope_id), dialogue_payload in sorted(changed_scopes):
            _delete_talk_scope_rows(
                cursor,
                talk_id,
                scope_id,
                batch_size=batch_size,
            )
            imported_rows += _write_talk_scope_rows(
                cursor,
                talk_id,
                scope_id,
                dialogue_payload,
                batch_size=batch_size,
                preserve_existing_dialogue=True,
                touched_talk_collector=touched_talk_ids,
            )

        if touched_talk_ids:
            _refresh_dialogue_hash_map_for_talk_ids(
                cursor,
                touched_talk_ids,
                batch_size=batch_size,
            )
        cursor.execute(
            "INSERT OR IGNORE INTO quest_hash_map(questId, hash, source_type) "
            "SELECT questId, hash, source_type FROM _talk_repair_existing_qhm"
        )
        cursor.execute(
            "INSERT OR IGNORE INTO quest_text_version "
            "(questId, hash, created_version_id, relation_types, alignment_status, "
            "textmap_row_count, textmap_created_version_row_count, "
            "textmap_version_count, textmap_unresolved_row_count, aligned_at) "
            "SELECT questId, hash, created_version_id, relation_types, alignment_status, "
            "textmap_row_count, textmap_created_version_row_count, "
            "textmap_version_count, textmap_unresolved_row_count, aligned_at "
            "FROM _talk_repair_existing_qtv"
        )
        if commit:
            conn.commit()
    except Exception as e:
        print(f"Error in mergeAllTalkItems: {e}")
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()

    _print_skip_summary("talk merge", skipped_files)
    return imported_rows


def replaceTalkScopeFromFiles(
    talk_id: int,
    coop_quest_id: int,
    source_paths: list[str],
    *,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
    skip_collector: list[str] | None = None,
    valid_text_hashes: set[int] | None = None,
    refresh_hash_map: bool = True,
) -> int:
    """Replace one scope with its normalized current source representation."""
    own_cursor = True
    cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)
    local_skipped = skip_collector if skip_collector is not None else []
    try:
        normalized_scopes = _collect_normalized_talk_scopes(
            source_paths,
            local_skipped,
            valid_text_hashes=(
                valid_text_hashes if valid_text_hashes is not None else _current_text_hashes(cursor)
            ),
        )
        scope = (int(talk_id), _normalize_coop_quest_id(coop_quest_id))
        if source_paths and scope not in normalized_scopes:
            raise RuntimeError(
                f"Talk scope {scope} has source files but none could be parsed"
            )
        _delete_talk_scope_rows(
            cursor,
            scope[0],
            scope[1],
            batch_size=batch_size,
        )
        imported_rows = _write_talk_scope_rows(
            cursor,
            scope[0],
            scope[1],
            normalized_scopes.get(scope, []),
            batch_size=batch_size,
            preserve_existing_dialogue=False,
            touched_talk_collector=None,
        )
        if refresh_hash_map:
            _refresh_dialogue_hash_map_for_talk_ids(
                cursor,
                [scope[0]],
                batch_size=batch_size,
            )
        if commit:
            conn.commit()
        return imported_rows
    except Exception:
        if commit:
            conn.rollback()
        raise
    finally:
        cursor.close()


def pruneInvalidTalkData(
    *,
    cursor=None,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict[str, int]:
    """Remove invalid Talk content and rebuild only its derived associations.

    A Talk hash is valid when at least one row for that hash exists in any
    language of the current TextMap.  The operation is intentionally limited
    to Talk content, its scoped links, legacy projection, dialogue hash maps,
    and task-text provenance.
    """
    own_cursor = cursor is None
    if own_cursor:
        cursor = conn.cursor()
    _ensure_talk_dialogue_link_schema(cursor)
    _ensure_quest_hash_map_schema(cursor)
    stats = {
        "invalid_content_deleted": 0,
        "orphan_links_deleted": 0,
        "legacy_projection_updated": 0,
        "legacy_projection_deleted": 0,
        "invalid_quest_hash_map_deleted": 0,
        "remaining_invalid_content": 0,
        "remaining_orphan_links": 0,
    }
    try:
        affected_quest_ids: set[int] = set()
        affected_talk_ids: set[int] = set()

        orphan_link_query = """
            SELECT l.talkId, l.coopQuestId, l.dialogueId
            FROM talk_dialogue_link l
            WHERE NOT EXISTS (
                SELECT 1 FROM talk_dialogue_content c
                WHERE c.talkId=l.talkId AND c.coopQuestId=l.coopQuestId
                  AND c.dialogueId=l.dialogueId
            )
        """
        invalid_content_predicate = (
            f"c.textHash IS NULL OR c.textHash=0 OR NOT EXISTS "
            f"(SELECT 1 FROM textMap tm WHERE tm.hash=c.textHash)"
        )
        affected_talk_ids.update(
            int(row[0]) for row in cursor.execute(
                f"""
                SELECT DISTINCT c.talkId FROM {_TALK_DIALOGUE_CONTENT_TABLE} c
                WHERE {invalid_content_predicate}
                UNION
                SELECT DISTINCT l.talkId FROM talk_dialogue_link l
                WHERE NOT EXISTS (
                    SELECT 1 FROM {_TALK_DIALOGUE_CONTENT_TABLE} c
                    WHERE c.talkId=l.talkId AND c.coopQuestId=l.coopQuestId
                      AND c.dialogueId=l.dialogueId
                )
                """
            ).fetchall()
        )
        # The Talk scan above already contains every affected scope.  Reuse
        # that small ID set to find impacted quests instead of rescanning all
        # content and links with correlated NOT EXISTS predicates.
        cursor.execute(
            "CREATE TEMP TABLE IF NOT EXISTS _talk_cleanup_talk_id "
            "(talkId INTEGER PRIMARY KEY)"
        )
        cursor.execute("DELETE FROM _talk_cleanup_talk_id")
        executemany_batched(
            cursor,
            "INSERT OR IGNORE INTO _talk_cleanup_talk_id(talkId) VALUES (?)",
            ((talk_id,) for talk_id in affected_talk_ids),
            batch_size=batch_size,
        )
        affected_quest_ids.update(
            int(row[0]) for row in cursor.execute(
                """
                SELECT DISTINCT qt.questId
                FROM questTalk qt
                JOIN _talk_cleanup_talk_id t ON t.talkId=qt.talkId
                """
            ).fetchall()
        )

        invalid_qhm = cursor.execute(
            """
            SELECT DISTINCT questId FROM quest_hash_map qhm
            WHERE qhm.source_type='dialogue'
              AND (qhm.hash IS NULL OR qhm.hash=0 OR NOT EXISTS (
                  SELECT 1 FROM textMap tm WHERE tm.hash=qhm.hash
              ))
            """
        ).fetchall()
        affected_quest_ids.update(int(row[0]) for row in invalid_qhm if row[0] is not None)

        cursor.execute(
            f"""
            DELETE FROM {_TALK_DIALOGUE_CONTENT_TABLE}
            WHERE textHash IS NULL OR textHash=0 OR NOT EXISTS (
                SELECT 1 FROM textMap tm WHERE tm.hash={_TALK_DIALOGUE_CONTENT_TABLE}.textHash
            )
            """
        )
        stats["invalid_content_deleted"] = max(0, cursor.rowcount)
        cursor.execute(
            """
            DELETE FROM talk_dialogue_link
            WHERE NOT EXISTS (
                SELECT 1 FROM talk_dialogue_content c
                WHERE c.talkId=talk_dialogue_link.talkId
                  AND c.coopQuestId=talk_dialogue_link.coopQuestId
                  AND c.dialogueId=talk_dialogue_link.dialogueId
            )
            """
        )
        stats["orphan_links_deleted"] = max(0, cursor.rowcount)

        cursor.execute(
            """
            CREATE TEMP TABLE _talk_legacy_projection (
                dialogueId INTEGER PRIMARY KEY,
                talkId INTEGER,
                coopQuestId INTEGER,
                textHash INTEGER,
                talkerId INTEGER,
                talkerType TEXT
            )
            """
        )
        cursor.execute(
            f"""
            INSERT INTO _talk_legacy_projection
                (dialogueId, talkId, coopQuestId, textHash, talkerId, talkerType)
            SELECT dialogueId, talkId, coopQuestId, textHash, talkerId, talkerType
            FROM (
                SELECT c.*, ROW_NUMBER() OVER (
                    PARTITION BY c.dialogueId
                    ORDER BY c.talkId, c.coopQuestId, c.textHash
                ) AS projection_rank
                FROM {_TALK_DIALOGUE_CONTENT_TABLE} c
            )
            WHERE projection_rank=1
            """
        )
        cursor.execute(
            """
            SELECT COUNT(*) FROM dialogue d
            JOIN _talk_legacy_projection p ON p.dialogueId=d.dialogueId
            WHERE NOT (d.talkerId IS p.talkerId)
               OR NOT (d.talkerType IS p.talkerType)
               OR NOT (d.talkId IS p.talkId)
               OR NOT (d.textHash IS p.textHash)
               OR NOT (d.coopQuestId IS CASE WHEN p.coopQuestId=0 THEN NULL ELSE p.coopQuestId END)
            """
        )
        stats["legacy_projection_updated"] = int(cursor.fetchone()[0] or 0)
        cursor.execute(
            """
            UPDATE dialogue
            SET talkerId=(SELECT p.talkerId FROM _talk_legacy_projection p WHERE p.dialogueId=dialogue.dialogueId),
                talkerType=(SELECT p.talkerType FROM _talk_legacy_projection p WHERE p.dialogueId=dialogue.dialogueId),
                talkId=(SELECT p.talkId FROM _talk_legacy_projection p WHERE p.dialogueId=dialogue.dialogueId),
                textHash=(SELECT p.textHash FROM _talk_legacy_projection p WHERE p.dialogueId=dialogue.dialogueId),
                coopQuestId=(SELECT CASE WHEN p.coopQuestId=0 THEN NULL ELSE p.coopQuestId END
                             FROM _talk_legacy_projection p WHERE p.dialogueId=dialogue.dialogueId)
            WHERE dialogueId IN (SELECT dialogueId FROM _talk_legacy_projection)
            """
        )
        cursor.execute(
            """
            DELETE FROM dialogue
            WHERE NOT EXISTS (
                SELECT 1 FROM _talk_legacy_projection p
                WHERE p.dialogueId=dialogue.dialogueId
            )
            """
        )
        stats["legacy_projection_deleted"] = max(0, cursor.rowcount)

        cursor.execute(
            """
            DELETE FROM quest_hash_map
            WHERE source_type='dialogue'
              AND (hash IS NULL OR hash=0 OR NOT EXISTS (
                  SELECT 1 FROM textMap tm WHERE tm.hash=quest_hash_map.hash
              ))
            """
        )
        stats["invalid_quest_hash_map_deleted"] = max(0, cursor.rowcount)

        if affected_quest_ids:
            _refresh_dialogue_hash_map_for_quest_ids(
                cursor, affected_quest_ids, batch_size=batch_size
            )
            refresh_quest_text_versions(cursor, quest_ids=affected_quest_ids)
        elif affected_talk_ids:
            _refresh_dialogue_hash_map_for_talk_ids(
                cursor, affected_talk_ids, batch_size=batch_size
            )

        remaining = cursor.execute(
            f"""
            SELECT COUNT(*) FROM {_TALK_DIALOGUE_CONTENT_TABLE} c
            WHERE c.textHash IS NULL OR c.textHash=0 OR NOT EXISTS (
                SELECT 1 FROM textMap tm WHERE tm.hash=c.textHash
            )
            """
        ).fetchone()
        stats["remaining_invalid_content"] = int(remaining[0] or 0)
        remaining_links = cursor.execute(
            f"SELECT COUNT(*) FROM ({orphan_link_query})"
        ).fetchone()
        stats["remaining_orphan_links"] = int(remaining_links[0] or 0)
        if own_cursor and commit:
            conn.commit()
        return stats
    except Exception:
        if own_cursor and commit:
            conn.rollback()
        raise
    finally:
        if own_cursor:
            cursor.close()


def importQuestBriefs(*, commit: bool = True, batch_size: int = DEFAULT_BATCH_SIZE):
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    folder = os.path.join(DATA_PATH, "BinOutput", "QuestBrief")
    if not os.path.isdir(folder):
        print("QuestBrief folder not found, skipping.")
        cursor.close()
        return

    sql = _build_quest_talk_insert_sql(upsert_step_title=True)
    files = os.listdir(folder)
    touched_quest_ids: set[int] = set()

    def _iter_rows():
        with LightweightProgress(len(files), desc="QuestBrief files", unit="files") as pbar:
            for i, fileName in enumerate(files):
                if not fileName.endswith(".json"):
                    pbar.update()
                    continue
                try:
                    obj = _load_json_dict(os.path.join(folder, fileName))
                except Exception:
                    pbar.update()
                    continue
                if obj is None:
                    pbar.update()
                    continue

                questId = extract_quest_id(obj)
                for mainQuestId, talkId, step_hash, coop_quest_id in _filter_subquest_talk_rows_by_available_dialogues(
                    cursor,
                    list(
                        iter_subquest_talk_rows(
                            obj,
                            questId,
                            normal_coop_id=QUEST_TALK_NORMAL_COOP_ID,
                        )
                    ),
                ):
                    try:
                        touched_quest_ids.add(int(mainQuestId))
                    except Exception:
                        pass
                    yield (mainQuestId, talkId, step_hash, coop_quest_id)
                pbar.update()

    executemany_batched(cursor, sql, _iter_rows(), batch_size=batch_size)
    _refresh_quest_hash_map_for_quest_ids(
        cursor,
        touched_quest_ids,
        batch_size=batch_size,
    )

    cursor.close()
    if commit:
        conn.commit()


def refreshQuestHashMapByTalkIds(
    talk_ids,
    *,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    refreshed = _refresh_quest_hash_map_for_talk_ids(
        cursor,
        talk_ids,
        batch_size=batch_size,
    )
    cursor.close()
    if commit:
        conn.commit()
    return int(refreshed or 0)


def refreshQuestHashMapByQuestIds(
    quest_ids,
    *,
    commit: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> int:
    cursor = conn.cursor()
    _ensure_quest_version_tables(cursor)
    refreshed = _refresh_quest_hash_map_for_quest_ids(
        cursor,
        quest_ids,
        batch_size=batch_size,
    )
    cursor.close()
    if commit:
        conn.commit()
    return int(refreshed or 0)


def runQuestOnly(
    *,
    prune_missing: bool = True,
    include_quests: bool = True,
    include_talks: bool = True,
    batch_size: int = DEFAULT_BATCH_SIZE,
):
    talk_rows = 0
    talk_cleanup_stats: dict[str, int] = {}
    if include_talks:
        talk_rows = importAllTalkItems(commit=True, batch_size=batch_size)
        talk_cleanup_stats = pruneInvalidTalkData(commit=True, batch_size=batch_size)

    if include_quests:
        quest_stats = importAllQuests(
            sync_delete=prune_missing,
            batch_size=batch_size,
        )
        importQuestBriefs(commit=True, batch_size=batch_size)
        hangout_stats = importAllHangouts(
            sync_delete=prune_missing,
            batch_size=batch_size,
        )
        anecdote_stats = importAllAnecdotes(
            sync_delete=prune_missing,
            batch_size=batch_size,
        )
    else:
        quest_stats = {
            "files_total": 0,
            "imported_quest_count": 0,
            "new_quest_count": 0,
            "skipped_file_count": 0,
            "skipped_file_samples": [],
            "missing_title_count": 0,
            "no_talk_count": 0,
        }
        hangout_stats = {
            "hangout_row_count": 0,
            "imported_quest_count": 0,
            "new_quest_count": 0,
            "missing_title_count": 0,
            "no_talk_count": 0,
            "missing_coop_count": 0,
        }
        anecdote_stats = {
            "anecdote_row_count": 0,
            "imported_quest_count": 0,
            "new_quest_count": 0,
            "missing_title_count": 0,
            "no_talk_count": 0,
        }

    refresh_inferred_quest_talks(commit=True)

    result = dict(quest_stats or {})
    result["hangout_row_count"] = int(hangout_stats.get("hangout_row_count", 0) or 0)
    result["hangout_imported_count"] = int(hangout_stats.get("imported_quest_count", 0) or 0)
    result["hangout_new_count"] = int(hangout_stats.get("new_quest_count", 0) or 0)
    result["anecdote_row_count"] = int(anecdote_stats.get("anecdote_row_count", 0) or 0)
    result["anecdote_imported_count"] = int(anecdote_stats.get("imported_quest_count", 0) or 0)
    result["anecdote_new_count"] = int(anecdote_stats.get("new_quest_count", 0) or 0)
    result["anecdote_mapping_miss_count"] = int(anecdote_stats.get("mapping_miss_count", 0) or 0)
    result["talk_rows_imported"] = int(talk_rows or 0)
    result["talk_cleanup"] = talk_cleanup_stats
    result["quests_processed"] = bool(include_quests)
    result["talks_processed"] = bool(include_talks)
    return result

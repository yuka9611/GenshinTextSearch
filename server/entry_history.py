"""Read the optional, commit-bound history index without opening Git at runtime."""

from contextlib import closing
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import sqlite3
import zlib

import config
from dbBuild.entity_constants import SOURCE_TYPE_GCG
from dbBuild.lang_constants import LANG_CODE_MAP
from entry_history_state import decode_state
from fts_tokenizer import search_with_punctuation, split_search_terms


KINDS = frozenset(("textmap", "readable", "subtitle", "quest", "voice", "story", "npc", "npc_dialogue", "catalog"))
LANG_NAMES = {code: name for name, code in LANG_CODE_MAP.items()}
UNAVAILABLE = {"available": False, "removedVersions": []}
VERSION_RE = re.compile(r"(\d+\.\d+)(?:\.\d+)?")
ASCII_LOWER = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
FIELD_LABELS = {
    "title": "标题", "name": "名称", "content": "正文", "description": "描述",
    "longDescription": "详细描述", "chapterName": "章节", "dialogues": "对白",
    "lines": "对白", "speaker": "说话人", "speakers": "说话人",
    "avatarName": "角色", "voicePaths": "语音", "voicePath": "语音",
    "sourceType": "来源", "readableCategory": "类别", "subCategory": "子分类",
    "fields": "关联文本", "extra": "条目详情",
}
CODE_FIELDS = frozenset(("sourceType", "readableCategory", "subCategory"))
RESULT_FIELDS = {
    "text": ("hash", "fileName", "readableId", "subtitleId", "speaker", "readableCategory"),
    "readable": ("fileName", "readableId", "readableCategory"),
    "quest": ("questId", "chapterName", "sourceType", "sourceTypeLabel"),
    "voice": ("avatarId", "avatarName"),
    "story": ("avatarId", "avatarName"),
    "npc": ("npcId", "name"),
    "npc_dialogue": ("talkId", "coopQuestId", "dialogueIdFallback", "firstDialogueId", "lineCount"),
    "catalog": ("sourceTypeCode", "entityId", "subCategory", "sourceTypeLabel", "subCategoryLabel"),
}
SEARCH_FIELDS = {
    "textmap": ("content",), "readable": ("title", "fileName", "content"),
    "subtitle": ("content",), "quest": ("title", "chapterName", "description", "longDescription", "content", "dialogues", "fields"),
    "voice": ("title", "voiceTitle", "content"), "story": ("title", "storyTitle", "content"),
    "npc": ("name", "title"), "npc_dialogue": ("lines", "previewLines"), "catalog": ("title", "content", "fields"),
}
SEARCH_IDS = {"textmap": "hash", "readable": "readableId", "quest": "questId", "catalog": "entityId"}
QIANXING_TYPES = {"costume", "suit", "qianxing_emoji", "qianxing_pose", "qianxing_effect", "qianxing_hall"}
LOOKUP_FIELDS = {
    "readable": ("fileName",), "quest": ("questId",), "catalog": ("sourceTypeCode", "entityId"),
    "npc_dialogue": ("talkId", "coopQuestId", "dialogueIdFallback"),
}


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def version_tag(value):
    value = str(value or "").strip()
    matches = VERSION_RE.findall(value)
    return matches[-1] if matches else value


def _readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


@dataclass(frozen=True)
class Selection:
    status: str
    version: str

    @classmethod
    def from_payload(cls, payload):
        status = payload.get("entryStatus")
        version = version_tag(payload.get("removedVersion"))
        if version:
            return cls("removed", version)
        return cls(status if status in ("current", "removed", "all") else "current", "")

    @property
    def include_removed(self):
        return self.status != "current"


def open_index():
    path = Path(os.environ.get("GTS_ENTRY_HISTORY_DB") or config.get_db_path().with_name("entry_history.db"))
    if not path.is_file():
        return None
    connection = None
    try:
        connection = _readonly(path)
        connection.row_factory = sqlite3.Row
        meta = dict(connection.execute("SELECT key, value FROM entry_history_meta"))
        with closing(_readonly(config.get_db_path())) as runtime:
            commit = runtime.execute("SELECT v FROM app_meta WHERE k='db_current_commit'").fetchone()
        if (
            meta.get("schema_version") == "1"
            and commit and commit[0] == meta.get("target_commit")
            and json.loads(meta.get("covered_versions", "[]"))
        ):
            return HistoryIndex(connection, meta)
    except (OSError, sqlite3.Error, ValueError):
        pass
    if connection is not None:
        connection.close()
    return None


def _tokens_match(value, terms):
    if isinstance(value, (tuple, list)):
        return any(_tokens_match(part, terms) for part in value)
    if isinstance(value, dict):
        return any(_tokens_match(part, terms) for part in value.values())
    if value is None:
        return False
    value = str(value).translate(ASCII_LOWER)
    return all(term in value for term in terms)


def _terms(value):
    return [term.translate(ASCII_LOWER) for term in split_search_terms(value)]


def _lookup_keys(scope, row, lang, owner):
    if scope == "text":
        if row.get("isReadable"):
            return [("readable", [row.get("fileName")])]
        if row.get("isSubtitle"):
            times = (row.get("startTime"), row.get("endTime"))
            if None not in times:
                key = f"{row['fileName']}|{lang}|{times[0]:.3f}|{times[1]:.3f}"
                return [("subtitle", [key])]
            return []
        return [("textmap", [row.get("hash")])]
    if scope == "npc":
        return [("npc", [npc_id]) for npc_id in row.get("npcIds", ())]
    if scope in ("story", "voice"):
        return [(scope, [row.get("avatarId", owner), row.get("hash")])]
    return [(scope, [row.get(field) for field in LOOKUP_FIELDS[scope]])]


def _matches_state(kind, state, terms, number, speakers, payload):
    if terms:
        id_field = SEARCH_IDS.get(kind)
        if not ((number is not None and id_field and str(state.get(id_field)) == str(number)) or
                any(_tokens_match(state.get(field), terms) for field in SEARCH_FIELDS[kind])):
            return False

    if kind in ("voice", "story"):
        avatar_ids = payload.get("avatarIds")
        if avatar_ids is not None and str(state.get("avatarId")) not in set(map(str, avatar_ids)):
            return False
    if kind == "npc_dialogue":
        ids = payload.get("npcIds") or [payload.get("npcId")]
        if not set(map(str, ids)).intersection(map(str, state.get("npcIds", []))):
            return False
    if kind == "catalog":
        for name in ("sourceTypeCode", "subCategory"):
            value = payload.get(name)
            candidate = state.get(name, state.get("sub_category") if name == "subCategory" else None)
            if value not in (None, "") and str(value) != str(candidate):
                return False
    if kind == "quest" and payload.get("questSourceType"):
        if str(payload["questSourceType"]).upper() != str(state.get("sourceType", "")).upper():
            return False
    if kind == "readable" and payload.get("readableCategory"):
        if str(payload["readableCategory"]).upper() != str(state.get("readableCategory", "")).upper():
            return False
    if speakers and not _tokens_match(state.get("speakers") or state.get("speaker"), speakers):
        return False
    if "sourceType" in payload and payload.get("sourceType"):
        source = str(state.get("sourceType") or (kind if kind != "textmap" else "unknown")).lower()
        known_sources = {str(value).lower() for value in state.get("sourceTypes", ())}
        known_sources.add(source)
        requested = str(payload["sourceType"]).lower()
        if requested == "textmap":
            source_matches = kind == "textmap"
        elif requested == "costume":
            source_matches = bool(known_sources & QIANXING_TYPES)
        else:
            source_matches = requested in known_sources
        if not source_matches:
            return False
    voice = payload.get("voiceFilter")
    if voice in ("with", "without"):
        has_voice = state.get("hasVoice", bool(state.get("voicePaths") or state.get("voicePath")))
        if has_voice != (voice == "with"):
            return False
    return True


def _number_keyword(keyword):
    term = str(keyword or "").strip()
    try:
        return int(term, 16 if term.lower().lstrip("+-").startswith("0x") else 10)
    except ValueError:
        return None


class HistoryIndex:
    def __init__(self, connection, meta):
        self.connection = connection
        self.meta = meta

    def close(self):
        self.connection.close()

    def info(self):
        versions = json.loads(self.meta["covered_versions"])
        removed = self.connection.execute(
            "SELECT removed_version, MAX(version_order) FROM entry_history_latest "
            "WHERE removed_version IS NOT NULL GROUP BY removed_version ORDER BY MAX(version_order) DESC"
        )
        return {
            "available": True, "removedVersions": [row[0] for row in removed],
            "firstVersion": versions[0], "lastVersion": versions[-1],
            "languages": json.loads(self.meta.get("languages", "[]")),
            "coverageGaps": json.loads(self.meta.get("coverage_gaps", "[]")),
        }

    def decorate(self, scope, rows, lang, *, owner=None):
        keys_per_row = [_lookup_keys(scope, row, lang, owner) for row in rows]
        keys = {(kind, compact(key)) for keys in keys_per_row for kind, key in keys}
        if not keys:
            return rows
        histories = self.connection.execute(
            "SELECT latest.kind, lookup_key, entry_key, removed_version FROM json_each(?) AS required "
            "JOIN entry_history_latest AS latest ON latest.kind=json_extract(required.value, '$[0]') "
            "AND latest.lookup_key=json_extract(required.value, '$[1]') AND latest.lang=? "
            "ORDER BY latest.removed_version IS NOT NULL, latest.version_order DESC, latest.entry_key",
            (compact(sorted(keys)), lang),
        )
        matches = {}
        for kind, lookup, key, removed in histories:
            matches.setdefault((kind, lookup), (key, removed))
        results = []
        for row, lookup_keys in zip(rows, keys_per_row):
            candidates = [(kind, matches.get((kind, compact(key)))) for kind, key in lookup_keys]
            history = next(((kind, match[0]) for kind, match in candidates if match and not match[1]), None)
            if history:
                results.append({**row, "entryHistoryId": compact([*history, lang]), "entryStatus": "current"})
            elif not candidates or not all(match and match[1] for _, match in candidates):
                results.append(row)
        return results

    def removed(self, scope, kinds, lang, selection, keyword, payload, *, offset=0, limit=0, count=True):
        params = [lang, *kinds]
        where = ["lang=?", f"kind IN ({','.join('?' for _ in kinds)})", "removed_version IS NOT NULL"]
        if selection.version:
            where.append("removed_version=?")
            params.append(selection.version)
        created = version_tag(payload.get("createdVersion") or payload.get("npcCreatedVersion") or payload.get("dialogueCreatedVersion"))
        updated = version_tag(payload.get("updatedVersion") or payload.get("npcUpdatedVersion") or payload.get("dialogueUpdatedVersion"))
        if created:
            where.append("created_version=?")
            params.append(created)
        if updated:
            where.append("updated_version=? AND COALESCE(created_version, '') <> updated_version")
            params.append(updated)

        terms = _terms(keyword)
        speakers = _terms(payload.get("speaker") or payload.get("speakerKeyword"))
        number = _number_keyword(keyword)
        state_filters = (
            "sourceTypeCode", "subCategory", "sourceType", "questSourceType", "readableCategory",
        )
        if (terms or speakers or payload.get("voiceFilter") in ("with", "without")
                or (set(kinds) & {"voice", "story"} and payload.get("avatarIds") is not None)
                or "npc_dialogue" in kinds or any(payload.get(field) not in (None, "") for field in state_filters)):
            def matches(kind, raw):
                return _matches_state(kind, decode_state(raw), terms, number, speakers, payload)

            self.connection.create_function("gts_history_match", 2, matches, deterministic=True)
            where.append("gts_history_match(kind, state_json)")
        condition = " AND ".join(where)
        total = 0
        if count:
            total = self.connection.execute(
                f"SELECT count(*) FROM entry_history_latest WHERE {condition}", params
            ).fetchone()[0]
        if limit <= 0 or (count and offset >= total):
            return [], total
        rows = self.connection.execute(
            f"SELECT * FROM entry_history_latest WHERE {condition} "
            "ORDER BY version_order DESC, kind, entry_key LIMIT ? OFFSET ?", (*params, limit, offset)
        )
        return [self._archive_row(scope, row, lang) for row in rows], total

    def _archive_row(self, scope, row, lang, *, include_state=False):
        kind = row["kind"]
        state = decode_state(row["state_json"])
        title = state.get("title") or state.get("name") or state.get("fileName") or ""
        fields = dict(state) if include_state else {field: state[field] for field in RESULT_FIELDS[scope] if field in state}
        fields.update({
            "title": title, "entryHistoryId": compact([kind, row["entry_key"], lang]),
            "entryStatus": "removed", "removedVersion": row["removed_version"],
            "createdVersion": row["created_version"], "updatedVersion": row["updated_version"],
        })
        if scope in ("text", "voice", "story"):
            content = state.get("content")
            fields["translates"] = {str(lang): content} if content is not None else {}
            fields.update(origin=state.get("origin") or title or "其他文本", disableDetail=True,
                          voicePaths=[], availableVoiceLangs=[])
            if kind == "readable":
                fields.update(isReadable=True, hash=zlib.crc32(state.get("fileName", "").encode()))
            elif kind == "subtitle":
                fields.update(isSubtitle=True, hash=zlib.crc32(row["lookup_key"].encode()))
            elif kind in ("voice", "story"):
                fields.update(viewAsTextHash=True, hash=state.get("contextHash") or state.get("voiceFileTextTextMapHash"))
                fields[f"{kind}Title"] = title
                if state.get("avatarName") and not state.get("origin"):
                    fields["origin"] = f'{state["avatarName"]} · {title}'
        elif scope == "npc":
            fields["name"] = state.get("name") or title
            fields["npcIds"] = state.get("npcIds") or [state.get("npcId")]
        elif scope == "npc_dialogue":
            lines = state.get("previewLines") or state.get("lines", [])[:3]
            previews = []
            for line in lines:
                if isinstance(line, dict):
                    line = "：".join(str(line[field]) for field in ("speaker", "content") if line.get(field))
                if line:
                    previews.append(str(line)[:96])
            fields.update(groupKey=row["lookup_key"], previewLines=previews,
                          lineCount=state.get("lineCount", len(state.get("lines", []))))
        elif scope in ("readable", "quest"):
            summary = state.get("contentPreview") or state.get("description") or state.get("content")
            if isinstance(summary, str):
                fields["contentPreview"] = summary[:180]
        elif scope == "catalog":
            from dbBuild.entity_constants import SOURCE_TYPE_LABELS, SUB_CATEGORY_LABELS

            fields.setdefault("sourceTypeLabel", SOURCE_TYPE_LABELS.get(state.get("sourceTypeCode"), ""))
            sub_category = state.get("subCategory", state.get("sub_category"))
            fields.setdefault("subCategoryLabel", SUB_CATEGORY_LABELS.get(sub_category, ""))
        return fields

    def detail(self, history_id, lang, page, page_size):
        try:
            kind, key, original_lang = json.loads(history_id)
            if kind not in KINDS or not isinstance(key, str) or not isinstance(original_lang, int):
                return None
        except (ValueError, TypeError):
            return None
        row = self.connection.execute(
            "SELECT * FROM entry_history_latest WHERE kind=? AND entry_key=? AND lang=?",
            (kind, key, original_lang),
        ).fetchone()
        if row is None:
            return None
        if lang and lang != original_lang:
            alternate = self.connection.execute(
                "SELECT * FROM entry_history_latest WHERE kind=? AND lookup_key=? AND lang=? "
                "ORDER BY version_order DESC, entry_key LIMIT 1", (kind, row["lookup_key"], lang)
            ).fetchone()
            if alternate is not None:
                row = alternate
        query_key = (kind, row["entry_key"], row["lang"])
        events = self.connection.execute(
            "SELECT version_tag, event_type, state_json FROM entry_history "
            "WHERE kind=? AND entry_key=? AND lang=? AND event_type <> 'created' "
            "ORDER BY version_order DESC LIMIT ? OFFSET ?", (*query_key, page_size, (page - 1) * page_size)
        )
        total = self.connection.execute(
            "SELECT COUNT(*) FROM entry_history WHERE kind=? AND entry_key=? AND lang=? AND event_type <> 'created'", query_key
        ).fetchone()[0]
        versions = json.loads(self.meta["covered_versions"])
        gaps = self._gap_versions(kind, row["lookup_key"], row["lang"])
        latest = self._archive_row(kind, row, row["lang"], include_state=True)
        latest.update(entryStatus="removed" if row["removed_version"] else "current",
                      coverageIncomplete=bool(gaps))
        return {
            "events": [_event(version, event_type, decode_state(raw)) for version, event_type, raw in events],
            "page": page, "pageSize": page_size, "total": total,
            "firstVersion": versions[0], "lastVersion": versions[-1],
            "coverageGaps": gaps,
            "latest": latest,
        }

    def _gap_versions(self, kind, lookup_key, lang):
        """Versions whose missing sources can affect this entry; the index lists gaps of every kind and language."""
        versions = []
        for gap in json.loads(self.meta.get("coverage_gaps", "[]")):
            version, scope, *rest = gap.split(":")
            if scope in ("textmap", "references"):
                relevant = bool(rest) and rest[0] == LANG_NAMES.get(lang) and kind not in ("readable", "subtitle")
            elif scope == "catalog" and "GCG" in gap:
                relevant = kind == "catalog" and json.loads(lookup_key)[0] == SOURCE_TYPE_GCG
            elif scope in KINDS:
                relevant = scope == kind
            else:
                relevant = True
            if relevant and version not in versions:
                versions.append(version)
        return versions


def _shown_change(field, before, after):
    empty = (None, "", [])
    if before == after or (before in empty and after in empty):
        return False
    # Classification codes say nothing by themselves when an entry appears or disappears.
    return field not in CODE_FIELDS or (before not in empty and after not in empty)


def _event(version, event_type, state):
    before = state.get("before") or {}
    after = state.get("after") or {}
    display = dict(FIELD_LABELS)
    if before.get("lines") or after.get("lines"):
        display.pop("dialogues")
        display.pop("fields")
    if (before.get("name") or after.get("name")) and all(item.get("name") == item.get("title") for item in (before, after)):
        display.pop("title")
    if before.get("voicePaths") or after.get("voicePaths"):
        display.pop("voicePath")
    changes = [
        {"field": label, "before": before.get(field), "after": after.get(field)}
        for field, label in display.items() if _shown_change(field, before.get(field), after.get(field))
    ]
    return {"version": version, "kind": event_type, "changes": changes}


def search_lists(index, selection, lang, keyword, payload, scopes, active, *, limit=1200, owner=None):
    if not index:
        return active(keyword)

    def search(term):
        current = active(term) if selection.status != "removed" else {}
        result = dict(current)
        for field, kind in scopes.items():
            rows = index.decorate(kind, current.get(field, []), lang, owner=owner)
            if selection.include_removed:
                removed, _ = index.removed(kind, (kind,), lang, selection, term, payload, limit=limit, count=False)
                rows.extend(removed)
            result[field] = rows
        return result

    return search_with_punctuation(keyword, search, lambda result: any(result[key] for key in scopes))


def search_page(index, selection, scope, kinds, lang, keyword, payload, page, page_size, active):
    if not index:
        return active(keyword)

    def search(term):
        rows, current_total = active(term) if selection.status != "removed" else ([], 0)
        offset = (max(1, page) - 1) * page_size
        current = index.decorate(scope, rows if offset < current_total else [], lang)
        if not selection.include_removed:
            return current, current_total - (len(rows) - len(current) if offset < current_total else 0)
        archived, removed_total = index.removed(
            scope, kinds, lang, selection, term, payload,
            limit=max(0, page_size - len(current)), offset=max(0, offset - current_total),
        )
        return [*current, *archived], current_total + removed_total

    return search_with_punctuation(keyword, search, lambda result: result[1] > 0)

"""Build an offline, version-tagged index for changed and removed entries.

Run from the repository root with ``python server/dbBuild/build_entry_history.py``.
The game-data checkout and the application database are read-only inputs. The
index is built beside ``server/data.db`` and atomically replaces its predecessor
after every snapshot has been processed successfully. An exact snapshot/commit
match reuses the existing index. When only later versions were added, or the
newest version moved to another commit, a copy of the index is extended; any
other difference rebuilds it from scratch.

Work in progress lives in ``.<output name>.partial.tmp`` beside the output and
is committed after each version. Running the same command again after an
interruption continues with the next unfinished version. Bump
``BUILDER_VERSION`` (or pass ``--restart``) when a code change alters the
recorded entries, so that a checkpoint never mixes two formats.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import closing
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
from typing import Any, Iterable


DBBUILD_DIR = Path(__file__).resolve().parent
SERVER_DIR = DBBUILD_DIR.parent
PROJECT_ROOT = SERVER_DIR.parent
if str(DBBUILD_DIR) not in sys.path:
    sys.path.insert(0, str(DBBUILD_DIR))
if str(SERVER_DIR) not in sys.path:
    sys.path.insert(0, str(SERVER_DIR))

from lang_constants import LANG_CODE_MAP
from localization_utils import get_localization_id
from textmap_name_utils import _parse_textmap_file_details
from entry_history_state import decode_state, encode_state, removed_versions


SCHEMA_VERSION = "1"
BUILDER_VERSION = "5"
LANG_NAME_BY_CODE = {value: key for key, value in LANG_CODE_MAP.items()}
ENTRY_PATHS = (
    "TextMap", "Readable", "Subtitle", "ExcelBinOutput/NpcExcelConfigData.json",
    "BinOutput/Quest", "BinOutput/Talk", "BinOutput/Voice/Items",
    "ExcelBinOutput/AnecdoteExcelConfigData.json",
    "ExcelBinOutput/MainCoopExcelConfigData.json",
    "ExcelBinOutput/FettersExcelConfigData.json",
    "ExcelBinOutput/FetterStoryExcelConfigData.json",
    "ExcelBinOutput/DocumentExcelConfigData.json",
    "ExcelBinOutput/LocalizationExcelConfigData.json",
    "ExcelBinOutput/MaterialExcelConfigData.json",
    "ExcelBinOutput/HomeWorldFurnitureExcelConfigData.json",
    "ExcelBinOutput/BeyondCostumeExcelConfigData.json",
    "ExcelBinOutput/BeyondCostumeSuitExcelConfigData.json",
    "ExcelBinOutput/BeyondEmojiExcelConfigData.json",
    "ExcelBinOutput/BeyondPoseExcelConfigData.json",
    "ExcelBinOutput/BeyondTransferEffectExcelConfigData.json",
    "ExcelBinOutput/BeyondHallExcelConfigData.json",
    "ExcelBinOutput/BeyondHallFacilityExcelConfigData.json",
    "ExcelBinOutput/AvatarExcelConfigData.json",
    "ExcelBinOutput/AvatarSkillDepotExcelConfigData.json",
    "ExcelBinOutput/AvatarSkillExcelConfigData.json",
    "ExcelBinOutput/AvatarCostumeExcelConfigData.json",
    "ExcelBinOutput/WeaponExcelConfigData.json",
    "ExcelBinOutput/TpsWeaponExcelConfigData.json",
    "ExcelBinOutput/TpsWeaponAccessoryExcelConfigData.json",
    "ExcelBinOutput/ReliquaryExcelConfigData.json",
    "ExcelBinOutput/AnimalCodexExcelConfigData.json",
    "ExcelBinOutput/AnimalDescribeExcelConfigData.json",
    "ExcelBinOutput/MonsterDescribeExcelConfigData.json",
    "ExcelBinOutput/AchievementExcelConfigData.json",
    "ExcelBinOutput/ViewCodexExcelConfigData.json",
    "ExcelBinOutput/DungeonExcelConfigData.json",
    "ExcelBinOutput/MaterialCodexExcelConfigData.json",
    "ExcelBinOutput/LoadingTipsExcelConfigData.json",
    "ExcelBinOutput/GCGCardExcelConfigData.json",
    "ExcelBinOutput/GCGCharExcelConfigData.json",
    "ExcelBinOutput/GCGSkillExcelConfigData.json",
    "ExcelBinOutput/GCGKeywordExcelConfigData.json",
    "ExcelBinOutput/GCGElementExcelConfigData.json",
    "ExcelBinOutput/WorldAreaConfigData.json",
    "ExcelBinOutput/MapTagDataConfigData.json",
    "ExcelBinOutput/MapCrossSceneConfigData.json",
    "ExcelBinOutput/MapLayerFloorExcelConfigData.json",
    "ExcelBinOutput/CityConfigData.json",
    "ExcelBinOutput/ManualTextMapConfigData.json",
)
CAPITALIZED_ID_RE = re.compile(rb'"Id"\s*:')
INTEGER_RE = re.compile(rb"\d+")
VERSION_RE = re.compile(r"(\d+\.\d+(?:\.\d+)?)")


DDL = """
CREATE TABLE entry_history (
    kind TEXT NOT NULL,
    entry_key TEXT NOT NULL,
    lang INTEGER NOT NULL DEFAULT 0,
    version_tag TEXT NOT NULL,
    version_order INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    state_json TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    PRIMARY KEY(kind, entry_key, lang, version_tag)
);
CREATE INDEX entry_history_lookup ON entry_history(kind, entry_key, lang, version_order DESC);
CREATE TABLE entry_history_latest (
    kind TEXT NOT NULL,
    entry_key TEXT NOT NULL,
    lang INTEGER NOT NULL DEFAULT 0,
    lookup_key TEXT NOT NULL,
    created_version TEXT,
    updated_version TEXT,
    removed_version TEXT,
    version_order INTEGER NOT NULL,
    state_json TEXT NOT NULL,
    PRIMARY KEY(kind, entry_key, lang)
);
CREATE INDEX entry_history_latest_lookup ON entry_history_latest(kind, lang, lookup_key);
CREATE INDEX entry_history_latest_removed ON entry_history_latest(kind, lang, removed_version, version_order DESC);
CREATE TABLE entry_history_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE entry_history_changed_text (
    lang INTEGER NOT NULL,
    text_hash INTEGER NOT NULL,
    before_json,
    after_json,
    PRIMARY KEY(lang, text_hash)
) WITHOUT ROWID;
"""
# Rows as they were before the newest version, so a hotfix can redo that version.
UNDO_TABLES = {"entry_history": "entry_history_undo", "entry_history_latest": "entry_history_latest_undo"}


def _compact(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value, 0) if isinstance(value, str) else int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _run_git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo), *args], text=True, encoding="utf-8", errors="replace"
    ).strip()


class GitObjectReader:
    def __init__(self, repo: Path):
        self.process = subprocess.Popen(
            ["git", "-c", "core.deltaBaseCacheLimit=192m", "-C", str(repo), "cat-file", "--batch"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def read(self, commit: str, path: str) -> bytes | None:
        if self.process.stdin is None or self.process.stdout is None:
            raise RuntimeError("Git object reader is closed")
        self.process.stdin.write(f"{commit}:{path}\n".encode("utf-8"))
        self.process.stdin.flush()
        header = self.process.stdout.readline()
        if not header:
            raise RuntimeError("Git cat-file stopped before returning an object")
        if header.rstrip().endswith(b" missing"):
            return None
        parts = header.rstrip().split()
        if len(parts) != 3:
            raise RuntimeError(f"Unexpected git cat-file header {header!r}")
        size = int(parts[2])
        content = self.process.stdout.read(size)
        separator = self.process.stdout.read(1)
        if len(content) != size or separator != b"\n":
            raise RuntimeError("Git cat-file returned a truncated object")
        return content

    def close(self) -> None:
        if self.process.stdin:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.terminate()
            self.process.wait(timeout=5)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


def _iter_blobs(repo: Path, blobs: list[str]) -> Iterable[tuple[str, bytes]]:
    """Stream many objects through one git process without a round trip per object."""
    process = subprocess.Popen(
        ["git", "-c", "core.deltaBaseCacheLimit=192m", "-C", str(repo), "cat-file", "--batch", "--buffer"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    )

    def request():
        try:
            with process.stdin as stream:
                stream.write("".join(f"{blob}\n" for blob in blobs).encode())
        except BrokenPipeError:
            pass  # The reading side reports the missing objects.

    writer = threading.Thread(target=request, daemon=True)
    writer.start()
    try:
        for blob in blobs:
            header = process.stdout.readline().split()
            if len(header) != 3:
                raise RuntimeError(f"Git cat-file could not read object {blob}")
            size = int(header[2])
            raw = process.stdout.read(size + 1)
            if len(raw) != size + 1:
                raise RuntimeError(f"Git cat-file returned a truncated object {blob}")
            yield blob, raw[:-1]
    finally:
        process.stdout.close()
        process.kill()
        process.wait()
        writer.join()


def _read_json(repo: Path, commit: str, path: str, reader: GitObjectReader | None = None) -> Any:
    try:
        raw = reader.read(commit, path) if reader else subprocess.check_output(
            ["git", "-C", str(repo), "show", f"{commit}:{path}"]
        )
    except subprocess.CalledProcessError:
        return None
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return None


def _read_text(repo: Path, commit: str, path: str, reader: GitObjectReader | None = None) -> str | None:
    try:
        raw = reader.read(commit, path) if reader else subprocess.check_output(
            ["git", "-C", str(repo), "show", f"{commit}:{path}"]
        )
        return raw.decode("utf-8", errors="replace") if raw is not None else None
    except subprocess.CalledProcessError:
        return None


def _version_snapshots(repo: Path, target_commit: str) -> list[tuple[str, str]]:
    """Select one canonical commit for each release tag, without DB writes."""
    from versioning import normalize_version_label
    from history_backfill import (
        _build_snapshot_specs_from_commit_rows,
        _get_snapshot_source_rows,
    )

    by_tag: dict[str, tuple[str, str]] = {}
    for rows in _get_snapshot_source_rows(str(repo), target_commit):
        _commit_to_tag, specs = _build_snapshot_specs_from_commit_rows(rows)
        for tag, _label, sha, _sort in specs:
            by_tag[tag] = (sha, normalize_version_label(tag) or tag)
    ordered = sorted(
        ((tag, sha, label) for tag, (sha, label) in by_tag.items()),
        key=lambda item: (tuple(int(part) for part in item[0].split(".")), item[0]),
    )
    result = [(tag, sha) for tag, sha, _label in ordered]
    if not result or result[-1][1] != target_commit:
        target_title = _run_git(repo, "show", "-s", "--format=%s", target_commit)
        tag = normalize_version_label(target_title)
        if tag:
            result = [(item_tag, sha) for item_tag, sha in result if item_tag != tag]
            result.append((tag, target_commit))
            result.sort(key=lambda item: (tuple(int(part) for part in item[0].split(".")), item[0]))
    return result


def _path_changes(repo: Path, previous: str | None, current: str) -> list[tuple[str, str | None, str | None]]:
    if previous is None:
        return []
    fields = iter(_run_git(repo, "diff", "--name-status", "-z", "--find-renames=100%", previous, current,
                           "--", *ENTRY_PATHS).rstrip("\0").split("\0"))
    result = []
    for action in fields:
        if not action:
            continue
        path = next(fields)
        if action.startswith("R"):
            result.append((action, path, next(fields)))
        else:
            result.append((action, path if action != "A" else None, path if action != "D" else None))
    return result


def _is_base_textmap(path: str) -> str | None:
    """Language of a TextMap file. Since 6.5 a second ``Medium`` file holds part of the texts."""
    if not path.startswith("TextMap/"):
        return None
    parsed = _parse_textmap_file_details(path.rsplit("/", 1)[-1])
    if parsed is None:
        return None
    return parsed[0].removeprefix("TextMap").removesuffix(".json")


def _without_hashes(value: Any) -> Any:
    """Drop text hashes: a renumbered hash with the same text is not a change."""
    if isinstance(value, dict):
        return {key: _without_hashes(item) for key, item in value.items() if "hash" not in key.lower()}
    if isinstance(value, list):
        return [_without_hashes(item) for item in value]
    return value


_TEXT_FIELDS = ("title", "name", "content", "description", "fields", "lines")
# Data some releases do not publish; one missing side is not a change of the entry.
_OPTIONAL_FIELDS = (
    "title", "storyTitle", "voiceTitle", "name", "description", "longDescription",
    "avatarName", "voicePaths", "voicePath", "readableId",
)
_QUEST_DIALOGUE_FIELDS = ("dialogues", "lines", "speakers", "speakerLabels", "speakerNames", "npcIds", "talkIds")


def _is_blank(kind: str, state: dict[str, Any]) -> bool:
    """An entry without any text is invisible to users, like one that does not exist."""
    if kind in ("voice", "story", "subtitle"):
        return not state.get("content")
    return not any(state.get(field) for field in _TEXT_FIELDS)


def _align_states(kind: str, before: dict[str, Any] | None, after: dict[str, Any] | None):
    """Remove differences that come from how a release stores an entry, not from its text."""
    before, after = (None if state is None or _is_blank(kind, state) else dict(state) for state in (before, after))
    if before is None or after is None:
        return before, after

    def fill(fields):
        for field in fields:
            if bool(before.get(field)) != bool(after.get(field)):
                source, target = (before, after) if before.get(field) else (after, before)
                target[field] = source[field]

    fill(_OPTIONAL_FIELDS)
    if kind == "quest":
        if bool(before.get("dialogues")) != bool(after.get("dialogues")):
            source, target = (before, after) if before.get("dialogues") else (after, before)
            target.update((field, source[field]) for field in _QUEST_DIALOGUE_FIELDS if field in source)
        for state in (before, after):
            state["content"] = state.get("description") or "\n".join(state.get("lines") or ())
        # "fields" repeats these texts, so a side that lacked them lacks them there too.
        shown = [{state.get(field) for field in ("title", "description", "longDescription", "chapterName")}
                 | set(state.get("lines") or ()) for state in (before, after)]
        fields = [set(state.get("fields") or ()) for state in (before, after)]
        if "fields" in after and fields[0] ^ fields[1] <= shown[0] & shown[1]:
            before["fields"] = after.get("fields")
    elif kind == "catalog":
        # Labels and order follow the field names, which change between releases.
        before["extra"] = after.get("extra")
        texts = [{state.get("title"), *(state.get("fields") or ())} - {None, ""} for state in (before, after)]
        if texts[0] == texts[1]:
            before.update((field, after.get(field)) for field in ("title", "fields"))
    if kind in ("quest", "npc_dialogue"):
        # Both lists are sorted by text hash, and 6.5 and 6.7 renumbered many texts.
        for field in ("fields", "speakerNames"):
            if field in after and sorted(before.get(field) or ()) == sorted(after.get(field) or ()):
                before[field] = after.get(field)
    return before, after


def _json_hash_refs(value: Any) -> set[int]:
    refs: set[int] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if str(key) in {"textHashes", "speakerHashes"} and isinstance(item, list):
                for raw_hash in item:
                    try:
                        parsed = int(raw_hash, 0) if isinstance(raw_hash, str) else int(raw_hash)
                        if parsed:
                            refs.add(parsed)
                    except (TypeError, ValueError):
                        continue
            if "hash" in str(key).lower() and isinstance(item, (str, int)):
                try:
                    parsed = int(item, 0) if isinstance(item, str) else int(item)
                    if parsed:
                        refs.add(parsed)
                except (TypeError, ValueError):
                    pass
            refs.update(_json_hash_refs(item))
    elif isinstance(value, list):
        for item in value:
            refs.update(_json_hash_refs(item))
    return refs


def _entry_rows_for_source(
    kind: str,
    raw_state: dict[str, Any],
    languages: Iterable[int],
    text_lookup,
) -> dict[int, tuple[str, dict[str, Any]]]:
    """Expand one stable source record into the localized query state."""
    result = {}
    target_languages = list(languages)
    available_languages = set(target_languages)
    state_lang = raw_state.get("sourceLang")
    lang_name = raw_state.get("langName")
    if kind == "readable" and state_lang:
        lang_id = int(state_lang)
        target_languages = [lang_id] if lang_id in available_languages else []
    elif kind == "subtitle" and lang_name:
        lang_id = LANG_CODE_MAP.get(str(lang_name).upper())
        target_languages = [lang_id] if lang_id in available_languages else []
    for lang in target_languages:
        state = dict(raw_state)
        title_hash = state.get("titleHash") or state.get("nameTextMapHash")
        content_hash = state.get("contextHash") or state.get("voiceFileTextTextMapHash")
        if title_hash:
            state["title"] = text_lookup(lang, int(title_hash)) or state.get("title") or ""
        if content_hash:
            state["content"] = text_lookup(lang, int(content_hash)) or state.get("content") or ""
        if state.get("descriptionHash"):
            state["description"] = text_lookup(lang, int(state["descriptionHash"])) or ""
        if state.get("longDescriptionHash"):
            state["longDescription"] = text_lookup(lang, int(state["longDescriptionHash"])) or ""
        if kind == "story":
            state["storyTitle"] = state.get("title") or ""
        if kind == "voice":
            state["voiceTitle"] = state.get("title") or ""
        if state.get("textHashes"):
            contents = [text_lookup(lang, int(value)) for value in state["textHashes"] if value]
            state["fields"] = [value for value in contents if value]
            if kind == "npc_dialogue":
                state["lines"] = state["fields"]
                state["previewLines"] = state["lines"][:3]
        if state.get("speakerHashes"):
            names = [
                text_lookup(lang, int(value)) or ""
                for value in state["speakerHashes"] if value
            ]
            state["speakerNames"] = [name for name in names if name]
            state["speakers"] = sorted(set(
                [*state.get("speakerLabels", []), *state["speakerNames"]]
            ))
        if kind in {"quest", "npc_dialogue"} and state.get("dialogues"):
            localized_dialogues = []
            for raw_line in state["dialogues"]:
                line = dict(raw_line)
                text_hash = _int_or_none(line.get("textHash"))
                speaker_hash = _int_or_none(line.get("speakerHash"))
                line["content"] = text_lookup(lang, text_hash) or "" if text_hash else ""
                if speaker_hash:
                    line["speaker"] = text_lookup(lang, speaker_hash) or ""
                localized_dialogues.append(line)
            state["dialogues"] = localized_dialogues
            state["lines"] = [line["content"] for line in localized_dialogues if line.get("content")]
            if kind == "npc_dialogue":
                state["previewLines"] = state["lines"][:3]
            elif not state.get("content"):
                state["content"] = state.get("description") or "\n".join(state["lines"])
        if kind == "textmap":
            lookup = [state.get("hash")]
        elif kind == "readable":
            lookup = [state.get("fileName")]
            state["content"] = state.get("content") or ""
        elif kind == "subtitle":
            lookup = [state.get("subtitleKey")]
        elif kind == "quest":
            lookup = [state.get("questId")]
        elif kind in ("voice", "story"):
            lookup = [state.get("avatarId"), state.get("contextHash") or state.get("voiceFileTextTextMapHash")]
        elif kind == "npc":
            lookup = [state.get("npcId")]
        elif kind == "npc_dialogue":
            lookup = [state.get("talkId"), state.get("coopQuestId"), state.get("dialogueIdFallback")]
        elif kind == "catalog":
            lookup = [state.get("sourceTypeCode"), state.get("entityId")]
        else:
            continue
        if lookup[0] is None or (kind == "catalog" and lookup[1] is None):
            continue
        state.setdefault("sourceType", kind)
        state["lang"] = int(lang)
        result[int(lang)] = (_compact(lookup), state)
    return result


def _build_identity(target_commit: str, snapshots: list[tuple[str, str]], languages: list[int]) -> dict[str, Any]:
    """Inputs that must be unchanged for a checkpoint to be continued."""
    return {
        "schema_version": SCHEMA_VERSION,
        "builder_version": BUILDER_VERSION,
        "target_commit": target_commit,
        "snapshots": [list(snapshot) for snapshot in snapshots],
        "languages": languages,
    }


class EntryHistoryBuilder:
    def __init__(
        self, repo: Path, target_commit: str, database: Path, output: Path,
        snapshots: list[tuple[str, str]] | None = None,
    ):
        self.repo = repo
        self.target_commit = target_commit
        self.database = database
        self.output = output
        self.snapshots = snapshots
        self._capitalized_commits = {
            commit for tag, commit in snapshots
            if (match := re.match(r"(\d+)\.(\d+)", tag)) and tuple(map(int, match.groups())) < (2, 6)
        }
        self._swapped_quest_commits = {commit for tag, commit in snapshots if tag in ("5.0", "5.2")}
        self.languages = self._load_languages()
        self.db = sqlite3.connect(output.resolve().as_uri() + "?mode=rwc", uri=True)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA cache_size=-262144")
        self.db.execute("PRAGMA mmap_size=536870912")
        self.db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        # A checkpoint has to survive a killed process or a lost disk. The
        # exclusive lock also keeps a second build off the same file.
        self.db.execute("PRAGMA main.locking_mode=EXCLUSIVE")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.version_order: dict[str, int] = {}
        self.current_commit = ""
        self.current_version = ""
        self.coverage_gaps: list[str] = []
        self.completed_snapshots = 0
        self._avatar_names: dict[tuple[str, int], tuple[str, ...]] = {}
        self._quest_source_types: dict[int, str] = {}
        self._quest_talk_scopes: dict[tuple[int, int], set[int]] = defaultdict(set)
        self._inferred_quests, self._inferred_talks = self._load_inferred_talks()
        self._talk_rows_by_id: dict[int, list[dict[str, Any]]] = {}
        self._readable_categories: dict[str, str] = {}
        self._active_reader: GitObjectReader | None = None
        self._trees: dict[tuple[str, str], dict[str, str]] = {}
        self._fetter_hashes: dict[tuple[int, int], tuple[int, int | None, int | None]] = {}

    def _open_checkpoint(self, identity: dict[str, Any]) -> None:
        if not self.db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone():
            self.db.executescript(f"BEGIN IMMEDIATE;{DDL}COMMIT;")
            return
        checkpoint = _read_checkpoint(self.db)
        if checkpoint is None or checkpoint["identity"] != identity:
            raise RuntimeError(f"{self.output} does not hold a checkpoint of this build")
        self.completed_snapshots = int(checkpoint["completed"])
        self.coverage_gaps = list(checkpoint["coverage_gaps"])

    def _save_checkpoint(self, identity: dict[str, Any], completed: int) -> None:
        """Commit one version together with the position that follows it."""
        self.db.execute(
            "INSERT INTO entry_history_meta(key,value) VALUES ('checkpoint',?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (_compact({"identity": identity, "completed": completed,
                       "coverage_gaps": sorted(set(self.coverage_gaps))}),),
        )
        self.db.commit()
        self.completed_snapshots = completed
        self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()

    def _record_undo(self, version: str) -> None:
        """Keep the previous form of each row that this version touches."""
        _drop_undo(self.db)
        for table, undo in UNDO_TABLES.items():
            columns = _columns(self.db, table)
            self.db.execute(f"CREATE TABLE {undo} AS SELECT rowid AS row_id, * FROM {table} WHERE 0")
            self.db.execute(f"CREATE UNIQUE INDEX {undo}_row ON {undo}(row_id)")
            # An outer upsert overrides "INSERT OR IGNORE" inside a trigger.
            for name, event, row in (
                ("insert", "AFTER INSERT", f"new.rowid,{','.join('NULL' for _ in columns)}"),
                ("update", "BEFORE UPDATE", f"old.rowid,{','.join(f'old.{column}' for column in columns)}"),
            ):
                self.db.execute(
                    f"CREATE TRIGGER {undo}_{name} {event} ON {table} BEGIN "
                    f"INSERT INTO {undo} SELECT {row} "
                    f"WHERE NOT EXISTS (SELECT 1 FROM {undo} WHERE row_id={row.split(',')[0]}); END"
                )
        self.db.execute("INSERT INTO entry_history_meta(key,value) VALUES ('undo_version',?)", (version,))

    def _load_languages(self) -> list[int]:
        with closing(sqlite3.connect(self.database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            return [int(row[0]) for row in db.execute(
                "SELECT id FROM langCode WHERE imported=1 ORDER BY id"
            )]

    def _load_inferred_talks(self) -> tuple[dict[int, int], dict[int, list[int]]]:
        """Read the walking dialogue the main database ties to a quest by its id."""
        quests, talks = {}, defaultdict(list)
        with closing(sqlite3.connect(self.database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            try:
                links = db.execute("SELECT questId,talkId FROM questTalk WHERE isInferred=1").fetchall()
            except sqlite3.Error:
                links = []
        for quest_id, talk_id in links:
            quests[int(talk_id)] = int(quest_id)
            talks[int(quest_id)].append(int(talk_id))
        return quests, dict(talks)

    def _load_quest_context(self, quest_ids: set[int]) -> None:
        self._quest_source_types.clear()
        self._quest_talk_scopes.clear()
        if not quest_ids:
            return
        targets = _compact(sorted(quest_ids))
        with closing(sqlite3.connect(self.database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            self._quest_source_types = {
                int(quest_id): str(source_type or "UNKNOWN")
                for quest_id, source_type in db.execute(
                    "SELECT questId,source_type FROM quest WHERE questId IN (SELECT value FROM json_each(?)) "
                    "AND source_type IS NOT NULL", (targets,)
                )
            }
            try:
                for quest_id, talk_id, coop_quest_id in db.execute(
                    "SELECT questId,talkId,COALESCE(coopQuestId,0) FROM questTalk "
                    "WHERE questId IN (SELECT value FROM json_each(?))", (targets,)
                ):
                    self._quest_talk_scopes[(int(quest_id), int(talk_id))].add(int(coop_quest_id or 0))
            except sqlite3.Error:
                self._quest_talk_scopes = defaultdict(set)

    def _readable_category(self, file_name: str) -> str:
        return self._readable_categories.get(file_name) or (
            "BOOK" if os.path.basename(file_name).startswith("Book") else "READABLE"
        )

    def _reader_text(self, path: str) -> str | None:
        if self._active_reader is None:
            return None
        return _read_text(self.repo, self.current_commit, path, self._active_reader)

    def _avatar_names_for(self, commit: str, avatar_ids: set[int]) -> dict[str, int]:
        from entry_history_diff import identify_json_records
        import voiceItemImport

        missing = {avatar_id for avatar_id in avatar_ids if (commit, avatar_id) not in self._avatar_names}
        if missing:
            raw = self._blob(commit, "ExcelBinOutput/AvatarExcelConfigData.json")
            avatars = identify_json_records(raw, lambda row: _int_or_none(row.get("id")) in missing,
                                            literals=tuple(str(value).encode() for value in missing)) if raw else []
            self._avatar_names.update(((commit, avatar_id), ()) for avatar_id in missing)
            for avatar in avatars:
                icon = avatar.get("iconName")
                if not isinstance(icon, str) or not icon.startswith("UI_AvatarIcon_"):
                    continue
                name = icon.removeprefix("UI_AvatarIcon_")
                config = _read_json(self.repo, commit, f"BinOutput/Avatar/ConfigAvatar_{name}.json", self._active_reader)
                if isinstance(config, dict):
                    self._avatar_names[(commit, int(avatar["id"]))] = tuple(sorted(voiceItemImport._extract_internal_names(config)))
        return {name: avatar_id for avatar_id in sorted(avatar_ids)
                for name in self._avatar_names[(commit, avatar_id)]}

    def _load_fetter_hashes(self, rows: list[dict]) -> None:
        self._fetter_hashes = {}
        if not isinstance(rows, list):
            return
        for row in rows:
            if not isinstance(row, dict):
                continue
            try:
                fetter_id = int(row.get("fetterId"))
            except (TypeError, ValueError):
                continue
            avatar_id = _int_or_none(row.get("avatarId"))
            voice_file = _int_or_none(row.get("voiceFile"))
            if avatar_id is not None and voice_file is not None:
                self._fetter_hashes[(avatar_id, voice_file)] = (
                    fetter_id,
                    _int_or_none(row.get("voiceFileTextTextMapHash")),
                    _int_or_none(row.get("voiceTitleTextMapHash")),
                )

    @staticmethod
    def _readable_document_ids(row):
        from entry_history_legacy import document_localization_ids

        return {parsed for value in document_localization_ids(row) if (parsed := _int_or_none(value)) is not None}

    @staticmethod
    def _readable_stem(path):
        return re.sub(r"_[A-Z]{2,3}$", "", Path(path).stem)

    def _readable_metadata(self, names: set[str]) -> dict[str, dict[str, Any]]:
        from entry_history_diff import identify_json_records
        from localization_utils import build_readable_filename_map

        stems = {self._readable_stem(name) for name in names}
        raw_loc = self._blob(self.current_commit, "ExcelBinOutput/LocalizationExcelConfigData.json")
        loc_rows = identify_json_records(raw_loc, lambda row: any(
            isinstance(value, str) and "Readable" in value and self._readable_stem(value) in stems
            for value in row.values()
        ), literals=tuple(stem.encode() for stem in stems)) if raw_loc else []
        loc_ids_for_files = {loc_id for row in loc_rows if (loc_id := _int_or_none(get_localization_id(row)))}
        by_loc_id: dict[int, int] = {}
        raw_doc = self._blob(self.current_commit, "ExcelBinOutput/DocumentExcelConfigData.json") if loc_ids_for_files else None
        document_rows = identify_json_records(raw_doc, lambda row: bool(self._readable_document_ids(row) & loc_ids_for_files),
                                             literals=tuple(str(key).encode() for key in loc_ids_for_files)) if raw_doc else []
        for row in document_rows:
            title_hash = _int_or_none(row.get("titleTextMapHash"))
            if title_hash:
                by_loc_id.update((loc_id, title_hash) for loc_id in self._readable_document_ids(row) & loc_ids_for_files)
        return build_readable_filename_map(loc_rows, by_loc_id)

    def _readable_candidates(self, commits, changed_paths, hashes):
        from entry_history_diff import changed_json_records, identify_json_records

        localization = "ExcelBinOutput/LocalizationExcelConfigData.json"
        document = "ExcelBinOutput/DocumentExcelConfigData.json"
        paths = {path for path in changed_paths if path.startswith("Readable/")}

        def rows_from_hunks(path, field):
            if path not in changed_paths:
                return []
            return [row for side in changed_json_records(self.repo, *commits, path, self._blob,
                                                        identity=lambda row: _int_or_none(field(row)))
                    for row in (side.values() if isinstance(side, dict) else side) if isinstance(row, dict)]

        loc_rows = rows_from_hunks(localization, get_localization_id)
        doc_rows = rows_from_hunks(document, lambda row: row.get("id"))
        if hashes:
            for commit in commits:
                raw = self._blob(commit, document)
                if raw is not None:
                    doc_rows.extend(identify_json_records(raw, lambda row: _int_or_none(row.get("titleTextMapHash")) in hashes,
                                                          literals=tuple(str(key).encode() for key in hashes)))
        loc_ids = {value for row in doc_rows for value in self._readable_document_ids(row)}
        if loc_ids:
            for commit in commits:
                raw = self._blob(commit, localization)
                if raw is not None:
                    loc_rows.extend(identify_json_records(raw, lambda row: _int_or_none(get_localization_id(row)) in loc_ids,
                                                          literals=tuple(str(key).encode() for key in loc_ids)))
        stems = {self._readable_stem(value) for row in loc_rows for value in row.values()
                 if isinstance(value, str) and "Readable" in value}
        if stems:
            for commit in commits:
                paths.update(path for path in self._source_files(commit, "Readable") if self._readable_stem(path) in stems)
        return sorted(paths)

    def _quest_state(self, path: str, obj: Any) -> dict[str, dict[str, Any]]:
        from entry_history_legacy import readable_quest
        from genshin_data_core.quest import GTS_QUEST_PARSER

        if not isinstance(obj, dict):
            return {}
        obj = readable_quest(obj, title_in_description=self.current_commit in self._swapped_quest_commits)
        quest = GTS_QUEST_PARSER.extract_quest_row(obj)
        if quest is None:
            return {}
        quest_id, title_hash, chapter_id = quest
        if not int(quest_id):
            return {}
        talk_ids = GTS_QUEST_PARSER.extract_quest_talk_ids(obj)
        state = {
            "questId": int(quest_id),
            "titleHash": _int_or_none(title_hash),
            "chapterId": _int_or_none(chapter_id),
            "sourceType": self._quest_source_types.get(int(quest_id), "UNKNOWN"),
            "talkIds": list(dict.fromkeys((
                *(int(value) for value in talk_ids if _int_or_none(value)),
                *self._inferred_talks.get(int(quest_id), ()),
            ))),
            "textHashes": [],
            "dialogues": [],
            "speakers": [],
            "content": "",
        }
        for key, value in obj.items():
            if "desc" in str(key).lower() and "hash" in str(key).lower():
                parsed = _int_or_none(value)
                if parsed:
                    field = "longDescriptionHash" if "long" in str(key).lower() else "descriptionHash"
                    state[field] = parsed
                    state["textHashes"].append(parsed)
        if state["titleHash"]:
            state["textHashes"].append(state["titleHash"])
        key = _compact([int(quest_id)])
        return {key: state}

    def _enrich_quest_talks(self, state: dict[str, Any]) -> dict[str, Any]:
        from entry_history_quest import enrich_quest_from_talks

        quest_id = int(state.get("questId") or 0)
        scopes: dict[int, list[int]] = defaultdict(list)
        for talk_id in state.get("talkIds", []):
            mapped = self._quest_talk_scopes.get((quest_id, int(talk_id)))
            for coop_id in (mapped or {0}):
                scopes[int(coop_id)].append(int(talk_id))
        enriched = dict(state)
        dialogues = []
        text_hashes = list(state.get("textHashes", []))
        speaker_hashes = set(state.get("speakerHashes", []))
        npc_ids = set(state.get("npcIds", []))
        speaker_labels = set(state.get("speakerLabels", []))
        coop_ids = []
        for coop_id in sorted(scopes):
            scoped = enrich_quest_from_talks(
                {**state, "talkIds": scopes[coop_id], "coopQuestId": coop_id},
                self._talk_rows_by_id,
            )
            dialogues.extend(scoped.get("dialogues", []))
            text_hashes.extend(scoped.get("textHashes", []))
            speaker_hashes.update(scoped.get("speakerHashes", []))
            npc_ids.update(scoped.get("npcIds", []))
            speaker_labels.update(scoped.get("speakerLabels", []))
            if coop_id:
                coop_ids.append(coop_id)
        enriched["dialogues"] = dialogues
        enriched["textHashes"] = list(dict.fromkeys(int(value) for value in text_hashes if _int_or_none(value)))
        enriched["speakerHashes"] = sorted(speaker_hashes)
        enriched["npcIds"] = sorted(npc_ids)
        enriched["speakerLabels"] = sorted(speaker_labels)
        enriched["coopQuestIds"] = coop_ids
        return enriched

    def _npc_rows(self, rows: Any) -> dict[str, dict[str, Any]]:
        result = {}
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict):
                continue
            npc_id = _int_or_none(row.get("id"))
            text_hash = _int_or_none(row.get("nameTextMapHash"))
            if npc_id is None:
                continue
            key = _compact([npc_id])
            result[key] = {
                "npcId": npc_id, "npcIds": [npc_id],
                "nameTextMapHash": text_hash, "titleHash": text_hash,
                "name": "", "sourceType": "npc",
            }
        return result

    def _story_rows(self, rows: Any) -> dict[str, dict[str, Any]]:
        if not rows:
            return {}
        result = {}
        avatar_ids = {avatar_id for row in rows if (avatar_id := _int_or_none(row.get("avatarId"))) is not None}
        avatar_names_by_id = {avatar_id: name for name, avatar_id in self._avatar_names_for(self.current_commit, avatar_ids).items()}
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict):
                continue
            avatar_id = _int_or_none(row.get("avatarId"))
            fetter_id = _int_or_none(row.get("fetterId"))
            if avatar_id is None or fetter_id is None:
                continue
            story_slots = (
                (1, "storyContextTextMapHash", "storyTitleTextMapHash"),
                (2, "storyContext2TextMapHash", "storyTitle2TextMapHash"),
            )
            for slot, context_key, title_key in story_slots:
                context_hash = _int_or_none(row.get(context_key))
                if not context_hash:
                    continue
                title_hash = _int_or_none(row.get(title_key)) or _int_or_none(row.get("storyTitleTextMapHash"))
                key = _compact([avatar_id, fetter_id, slot])
                result[key] = {
                    "avatarId": avatar_id, "fetterId": fetter_id,
                    "avatarName": avatar_names_by_id.get(avatar_id, ""),
                    "contextHash": context_hash, "titleHash": title_hash,
                    "storySlot": slot,
                    "lockedTitleHash": _int_or_none(row.get("storyTitleLockedTextMapHash")),
                    "textHashes": [context_hash, *([title_hash] if title_hash else []),
                                  *([_int_or_none(row.get("storyTitleLockedTextMapHash"))]
                                    if _int_or_none(row.get("storyTitleLockedTextMapHash")) else [])],
                    "title": "", "storyTitle": "", "content": "",
                    "sourceType": "story",
                }
        return result

    def _voice_rows(self, items: Iterable[dict], avatar_names: dict[str, int]) -> dict[str, dict[str, Any]]:
        import voiceItemImport
        from entry_history_legacy import readable_voice

        rows: dict[str, dict[str, Any]] = {}
        for value in items:
            normalized = voiceItemImport._normalize_voice_item_content(readable_voice(value))
            if normalized is None or normalized["entry_type"] != "fetter":
                continue
            voice_file = _int_or_none(normalized["entry_id"])
            if voice_file is None:
                continue
            for source in normalized["source_list"]:
                if not isinstance(source, dict):
                    continue
                avatar_name = voiceItemImport._extract_avatar_name(source, normalized["avatar_name_keys"])
                avatar_id = voiceItemImport.getAvatarIdFromVoiceItemAvatarName(avatar_name, avatar_names) if avatar_name else 0
                if avatar_id <= 0:
                    continue
                fetter = self._fetter_hashes.get((int(avatar_id), voice_file))
                if fetter is None:
                    continue
                fetter_id, content_hash, title_hash = fetter
                voice_path = voiceItemImport._extract_voice_path(source, normalized["voice_path_keys"])
                if avatar_id <= 0 or not content_hash or not voice_path:
                    continue
                key = _compact([int(avatar_id), int(fetter_id)])
                state = rows.setdefault(key, {
                    "avatarId": int(avatar_id), "fetterId": int(fetter_id),
                    "avatarName": avatar_name or "",
                    "contextHash": int(content_hash),
                    "voiceFileTextTextMapHash": int(content_hash), "titleHash": title_hash,
                    "textHashes": [int(content_hash), *([title_hash] if title_hash else [])],
                    "title": "", "voiceTitle": "", "content": "", "voicePaths": [],
                    "sourceType": "voice", "origin": "",
                })
                if voice_path not in state["voicePaths"]:
                    state["voicePaths"].append(voice_path)
        for state in rows.values():
            state["voicePath"] = state["voicePaths"][0]
        return rows

    def _merge_talk_rows(self, objects: dict, npc_hashes: dict) -> dict[str, dict[str, Any]]:
        from entry_history_legacy import extract_talk
        from genshin_data_core.talk import normalize_talk_dialogue_rows

        candidates: dict[tuple[int, int], list[tuple[str, int, list]]] = defaultdict(list)
        for path, obj in objects.items():
            if not path.endswith(".json"):
                continue
            if not isinstance(obj, dict):
                continue
            parsed = extract_talk(obj)
            if parsed is None or not int(parsed[1]):
                continue
            rank, talk_id, rows = parsed
            relative = path.removeprefix("BinOutput/Talk/")
            coop_match = re.match(r"^Coop/([0-9]+)_[0-9]+\.json$", relative)
            if coop_match is None and relative.startswith("Coop/"):
                continue  # 3.3 named some files by hash, which hides the hangout they belong to.
            coop_id = int(coop_match.group(1)) if coop_match else 0
            candidates[(int(talk_id), coop_id)].append((path, int(rank), rows))

        result = {}
        for (talk_id, coop_id), sources in candidates.items():
            normalized = normalize_talk_dialogue_rows(
                ((rank, rows) for _path, rank, rows in sources)
            )
            lines = []
            npc_ids = set()
            speaker_labels = set()
            speaker_hashes = set()
            text_hashes = set()
            for dialogue_id, text_hash, talker_id, talker_type in normalized:
                text_hash = _int_or_none(text_hash)
                if text_hash is None:
                    continue
                try:
                    normalized_talker_id = int(talker_id)
                except (TypeError, ValueError):
                    normalized_talker_id = None
                role = str(talker_type or "")
                if role in ("", "TALK_ROLE_NONE"):  # Some releases leave the role of narration out.
                    role, normalized_talker_id = "", None
                speaker_hash = None
                if "NPC" in role.upper() and normalized_talker_id and normalized_talker_id > 0:
                    npc_ids.add(normalized_talker_id)
                    name_hash = npc_hashes.get(normalized_talker_id)
                    if name_hash:
                        speaker_hashes.add(name_hash)
                        speaker_hash = name_hash
                elif normalized_talker_id is not None:
                    speaker_labels.add(f"{role}:{normalized_talker_id}")
                text_hashes.add(text_hash)
                lines.append({
                    "dialogueId": _int_or_none(dialogue_id), "textHash": text_hash,
                    "talkerId": normalized_talker_id, "talkerType": role,
                    "speakerHash": speaker_hash,
                })
            if not lines:
                continue
            identity = [talk_id, coop_id or None, None]
            key = _compact(identity)
            result[key] = {
                "talkId": talk_id, "coopQuestId": coop_id or None,
                "dialogueIdFallback": None, "npcIds": sorted(npc_ids),
                "speakers": sorted(speaker_labels), "speakerLabels": sorted(speaker_labels),
                "speakerHashes": sorted(speaker_hashes),
                "textHashes": sorted(text_hashes), "dialogues": lines,
                "lines": [], "previewLines": [], "sourceType": "npc_dialogue",
            }
        return result

    def _readable_rows(self, path: str, metadata: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
        parts = path.split("/", 2)
        if len(parts) != 3 or not parts[2]:
            return {}
        language = parts[1].upper()
        lang_id = LANG_CODE_MAP.get(language)
        if lang_id is None:
            return {}
        file_name = parts[2]
        body = self._reader_text(path)
        if body is None:
            return {}
        body = body.removeprefix("\ufeff").replace("\r\n", "\n")
        base = os.path.basename(file_name)
        stem = os.path.splitext(base)[0]
        info = metadata.get(base) or metadata.get(stem) or {}
        readable_id = _int_or_none(info.get("readableId"))
        title_hash = _int_or_none(info.get("titleHash"))
        key = _compact([file_name])
        return {key: {
            "fileName": file_name, "readableId": readable_id,
            "titleHash": title_hash, "readableCategory": self._readable_category(base),
            "content": body, "title": "", "sourceType": "readable",
            "sourceLang": lang_id,
        }}

    def _subtitle_rows(self, path: str, ranges=(), keys=()) -> dict[str, dict[str, Any]]:
        from subtitle_utils import iter_srt_entries, parse_srt_time, subtitle_key
        from text_source_path_utils import normalize_subtitle_rel_path

        parsed_path = normalize_subtitle_rel_path(path)
        if parsed_path is None:
            return {}
        lang_name, lang_id, file_name = parsed_path
        body = self._reader_text(path)
        if body is None:
            return {}
        result = {}
        lower = 1
        spans = iter(ranges)
        span = next(spans, None)
        for block in re.split(r"(\r?\n[^\S\r\n]*\r?\n)", body):
            upper = lower + block.count("\n")
            while span is not None and span[1] < lower:
                span = next(spans, None)
            matches = span is not None and span[0] <= upper
            if keys and not matches:
                timer = next((line for line in block.splitlines() if "-->" in line), "").split("-->")
                if len(timer) == 2:
                    candidate = subtitle_key(file_name, lang_id, *(parse_srt_time(part.strip()) for part in timer))
                    matches = _compact([candidate]) in keys
            if matches:
                for start, end, content in iter_srt_entries(block):
                    key = subtitle_key(file_name, lang_id, start, end)
                    result[_compact([key])] = {
                        "subtitleKey": key, "fileName": file_name, "startTime": start,
                        "endTime": end, "content": content, "sourceType": "subtitle",
                        "langName": lang_name, "sourceLang": lang_id,
                    }
            lower = upper
        return result

    def _source_files(self, commit: str, prefix: str) -> list[str]:
        return [path for path in _run_git(
            self.repo, "ls-tree", "-r", "--name-only", "-z", commit, "--", prefix
        ).split("\0") if path]

    def _blob(self, commit, path):
        raw = self._active_reader.read(commit, path)
        if raw is not None and path.startswith("ExcelBinOutput/") and (
            commit in self._capitalized_commits or CAPITALIZED_ID_RE.search(raw)
        ):
            from entry_history_legacy import readable_excel

            return readable_excel(raw)
        return raw

    def _tree(self, commit, prefix):
        """Map the files below a directory to their blob ids; kept for one version pair."""
        key = (commit, prefix)
        if key not in self._trees:
            entries = (line.split("\t", 1) for line in _run_git(
                self.repo, "ls-tree", "-r", "-z", commit, "--", prefix
            ).split("\0") if line)
            self._trees[key] = {path: metadata.split()[2] for metadata, path in entries}
        return self._trees[key]

    def _json_objects(self, commit, paths, prefix, parsed):
        """Read many JSON files; ``parsed`` shares objects that two snapshots have in common."""
        tree = self._tree(commit, prefix)
        missing = sorted({tree[path] for path in paths if path in tree} - parsed.keys())
        for blob, raw in _iter_blobs(self.repo, missing):
            try:
                parsed[blob] = json.loads(raw)
            except ValueError:
                parsed[blob] = None
        return {path: parsed[tree[path]] if path in tree else None for path in sorted(paths)}

    def _grep_paths(self, commit, values, prefix):
        """Find files that mention any of the integers.

        ``git grep`` tests every pattern against every line, which takes minutes
        for the thousands of ids of one release. Reading each file once and
        comparing its integers takes seconds.
        """
        if not values:
            return set()
        wanted = {str(value).encode() for value in values}
        paths_by_blob = defaultdict(list)
        for path, blob in self._tree(commit, prefix).items():
            paths_by_blob[blob].append(path)
        return {path for blob, raw in _iter_blobs(self.repo, list(paths_by_blob))
                if not wanted.isdisjoint(INTEGER_RE.findall(raw)) for path in paths_by_blob[blob]}

    def _text_members(self, commit, paths, hashes=None):
        """Read one language, optionally only some hashes.

        Parsing whole files with the C decoder is much faster than locating
        the changed members in Python. Empty placeholders count as absent:
        2.8 alone dropped 350,000 of them per language.
        """
        found = {}
        for path in paths:
            raw = self._blob(commit, path)
            if raw is None:
                raise ValueError(f"Missing snapshot object {commit}:{path}")
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValueError(f"Unexpected TextMap root at {path}")
            if hashes is None:
                found.update((int(key), value) for key, value in data.items() if value and key.isdigit())
            else:
                found.update((key, data[str(key)]) for key in hashes if data.get(str(key)))
        return found

    def _stage_text_deltas(self, commits, changed_paths):
        languages = {_is_base_textmap(path) for path in changed_paths} - {None}
        trees = [{path for path in self._source_files(commit, "TextMap") if _is_base_textmap(path)}
                 for commit in commits]
        all_changed_hashes = set()
        uncertain = set()
        for language in sorted(languages):
            lang = LANG_CODE_MAP.get(language)
            if lang not in self.languages:
                continue
            paths = [sorted(path for path in tree if _is_base_textmap(path) == language) for tree in trees]
            if not all(paths):
                self.coverage_gaps.append(f"{self.current_version}:textmap:{language}")
                uncertain.add(lang)
                continue
            try:
                before, after = (self._text_members(commit, files) for commit, files in zip(commits, paths))
            except ValueError as error:
                self.coverage_gaps.append(f"{self.current_version}:textmap:{language}:{error}")
                uncertain.add(lang)
                continue
            changes = [key for key in before.keys() | after.keys()
                       if (key in before) != (key in after) or before.get(key) != after.get(key)]
            all_changed_hashes.update(changes)
            self.db.executemany("INSERT INTO entry_history_changed_text VALUES (?,?,?,?)", (
                (lang, key, encode_state(before[key]) if key in before else None,
                 encode_state(after[key]) if key in after else None) for key in changes
            ))
        return trees, all_changed_hashes, uncertain

    def _candidate_array(self, commits, path, changed_paths, hashes, identity):
        from entry_history_diff import changed_json_records, identify_json_records

        old_new = changed_json_records(self.repo, *commits, path, self._blob, identity=identity) if path in changed_paths else ([], [])
        rows = [{key: row for row in (parsed.values() if isinstance(parsed, dict) else parsed)
                 if isinstance(row, dict) and (key := identity(row)) is not None} for parsed in old_new]
        if hashes:
            literals = tuple(str(value).encode() for value in hashes)
            for commit, side in zip(commits, rows):
                raw = self._blob(commit, path)
                if raw is not None:
                    side.update((key, row) for row in identify_json_records(
                        raw, lambda row: bool(hashes & _json_hash_refs(row)), literals=literals
                    ) if (key := identity(row)) is not None)
        keys = rows[0].keys() | rows[1].keys()
        if keys:
            for commit, side in zip(commits, rows):
                missing = keys - side.keys()
                if missing:
                    raw = self._blob(commit, path)
                    if raw is not None:
                        side.update((identity(row), row) for row in identify_json_records(
                            raw, lambda row: identity(row) in missing,
                            literals=tuple(str(key).encode() for key in missing),
                        ))
        return [list(side.values()) for side in rows]

    def _raw_candidates(self, commits, changes, hashes):
        from entry_history_diff import HistoryDiffDataError, changed_json_records, changed_line_ranges, identify_json_records
        from entry_history_catalog import CATALOG_INPUT_FILES, snapshot_delta
        from entry_history_legacy import extract_talk

        changed_paths = {path for _, old, new in changes for path in (old, new) if path}
        rows = [defaultdict(dict), defaultdict(dict)]
        npc_config = "ExcelBinOutput/NpcExcelConfigData.json"
        story_config = "ExcelBinOutput/FetterStoryExcelConfigData.json"
        fetter_config = "ExcelBinOutput/FettersExcelConfigData.json"

        def candidate_array(path, field):
            try:
                return self._candidate_array(commits, path, changed_paths, hashes, lambda row: _int_or_none(row.get(field)))
            except HistoryDiffDataError as error:
                self.coverage_gaps.append(f"{self.current_version}:{path}:{error}")
                return [], []

        npc_rows = candidate_array(npc_config, "id")
        story_rows = candidate_array(story_config, "fetterId")
        fetter_rows = candidate_array(fetter_config, "fetterId")

        # Preserve source document ownership while opening the counterparts of diff candidates.
        direct_talks = {path for path in changed_paths if path.startswith("BinOutput/Talk/") and path.endswith(".json")}
        talk_paths = set(direct_talks)
        npc_candidates = {row["id"] for side in npc_rows for row in side if isinstance(row.get("id"), int)}
        seek = hashes | npc_candidates
        for commit in commits:
            talk_paths.update(self._grep_paths(commit, seek, "BinOutput/Talk"))
        parsed_talks: dict[str, Any] = {}
        talk_objects = [self._json_objects(commit, talk_paths, "BinOutput/Talk", parsed_talks) for commit in commits]
        talk_ids = set()
        for objects in talk_objects:
            for path, obj in objects.items():
                if parsed := extract_talk(obj):
                    if path in direct_talks or any(_int_or_none(text) in hashes or (
                            "NPC" in str(role).upper() and _int_or_none(speaker) in npc_candidates
                    ) for _, text, speaker, role in parsed[2]):
                        talk_ids.add(int(parsed[1]))

        direct_quests = {path for path in changed_paths if path.startswith("BinOutput/Quest/") and path.endswith(".json")}
        quest_paths = set(direct_quests)
        inferred_quests = {self._inferred_quests[talk] for talk in talk_ids if talk in self._inferred_quests}
        for commit in commits:
            quest_paths.update(self._grep_paths(commit, hashes | talk_ids | inferred_quests, "BinOutput/Quest"))
        quest_sides = []
        quest_keys = set()
        parsed_quests: dict[str, Any] = {}
        for commit in commits:
            self.current_commit = commit
            quests = {}
            for path, quest_object in self._json_objects(commit, quest_paths, "BinOutput/Quest", parsed_quests).items():
                scoped = self._quest_state(path, quest_object)
                for key, state in scoped.items():
                    if path in direct_quests or _json_hash_refs(state) & hashes or talk_ids.intersection(state["talkIds"]):
                        quest_keys.add(key)
                quests.update(scoped)
            quest_sides.append(quests)
        quest_sides = [{key: state for key, state in quests.items() if key in quest_keys} for quests in quest_sides]
        self._load_quest_context({quest["questId"] for quests in quest_sides for quest in quests.values()})
        for quests in quest_sides:
            for state in quests.values():
                state["sourceType"] = self._quest_source_types.get(state["questId"], "UNKNOWN")
        quest_talk_ids = {talk for quests in quest_sides for quest in quests.values() for talk in quest["talkIds"]}
        required_talks = talk_ids | quest_talk_ids

        for index, commit in enumerate(commits):
            self.current_commit = commit
            known_paths = self._grep_paths(commit, required_talks, "BinOutput/Talk")
            objects = {path: obj for path, obj in talk_objects[index].items()
                       if (parsed := extract_talk(obj)) and int(parsed[1]) in required_talks}
            for path, obj in self._json_objects(
                commit, known_paths - objects.keys(), "BinOutput/Talk", parsed_talks
            ).items():
                parsed = extract_talk(obj)
                if parsed and int(parsed[1]) in required_talks:
                    objects[path] = obj
            npc_ids = set()
            for obj in objects.values():
                if parsed := extract_talk(obj):
                    npc_ids.update(int(npc_id) for _, _, npc_id, role in parsed[2]
                                   if "NPC" in str(role).upper() and _int_or_none(npc_id))
            raw_npcs = self._blob(commit, npc_config) if npc_ids else None
            relevant = []
            if raw_npcs:
                try:
                    relevant = identify_json_records(raw_npcs, lambda row: _int_or_none(row.get("id")) in npc_ids,
                                                     literals=tuple(str(value).encode() for value in npc_ids))
                except HistoryDiffDataError as error:
                    self.coverage_gaps.append(f"{self.current_version}:dialogue-npc:{error}")
            npc_hashes = {int(row["id"]): row["nameTextMapHash"] for row in relevant if row.get("nameTextMapHash")}
            talks = self._merge_talk_rows(objects, npc_hashes)
            by_id = defaultdict(list)
            for talk in talks.values():
                by_id[talk["talkId"]].append(talk)
            self._talk_rows_by_id = by_id
            rows[index]["npc_dialogue"] = {key: state for key, state in talks.items() if state["talkId"] in talk_ids}
            rows[index]["quest"] = {key: self._enrich_quest_talks(state) for key, state in quest_sides[index].items()}
            rows[index]["npc"] = self._npc_rows(npc_rows[index])
        self._drop_scoped_talks(*(side["npc_dialogue"] for side in rows))
        try:
            for commit, side, stories in zip(commits, rows, story_rows):
                self.current_commit = commit
                side["story"] = self._story_rows(stories)
        except HistoryDiffDataError as error:
            self.coverage_gaps.append(f"{self.current_version}:story:{error}")
            for side in rows:
                side.pop("story", None)
        try:
            self._collect_voice_delta(commits, changed_paths, fetter_config, fetter_rows, rows)
        except HistoryDiffDataError as error:
            self.coverage_gaps.append(f"{self.current_version}:voice:{error}")
            for side in rows:
                side.pop("voice", None)
        self._collect_file_delta(commits, changed_paths, hashes, rows, changed_line_ranges)

        catalog_paths = {path for path in changed_paths if path.rsplit("/", 1)[-1] in CATALOG_INPUT_FILES}
        before, after, gaps = snapshot_delta(
            self.repo, *commits, catalog_paths, self._blob,
            lambda path, identity=None: changed_json_records(self.repo, *commits, path, self._blob, identity=identity),
            changed_hashes=hashes,
        )
        self._follow_reclassified_materials(before, after)
        for side, catalog in zip(rows, (before, after)):
            side["catalog"] = catalog
        self.coverage_gaps.extend(f"{self.current_version}:catalog:{gap}" for gap in gaps)
        return rows

    @staticmethod
    def _drop_scoped_talks(before: dict[str, dict], after: dict[str, dict]) -> None:
        """A talk that 3.4 filed under its hangout is not a removed ordinary talk."""
        scoped = defaultdict(set)
        for state in after.values():
            if state["coopQuestId"]:
                scoped[state["talkId"]].update(state["textHashes"])
        for key in before.keys() - after.keys():
            state = before[key]
            if not state["coopQuestId"] and scoped[state["talkId"]].intersection(state["textHashes"]):
                del before[key]

    def _follow_reclassified_materials(self, before: dict[str, dict], after: dict[str, dict]) -> None:
        """Keep the history of a material that a release lists under another category."""
        from entity_constants import MATERIAL_TYPE_TO_CATEGORY

        material_types = {source_type for source_type, _ in MATERIAL_TYPE_TO_CATEGORY.values()}
        gone, added = ({}, {})
        for found, side, other in ((gone, before, after), (added, after, before)):
            for key in side.keys() - other.keys():
                if side[key]["sourceTypeCode"] in material_types:
                    found.setdefault(side[key]["entityId"], key)
        for entity_id in gone.keys() & added.keys():
            old, new = gone[entity_id], added[entity_id]
            before[new] = {**before.pop(old), **{
                field: after[new][field] for field in ("sourceTypeCode", "sourceType", "subCategory")
            }}
            if self.db.execute(
                "SELECT 1 FROM entry_history_latest WHERE kind='catalog' AND entry_key=?", (new,)
            ).fetchone():
                continue
            self.db.execute("UPDATE entry_history SET entry_key=? WHERE kind='catalog' AND entry_key=?", (new, old))
            self.db.execute(
                "UPDATE entry_history_latest SET entry_key=?1,lookup_key=?1 WHERE kind='catalog' AND entry_key=?2",
                (new, old),
            )

    def _collect_voice_delta(self, commits, changed_paths, fetter_config, fetter_rows, rows):
        from entry_history_diff import changed_json_records, identify_json_records

        prefix = "BinOutput/Voice/Items"
        voice_paths = {path for path in changed_paths if path.startswith(prefix + "/") and path.endswith(".json")}
        if not voice_paths and not any(fetter_rows):
            return
        import voiceItemImport
        from entry_history_legacy import readable_voice

        def file_id(row):
            item = voiceItemImport._normalize_voice_item_content(readable_voice(row))
            return _int_or_none(item["entry_id"]) if item and item["entry_type"] == "fetter" else None

        voice_ids = {_int_or_none(row.get("voiceFile")) for side in fetter_rows for row in side}
        for path in sorted(voice_paths):
            for side in changed_json_records(self.repo, *commits, path, self._blob):
                voice_ids.update(file_id(row) for row in (side.values() if isinstance(side, dict) else side))
        voice_ids.discard(None)
        if not voice_ids:
            return
        for index, commit in enumerate(commits):
            raw = self._blob(commit, fetter_config)
            extra = identify_json_records(raw, lambda row: _int_or_none(row.get("voiceFile")) in voice_ids,
                                          literals=tuple(str(value).encode() for value in voice_ids)) if raw else []
            selected = {row.get("fetterId"): row for row in (*fetter_rows[index], *extra)}
            self._load_fetter_hashes(list(selected.values()))
            avatar_names = self._avatar_names_for(commit, {avatar_id for avatar_id, _ in self._fetter_hashes})
            states = {}
            for (avatar_id, _), (fetter_id, content_hash, title_hash) in self._fetter_hashes.items():
                if not content_hash:
                    continue
                key = _compact([avatar_id, fetter_id])
                states[key] = {"avatarId": avatar_id, "fetterId": fetter_id, "contextHash": content_hash,
                               "titleHash": title_hash, "textHashes": [value for value in (content_hash, title_hash) if value],
                               "sourceType": "voice", "voicePaths": []}
            for path in sorted(self._grep_paths(commit, voice_ids, prefix)):
                raw = self._blob(commit, path)
                if raw is None:
                    continue
                items = identify_json_records(raw, lambda row: file_id(row) in voice_ids,
                                              literals=tuple(str(value).encode() for value in voice_ids))
                for key, state in self._voice_rows(items, avatar_names).items():
                    target = states[key]
                    target["avatarName"] = state.get("avatarName", "")
                    target["voicePaths"].extend(state.get("voicePaths", ()))
            for state in states.values():
                state["voicePaths"] = sorted(set(state["voicePaths"]))
            rows[index]["voice"] = states

    def _collect_file_delta(self, commits, changed_paths, hashes, rows, changed_line_ranges):
        from entry_history_diff import HistoryDiffDataError

        try:
            self._collect_readable_delta(commits, changed_paths, hashes, rows)
        except HistoryDiffDataError as error:
            self.coverage_gaps.append(f"{self.current_version}:readable:{error}")
            for side in rows:
                side.pop("readable", None)
        subtitle = sorted(path for path in changed_paths if path.startswith("Subtitle/"))
        for path in subtitle:
            ranges = changed_line_ranges(self.repo, *commits, path)
            candidates = []
            for commit, lines in zip(commits, ranges):
                self.current_commit = commit
                candidates.append(self._subtitle_rows(path, lines))
            for index, commit in enumerate(commits):
                self.current_commit = commit
                unmatched = candidates[1 - index].keys() - candidates[index].keys()
                if unmatched:
                    candidates[index].update(self._subtitle_rows(path, keys=unmatched))
            self._follow_retimed_subtitles(*candidates)
            for side, found in zip(rows, candidates):
                side["subtitle"].update(found)

    def _follow_retimed_subtitles(self, before: dict[str, dict], after: dict[str, dict]) -> None:
        """Drop lines of one file whose timing alone changed; their history moves along."""
        added = defaultdict(list)
        for key in sorted(after.keys() - before.keys(), key=lambda key: after[key]["startTime"], reverse=True):
            added[after[key]["content"]].append(key)
        for old in sorted(before.keys() - after.keys(), key=lambda key: before[key]["startTime"]):
            matches = added[before[old]["content"]]
            if not matches or self.db.execute(
                "SELECT 1 FROM entry_history_latest WHERE kind='subtitle' AND entry_key=?", (matches[-1],)
            ).fetchone():
                continue
            new = matches.pop()
            del before[old], after[new]
            self.db.execute("UPDATE entry_history SET entry_key=? WHERE kind='subtitle' AND entry_key=?", (new, old))
            self.db.execute(
                "UPDATE entry_history_latest SET entry_key=?1,lookup_key=?1 WHERE kind='subtitle' AND entry_key=?2",
                (new, old),
            )

    def _collect_readable_delta(self, commits, changed_paths, hashes, rows):
        readable = self._readable_candidates(commits, changed_paths, hashes)
        names = {Path(path).name for path in readable}
        self._readable_categories = {}
        if names:
            with closing(sqlite3.connect(self.database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                try:
                    self._readable_categories = dict(db.execute(
                        "SELECT normalized_file_name,readable_category FROM readable_meta "
                        "WHERE normalized_file_name IN (SELECT value FROM json_each(?))", (_compact(sorted(names)),)
                    ))
                except sqlite3.Error:
                    pass
        for index, commit in enumerate(commits):
            self.current_commit = commit
            metadata = self._readable_metadata(names) if readable else {}
            for path in readable:
                for key, state in self._readable_rows(path, metadata).items():
                    rows[index]["readable"][(key, state["sourceLang"])] = state

    def _reference_candidates(self, old, new, changes):
        for kind in old.keys() | new.keys():
            before, after = old.get(kind, {}), new.get(kind, {})
            for key in before.keys() | after.keys():
                states = (before.get(key), after.get(key))
                refs = tuple(_json_hash_refs(state) for state in states)
                all_refs = refs[0] | refs[1]
                structural = states[0] != states[1]
                if structural or all_refs & changes:
                    yield kind, key[0] if isinstance(key, tuple) else key, states, refs, all_refs, structural

    def _textmap_metadata(self, candidates):
        source_types = set()
        speakers = set()
        has_voice = False
        for kind, state in candidates:
            source_type = {"quest": "quest", "npc_dialogue": "dialogue"}.get(kind, state.get("sourceType") or kind)
            if source_type.lower() != "unknown":
                source_types.add(source_type.lower())
            has_voice = has_voice or kind == "voice" or bool(state.get("voicePaths"))
            speakers.update(state.get("speakerNames") or state.get("speakers") or ())
            if state.get("avatarName"):
                speakers.add(state["avatarName"])
        result = {"hasVoice": has_voice} if candidates else {}
        if source_types:
            ordered = sorted(source_types)
            result.update(sourceType=ordered[0], sourceTypes=ordered)
        if speakers:
            ordered = sorted(speakers)
            result.update(speaker=ordered[0], speakers=ordered)
        return result

    def _compare_pair(self, previous, current, changes):
        commits = (previous, current)
        changes = [change for change in changes if not (
            change[0] == "R100" and _is_base_textmap(change[1]) is not None
            and _is_base_textmap(change[1]) == _is_base_textmap(change[2])
        )]
        paths = {path for _, old, new in changes for path in (old, new) if path}
        if not paths:
            return
        trees, changed_hashes, uncertain = self._stage_text_deltas(commits, paths)
        try:
            raw_sides = self._raw_candidates(commits, changes, changed_hashes)
        finally:
            self.current_commit = current
            self._talk_rows_by_id = {}

        candidates = tuple(self._reference_candidates(*raw_sides, changed_hashes))

        for lang in self.languages:
            language = LANG_NAME_BY_CODE[lang]
            changes_by_hash = {int(key): (old, new) for key, old, new in self.db.execute(
                "SELECT text_hash,before_json,after_json FROM entry_history_changed_text WHERE lang=?", (lang,)
            )}
            selected = []
            references = set()
            for kind, key, states, refs, all_refs, structural in candidates:
                local_states = tuple(state if state is not None and state.get("sourceLang", lang) == lang else None
                                     for state in states)
                if not any(local_states) or (not structural and not all_refs & changes_by_hash.keys()):
                    continue
                selected.append((kind, key, local_states, refs))
                references.update(all_refs)
            stable_refs = references - changes_by_hash.keys()
            language_paths = [sorted(path for path in tree if _is_base_textmap(path) == language) for tree in trees]
            try:
                if not stable_refs:
                    values = [{}, {}]
                elif lang in uncertain:
                    values = [self._text_members(commit, files, stable_refs) for commit, files in zip(commits, language_paths)]
                else:
                    unchanged = self._text_members(previous, language_paths[0], stable_refs)
                    values = [unchanged, dict(unchanged)]
            except ValueError as error:
                self.coverage_gaps.append(f"{self.current_version}:references:{language}:{error}")
                continue
            for key, pair in changes_by_hash.items():
                for target, encoded in zip(values, pair):
                    if encoded is not None:
                        target[key] = decode_state(encoded)
            metadata = [defaultdict(list), defaultdict(list)]
            for kind, key, states, refs in selected:
                localized = []
                for index, (state, texts) in enumerate(zip(states, values)):
                    lookup, projected = _entry_rows_for_source(
                        kind, state, (lang,), lambda _lang, text_hash: texts.get(text_hash)
                    ).get(lang, (None, None)) if state is not None else (None, None)
                    localized.append((lookup, projected))
                    if projected is not None:
                        for text_hash in refs[index] & changes_by_hash.keys():
                            metadata[index][text_hash].append((kind, projected))
                (old_lookup, old_state), (new_lookup, new_state) = localized
                old_state, new_state = _align_states(kind, old_state, new_state)
                self._record_event(kind, key, lang, new_lookup or old_lookup, old_state, new_state)
            renumbered = self._follow_renumbered_texts(lang, changes_by_hash)
            for key, pair in changes_by_hash.items():
                if key in renumbered:
                    continue
                states = [None if encoded is None else {"hash": key, "content": values[index][key],
                            **self._textmap_metadata(metadata[index].get(key, ()))} for index, encoded in enumerate(pair)]
                lookup = _compact([key])
                self._record_event("textmap", lookup, lang, lookup, *states)
        self.db.execute("DELETE FROM entry_history_changed_text")

    def build(self) -> dict[str, Any]:
        with closing(sqlite3.connect(self.database.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            row = db.execute("SELECT v FROM app_meta WHERE k='db_current_commit'").fetchone()
        if not row:
            raise RuntimeError("The application database has no db_current_commit metadata")
        if str(row[0]) != self.target_commit:
            raise RuntimeError(
                f"Target commit {self.target_commit} does not match application database commit {row[0]}"
            )
        snapshots = self.snapshots or _version_snapshots(self.repo, self.target_commit)
        if not snapshots:
            raise RuntimeError(f"No tagged release snapshots found up to {self.target_commit}")
        self.version_order = {tag: index for index, (tag, _sha) in enumerate(snapshots, 1)}
        identity = _build_identity(self.target_commit, snapshots, self.languages)
        self._open_checkpoint(identity)
        pairs = list(zip(snapshots, snapshots[1:]))
        if self.completed_snapshots:
            print(f"Resuming history build: {self.completed_snapshots}/{len(pairs)} versions already indexed", flush=True)
        with GitObjectReader(self.repo) as reader:
            self._active_reader = reader
            for position, ((_, previous), (tag, commit)) in enumerate(pairs, 1):
                if position <= self.completed_snapshots:
                    continue
                self.current_version = tag
                self.current_commit = commit
                print(f"Indexing {tag} ({commit[:8]}) {position}/{len(pairs)}", flush=True)
                changes = _path_changes(self.repo, previous, commit)
                if position == len(pairs):
                    self.db.execute("BEGIN IMMEDIATE")
                    self._record_undo(tag)
                self._compare_pair(previous, commit, changes)
                if position == len(pairs):
                    _drop_undo_triggers(self.db)
                self._avatar_names.clear()
                self._trees.clear()
                self._save_checkpoint(identity, position)
            self._active_reader = None

        from entry_history_versions import reuse_main_versions

        # Recomputes every row, so an interrupted run can simply repeat it.
        reuse_main_versions(self.db, self.database)
        metadata = {
            "schema_version": SCHEMA_VERSION,
            "builder_version": BUILDER_VERSION,
            "target_commit": self.target_commit,
            "covered_versions": _compact([tag for tag, _sha in snapshots]),
            "covered_snapshots": _compact([
                {"tag": tag, "commit": commit} for tag, commit in snapshots
            ]),
            "languages": _compact(self.languages),
            "coverage_gaps": _compact(sorted(set(self.coverage_gaps))),
            "removed_versions": _compact(removed_versions(self.db)),
        }
        undo_version = self.db.execute("SELECT value FROM entry_history_meta WHERE key='undo_version'").fetchone()
        if undo_version:
            metadata["undo_version"] = undo_version[0]
        self.db.execute("BEGIN IMMEDIATE")
        self.db.execute("DROP TABLE entry_history_changed_text")
        self.db.execute("DELETE FROM entry_history_meta")
        self.db.executemany(
            "INSERT INTO entry_history_meta(key,value) VALUES (?,?)", metadata.items()
        )
        self.db.commit()
        # The published index is one file that read-only connections can open.
        self.db.execute("PRAGMA journal_mode=DELETE").fetchall()
        self.db.execute("PRAGMA incremental_vacuum").fetchall()
        self.db.close()
        return metadata

    def _follow_renumbered_texts(self, lang: int, changes: dict[int, tuple]) -> set[int]:
        """Find removed hashes whose text lives on under a new hash.

        6.5 and 6.7 renumbered several hundred thousand texts. Where the text
        identifies one old and one new hash, the earlier history moves along.
        """
        added, gone = defaultdict(list), defaultdict(list)
        for key, (before, after) in changes.items():
            if before is None:
                added[after].append(key)
            elif after is None:
                gone[before].append(key)
        moved = {text: keys for text, keys in gone.items() if text in added}
        indexed = {row[0] for row in self.db.execute(
            "SELECT entry_key FROM entry_history_latest WHERE kind='textmap' AND lang=?", (lang,)
        )} if moved else set()
        renames = [
            (_compact([added[text][0]]), _compact([keys[0]])) for text, keys in moved.items()
            if len(keys) == len(added[text]) == 1 and _compact([keys[0]]) in indexed
            and _compact([added[text][0]]) not in indexed
        ]
        self.db.executemany(
            "UPDATE entry_history SET entry_key=? WHERE kind='textmap' AND entry_key=? AND lang=?",
            ((new, old, lang) for new, old in renames),
        )
        self.db.executemany(
            "UPDATE entry_history_latest SET entry_key=?1,lookup_key=?1 WHERE kind='textmap' AND entry_key=?2 AND lang=?3",
            ((new, old, lang) for new, old in renames),
        )
        return {key for keys in moved.values() for key in keys}

    def _record_event(
        self,
        kind: str,
        entry_key: str,
        lang: int,
        lookup_key: str,
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
    ) -> None:
        if before == after:
            return
        if kind != "textmap" and before is not None and after is not None and (
            _without_hashes(before) == _without_hashes(after)
        ):
            # Voice and story entries are looked up by text hash.
            self.db.execute(
                "UPDATE entry_history_latest SET lookup_key=? WHERE kind=? AND entry_key=? AND lang=?",
                (lookup_key, kind, entry_key, lang),
            )
            return
        projection = self.db.execute(
            "SELECT removed_version FROM entry_history_latest "
            "WHERE kind=? AND entry_key=? AND lang=?", (kind, entry_key, lang)
        ).fetchone()
        if before is None:
            if projection is None or projection[0] is None:
                return
            event_type = "restored"
        elif after is None:
            event_type = "removed"
        else:
            event_type = "updated"
        state = after if after is not None else before
        if before is not None and after is not None:
            modified = {field for field in before.keys() | after.keys() if before.get(field) != after.get(field)}
            before = {field: before[field] for field in modified if field in before}
            after = {field: after[field] for field in modified if field in after}
        envelope = encode_state({"before": before, "after": after})
        self.db.execute(
            "INSERT INTO entry_history(kind,entry_key,lang,version_tag,version_order,event_type,state_json,commit_sha) "
            "VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(kind,entry_key,lang,version_tag) DO UPDATE SET "
            "event_type=excluded.event_type,state_json=excluded.state_json,commit_sha=excluded.commit_sha",
            (kind, entry_key, int(lang), self.current_version, self.version_order[self.current_version],
             event_type, envelope, self.current_commit),
        )

        self.db.execute(
            "INSERT INTO entry_history_latest(kind,entry_key,lang,lookup_key,created_version,updated_version,removed_version,version_order,state_json) "
            "VALUES (?,?,?,?,NULL,NULL,?,?,?) ON CONFLICT(kind,entry_key,lang) DO UPDATE SET "
            "lookup_key=excluded.lookup_key,"
            "removed_version=excluded.removed_version,version_order=excluded.version_order,state_json=excluded.state_json",
            (kind, entry_key, int(lang), lookup_key,
             self.current_version if after is None else None, self.version_order[self.current_version], encode_state(state)),
        )

def _argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data-path", type=Path,
        default=Path(os.environ.get("GTS_DATA_PATH", PROJECT_ROOT.parent / "AnimeGameData")),
        help="read-only AnimeGameData Git checkout",
    )
    parser.add_argument(
        "--database", type=Path,
        default=Path(os.environ.get("GTS_DB_PATH", SERVER_DIR / "data.db")),
        help="read-only GenshinTextSearch SQLite database",
    )
    parser.add_argument(
        "--output", type=Path,
        default=Path(os.environ.get("GTS_ENTRY_HISTORY_DB", SERVER_DIR / "entry_history.db")),
        help="atomically replaced sidecar index path",
    )
    parser.add_argument("--target-commit", help="must match app_meta.db_current_commit")
    parser.add_argument("--restart", action="store_true", help="rebuild from scratch instead of resuming or extending")
    return parser


def _read_checkpoint(db: sqlite3.Connection) -> dict[str, Any] | None:
    row = db.execute("SELECT value FROM entry_history_meta WHERE key='checkpoint'").fetchone()
    try:
        checkpoint = json.loads(row[0]) if row else None
    except ValueError:
        return None
    return checkpoint if isinstance(checkpoint, dict) and {
        "identity", "completed", "coverage_gaps"
    } <= checkpoint.keys() else None


def _partial_is_resumable(partial: Path, identity: dict[str, Any]) -> bool:
    """Check an unfinished build; a busy or unreadable file is an error, not a reason to discard it."""
    try:
        with closing(sqlite3.connect(partial.as_uri() + "?mode=rw", uri=True, timeout=1)) as db:
            if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='entry_history_meta'").fetchone():
                return False
            checkpoint = _read_checkpoint(db)
    except sqlite3.OperationalError as error:
        raise RuntimeError(f"Cannot open the unfinished build {partial} (is another build running?): {error}") from error
    except sqlite3.DatabaseError:
        return False
    return checkpoint is not None and checkpoint["identity"] == identity


def _discard_partial(partial: Path) -> None:
    for suffix in ("", "-wal", "-shm", "-journal", "-seed", "-seed-journal"):
        partial.with_name(partial.name + suffix).unlink(missing_ok=True)


def _columns(db: sqlite3.Connection, table: str) -> list[str]:
    return [row[1] for row in db.execute(f"PRAGMA table_info({table})")]


def _drop_undo_triggers(db: sqlite3.Connection) -> None:
    for undo in UNDO_TABLES.values():
        for name in ("insert", "update"):
            db.execute(f"DROP TRIGGER IF EXISTS {undo}_{name}")


def _drop_undo(db: sqlite3.Connection) -> None:
    _drop_undo_triggers(db)
    for undo in UNDO_TABLES.values():
        db.execute(f"DROP TABLE IF EXISTS {undo}")
    db.execute("DELETE FROM entry_history_meta WHERE key='undo_version'")


def _kept_snapshots(metadata: dict[str, str], identity: dict[str, Any]) -> int:
    """Count the leading snapshots of a finished index that the new build can keep."""
    if (
        metadata.get("schema_version") != identity["schema_version"]
        or metadata.get("builder_version") != identity["builder_version"]
        or json.loads(metadata.get("languages", "[]")) != identity["languages"]
    ):
        return 0
    covered = [[row["tag"], row["commit"]] for row in json.loads(metadata.get("covered_snapshots", "[]"))]
    kept = 0
    for old, new in zip(covered, identity["snapshots"]):
        if old != new:
            break
        kept += 1
    if kept == len(covered):
        return kept
    newest_only = kept == len(covered) - 1 and metadata.get("undo_version") == covered[-1][0]
    return kept if newest_only else 0


def _seed_from_index(output: Path, partial: Path, identity: dict[str, Any]) -> int:
    """Turn a copy of the finished index into a checkpoint; return the versions kept."""
    if not output.is_file():
        return 0
    seed = partial.with_name(partial.name + "-seed")
    try:
        with closing(sqlite3.connect(output.as_uri() + "?mode=ro", uri=True)) as db:
            kept = _kept_snapshots(dict(db.execute("SELECT key,value FROM entry_history_meta")), identity)
        if not kept:
            return 0
        shutil.copyfile(output, seed)
        with closing(sqlite3.connect(seed)) as db:
            if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                return 0
            metadata = dict(db.execute("SELECT key,value FROM entry_history_meta"))
            db.execute("BEGIN IMMEDIATE")
            if kept < len(json.loads(metadata["covered_snapshots"])):
                for table, undo in UNDO_TABLES.items():
                    columns = ",".join(_columns(db, table))
                    db.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT row_id FROM {undo})")
                    db.execute(f"INSERT INTO {table}(rowid,{columns}) SELECT row_id,{columns} FROM {undo} "
                               "WHERE kind IS NOT NULL")
            _drop_undo(db)
            db.execute(DDL[DDL.index("CREATE TABLE entry_history_changed_text"):])
            versions = {tag for tag, _commit in identity["snapshots"][:kept]}
            gaps = [gap for gap in json.loads(metadata.get("coverage_gaps", "[]")) if gap.split(":", 1)[0] in versions]
            db.execute("DELETE FROM entry_history_meta")
            db.execute("INSERT INTO entry_history_meta(key,value) VALUES ('checkpoint',?)", (_compact(
                {"identity": identity, "completed": kept - 1, "coverage_gaps": gaps}
            ),))
            db.commit()
        os.replace(seed, partial)
        return kept
    except (sqlite3.DatabaseError, ValueError, KeyError, TypeError) as error:
        print(f"Cannot extend {output}, rebuilding from scratch: {error}", file=sys.stderr, flush=True)
        return 0
    finally:
        seed.unlink(missing_ok=True)


def _reusable_index_counts(
    output: Path, target_commit: str, snapshots: list[tuple[str, str]], languages: list[int]
) -> tuple[int, int] | None:
    if not output.is_file():
        return None
    expected_snapshots = [{"tag": tag, "commit": commit} for tag, commit in snapshots]
    try:
        with closing(sqlite3.connect(output.as_uri() + "?mode=ro", uri=True)) as db:
            metadata = dict(db.execute("SELECT key,value FROM entry_history_meta"))
            if (
                metadata.get("schema_version") != SCHEMA_VERSION
                or metadata.get("builder_version") != BUILDER_VERSION
                or metadata.get("target_commit") != target_commit
                or json.loads(metadata.get("covered_snapshots", "[]")) != expected_snapshots
                or json.loads(metadata.get("languages", "[]")) != languages
            ):
                return None
            check = db.execute("PRAGMA quick_check").fetchone()
            if not check or check[0] != "ok":
                return None
            events = int(db.execute("SELECT count(*) FROM entry_history").fetchone()[0])
            latest = int(db.execute("SELECT count(*) FROM entry_history_latest").fetchone()[0])
            return events, latest
    except (OSError, sqlite3.Error, ValueError, TypeError):
        return None


def main(argv: list[str] | None = None) -> int:
    args = _argument_parser().parse_args(argv)
    os.environ["GTS_DB_READ_ONLY"] = "1"
    repo = args.data_path.expanduser().resolve()
    database = args.database.expanduser().resolve()
    output = args.output.expanduser().resolve()
    if not (repo / ".git").exists():
        raise SystemExit(f"AnimeGameData Git checkout not found: {repo}")
    if output == database or (output.exists() and os.path.samefile(output, database)):
        raise SystemExit("--output must not replace the application database")
    if output == repo or repo in output.parents:
        raise SystemExit("--output must not be inside the read-only AnimeGameData checkout")

    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("SELECT v FROM app_meta WHERE k='db_current_commit'").fetchone()
        languages = [int(value[0]) for value in db.execute(
            "SELECT id FROM langCode WHERE imported=1 ORDER BY id"
        )]
    if not row:
        raise RuntimeError("The application database has no db_current_commit metadata")
    target_commit = args.target_commit or str(row[0])
    if target_commit != str(row[0]):
        raise RuntimeError(
            f"Target commit {target_commit} does not match application database commit {row[0]}"
        )
    snapshots = _version_snapshots(repo, target_commit)
    if not snapshots:
        raise RuntimeError(f"No tagged release snapshots found up to {target_commit}")
    reusable = _reusable_index_counts(output, target_commit, snapshots, languages)
    if reusable:
        print(
            f"History index already current: {output} events={reusable[0]} "
            f"current_or_removed={reusable[1]} target={target_commit}",
            flush=True,
        )
        return 0

    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_name(f".{output.name}.partial.tmp")
    identity = _build_identity(target_commit, snapshots, languages)
    if partial.exists():
        resumable = _partial_is_resumable(partial, identity)
        finished = not resumable and _reusable_index_counts(partial, target_commit, snapshots, languages) is not None
        if args.restart or not (resumable or finished):
            print(f"Discarding unfinished build: {partial}", flush=True)
            _discard_partial(partial)
    else:
        finished = False
        _discard_partial(partial)
    if not args.restart and not partial.exists():
        kept = _seed_from_index(output, partial, identity)
        if kept:
            print(f"Extending the existing index after {snapshots[kept - 1][0]}", flush=True)
    try:
        if not finished or not partial.exists():
            builder = EntryHistoryBuilder(repo, target_commit, database, partial, snapshots)
            with closing(builder.db):
                builder.build()
        with closing(sqlite3.connect(partial)) as built:
            built.execute("PRAGMA journal_mode=DELETE").fetchall()
            result = built.execute("PRAGMA integrity_check").fetchone()
            event_count = int(built.execute("SELECT count(*) FROM entry_history").fetchone()[0])
            latest_count = int(built.execute("SELECT count(*) FROM entry_history_latest").fetchone()[0])
        if not result or result[0] != "ok":
            _discard_partial(partial)
            raise RuntimeError(f"Built history index failed integrity_check: {result}")
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            current = db.execute("SELECT v FROM app_meta WHERE k='db_current_commit'").fetchone()
        if not current or str(current[0]) != target_commit:
            raise RuntimeError(
                "Application database commit changed during history build; refusing to replace output"
            )
        os.replace(partial, output)
        print(
            f"History index ready: {output} events={event_count} "
            f"current_or_removed={latest_count} target={target_commit}",
            flush=True,
        )
        return 0
    except BaseException:
        if partial.exists():
            print(f"History build stopped; run the same command to resume from {partial}", file=sys.stderr, flush=True)
        raise


if __name__ == "__main__":
    raise SystemExit(main())

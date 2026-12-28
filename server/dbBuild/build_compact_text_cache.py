#!/usr/bin/env python3
"""Build a disposable read-only compact text sidecar without modifying data.db."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

_SCRIPT_DIR = Path(__file__).resolve().parent
_SERVER_DIR = _SCRIPT_DIR.parent if _SCRIPT_DIR.name == "dbBuild" else _SCRIPT_DIR
for _sys_path in (str(_SCRIPT_DIR), str(_SERVER_DIR)):
    if _sys_path not in sys.path:
        sys.path.insert(0, _sys_path)

from compact_text_cache import (  # noqa: E402
    FLAG_HAS_KNOWN_SOURCE,
    FLAG_HAS_VOICE,
    TEXT_HASH_INDEX,
)


def _parse_langs(raw_langs: str | list[int] | tuple[int, ...]) -> tuple[int, ...]:
    if isinstance(raw_langs, (list, tuple)):
        items = raw_langs
    else:
        items = [part.strip() for part in str(raw_langs).split(",") if part.strip()]
    parsed: list[int] = []
    seen: set[int] = set()
    for item in items:
        lang_id = int(item)
        if lang_id not in seen:
            seen.add(lang_id)
            parsed.append(lang_id)
    if not parsed:
        raise ValueError("At least one language ID is required")
    return tuple(sorted(parsed))


def _table_columns(connection: sqlite3.Connection, table_name: str) -> set[str]:
    return {
        row[1]
        for row in connection.execute(f"PRAGMA table_info({table_name})").fetchall()
        if len(row) > 1
    }


def _collect_voiced_hashes(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> tuple[set[int], bool]:
    voiced: set[int] = set()
    if "dialogue" in existing_tables and "voice" in existing_tables:
        d_cols = _table_columns(src, "dialogue")
        v_cols = _table_columns(src, "voice")
        if {"dialogueId", "textHash"}.issubset(d_cols) and "dialogueId" in v_cols:
            for (text_hash,) in src.execute(
                "SELECT d.textHash FROM dialogue d "
                "JOIN voice v ON v.dialogueId = d.dialogueId "
                "WHERE d.textHash IS NOT NULL"
            ):
                voiced.add(int(text_hash))

    has_fetter_voice = "fetterVoice" in existing_tables or "fetters" not in existing_tables
    if "fetters" in existing_tables and "fetterVoice" in existing_tables:
        f_cols = _table_columns(src, "fetters")
        fv_cols = _table_columns(src, "fetterVoice")
        if (
            {"avatarId", "voiceFile", "voiceFileTextTextMapHash"}.issubset(f_cols)
            and {"avatarId", "voiceFile"}.issubset(fv_cols)
        ):
            for (text_hash,) in src.execute(
                "SELECT f.voiceFileTextTextMapHash FROM fetters f "
                "JOIN fetterVoice fv ON fv.avatarId = f.avatarId AND fv.voiceFile = f.voiceFile "
                "WHERE f.voiceFileTextTextMapHash IS NOT NULL"
            ):
                voiced.add(int(text_hash))

    return voiced, has_fetter_voice


def _collect_known_source_hashes(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> set[int]:
    known: set[int] = set()
    table_columns: dict[str, set[str]] = {}

    def has_col(table_name: str, col_name: str) -> bool:
        if table_name not in existing_tables:
            return False
        cols = table_columns.get(table_name)
        if cols is None:
            cols = _table_columns(src, table_name)
            table_columns[table_name] = cols
        return col_name in cols

    source_queries: list[tuple[str, str]] = [
        ("dialogue", "textHash"),
        ("fetters", "voiceFileTextTextMapHash"),
        ("fetterStory", "storyContextTextMapHash"),
        ("fetterStory", "storyContext2TextMapHash"),
        ("quest_hash_map", "hash"),
        ("text_source_entity", "text_hash"),
        ("text_source_entity", "title_hash"),
        ("readable", "titleTextMapHash"),
    ]
    for table_name, col_name in source_queries:
        if not has_col(table_name, col_name):
            continue
        for (text_hash,) in src.execute(
            f"SELECT {col_name} FROM {table_name} WHERE {col_name} IS NOT NULL"
        ):
            known.add(int(text_hash))
    return known


def _collect_label_hashes(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> set[int]:
    """Text hashes that name searches read for every quest, chapter and readable."""
    labels: set[int] = set()
    for table_name, col_names in (
        ("quest", ("titleTextMapHash", "descTextMapHash")),
        ("chapter", ("chapterTitleTextMapHash", "chapterNumTextMapHash")),
        ("readable", ("titleTextMapHash",)),
    ):
        if table_name not in existing_tables:
            continue
        for col_name in sorted(set(col_names) & _table_columns(src, table_name)):
            labels.update(
                int(row[0])
                for row in src.execute(
                    f"SELECT DISTINCT {col_name} FROM {table_name} WHERE {col_name} IS NOT NULL"
                )
            )
    return labels


def _collect_npc_hashes(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> tuple[dict[int, list[int]], dict[int, list[int]], dict[int, tuple[int, int]]] | None:
    """Map name and dialogue hashes to NPC IDs, and version IDs to their sort rank."""
    required = {
        "npc": {"npcId", "textHash"},
        "dialogue": {"talkerType", "talkerId", "textHash"},
        "version_dim": {"id", "version_sort_key"},
        "textMap": {"updated_version_id"},
    }
    for table_name, columns in required.items():
        if table_name not in existing_tables or not columns <= _table_columns(src, table_name):
            return None
    names: dict[int, list[int]] = {}
    for npc_id, text_hash in src.execute(
        "SELECT npcId, textHash FROM npc WHERE npcId IS NOT NULL AND textHash IS NOT NULL"
    ):
        names.setdefault(int(text_hash), []).append(int(npc_id))
    npc_ids = {npc_id for ids in names.values() for npc_id in ids}
    lines: dict[int, list[int]] = {}
    for npc_id, text_hash in src.execute(
        "SELECT talkerId, textHash FROM dialogue "
        "WHERE talkerType = 'TALK_ROLE_NPC' AND textHash IS NOT NULL"
    ):
        if npc_id in npc_ids:
            lines.setdefault(int(text_hash), []).append(int(npc_id))
    # Same order as the runtime query: version_sort_key (missing = -1), then id.
    ranks = {
        int(version_id): (-1 if sort_key is None else int(sort_key), int(version_id))
        for version_id, sort_key in src.execute("SELECT id, version_sort_key FROM version_dim")
    }
    return names, lines, ranks


def _collect_npc_dialogue_groups(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> tuple[list[tuple], dict[int, set[tuple]], dict[int, tuple[int, int]]] | None:
    """Non-quest dialogue groups per NPC, each line's groups, and creation ranks.

    A group is (talkId, coopQuestId, dialogueIdFallback) with NULL stored as -1.
    """
    required = {
        "dialogue": {
            "talkerType", "talkerId", "talkId", "textHash", "dialogueId", "coopQuestId"
        },
        "questTalk": {"questId", "talkId", "coopQuestId"},
        "version_dim": {"id", "version_sort_key"},
        "textMap": {"created_version_id", "updated_version_id"},
    }
    for table_name, columns in required.items():
        if table_name not in existing_tables or not columns <= _table_columns(src, table_name):
            return None
    group_key = (
        "d.talkId, coalesce(d.coopQuestId, -1), "
        "CASE WHEN d.talkId = 0 AND d.coopQuestId IS NULL THEN d.dialogueId ELSE -1 END"
    )
    npc_groups = src.execute(
        f"SELECT d.talkerId, {group_key}, min(d.dialogueId) FROM dialogue d "
        "LEFT JOIN questTalk qt ON qt.talkId = d.talkId AND ("
        "((qt.coopQuestId IS NULL OR qt.coopQuestId = 0) AND d.coopQuestId IS NULL) "
        "OR (qt.coopQuestId > 0 AND d.coopQuestId = qt.coopQuestId)) "
        "WHERE d.talkerType = 'TALK_ROLE_NPC' AND d.talkerId IS NOT NULL "
        "AND d.talkId IS NOT NULL AND d.dialogueId IS NOT NULL AND qt.questId IS NULL "
        "GROUP BY 1, 2, 3, 4"
    ).fetchall()
    line_counts = {tuple(row[1:4]): 0 for row in npc_groups}
    lines: dict[int, set[tuple]] = {}
    for *key_parts, text_hash in src.execute(f"SELECT {group_key}, d.textHash FROM dialogue d"):
        key = tuple(key_parts)
        if key not in line_counts:
            continue
        line_counts[key] += 1
        if text_hash is not None:
            lines.setdefault(int(text_hash), set()).add(key)
    rows = [(*row, line_counts[tuple(row[1:4])]) for row in npc_groups]
    # Same order as the runtime query: version_sort_key (missing = last), then id.
    ranks = {
        int(version_id): (2147483647 if sort_key is None else int(sort_key), int(version_id))
        for version_id, sort_key in src.execute("SELECT id, version_sort_key FROM version_dim")
    }
    return rows, lines, ranks


def _collect_dialogue_quests(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> list[tuple[int, int]] | None:
    """Distinct (text hash, questId) pairs, joined the way the runtime query does."""
    for table_name, columns in (
        ("talk_dialogue_content", {"textHash", "talkId", "coopQuestId"}),
        ("questTalk", {"questId", "talkId", "coopQuestId"}),
    ):
        if table_name not in existing_tables or not columns <= _table_columns(src, table_name):
            return None
    # The runtime joins through other tables when this one is empty.
    if src.execute("SELECT 1 FROM talk_dialogue_content LIMIT 1").fetchone() is None:
        return None
    return src.execute(
        "SELECT DISTINCT d.textHash, qt.questId FROM talk_dialogue_content d "
        "JOIN questTalk qt ON qt.talkId = d.talkId AND qt.coopQuestId = d.coopQuestId "
        "WHERE d.textHash IS NOT NULL AND qt.questId IS NOT NULL ORDER BY 1, 2"
    ).fetchall()


def _collect_dialogue_lines(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> list[tuple] | None:
    """The dialogue row and voice path the runtime picks for each text hash."""
    columns = {"textHash", "talkerType", "talkerId", "talkId", "coopQuestId", "dialogueId"}
    if "dialogue" not in existing_tables or not columns <= _table_columns(src, "dialogue"):
        return None
    if "voice" not in existing_tables or not {"dialogueId", "voicePath"} <= _table_columns(
        src, "voice"
    ):
        return None
    voice_paths = dict(
        src.execute(
            "SELECT dialogueId, min(voicePath) FROM voice "
            "WHERE dialogueId IS NOT NULL AND voicePath <> '' GROUP BY dialogueId"
        )
    )
    lines: dict[int, list] = {}
    for text_hash, talker_type, talker_id, talk_id, coop_quest_id, dialogue_id in src.execute(
        "SELECT textHash, talkerType, talkerId, talkId, coopQuestId, dialogueId "
        "FROM dialogue WHERE textHash IS NOT NULL ORDER BY rowid"
    ):
        line = lines.setdefault(
            int(text_hash), [talker_type, talker_id, talk_id, coop_quest_id, None]
        )
        if line[4] is None:
            line[4] = voice_paths.get(dialogue_id)
    return [(text_hash, *line) for text_hash, line in sorted(lines.items())]


def _collect_dialogue_rows(
    src: sqlite3.Connection,
    existing_tables: set[str],
) -> list[tuple] | None:
    """Every dialogue row, or None if a row has no id, no text or a repeated id."""
    columns = ("dialogueId", "talkerType", "talkerId", "talkId", "coopQuestId", "textHash")
    if "dialogue" not in existing_tables or not set(columns) <= _table_columns(src, "dialogue"):
        return None
    rows = src.execute(f"SELECT {', '.join(columns)} FROM dialogue ORDER BY dialogueId").fetchall()
    if any(row[0] is None or row[-1] is None for row in rows):
        return None
    if len({row[0] for row in rows}) != len(rows):
        return None
    return rows


def _collect_dialogue_text_versions(
    src: sqlite3.Connection,
    dialogue_rows: list[tuple],
) -> list[tuple[int, int, int]]:
    """Distinct versions of each dialogue text over every language, not only the cached ones."""
    hashes = {row[-1] for row in dialogue_rows}
    versions = set()
    # Rows of one hash are spread over the file, so read it once from start to end.
    for text_hash, created_vid, updated_vid in src.execute(
        "SELECT hash, created_version_id, updated_version_id FROM textMap NOT INDEXED"
    ):
        if text_hash in hashes:
            versions.add(
                (
                    text_hash,
                    -1 if created_vid is None else created_vid,
                    -1 if updated_vid is None else updated_vid,
                )
            )
    return sorted(versions)


def build(
    source: Path,
    output: Path,
    *,
    langs: str | list[int] | tuple[int, ...] = "1,4,9",
    force: bool = False,
) -> dict:
    """Build a source-bound compact_text_cache.db sidecar for Genshin textMap."""
    source = source.resolve()
    output = output.absolute()
    if output.exists() and not force:
        raise FileExistsError(output)

    parsed_langs = _parse_langs(langs)
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor, candidate_name = tempfile.mkstemp(
        prefix=f".{output.name}-", suffix=".db", dir=output.parent
    )
    os.close(descriptor)
    candidate = Path(candidate_name)
    try:
        stats = _build(source, candidate, parsed_langs)
        if force:
            os.replace(candidate, output)
        else:
            os.link(candidate, output)
        return {"output": str(output), **stats}
    finally:
        candidate.unlink(missing_ok=True)


def _build(source: Path, output: Path, langs: tuple[int, ...]) -> dict:
    before = source.stat()
    wal = Path(str(source) + "-wal")
    if wal.exists() and wal.stat().st_size:
        raise RuntimeError(
            "Checkpoint the owning database WAL before building compact_text_cache.db"
        )

    digest = hashlib.sha256()
    with source.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)

    started = time.monotonic()
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src, closing(
        sqlite3.connect(output)
    ) as dst:
        existing_tables = {
            row[0]
            for row in src.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        voiced_hashes, has_fetter_voice = _collect_voiced_hashes(src, existing_tables)
        known_hashes = _collect_known_source_hashes(src, existing_tables)
        label_hashes = _collect_label_hashes(src, existing_tables)
        npc_hashes = _collect_npc_hashes(src, existing_tables)
        npc_names, npc_lines, version_ranks = npc_hashes or ({}, {}, {})
        npc_groups = _collect_npc_dialogue_groups(src, existing_tables) if npc_hashes else None
        group_rows, group_lines, created_ranks = npc_groups or ([], {}, {})
        dialogue_quests = _collect_dialogue_quests(src, existing_tables)
        dialogue_lines = _collect_dialogue_lines(src, existing_tables)
        dialogue_rows = _collect_dialogue_rows(src, existing_tables)
        tm_cols = _table_columns(src, "textMap")
        has_version_cols = (
            "created_version_id" in tm_cols and "updated_version_id" in tm_cols
        )
        dialogue_versions = (
            _collect_dialogue_text_versions(src, dialogue_rows)
            if has_version_cols and dialogue_rows is not None
            else None
        )

        dst.executescript(
            """
            PRAGMA journal_mode=OFF;
            PRAGMA synchronous=OFF;
            PRAGMA temp_store=MEMORY;
            PRAGMA page_size=8192;
            PRAGMA cache_size=-131072;
            CREATE TABLE cache_meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
            CREATE TABLE compact_text (
                lang INTEGER NOT NULL,
                id INTEGER NOT NULL,
                hash INTEGER NOT NULL,
                content TEXT NOT NULL,
                created_version_id INTEGER,
                updated_version_id INTEGER,
                flags INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (lang, id)
            ) WITHOUT ROWID;
            CREATE TABLE label_text (
                lang INTEGER NOT NULL,
                hash INTEGER NOT NULL,
                content TEXT,
                PRIMARY KEY (lang, hash)
            ) WITHOUT ROWID;
            """
        )
        metadata = {
            "format": "1",
            "game": "genshin",
            "languages": json.dumps([str(lang_id) for lang_id in langs]),
            "has_fetter_voice": "1" if has_fetter_voice else "0",
            "source_sha256": digest.hexdigest(),
            "source_size": str(before.st_size),
            "source_mtime_ns": str(before.st_mtime_ns),
            "source_inode": str(before.st_ino),
        }
        dst.executemany("INSERT INTO cache_meta VALUES (?,?)", metadata.items())

        placeholders = ",".join("?" for _ in langs)
        version_select = (
            "created_version_id, updated_version_id"
            if has_version_cols
            else "NULL AS created_version_id, NULL AS updated_version_id"
        )
        select_sql = (
            f"SELECT lang, id, hash, content, {version_select} "
            f"FROM textMap WHERE lang IN ({placeholders}) "
            "ORDER BY lang, id"
        )

        pending: list[tuple[int, int, int, str, int | None, int | None, int]] = []
        labels: list[tuple[int, int, str | None]] = []
        npc_content: dict[tuple[int, int], str] = {}
        npc_latest: dict[tuple[int, int], tuple[int, int]] = {}
        group_first: dict[tuple, tuple[int, int]] = {}
        group_latest: dict[tuple, tuple[int, int]] = {}
        count = 0
        has_null_content = False
        for lang_id, row_id, text_hash, content, created_vid, updated_vid in src.execute(
            select_sql, langs
        ):
            if text_hash is None:
                continue
            hash_int = int(text_hash)
            has_null_content = has_null_content or content is None
            if hash_int in label_hashes:
                labels.append((int(lang_id), hash_int, content))
            if content is not None:
                for npc_id in npc_names.get(hash_int, ()):
                    npc_content[int(lang_id), npc_id] = content
            rank = version_ranks.get(updated_vid)
            if rank is not None:
                for npc_id in npc_lines.get(hash_int, ()):
                    key = (int(lang_id), npc_id)
                    if key not in npc_latest or rank > npc_latest[key]:
                        npc_latest[key] = rank
            for group in group_lines.get(hash_int, ()):
                group_id = (int(lang_id), *group)
                if rank is not None and (
                    group_id not in group_latest or rank > group_latest[group_id]
                ):
                    group_latest[group_id] = rank
                first = created_ranks.get(created_vid)
                if first is not None and (
                    group_id not in group_first or first < group_first[group_id]
                ):
                    group_first[group_id] = first
            flags = 0
            if hash_int in voiced_hashes:
                flags |= FLAG_HAS_VOICE
            if hash_int in known_hashes:
                flags |= FLAG_HAS_KNOWN_SOURCE
            pending.append(
                (
                    int(lang_id),
                    int(row_id),
                    hash_int,
                    str(content or ""),
                    created_vid,
                    updated_vid,
                    flags,
                )
            )
            count += 1
            if len(pending) >= 5000:
                dst.executemany(
                    "INSERT INTO compact_text VALUES (?,?,?,?,?,?,?)", pending
                )
                pending.clear()
            if count % 250000 == 0:
                print(
                    json.dumps(
                        {"rows": count, "seconds": round(time.monotonic() - started, 1)}
                    ),
                    flush=True,
                )

        if pending:
            dst.executemany("INSERT INTO compact_text VALUES (?,?,?,?,?,?,?)", pending)
        # compact_text stores NULL as '', so lookups by hash need a source without NULLs.
        if not has_null_content:
            # Unique, so the planner prefers it to the (lang, id) key in joins.
            try:
                dst.execute(
                    f"CREATE UNIQUE INDEX {TEXT_HASH_INDEX} ON compact_text(lang, hash)"
                )
            except sqlite3.IntegrityError:
                pass
            # Without statistics SQLite scans a whole language to look up a list of hashes.
            dst.execute("ANALYZE compact_text")
        # Written last and in key order, so the labels stay on adjacent pages.
        labels.sort(key=lambda row: row[:2])
        dst.executemany("INSERT INTO label_text VALUES (?,?,?)", labels)
        npc_rows = [
            (*key, npc_content.get(key), npc_latest[key][1] if key in npc_latest else None)
            for key in sorted(npc_content.keys() | npc_latest.keys())
        ]
        if npc_hashes is not None:
            dst.execute(
                "CREATE TABLE npc_text ("
                "lang INTEGER NOT NULL, npcId INTEGER NOT NULL, content TEXT, "
                "updated_version_id INTEGER, PRIMARY KEY (lang, npcId)) WITHOUT ROWID"
            )
            dst.executemany("INSERT INTO npc_text VALUES (?,?,?,?)", npc_rows)
        if dialogue_quests is not None:
            dst.execute(
                "CREATE TABLE dialogue_quest ("
                "hash INTEGER NOT NULL, questId INTEGER NOT NULL, "
                "PRIMARY KEY (hash, questId)) WITHOUT ROWID"
            )
            dst.executemany("INSERT INTO dialogue_quest VALUES (?,?)", dialogue_quests)
        if dialogue_lines is not None:
            # talkerId mixes numbers and text, so it must keep the stored type.
            dst.execute(
                "CREATE TABLE dialogue_line ("
                "hash INTEGER PRIMARY KEY, talkerType TEXT, talkerId, talkId INTEGER, "
                "coopQuestId INTEGER, voicePath TEXT)"
            )
            dst.executemany("INSERT INTO dialogue_line VALUES (?,?,?,?,?,?)", dialogue_lines)
        if dialogue_rows is not None:
            # Same column names and types as dialogue, so queries can read either one.
            dst.execute(
                "CREATE TABLE dialogue_row ("
                "dialogueId INTEGER PRIMARY KEY, talkerType TEXT, talkerId INTEGER, "
                "talkId INTEGER, coopQuestId INTEGER, textHash INTEGER)"
            )
            dst.executemany("INSERT INTO dialogue_row VALUES (?,?,?,?,?,?)", dialogue_rows)
            dst.execute("CREATE INDEX dialogue_row_textHash ON dialogue_row(textHash)")
            dst.execute(
                "CREATE INDEX dialogue_row_talker ON dialogue_row("
                "talkerType, talkerId, talkId, coopQuestId, textHash)"
            )
            dst.execute("ANALYZE dialogue_row")
        if dialogue_versions is not None:
            dst.execute(
                "CREATE TABLE dialogue_text_version ("
                "hash INTEGER NOT NULL, created_version_id INTEGER NOT NULL, "
                "updated_version_id INTEGER NOT NULL, "
                "PRIMARY KEY (hash, created_version_id, updated_version_id)) WITHOUT ROWID"
            )
            dst.executemany("INSERT INTO dialogue_text_version VALUES (?,?,?)", dialogue_versions)
        if npc_groups is not None:
            dst.executescript(
                """
                CREATE TABLE npc_dialogue_group (
                    npcId INTEGER NOT NULL,
                    talkId INTEGER NOT NULL,
                    coopQuestId INTEGER NOT NULL,
                    dialogueIdFallback INTEGER NOT NULL,
                    sortDialogueId INTEGER NOT NULL,
                    lineCount INTEGER NOT NULL,
                    PRIMARY KEY (npcId, talkId, coopQuestId, dialogueIdFallback)
                ) WITHOUT ROWID;
                CREATE TABLE dialogue_group_version (
                    lang INTEGER NOT NULL,
                    talkId INTEGER NOT NULL,
                    coopQuestId INTEGER NOT NULL,
                    dialogueIdFallback INTEGER NOT NULL,
                    created_version_id INTEGER,
                    updated_version_id INTEGER,
                    PRIMARY KEY (lang, talkId, coopQuestId, dialogueIdFallback)
                ) WITHOUT ROWID;
                """
            )
            dst.executemany("INSERT INTO npc_dialogue_group VALUES (?,?,?,?,?,?)", group_rows)
            # Every group gets a row, so a missing row means "not covered here".
            groups = sorted({tuple(row[1:4]) for row in group_rows})
            dst.executemany(
                "INSERT INTO dialogue_group_version VALUES (?,?,?,?,?,?)",
                (
                    (
                        lang_id,
                        *group,
                        group_first.get((lang_id, *group), (None, None))[1],
                        group_latest.get((lang_id, *group), (None, None))[1],
                    )
                    for lang_id in langs
                    for group in groups
                ),
            )
        dst.commit()

        after = source.stat()
        if (after.st_ino, after.st_mtime_ns, after.st_size) != (
            before.st_ino,
            before.st_mtime_ns,
            before.st_size,
        ) or (wal.exists() and wal.stat().st_size):
            raise RuntimeError(
                "Source changed during cache build; discard candidate"
            )
        if dst.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise RuntimeError("Candidate compact_text_cache quick_check failed")

    return {
        "bytes": output.stat().st_size,
        "rows": count,
        "labels": len(labels),
        "npcs": len(npc_rows),
        "npc_groups": len(group_rows),
        "dialogue_quests": len(dialogue_quests or ()),
        "dialogue_lines": len(dialogue_lines or ()),
        "dialogue_rows": len(dialogue_rows or ()),
        "dialogue_versions": len(dialogue_versions or ()),
        "langs": list(langs),
        "source_sha256": digest.hexdigest(),
        "seconds": round(time.monotonic() - started, 1),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=_SERVER_DIR / "data.db",
        help="Path to the source data.db (default: server/data.db)",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=_SERVER_DIR / "compact_text_cache.db",
        help="Output sidecar path (default: server/compact_text_cache.db)",
    )
    parser.add_argument(
        "--langs",
        default="1,4,9",
        help="Comma-separated language codes to include (default: 1,4,9)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Atomically overwrite output if it already exists",
    )
    args = parser.parse_args(argv)
    stats = build(args.source, args.output, langs=args.langs, force=args.force)
    print(json.dumps(stats), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

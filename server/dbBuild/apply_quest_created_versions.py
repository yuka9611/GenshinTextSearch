#!/usr/bin/env python3
"""Set the first version of early quests from ``quest_created_versions.json``.

The game data this database is built from starts at 1.4, so quests released in
1.0-1.3 can only be dated from outside.  Each listed value is stored as a manual
lock, which later imports carry over and never replace with the automatic value.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

_SCRIPT_DIR = Path(__file__).resolve().parent
for _sys_path in (str(_SCRIPT_DIR), str(_SCRIPT_DIR.parent)):
    if _sys_path not in sys.path:
        sys.path.insert(0, _sys_path)

from quest_version_provenance import (  # noqa: E402
    QUEST_CREATED_VERSION_OVERRIDE_TABLE,
    QUEST_TEXT_VERSION_TABLE,
    ensure_quest_version_provenance_schema,
    raise_locked_quest_updated_versions,
)

DEFAULT_VERSIONS_PATH = _SCRIPT_DIR / "quest_created_versions.json"


def load_versions(path: Path = DEFAULT_VERSIONS_PATH) -> tuple[dict[int, str], str]:
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    versions: dict[int, str] = {}
    for row in payload["quests"]:
        quest_id = int(row["questId"])
        if quest_id in versions:
            raise ValueError(f"questId={quest_id} is listed twice")
        versions[quest_id] = str(row["version"])
    return versions, str(payload["source"])


def apply_quest_created_versions(
    cursor,
    versions: dict[int, str],
    *,
    source: str,
    resolve_version_id,
) -> dict[str, int]:
    """Lock the listed quests to their version; safe to run again."""
    ensure_quest_version_provenance_schema(cursor)
    stats = {"changed": 0, "unchanged": 0, "missing": 0}
    for quest_id, version in versions.items():
        quest = cursor.execute(
            "SELECT created_version_id FROM quest WHERE questId=?", (quest_id,)
        ).fetchone()
        if quest is None:
            stats["missing"] += 1
            continue
        version_id = resolve_version_id(version)
        lock = cursor.execute(
            f"SELECT locked_created_version_id FROM {QUEST_CREATED_VERSION_OVERRIDE_TABLE} "
            "WHERE questId=?",
            (quest_id,),
        ).fetchone()
        if quest[0] == version_id and lock is not None and lock[0] == version_id:
            stats["unchanged"] += 1
            continue
        # The candidate column keeps the automatic value the lock replaces.
        cursor.execute(
            f"""
            INSERT INTO {QUEST_CREATED_VERSION_OVERRIDE_TABLE}
                (questId, locked_created_version_id, current_created_version_id,
                 candidate_created_version_id, source, reason)
            VALUES (?, ?, ?, ?, ?, 'released_before_or_outside_source_history')
            ON CONFLICT(questId) DO UPDATE SET
                locked_created_version_id=excluded.locked_created_version_id,
                current_created_version_id=excluded.current_created_version_id,
                source=excluded.source,
                reason=excluded.reason,
                locked_at=datetime('now')
            """,
            (quest_id, version_id, version_id, version_id if quest[0] is None else quest[0], source),
        )
        cursor.execute(
            "UPDATE quest SET created_version_id=? WHERE questId=?", (version_id, quest_id)
        )
        cursor.execute(
            f"UPDATE {QUEST_TEXT_VERSION_TABLE} SET created_version_id=? WHERE questId=?",
            (version_id, quest_id),
        )
        stats["changed"] += 1
    raise_locked_quest_updated_versions(cursor)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--versions", type=Path, default=DEFAULT_VERSIONS_PATH)
    args = parser.parse_args()

    from DBConfig import DB_PATH, conn
    from versioning import get_or_create_version_id, rebuild_version_catalog

    versions, source = load_versions(args.versions)
    version_ids = {version: get_or_create_version_id(version) for version in set(versions.values())}
    cursor = conn.cursor()
    try:
        stats = apply_quest_created_versions(
            cursor, versions, source=source, resolve_version_id=version_ids.__getitem__
        )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        cursor.close()
    if stats["changed"]:
        rebuild_version_catalog(["quest"])
        conn.commit()
    print(f"{DB_PATH}: {stats}")


if __name__ == "__main__":
    main()

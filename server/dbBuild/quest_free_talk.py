"""Tie dialogue heard while walking (``Talk/FreeGroup``) to its quest.

Quest files list only part of these talks. For the rest the talk id itself
carries the quest id: ``questId * 100 + n``, or ``questId * 10000 + n`` for
nine-digit and longer ids. Such links are stored in ``questTalk`` with
``isInferred = 1`` so that search and the quest page can use them, while quest
version tracking keeps to the links the game data states.
"""

from __future__ import annotations

import glob
import os

from DBConfig import DATA_PATH, conn
from genshin_data_core.talk import extract_talk_dialogue_payload_with_schema
from import_utils import load_json_file
from quest_hash_map_utils import has_inferred_column
from server_import import import_server_module

_text_filters = import_server_module("quest_text_filters")

LONG_TALK_ID_MIN = 10**8


def infer_quest_id(talk_id: int, quest_ids) -> int | None:
    if talk_id // 100 in quest_ids:
        return talk_id // 100
    if talk_id >= LONG_TALK_ID_MIN and talk_id // 10000 in quest_ids:
        return talk_id // 10000
    return None


def ensure_inferred_column(cursor) -> None:
    if not has_inferred_column(cursor):
        cursor.execute("ALTER TABLE questTalk ADD COLUMN isInferred INTEGER NOT NULL DEFAULT 0")


def _free_talk_ids(data_path: str) -> set[int]:
    talk_ids = set()
    for path in glob.glob(os.path.join(data_path, "BinOutput", "Talk", "FreeGroup", "*.json")):
        payload = extract_talk_dialogue_payload_with_schema(load_json_file(path))
        if payload is not None:
            talk_ids.add(int(payload[1]))
    return talk_ids


def _titled_quest_ids(cursor) -> set[int]:
    """Leave out untitled, test and hidden quests; they have no useful page."""
    lang = _text_filters.get_quest_text_filter_lang_id(cursor)
    return {
        int(quest_id)
        for quest_id, title in cursor.execute(
            "SELECT q.questId, t.content FROM quest q "
            "JOIN textMap t ON t.hash=q.titleTextMapHash AND t.lang=?",
            (lang,),
        )
        if title and "$HIDDEN" not in title and not _text_filters.is_excluded_quest_text(title)
    }


def refresh_inferred_quest_talks(*, commit: bool = True, data_path: str | None = None) -> dict[str, int]:
    """Bring the inferred links in line with the imported quests and talks."""
    cursor = conn.cursor()
    try:
        ensure_inferred_column(cursor)
        stated = {row[0] for row in cursor.execute("SELECT DISTINCT talkId FROM questTalk WHERE isInferred=0")}
        spoken = {
            row[0]
            for row in cursor.execute("SELECT DISTINCT talkId FROM dialogue WHERE coalesce(coopQuestId,0)=0")
        }
        quest_ids = _titled_quest_ids(cursor)
        wanted = {
            (quest_id, talk_id)
            for talk_id in (_free_talk_ids(data_path or DATA_PATH) & spoken) - stated
            if (quest_id := infer_quest_id(talk_id, quest_ids)) is not None
        }
        current = set(cursor.execute("SELECT questId, talkId FROM questTalk WHERE isInferred=1"))
        cursor.executemany(
            "DELETE FROM questTalk WHERE isInferred=1 AND questId=? AND talkId=?", sorted(current - wanted)
        )
        cursor.executemany(
            "INSERT INTO questTalk(questId, talkId, coopQuestId, isInferred) VALUES (?,?,0,1)",
            sorted(wanted - current),
        )
        if commit:
            conn.commit()
    finally:
        cursor.close()
    stats = {"links": len(wanted), "added": len(wanted - current), "removed": len(current - wanted)}
    print(f"Inferred walking dialogue links: {stats}")
    return stats


if __name__ == "__main__":
    refresh_inferred_quest_talks()

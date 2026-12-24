import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "server" / "dbBuild"), str(ROOT / "server")]

import databaseHelper
import questImport
import quest_free_talk
from quest_hash_map_utils import refresh_quest_hash_map_for_quest_ids


def test_infer_quest_id_reads_both_number_forms():
    quests = {73219, 76016, 7601612}
    assert quest_free_talk.infer_quest_id(7321912, quests) == 73219
    assert quest_free_talk.infer_quest_id(760161299, {76016}) == 76016
    # The longer quest number wins when both exist.
    assert quest_free_talk.infer_quest_id(760161201, quests) == 7601612
    assert quest_free_talk.infer_quest_id(7601612, {760}) is None


@pytest.fixture
def database(tmp_path, monkeypatch):
    db = sqlite3.connect(":memory:")
    db.executescript((ROOT / "server/dbBuild/databaseDDL.sql").read_text(encoding="utf8"))
    lang = db.execute("SELECT id FROM langCode WHERE codeName='TextMapCHS.json'").fetchone()[0]
    folder = tmp_path / "BinOutput" / "Talk" / "FreeGroup"
    folder.mkdir(parents=True)
    texts = {1: "流沙如泪的神殿", 2: "(test)隐藏$HIDDEN", 3: "任务内对白", 4: "这里的沙堆消散了！", 5: "隐藏任务对白"}
    db.executemany("INSERT INTO textMap(lang,hash,content) VALUES (?,?,?)", [(lang, *row) for row in texts.items()])
    db.executemany("INSERT INTO quest(questId,titleTextMapHash) VALUES (?,?)", [(73219, 1), (70806, 2)])
    db.execute("INSERT INTO questTalk(questId,talkId,stepTitleTextMapHash,coopQuestId) VALUES (73219,7321950,0,0)")
    for talk_id, text_hash in ((7321950, 3), (7321912, 4), (7080603, 5)):
        dialogue_id = talk_id * 100 + 1
        db.execute(
            "INSERT INTO dialogue(talkerType,talkerId,talkId,textHash,dialogueId) VALUES ('TALK_ROLE_NPC',1005,?,?,?)",
            (talk_id, text_hash, dialogue_id),
        )
        db.execute(
            "INSERT INTO talk_dialogue_link(talkId,coopQuestId,dialogueId) VALUES (?,0,?)", (talk_id, dialogue_id)
        )
        (folder / f"{talk_id}.json").write_text(json.dumps({"talkId": talk_id, "dialogList": [{
            "id": dialogue_id, "talkContentTextMapHash": text_hash,
            "talkRole": {"type": "TALK_ROLE_NPC", "id": "1005"}}]}), encoding="utf8")
    for module in (quest_free_talk, databaseHelper):
        monkeypatch.setattr(module, "conn", db)
    for cache in ("table", "column"):
        monkeypatch.setitem(databaseHelper._CACHE, cache, {})
    monkeypatch.setattr(databaseHelper.config, "getSourceLanguage", lambda: lang)
    quest_free_talk.refresh_inferred_quest_talks(data_path=str(tmp_path))
    yield db, tmp_path
    db.close()


def _inferred(db):
    return db.execute("SELECT questId,talkId FROM questTalk WHERE isInferred=1").fetchall()


def test_refresh_links_unlisted_walking_dialogue_and_is_repeatable(database):
    db, data_path = database
    # The listed talk keeps its stated link; the hidden test quest gets none.
    assert _inferred(db) == [(73219, 7321912)]
    assert quest_free_talk.refresh_inferred_quest_talks(data_path=str(data_path)) == {
        "links": 1, "added": 0, "removed": 0}

    db.execute("INSERT INTO questTalk(questId,talkId,coopQuestId) VALUES (70806,7321912,0)")
    assert quest_free_talk.refresh_inferred_quest_talks(data_path=str(data_path))["removed"] == 1
    assert _inferred(db) == []


def test_quest_page_puts_walking_dialogue_last(database):
    assert databaseHelper.getTalkQuestId(7321912) == 73219
    assert databaseHelper.selectInferredQuestTalkIds(73219) == {7321912}
    assert databaseHelper.countQuestDialogues(73219) == 2
    assert [row[4] for row in databaseHelper.selectQuestDialoguesPaged(73219)] == [7321950, 7321912]


def test_inferred_links_stay_out_of_quest_change_tracking(database):
    db, _ = database
    cursor = db.cursor()
    assert [row[0] for row in questImport._fetch_existing_quest_talk_rows(cursor, 73219)] == [7321950]
    refresh_quest_hash_map_for_quest_ids(cursor, [73219])
    assert set(cursor.execute("SELECT hash FROM quest_hash_map WHERE source_type='dialogue'")) == {(3,)}


def test_stated_link_replaces_inferred_one(database):
    db, _ = database
    db.execute(questImport._build_quest_talk_insert_sql(upsert_step_title=True), (73219, 7321912, None, 0))
    assert _inferred(db) == []

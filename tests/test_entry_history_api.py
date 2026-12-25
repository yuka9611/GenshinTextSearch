import json
import sqlite3
from types import SimpleNamespace

import pytest
from flask import Flask

import config
import entry_history
from controllers import api
from dbBuild.entry_history_quest import enrich_quest_from_talks
from entry_history import compact


@pytest.fixture
def history_api(tmp_path, monkeypatch):
    runtime = tmp_path / "data.db"
    history = tmp_path / "entry_history.db"
    with sqlite3.connect(runtime) as connection:
        connection.executescript("CREATE TABLE app_meta(k, v); INSERT INTO app_meta VALUES ('db_current_commit', 'a');")
    with sqlite3.connect(history) as connection:
        connection.executescript("""
            CREATE TABLE entry_history_meta(key, value);
            CREATE TABLE entry_history(kind, entry_key, lang, version_tag, event_type, state_json, commit_sha, version_order);
            CREATE TABLE entry_history_latest(kind, entry_key, lang, lookup_key, created_version, updated_version,
                                              removed_version, version_order, state_json);
        """)
        connection.executemany("INSERT INTO entry_history_meta VALUES (?, ?)", {
            "schema_version": "1", "target_commit": "a", "covered_versions": '["7.0", "7.1", "7.2"]',
        }.items())

    def add(kind, key, lookup, state, *, lang=1, removed_version="7.2", order=3, before=None, event_type=None):
        state = dict(state)
        version = removed_version or "7.1"
        event_type = event_type or ("removed" if removed_version else "updated")
        old = (before or state) if removed_version else before
        with sqlite3.connect(history) as connection:
            connection.execute("INSERT INTO entry_history_latest VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (
                kind, key, lang, compact(lookup), "7.0", "7.1", removed_version, order, compact(state),
            ))
            connection.execute("INSERT INTO entry_history VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (
                kind, key, lang, version, event_type,
                compact({"before": old, "after": None if removed_version else state}), "a", order,
            ))

    monkeypatch.setattr(config, "get_db_path", lambda: runtime)
    monkeypatch.delenv("GTS_ENTRY_HISTORY_DB", raising=False)
    monkeypatch.setattr(api, "_get_controllers", lambda: SimpleNamespace(
        _normalize_source_type_filter=lambda value: value,
        getTranslateObj=lambda *_args, **_kw: ([], 0),
        searchNameEntries=lambda *_args, **_kw: {"quests": [], "readables": []},
        searchNpcDialogueEntries=lambda *_args, **_kw: {"npcs": []},
        getNpcDialogues=lambda *_args, **_kw: {"groups": [], "totalGroups": 0},
        getAvatarStories=lambda *_args: {"stories": []},
        getAvatarVoices=lambda *_args: {"voices": []},
        searchAvatarStoriesByFilters=lambda **_kw: {"stories": []},
        searchAvatarVoicesByFilters=lambda **_kw: {"voices": []},
        searchCatalog=lambda *_args, **_kw: {"contents": [], "total": 0},
    ))
    app = Flask(__name__)
    app.config["TESTING"] = True
    app.register_blueprint(api.api_bp)
    return app.test_client(), add, runtime


@pytest.mark.parametrize("route,kind,lookup,state,options,section", [
    ("keywordQuery", "textmap", [10], {"hash": 10, "content": "旧文本"}, {"keyword": "旧"}, None),
    ("keywordQuery", "subtitle", ["a|1|1.000|2.000"], {"fileName": "a", "content": "旧字幕"}, {"keyword": "旧"}, None),
    ("nameSearch", "quest", [10], {"questId": 10, "title": "旧任务", "sourceType": "WQ"}, {"questSourceType": "WQ"}, "quests"),
    ("nameSearch", "readable", ["book"], {"fileName": "book", "title": "旧读物", "readableCategory": "BOOK"}, {"readableCategory": "BOOK"}, "readables"),
    ("npcDialogueSearch", "npc", [10], {"npcId": 10, "name": "旧名称"}, {}, "npcs"),
    ("npcDialogues", "npc_dialogue", [10, None, None], {"talkId": 10, "npcIds": [7], "lines": ["旧对白"]}, {"npcId": 7}, "groups"),
    ("avatarVoiceSearch", "voice", [1, 10], {"avatarId": 1, "contextHash": 10, "title": "旧语音"}, {"avatarIds": [1]}, "voices"),
    ("avatarVoice", "voice", [1, 10], {"avatarId": 1, "contextHash": 10, "title": "旧语音"}, {"avatarId": 1}, "voices"),
    ("avatarStorySearch", "story", [1, 10], {"avatarId": 1, "contextHash": 10, "title": "旧故事"}, {"avatarIds": [1]}, "stories"),
    ("avatarStory", "story", [1, 10], {"avatarId": 1, "contextHash": 10, "title": "旧故事"}, {"avatarId": 1}, "stories"),
    ("catalogSearch", "catalog", [4, 10], {"entityId": 10, "sourceTypeCode": 4, "subCategory": 3, "title": "旧条目"}, {"sourceTypeCode": 4, "subCategory": 3}, None),
])
def test_removed_result_keeps_old_content_and_opens_history(history_api, route, kind, lookup, state, options, section):
    client, add, _ = history_api
    add(kind, "stable", lookup, state)
    response = client.post(f"/api/{route}", json={"langCode": 1, "searchLang": 1, "removedVersion": "7.2", **options})
    assert response.status_code == 200
    contents = response.json["data"]["contents"]
    rows = contents[section] if section else contents
    assert len(rows) == 1
    entry = rows[0]
    assert entry["entryStatus"] == "removed"
    assert entry["removedVersion"] == "7.2"
    details = client.post("/api/entryHistory", json={"entryHistoryId": entry["entryHistoryId"], "langCode": 1}).json["data"]
    assert details["total"] == 1
    assert details["events"][0]["kind"] == "removed"
    assert details["events"][0]["changes"]


def test_all_uses_one_punctuation_mode_before_paginating(history_api, monkeypatch):
    client, add, _ = history_api
    add("textmap", "exact", [1], {"hash": 1, "content": "《旧》"})
    add("textmap", "other", [2], {"hash": 2, "content": "另一段旧"})
    add("textmap", "current", [3], {"hash": 3, "content": "后来旧"}, removed_version=None, before={"content": "原文"})

    def current(term, *_args, page, **_kw):
        if term == "《旧》":
            return [], 0
        return ([{"hash": 3}] if page == 1 else [], 1)

    monkeypatch.setattr(api, "_get_controllers", lambda: SimpleNamespace(getTranslateObj=current))
    payload = {"langCode": 1, "entryStatus": "all", "pageSize": 1}
    exact = client.post("/api/keywordQuery", json={**payload, "keyword": "《旧》", "page": 2}).json["data"]
    assert (exact["total"], exact["contents"]) == (1, [])
    chronicle = client.post("/api/keywordQuery", json={**payload, "keyword": "旧"}).json["data"]
    assert chronicle["total"] == 3
    entry = chronicle["contents"][0]
    assert entry["entryStatus"] == "current"
    detail = client.post("/api/entryHistory", json={"entryHistoryId": entry["entryHistoryId"]}).json["data"]
    assert detail["events"][0]["changes"] == [{"field": "正文", "before": "原文", "after": "后来旧"}]
    second = client.post("/api/keywordQuery", json={**payload, "keyword": "旧", "page": 2}).json["data"]
    assert [row["hash"] for row in second["contents"]] == [1]


def test_mismatched_index_does_not_block_current_search(history_api):
    client, _, runtime = history_api
    with sqlite3.connect(runtime) as connection:
        connection.execute("UPDATE app_meta SET v='b'")
    assert client.get("/api/entryHistoryMeta").json["data"]["available"] is False
    assert client.post("/api/keywordQuery", json={"keyword": "abc", "langCode": 1}).status_code == 200
    assert client.post("/api/keywordQuery", json={"keyword": "", "langCode": 1, "entryStatus": "removed"}).status_code == 503


def test_meta_lists_removal_versions_newest_first_and_prefers_the_stored_list(history_api):
    client, add, runtime = history_api
    add("textmap", "old", [1], {"hash": 1}, removed_version="7.1", order=2)
    add("textmap", "new", [2], {"hash": 2}, removed_version="7.2", order=3)
    add("textmap", "current", [3], {"hash": 3}, removed_version=None)
    assert client.get("/api/entryHistoryMeta").json["data"]["removedVersions"] == ["7.2", "7.1"]
    with sqlite3.connect(runtime.with_name("entry_history.db")) as connection:
        connection.execute("INSERT INTO entry_history_meta VALUES ('removed_versions', '[\"7.2\"]')")
    assert client.get("/api/entryHistoryMeta").json["data"]["removedVersions"] == ["7.2"]


def test_removed_keywords_combine_alternate_source_speaker_voice_and_version(history_api):
    client, add, _ = history_api
    state = {"hash": 1, "content": "旧对白", "sourceType": "dialogue", "sourceTypes": ["dialogue", "quest"],
             "speakers": ["凯亚", "迪卢克"], "hasVoice": True}
    add("textmap", "matching", [1], state)
    add("textmap", "silent", [2], {**state, "hash": 2, "hasVoice": False})
    add("textmap", "older", [3], {**state, "hash": 3}, removed_version="7.1", order=2)
    payload = {"keyword": "旧对白", "langCode": 1, "sourceType": "quest", "speaker": "迪卢克",
               "voiceFilter": "with", "removedVersion": "7.2"}
    data = client.post("/api/keywordQuery", json=payload).json["data"]
    assert data["total"] == 1
    assert [row["hash"] for row in data["contents"]] == [1]


def test_history_detail_pages_events_for_one_language(history_api):
    client, add, runtime = history_api
    add("textmap", "stable", [7], {"hash": 7, "content": "新版"}, removed_version=None, order=3,
        before={"content": "较早版本"}, event_type="restored")
    add("textmap", "stable", [7], {"hash": 7, "content": "Older English"}, lang=4)
    with sqlite3.connect(runtime.with_name("entry_history.db")) as connection:
        connection.execute("INSERT INTO entry_history VALUES ('textmap', 'stable', 1, '7.0', 'updated', ?, 'a', 1)",
                           (compact({"before": {"content": "初版"}, "after": {"content": "较早版本"}}),))

    payload = {"entryHistoryId": compact(["textmap", "stable", 1]), "langCode": 1, "pageSize": 1}
    first = client.post("/api/entryHistory", json=payload).json["data"]
    second = client.post("/api/entryHistory", json={**payload, "page": 2}).json["data"]
    assert first["total"] == second["total"] == 2
    assert [(first["events"][0]["version"], first["events"][0]["kind"]),
            (second["events"][0]["version"], second["events"][0]["kind"])] == [("7.1", "restored"), ("7.0", "updated")]


def test_quest_history_uses_only_its_dialogue_scope():
    quest = {"talkIds": [20, 10, 20], "textHashes": [1]}
    talks = {
        10: [{"coopQuestId": 15, "dialogues": [{"dialogueId": 1, "textHash": 999}]},
             {"npcIds": [7], "speakerHashes": [71], "dialogues": [
                 {"dialogueId": 2, "textHash": 5}, {"dialogueId": 1, "textHash": 4},
             ]}],
        20: [{"speakerLabels": ["派蒙"], "dialogues": [{"dialogueId": 3, "textHash": 5}]}],
    }
    result = enrich_quest_from_talks(quest, talks)
    assert [line["textHash"] for line in result["dialogues"]] == [4, 5, 5]
    assert result["textHashes"] == [1, 4, 5]
    assert result["speakerHashes"] == [71]
    assert result["speakerLabels"] == ["派蒙"]
    assert quest["textHashes"] == [1]


def test_detail_lists_only_gaps_that_can_affect_the_entry(history_api):
    client, add, runtime = history_api
    with sqlite3.connect(runtime.with_name("entry_history.db")) as connection:
        connection.execute("INSERT INTO entry_history_meta VALUES ('coverage_gaps', ?)", (json.dumps([
            "7.0:textmap:IT", "7.1:catalog:catalog:dependency:unresolved:ExcelBinOutput/GCGKeywordExcelConfigData.json",
            "7.1:catalog:catalog:hash-reference:unresolved:ExcelBinOutput/GCGKeywordExcelConfigData.json",
        ]),))
    cases = [("textmap", "[1]", [1], 1, []), ("textmap", "[2]", [2], 8, ["7.0"]), ("subtitle", '["a"]', ["a"], 8, []),
             ("catalog", "[1,2]", [1, 2], 1, []), ("catalog", "[15,2]", [15, 2], 1, ["7.1"])]
    for kind, key, lookup, lang, expected in cases:
        add(kind, key, lookup, {"content": "文本"}, lang=lang)
        data = client.post("/api/entryHistory", json={
            "entryHistoryId": json.dumps([kind, key, lang]), "langCode": lang, "page": 1, "pageSize": 20}).get_json()["data"]
        assert (data["coverageGaps"], data["latest"]["coverageIncomplete"]) == (expected, bool(expected))


def test_event_hides_empty_and_code_only_changes():
    gone = {"before": {"title": "旧语音", "voicePaths": [], "sourceType": "voice"}, "after": None}
    moved = {"before": {"title": "任务", "sourceType": "WQ"}, "after": {"title": "任务", "sourceType": "LQ"}}

    assert [change["field"] for change in entry_history._event("1.6", "removed", gone)["changes"]] == ["标题"]
    assert [change["field"] for change in entry_history._event("1.6", "updated", moved)["changes"]] == ["来源"]

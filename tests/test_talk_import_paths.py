import json
import os
import sqlite3
import sys


DBBUILD_DIR = os.path.normpath(
    os.path.join(os.path.dirname(__file__), os.pardir, "server", "dbBuild")
)
if DBBUILD_DIR not in sys.path:
    sys.path.insert(0, DBBUILD_DIR)

import diffUpdate
import databaseHelper
import history_backfill
import questImport
from genshin_data_core.access import FilesystemGameDataAccess
from genshin_data_core.sources import (
    ANECDOTE_SOURCE_STATUS_IMPORTABLE,
    ANECDOTE_SOURCE_STATUS_MAPPING_MISS,
    QuestSourceResolver,
    extract_anecdote_core_fields,
    extract_storyboard_group_talk_ids,
)
from genshin_data_core.talk import (
    extract_talk_id,
    is_non_dialog_talk_obj,
    normalize_talk_dialogue_rows,
)


def _quest_source_resolver(root) -> QuestSourceResolver:
    return QuestSourceResolver(FilesystemGameDataAccess(str(root)))


class _DummyCursor:
    def execute(self, *_args, **_kwargs):
        return self

    def close(self):
        return None


class _DummyConn:
    def cursor(self):
        return _DummyCursor()

    def commit(self):
        return None

    def rollback(self):
        return None


class _DummyProgress:
    def __init__(self, *_args, **_kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def update(self):
        return None


def _create_dialogue_tables(connection: sqlite3.Connection):
    connection.execute(
        """
        CREATE TABLE dialogue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            talkerType TEXT,
            talkerId INTEGER,
            talkId INTEGER,
            textHash INTEGER,
            dialogueId INTEGER UNIQUE,
            coopQuestId INTEGER
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE talk_dialogue_link (
            talkId INTEGER NOT NULL,
            coopQuestId INTEGER NOT NULL DEFAULT 0,
            dialogueId INTEGER NOT NULL,
            PRIMARY KEY (talkId, coopQuestId, dialogueId)
        )
        """
    )


def _create_quest_tables(connection: sqlite3.Connection):
    connection.execute(
        """
        CREATE TABLE quest (
            questId INTEGER PRIMARY KEY,
            titleTextMapHash INTEGER,
            descTextMapHash INTEGER,
            longDescTextMapHash INTEGER,
            chapterId INTEGER,
            source_type TEXT,
            source_code_raw TEXT
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE questTalk (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            questId INTEGER,
            talkId INTEGER,
            stepTitleTextMapHash INTEGER,
            coopQuestId INTEGER NOT NULL DEFAULT 0
        )
        """
    )


def test_talk_normalizer_prefers_new_schema_but_keeps_multiple_valid_hashes():
    rows = normalize_talk_dialogue_rows(
        [
            (3, [(101, 9001, 1, "OLD"), (102, 9002, 1, "OLD")]),
            (1, [(101, 9003, 2, "NEW"), (102, 9004, 2, "NEW")]),
            (1, [(101, 9005, 3, "NEW-OTHER")]),
        ],
        valid_text_hashes={9003, 9004, 9005},
    )

    assert rows == [
        (101, 9003, 2, "NEW"),
        (101, 9005, 3, "NEW-OTHER"),
        (102, 9004, 2, "NEW"),
    ]


def test_prune_invalid_talk_data_repairs_links_projections_and_hash_maps(monkeypatch):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_text_filter_tables(connection)
    connection.execute(
        "CREATE TABLE textMap(hash INTEGER, lang TEXT, content TEXT, created_version_id INTEGER)"
    )
    connection.execute(
        "CREATE TABLE quest(questId INTEGER PRIMARY KEY, titleTextMapHash INTEGER, descTextMapHash INTEGER, longDescTextMapHash INTEGER, created_version_id INTEGER, source_type TEXT, source_code_raw TEXT)"
    )
    connection.execute(
        "CREATE TABLE questTalk(questId INTEGER, talkId INTEGER, stepTitleTextMapHash INTEGER, coopQuestId INTEGER DEFAULT 0)"
    )
    connection.execute(
        "CREATE TABLE quest_hash_map(questId INTEGER, hash INTEGER, source_type TEXT, PRIMARY KEY(questId, hash, source_type))"
    )
    questImport._ensure_talk_dialogue_link_schema(connection.cursor())
    connection.execute(
        "INSERT INTO textMap VALUES (11, 'chs', '有效对白', 1)"
    )
    connection.execute(
        "INSERT INTO quest VALUES (76214, 0, 0, 0, 1, 'quest', 'quest')"
    )
    connection.execute("INSERT INTO questTalk VALUES (76214, 100, 0, 0)")
    connection.executemany(
        "INSERT INTO talk_dialogue_link VALUES (?,?,?)",
        [(100, 0, 1), (100, 0, 999)],
    )
    connection.executemany(
        "INSERT INTO talk_dialogue_content VALUES (?,?,?,?,?,?)",
        [(100, 0, 1, 11, 7, 'NPC'), (100, 0, 1, 99, 7, 'NPC'), (100, 0, 999, 0, 7, 'NPC')],
    )
    connection.executemany(
        "INSERT INTO dialogue(dialogueId, talkerId, talkerType, talkId, textHash, coopQuestId) VALUES (?,?,?,?,?,?)",
        [(1, 7, 'NPC', 100, 99, None), (999, 7, 'NPC', 100, 99, None)],
    )
    connection.executemany(
        "INSERT INTO quest_hash_map VALUES (?,?,?)",
        [(76214, 11, 'dialogue'), (76214, 99, 'dialogue')],
    )
    connection.commit()

    monkeypatch.setattr(questImport, "conn", connection)
    stats = questImport.pruneInvalidTalkData(commit=True)

    assert stats["invalid_content_deleted"] == 2
    assert stats["orphan_links_deleted"] == 1
    assert connection.execute(
        "SELECT dialogueId, textHash FROM dialogue ORDER BY dialogueId"
    ).fetchall() == [(1, 11)]
    assert connection.execute(
        "SELECT dialogueId, textHash FROM talk_dialogue_content"
    ).fetchall() == [(1, 11)]
    assert connection.execute(
        "SELECT dialogueId FROM talk_dialogue_link"
    ).fetchall() == [(1,)]
    assert connection.execute(
        "SELECT hash FROM quest_hash_map WHERE source_type='dialogue'"
    ).fetchall() == [(11,)]
    assert stats["remaining_invalid_content"] == 0
    assert stats["remaining_orphan_links"] == 0


def _create_text_filter_tables(connection: sqlite3.Connection):
    connection.execute(
        """
        CREATE TABLE langCode (
            id INTEGER PRIMARY KEY,
            codeName TEXT
        )
        """
    )


def test_resolve_talk_file_path_supports_windows_and_posix_rel_paths(monkeypatch, tmp_path):
    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    expected = os.path.join(str(tmp_path), "BinOutput", "Talk", "Quest", "foo.json")

    assert os.path.normpath(questImport._resolve_talk_file_path("Quest/foo.json")) == os.path.normpath(expected)
    assert os.path.normpath(questImport._resolve_talk_file_path(r"Quest\foo.json")) == os.path.normpath(expected)


def test_diff_talk_scope_normalizes_non_coop_to_zero_for_reused_talk_ids():
    talk = {"IOKNFDJFGDH": 9904101, "PFALHAKIILD": []}

    ordinary = diffUpdate._extract_talk_scope("Quest/9904101.json", talk)
    coop = diffUpdate._extract_talk_scope("Coop/9904101_1.json", talk)

    assert ordinary == (9904101, 0)
    assert coop == (9904101, 9904101)
    assert sorted({ordinary, coop}) == [ordinary, coop]


def test_import_all_talk_items_uses_posix_logical_paths(monkeypatch, tmp_path):
    talk_dir = tmp_path / "BinOutput" / "Talk" / "Quest"
    talk_dir.mkdir(parents=True)
    (talk_dir / "foo.json").write_text("{}", encoding="utf-8")
    nested_dir = talk_dir / "Nested"
    nested_dir.mkdir()
    (nested_dir / "bar.json").write_text("{}", encoding="utf-8")

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", _DummyConn())
    monkeypatch.setattr(questImport, "LightweightProgress", _DummyProgress)
    monkeypatch.setattr(questImport, "_print_skip_summary", lambda *args, **kwargs: None)

    assert questImport._list_talk_files() == ["Quest/foo.json", "Quest/Nested/bar.json"]


def test_import_all_talk_items_merges_duplicate_logical_talk_scopes(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    for folder, dialogue_id, text_hash in (
        ("Activity", 990410101, 3728079010),
        ("FreeGroup", 990410201, 2436563274),
    ):
        talk_dir = tmp_path / "BinOutput" / "Talk" / folder
        talk_dir.mkdir(parents=True)
        (talk_dir / "same.json").write_text(
            json.dumps(
                {
                    "IOKNFDJFGDH": 9904101,
                    "PFALHAKIILD": [
                        {
                            "OIFGMOHKPOI": dialogue_id,
                            "OACNIBLFFDI": text_hash,
                            "LFGCLNLPAPB": {
                                "_id": "1005",
                                "_type": "TALK_ROLE_NPC",
                            },
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(
        questImport,
        "_refresh_quest_hash_map_for_talk_ids",
        lambda *args, **kwargs: None,
    )
    monkeypatch.setattr(questImport, "LightweightProgress", _DummyProgress)
    questImport._set_talk_dialogue_link_presence(None)

    assert questImport.importAllTalkItems(commit=False) == 2
    assert connection.execute(
        "SELECT dialogueId FROM talk_dialogue_link ORDER BY dialogueId"
    ).fetchall() == [(990410101,), (990410201,)]
    assert connection.execute(
        "SELECT dialogueId, textHash FROM dialogue ORDER BY dialogueId"
    ).fetchall() == [
        (990410101, 3728079010),
        (990410201, 2436563274),
    ]
    assert connection.execute(
        "SELECT talkId, coopQuestId, dialogueId, textHash FROM talk_dialogue_content "
        "ORDER BY talkId, dialogueId, textHash"
    ).fetchall() == [
        (9904101, 0, 990410101, 3728079010),
        (9904101, 0, 990410201, 2436563274),
    ]


def test_diff_update_analyze_diff_tracks_talk_paths_with_forward_slashes():
    plan = diffUpdate._analyze_diff(
        [
            {
                "action": "M",
                "old_path": r"BinOutput\Talk\Quest\foo.json",
                "new_path": r"BinOutput\Talk\Quest\foo.json",
            }
        ]
    )

    assert plan["talk_changed"] == {"Quest/foo.json"}


def test_diff_update_analyze_diff_marks_new_qianxing_entity_excels():
    plan = diffUpdate._analyze_diff(
        [
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BeyondEmojiExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BeyondPoseExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BeyondTransferEffectExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BeyondHallExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BeyondHallFacilityExcelConfigData.json"},
        ]
    )

    assert plan["entity_sources"] is True


def test_diff_update_analyze_diff_marks_readable_meta_refresh_triggers():
    plan = diffUpdate._analyze_diff(
        [
            {"action": "M", "old_path": None, "new_path": "Readable/CHS/Book1039.txt"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/MaterialExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "ExcelBinOutput/BooksCodexExcelConfigData.json"},
            {"action": "M", "old_path": None, "new_path": "TextMap/TextMapCHS.json"},
        ]
    )

    assert plan["readable_meta"] is True
    assert plan["entity_sources"] is True


def test_process_textmap_stage_collects_actual_changed_hash_scope(monkeypatch):
    plan = {
        "textmap_bases": {"TextMapCHS.json"},
        "changed_textmap_hashes_by_base": {},
        "textmap_scope_failed": False,
    }

    monkeypatch.setattr(
        diffUpdate,
        "_collect_textmap_groups",
        lambda: {"TextMapCHS.json": ["TextMapCHS.json"]},
    )
    monkeypatch.setattr(
        diffUpdate.textMapImport,
        "importTextMapForDiff",
        lambda *_args, **_kwargs: {100, "200"},
    )

    diffUpdate._process_textmap_stage(plan, prune_missing=True, target_version="6.5")

    assert plan["changed_textmap_hashes_by_base"] == {"TextMapCHS.json": {100, 200}}
    assert plan["textmap_scope_failed"] is False


def test_process_quest_by_textmap_stage_uses_changed_textmap_hash_scope(monkeypatch):
    seen = {}

    class Cursor:
        rowcount = 0

        def execute(self, *_args, **_kwargs):
            return self

        def fetchone(self):
            return (0,)

        def close(self):
            return None

    class Conn:
        def cursor(self):
            return Cursor()

        def commit(self):
            return None

    def fake_apply(_cursor, **kwargs):
        seen["changed_hashes"] = kwargs.get("changed_hashes")
        return {
            "quest_updated_by_textmap": 0,
            "quest_created_backfilled": 0,
            "quest_updated_backfilled": 0,
        }

    monkeypatch.setattr(diffUpdate, "conn", Conn())
    monkeypatch.setattr(diffUpdate, "get_or_create_version_id", lambda _version: 65)
    monkeypatch.setattr(diffUpdate, "_meta_set_many", lambda _payload: None)
    monkeypatch.setattr(history_backfill, "apply_quest_version_delta_from_textmap", fake_apply)

    diffUpdate._process_quest_by_textmap_stage(
        {
            "textmap_bases": {"TextMapCHS.json"},
            "quest_related": False,
            "talk_changed": set(),
            "talk_deleted": set(),
            "changed_textmap_hashes_by_base": {"TextMapCHS.json": {100, 200}},
            "textmap_scope_failed": False,
        },
        target_version="6.5",
    )

    assert seen["changed_hashes"] == {100, 200}


def test_diff_update_resolve_talk_keys_supports_aadkdkpmgno_schema():
    obj = {
        "AADKDKPMGNO": 7008901,
        "GALIDJOEHOC": [
            {
                "NFIEHACCECI": 700890101,
                "AIGJBMCHCJG": 3728079010,
            }
        ],
    }

    assert diffUpdate._resolve_talk_keys(obj) == "AADKDKPMGNO"


def test_diff_update_resolve_talk_keys_supports_kfcnjpjojla_schema():
    obj = {
        "KFCNJPJOJLA": 7051603,
        "MEGMIMEDODJ": "FREE",
        "IOEDPLCPFFB": [
            {
                "GMOMCKNPBGE": 705160301,
                "HJJLLECCCPI": 2329597154,
                "DGGDDIMMIDO": {
                    "_id": "1561",
                    "_type": "TALK_ROLE_NPC",
                },
            }
        ],
    }

    assert diffUpdate._resolve_talk_keys(obj) == "KFCNJPJOJLA"


def test_diff_update_resolve_talk_keys_supports_6_7_schema():
    obj = {
        "LDLMECNIJFC": 7610901,
        "GDDPNNHLGBL": [
            {
                "ANKFNLMKOII": 761090101,
                "DMIFDJDEFAL": 3728079010,
            }
        ],
    }

    assert diffUpdate._resolve_talk_keys(obj) == "LDLMECNIJFC"


def test_diff_update_resolve_talk_keys_supports_7_1_schema():
    obj = {"talkId": 6987810, "PCIAMAFDDAA": [{"id": 698781001, "LKECPJIFFEE": 3728079010}]}
    assert diffUpdate._resolve_talk_keys(obj) == "talkId"
    assert diffUpdate._extract_talk_scope("Storyboard/a8e1ffaf.json", obj) == (6987810, 0)


def test_diff_talk_stage_reuses_textmap_hashes_across_scopes(monkeypatch, tmp_path):
    talk_dir = tmp_path / "BinOutput" / "Talk" / "Storyboard"
    talk_dir.mkdir(parents=True)
    for talk_id in (6987810, 6987811):
        (talk_dir / f"{talk_id}.json").write_text(
            json.dumps({"talkId": talk_id, "PCIAMAFDDAA": [{"id": talk_id * 100 + 1}]}),
            encoding="utf-8",
        )
    monkeypatch.setattr(diffUpdate, "DATA_PATH", str(tmp_path))
    valid_hashes = {3728079010}
    loads = []
    replacements = []
    commits = []
    monkeypatch.setattr(diffUpdate, "conn", type("FakeConnection", (), {"commit": lambda self: commits.append(1)})())
    monkeypatch.setattr(diffUpdate.DBBuild, "loadCurrentTextHashes", lambda: loads.append(1) or valid_hashes)
    monkeypatch.setattr(
        diffUpdate.DBBuild,
        "replaceTalkScopeFromFiles",
        lambda *args, **kwargs: replacements.append((args, kwargs)),
    )
    monkeypatch.setattr(diffUpdate.DBBuild, "refreshQuestHashMapByTalkIds", lambda *_args, **_kwargs: None)

    anomalies = diffUpdate._process_talk_stage(
        {"talk_deleted": set(), "talk_changed": {f"Storyboard/{talk_id}.json" for talk_id in (6987810, 6987811)}},
        str(tmp_path),
        "unused-base",
    )

    assert anomalies == []
    assert len(loads) == 1
    assert len(replacements) == 2
    assert all(kwargs["valid_text_hashes"] is valid_hashes for _, kwargs in replacements)
    assert all(kwargs["commit"] is False and kwargs["refresh_hash_map"] is False for _, kwargs in replacements)
    assert commits == [1]


def test_new_storyboard_group_schema_is_non_dialog_talk_obj():
    obj = {"ANCLPHMACIF": 0, "CIAOBJHFJJM": []}

    assert is_non_dialog_talk_obj(obj)
    assert diffUpdate._resolve_talk_keys(obj) is None


def test_7_1_group_and_placeholder_shapes_are_non_dialog():
    objects = (
        {"DLLABGGCEBM": [{"id": 6980101}]},
        {"talkId": 6980101},
        {"PCIAMAFDDAA": []},
        {"id": 6980101, "DGAIPHFGBOD": 1, "NNEHBCLEGHG": []},
    )
    for obj in objects:
        assert is_non_dialog_talk_obj(obj)
        assert diffUpdate._resolve_talk_keys(obj) is None


def test_7_1_storyboard_group_extracts_talk_ids():
    assert extract_storyboard_group_talk_ids(
        {"DLLABGGCEBM": [{"id": 6980101}, {"id": 6980102}]}
    ) == [6980101, 6980102]


def test_7_0_activity_group_embedded_talk_rows_are_non_dialog():
    obj = {"FAJAGGKJICO": 2050, "OJACLOOEAMG": [{"OIFGMOHKPOI": 205001}]}

    assert is_non_dialog_talk_obj(obj)
    assert diffUpdate._resolve_talk_keys(obj) is None


def test_7_0_empty_talk_placeholder_is_non_dialog():
    obj = {"IOKNFDJFGDH": 0, "PFALHAKIILD": [], "ALBFHGKNMLK": ""}

    assert is_non_dialog_talk_obj(obj)
    assert diffUpdate._resolve_talk_keys(obj) is None


def test_diff_update_marks_non_dialog_placeholder_as_intentional_skip(monkeypatch, tmp_path):
    talk_dir = tmp_path / "BinOutput" / "Talk"
    talk_dir.mkdir(parents=True)
    (talk_dir / "empty.json").write_text(
        json.dumps(
            {"IOKNFDJFGDH": 0, "PFALHAKIILD": [], "ALBFHGKNMLK": ""}
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(diffUpdate, "DATA_PATH", str(tmp_path))

    assert diffUpdate._replace_talk_file_from_local("empty.json") == (None, True)


def test_replace_talk_file_from_local_normalizes_rel_path(monkeypatch, tmp_path):
    talk_dir = tmp_path / "BinOutput" / "Talk" / "Quest"
    talk_dir.mkdir(parents=True)
    talk_file = talk_dir / "foo.json"
    talk_file.write_text(
        json.dumps(
            {
                "AADKDKPMGNO": 7008901,
                "GALIDJOEHOC": [
                    {
                        "NFIEHACCECI": 700890101,
                        "AIGJBMCHCJG": 3728079010,
                        "PIBKEGJOJHN": {
                            "_id": "1005",
                            "_type": "TALK_ROLE_NPC",
                        },
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    deleted_scopes: list[tuple[int, int | None]] = []
    imported_rels: list[str] = []

    monkeypatch.setattr(diffUpdate, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(
        diffUpdate,
        "_delete_talk_scope",
        lambda talk_id, coop_quest_id: deleted_scopes.append((talk_id, coop_quest_id)),
    )
    monkeypatch.setattr(
        diffUpdate.DBBuild,
        "importTalk",
        lambda talk_file_rel, **kwargs: imported_rels.append(talk_file_rel),
    )

    changed_talk_id, skipped = diffUpdate._replace_talk_file_from_local(r"Quest\foo.json")

    assert changed_talk_id == 7008901
    assert skipped is False
    assert deleted_scopes == [(7008901, 0)]
    assert imported_rels == ["Quest/foo.json"]


def test_import_talk_populates_and_clears_talk_dialogue_links(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)

    talk_dir = tmp_path / "BinOutput" / "Talk" / "Quest"
    talk_dir.mkdir(parents=True)
    talk_file = talk_dir / "foo.json"
    talk_file.write_text(
        json.dumps(
            {
                "AADKDKPMGNO": 7008901,
                "GALIDJOEHOC": [
                    {
                        "NFIEHACCECI": 700890101,
                        "AIGJBMCHCJG": 3728079010,
                        "PIBKEGJOJHN": {"_id": "1005", "_type": "TALK_ROLE_NPC"},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_refresh_quest_hash_map_for_talk_ids", lambda *args, **kwargs: None)
    questImport._set_talk_dialogue_link_presence(None)

    assert questImport.importTalk("Quest/foo.json", refresh_hash_map=False) == 1
    assert connection.execute(
        "SELECT talkId, coopQuestId, dialogueId FROM talk_dialogue_link"
    ).fetchall() == [(7008901, 0, 700890101)]
    assert connection.execute(
        "SELECT dialogueId, talkId, textHash FROM dialogue"
    ).fetchall() == [(700890101, 7008901, 3728079010)]

    talk_file.write_text(
        json.dumps({"AADKDKPMGNO": 7008901, "GALIDJOEHOC": []}),
        encoding="utf-8",
    )
    assert questImport.importTalk("Quest/foo.json", refresh_hash_map=False) == 0
    assert connection.execute("SELECT * FROM talk_dialogue_link").fetchall() == []
    assert connection.execute("SELECT * FROM dialogue").fetchall() == []


def test_import_talk_supports_kfcnjpjojla_schema(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)

    talk_dir = tmp_path / "BinOutput" / "Talk" / "Npc"
    talk_dir.mkdir(parents=True)
    talk_file = talk_dir / "foo.json"
    talk_file.write_text(
        json.dumps(
            {
                "KFCNJPJOJLA": 7051603,
                "MEGMIMEDODJ": "FREE",
                "IOEDPLCPFFB": [
                    {
                        "GMOMCKNPBGE": 705160301,
                        "HJJLLECCCPI": 2329597154,
                        "DGGDDIMMIDO": {"_id": "1561", "_type": "TALK_ROLE_NPC"},
                    },
                    {
                        "GMOMCKNPBGE": 705160302,
                        "HJJLLECCCPI": 2436563274,
                        "DGGDDIMMIDO": {"_id": "", "_type": "TALK_ROLE_PLAYER"},
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_refresh_quest_hash_map_for_talk_ids", lambda *args, **kwargs: None)
    questImport._set_talk_dialogue_link_presence(None)

    assert questImport.importTalk("Npc/foo.json", refresh_hash_map=False) == 2
    assert connection.execute(
        "SELECT talkId, coopQuestId, dialogueId FROM talk_dialogue_link ORDER BY dialogueId"
    ).fetchall() == [
        (7051603, 0, 705160301),
        (7051603, 0, 705160302),
    ]
    assert connection.execute(
        "SELECT dialogueId, talkId, textHash, talkerId, talkerType FROM dialogue ORDER BY dialogueId"
    ).fetchall() == [
        (705160301, 7051603, 2329597154, 1561, "TALK_ROLE_NPC"),
        (705160302, 7051603, 2436563274, "", "TALK_ROLE_PLAYER"),
    ]

    talk_file.write_text(
        json.dumps({"KFCNJPJOJLA": 7051603, "MEGMIMEDODJ": "FREE", "IOEDPLCPFFB": []}),
        encoding="utf-8",
    )
    assert questImport.importTalk("Npc/foo.json", refresh_hash_map=False) == 0
    assert connection.execute("SELECT * FROM talk_dialogue_link").fetchall() == []
    assert connection.execute("SELECT * FROM dialogue").fetchall() == []


def test_import_talk_supports_6_7_schema(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)

    talk_dir = tmp_path / "BinOutput" / "Talk" / "Quest"
    talk_dir.mkdir(parents=True)
    talk_file = talk_dir / "foo.json"
    talk_file.write_text(
        json.dumps(
            {
                "LDLMECNIJFC": 7610901,
                "BPEHONLLNNK": "TALK_QUEST",
                "GDDPNNHLGBL": [
                    {
                        "ANKFNLMKOII": 761090101,
                        "DMIFDJDEFAL": 3728079010,
                        "EENIFNIGHCH": {"_id": "1005", "_type": "TALK_ROLE_NPC"},
                    },
                    {
                        "ANKFNLMKOII": 761090102,
                        "DMIFDJDEFAL": 2436563274,
                        "EENIFNIGHCH": {"_id": "", "_type": "TALK_ROLE_PLAYER"},
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_refresh_quest_hash_map_for_talk_ids", lambda *args, **kwargs: None)
    questImport._set_talk_dialogue_link_presence(None)

    assert questImport.importTalk("Quest/foo.json", refresh_hash_map=False) == 2
    assert connection.execute(
        "SELECT talkId, coopQuestId, dialogueId FROM talk_dialogue_link ORDER BY dialogueId"
    ).fetchall() == [
        (7610901, 0, 761090101),
        (7610901, 0, 761090102),
    ]
    assert connection.execute(
        "SELECT dialogueId, talkId, textHash, talkerId, talkerType FROM dialogue ORDER BY dialogueId"
    ).fetchall() == [
        (761090101, 7610901, 3728079010, 1005, "TALK_ROLE_NPC"),
        (761090102, 7610901, 2436563274, "", "TALK_ROLE_PLAYER"),
    ]


def test_import_talk_supports_7_0_schema(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)

    talk_dir = tmp_path / "BinOutput" / "Talk" / "Quest"
    talk_dir.mkdir(parents=True)
    talk_file = talk_dir / "foo.json"
    talk_file.write_text(
        json.dumps(
            {
                "IOKNFDJFGDH": 9904101,
                "PFALHAKIILD": [
                    {
                        "OIFGMOHKPOI": 990410101,
                        "OACNIBLFFDI": 3728079010,
                        "LFGCLNLPAPB": {"_id": "1005", "_type": "TALK_ROLE_NPC"},
                    },
                    {
                        "OIFGMOHKPOI": 990410102,
                        "OACNIBLFFDI": 2436563274,
                        "LFGCLNLPAPB": {"_id": "", "_type": "TALK_ROLE_PLAYER"},
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_refresh_quest_hash_map_for_talk_ids", lambda *args, **kwargs: None)
    questImport._set_talk_dialogue_link_presence(None)

    assert extract_talk_id({"IOKNFDJFGDH": 9904101, "PFALHAKIILD": []}) == 9904101
    assert questImport.importTalk("Quest/foo.json", refresh_hash_map=False) == 2
    assert connection.execute(
        "SELECT talkId, coopQuestId, dialogueId FROM talk_dialogue_link ORDER BY dialogueId"
    ).fetchall() == [
        (9904101, 0, 990410101),
        (9904101, 0, 990410102),
    ]
    assert connection.execute(
        "SELECT dialogueId, talkId, textHash, talkerId, talkerType FROM dialogue ORDER BY dialogueId"
    ).fetchall() == [
        (990410101, 9904101, 3728079010, 1005, "TALK_ROLE_NPC"),
        (990410102, 9904101, 2436563274, "", "TALK_ROLE_PLAYER"),
    ]


def test_filter_quest_talk_rows_drops_talks_that_only_exist_in_another_scope(monkeypatch):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    cursor = connection.cursor()
    questImport._ensure_talk_dialogue_link_schema(cursor)
    cursor.executemany(
        "INSERT INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        [
            (100002, 0, 10000201),
            (10000201, 0, 10000201),
            (232, 1905003, 232001),
            (151, 1904705, 151001),
            (151, 1905003, 151002),
        ],
    )
    connection.commit()

    questImport._set_talk_dialogue_link_presence(None)
    filtered = questImport._filter_quest_talk_rows_by_available_dialogues(
        cursor,
        [
            (100002, None, 0),
            (10000201, None, 0),
            (232, None, 1900103),
            (151, None, 1900103),
            (31013, None, 0),
        ],
    )

    assert filtered == [
        (100002, None, 0),
        (10000201, None, 0),
    ]


def test_import_quest_collects_6_6_step_talk_ids_for_body_text(monkeypatch, tmp_path):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_quest_tables(connection)
    connection.executemany(
        "INSERT INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        [
            (603401, 0, 60340101),
            (603402, 0, 60340201),
        ],
    )

    quest_dir = tmp_path / "BinOutput" / "Quest"
    quest_dir.mkdir(parents=True)
    (quest_dir / "6034.json").write_text(
        json.dumps(
            {
                "GMOMCKNPBGE": 6034,
                "ALLMCLJBBDM": 4148058431,
                "JILHIMLENJK": 0,
                "EOHJIHHMBAN": [106034],
                "IKECHKLEFFK": [
                    {
                        "CBOGAFHNHNI": 6034,
                        "LAFBPKMMBHD": 603401,
                        "JDFENJAFCPF": 848637268,
                        "EDPMKKJIKCJ": 1,
                        "PGELADPAKLA": [
                            {
                                "MEGMIMEDODJ": "QUEST_CONTENT_COMPLETE_TALK",
                                "KFDJJBPNIHG": [603401, 0],
                            }
                        ],
                    },
                    {
                        "CBOGAFHNHNI": 6034,
                        "LAFBPKMMBHD": 603402,
                        "JDFENJAFCPF": 2444423324,
                        "EDPMKKJIKCJ": 2,
                        "PGELADPAKLA": [
                            {
                                "MEGMIMEDODJ": "QUEST_CONTENT_COMPLETE_TALK",
                                "KFDJJBPNIHG": [603402, 0],
                            }
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_get_quest_desc_text_map_hash", lambda quest_id: None)
    monkeypatch.setattr(questImport, "_build_quest_dialogue_signature", lambda *_args, **_kwargs: "")
    monkeypatch.setattr(questImport, "_sanitize_quest_title_text_map_hash", lambda _cursor, text_hash: text_hash)
    questImport._set_talk_dialogue_link_presence(None)

    assert questImport.importQuest("6034.json") == (6034, True)
    assert connection.execute(
        "SELECT questId, talkId, stepTitleTextMapHash, coopQuestId FROM questTalk ORDER BY talkId"
    ).fetchall() == [
        (6034, 603401, 848637268, 0),
        (6034, 603402, 2444423324, 0),
    ]
    assert connection.execute(
        "SELECT titleTextMapHash FROM quest_text_signature WHERE questId=?",
        (6034,),
    ).fetchone() == (4148058431,)

    (quest_dir / "6034.json").write_text(
        json.dumps(
            {
                "GMOMCKNPBGE": 6034,
                "ALLMCLJBBDM": 4148058943,
                "JILHIMLENJK": 0,
                "EOHJIHHMBAN": [106034],
                "IKECHKLEFFK": [
                    {
                        "CBOGAFHNHNI": 6034,
                        "LAFBPKMMBHD": 603401,
                        "JDFENJAFCPF": 848637268,
                        "EDPMKKJIKCJ": 1,
                        "PGELADPAKLA": [
                            {
                                "MEGMIMEDODJ": "QUEST_CONTENT_COMPLETE_TALK",
                                "KFDJJBPNIHG": [603401, 0],
                            }
                        ],
                    },
                    {
                        "CBOGAFHNHNI": 6034,
                        "LAFBPKMMBHD": 603402,
                        "JDFENJAFCPF": 2444423324,
                        "EDPMKKJIKCJ": 2,
                        "PGELADPAKLA": [
                            {
                                "MEGMIMEDODJ": "QUEST_CONTENT_COMPLETE_TALK",
                                "KFDJJBPNIHG": [603402, 0],
                            }
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    assert questImport.importQuest("6034.json") == (6034, False)
    assert connection.execute(
        "SELECT titleTextMapHash FROM quest WHERE questId=?",
        (6034,),
    ).fetchone() == (4148058943,)
    assert connection.execute(
        "SELECT titleTextMapHash FROM quest_text_signature WHERE questId=?",
        (6034,),
    ).fetchone() == (4148058943,)


def test_database_helper_quest_dialogue_queries_use_talk_dialogue_link(monkeypatch):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_quest_tables(connection)
    connection.execute(
        "INSERT INTO quest(questId, titleTextMapHash, descTextMapHash, longDescTextMapHash, chapterId, source_type, source_code_raw) "
        "VALUES (1000, NULL, NULL, NULL, NULL, 'AQ', 'AQ')"
    )
    connection.executemany(
        "INSERT INTO questTalk(questId, talkId, stepTitleTextMapHash, coopQuestId) VALUES (?,?,?,?)",
        [
            (1000, 100002, None, 0),
            (1000, 10000201, None, 0),
        ],
    )
    connection.executemany(
        "INSERT INTO dialogue(dialogueId, talkerId, talkerType, talkId, textHash, coopQuestId) VALUES (?,?,?,?,?,?)",
        [
            (10000201, 203601, "TALK_ROLE_NPC", 10000201, 1937334897, None),
        ],
    )
    connection.executemany(
        "INSERT INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        [
            (100002, 0, 10000201),
            (10000201, 0, 10000201),
        ],
    )
    connection.commit()

    monkeypatch.setattr(databaseHelper, "conn", connection)
    databaseHelper._CACHE["table"].clear()
    databaseHelper._CACHE["column"].clear()

    assert databaseHelper.countQuestDialogues(1000) == 2
    assert databaseHelper.selectQuestDialoguesPaged(1000) == [
        (1937334897, "TALK_ROLE_NPC", 203601, 10000201, 100002),
        (1937334897, "TALK_ROLE_NPC", 203601, 10000201, 10000201),
    ]


def test_database_helper_quest_dialogue_queries_use_scoped_content_for_hash_collisions(monkeypatch):
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_quest_tables(connection)
    connection.execute(
        "CREATE TABLE talk_dialogue_content ("
        "talkId INTEGER NOT NULL, coopQuestId INTEGER NOT NULL DEFAULT 0, "
        "dialogueId INTEGER NOT NULL, textHash INTEGER NOT NULL, "
        "talkerId INTEGER, talkerType TEXT, "
        "PRIMARY KEY (talkId, coopQuestId, dialogueId, textHash))"
    )
    connection.execute(
        "INSERT INTO quest(questId, source_type, source_code_raw) VALUES (1000, 'AQ', 'AQ')"
    )
    connection.executemany(
        "INSERT INTO questTalk(questId, talkId, coopQuestId) VALUES (?,?,?)",
        [(1000, 100002, 0), (1000, 10000201, 0)],
    )
    connection.executemany(
        "INSERT INTO talk_dialogue_content"
        "(talkId, coopQuestId, dialogueId, textHash, talkerId, talkerType) "
        "VALUES (?,?,?,?,?,?)",
        [
            (100002, 0, 10000201, 1937334897, 203601, "TALK_ROLE_NPC"),
            (10000201, 0, 10000201, 2436563274, 204601, "TALK_ROLE_NPC"),
        ],
    )
    connection.commit()

    monkeypatch.setattr(databaseHelper, "conn", connection)
    databaseHelper._CACHE["table"].clear()
    databaseHelper._CACHE["column"].clear()

    assert databaseHelper.countQuestDialogues(1000) == 2
    assert databaseHelper.selectQuestDialoguesPaged(1000) == [
        (1937334897, "TALK_ROLE_NPC", 203601, 10000201, 100002),
        (2436563274, "TALK_ROLE_NPC", 204601, 10000201, 10000201),
    ]


def test_load_storyboard_file_by_talk_id_indexes_hashed_storyboard_files(monkeypatch, tmp_path):
    storyboard_dir = tmp_path / "BinOutput" / "Talk" / "Storyboard"
    storyboard_dir.mkdir(parents=True)
    (storyboard_dir / "a8e1ffaf.json").write_text(
        json.dumps({"AADKDKPMGNO": 6987810, "GALIDJOEHOC": []}),
        encoding="utf-8",
    )
    (storyboard_dir / "legacy.json").write_text(
        json.dumps({"LBPGKDMGFBN": 7002, "BLMFMJHINJN": []}),
        encoding="utf-8",
    )
    (storyboard_dir / "6980101.json").write_text(
        json.dumps({"IOEDPLCPFFB": []}),
        encoding="utf-8",
    )
    (storyboard_dir / "new-schema.json").write_text(
        json.dumps({"talkId": 6989901, "PCIAMAFDDAA": []}),
        encoding="utf-8",
    )

    mapping = _quest_source_resolver(tmp_path).load_storyboard_file_by_talk_id()

    assert mapping == {
        6987810: "BinOutput/Talk/Storyboard/a8e1ffaf.json",
        7002: "BinOutput/Talk/Storyboard/legacy.json",
        6980101: "BinOutput/Talk/Storyboard/6980101.json",
        6989901: "BinOutput/Talk/Storyboard/new-schema.json",
    }


def test_extract_anecdote_core_fields_supports_current_anecdote_keys():
    core_fields = extract_anecdote_core_fields(
        {
            "IDEHFGDCPDL": 106401,
            "IBGEKMBPNNO": 2416311523,
            "EBDFJDKDDFJ": 3876969701,
            "MCGGPAGBGKO": [510640101],
            "BHAGNOEMPHL": [9878, 9864, 7010],
        }
    )

    assert core_fields == {
        "quest_id": 106401,
        "title_text_map_hash": 2416311523,
        "desc_text_map_hash": 3876969701,
        "long_desc_text_map_hash": None,
        "story_quest_ids": [510640101],
        "legacy_group_ids": [9878, 9864, 7010],
    }


def test_extract_anecdote_core_fields_supports_6_7_anecdote_keys():
    core_fields = extract_anecdote_core_fields(
        {
            "GIJOCHMAJCI": 106401,
            "EHGEFIODFHD": 2416311523,
            "OBJANDCNDMA": 3876969701,
            "AEEMNELFAIO": [510640101],
            "HCFJCJFMPDC": [9878, 9864, 7010],
        }
    )

    assert core_fields == {
        "quest_id": 106401,
        "title_text_map_hash": 2416311523,
        "desc_text_map_hash": 3876969701,
        "long_desc_text_map_hash": None,
        "story_quest_ids": [510640101],
        "legacy_group_ids": [9878, 9864, 7010],
    }


def test_extract_anecdote_core_fields_supports_7_1_keys():
    core_fields = extract_anecdote_core_fields(
        {
            "JJDBNNAJGAA": 107701,
            "NLBLEOBAOAJ": 2416311523,
            "MBPANALDEMH": 3876969701,
            "KOOFDCNNHGP": [510770101],
            "MOLOLDDIDGH": [9878, 9864],
        }
    )
    assert core_fields == {
        "quest_id": 107701,
        "title_text_map_hash": 2416311523,
        "desc_text_map_hash": 3876969701,
        "long_desc_text_map_hash": None,
        "story_quest_ids": [510770101],
        "legacy_group_ids": [9878, 9864],
    }
    assert extract_anecdote_core_fields({"NLBLEOBAOAJ": 2416311523}) is None


def test_extract_anecdote_history_row_supports_current_story_keys():
    history_row = history_backfill._extract_anecdote_history_row(
        {
            "IDEHFGDCPDL": 106401,
            "IBGEKMBPNNO": 2416311523,
            "EBDFJDKDDFJ": 3876969701,
            "MCGGPAGBGKO": [510640101],
            "BHAGNOEMPHL": [9878, 9864, 7010],
        }
    )

    assert history_row == (
        106401,
        2416311523,
        3876969701,
        None,
        [510640101],
    )


def test_extract_anecdote_payload_prefers_story_quest_ids_for_current_data(monkeypatch, tmp_path):
    excel_dir = tmp_path / "ExcelBinOutput"
    excel_dir.mkdir(parents=True)
    (excel_dir / "TalkExcelConfigData_1.json").write_text(
        json.dumps(
            [
                {
                    "questId": 510640101,
                    "id": 6987801,
                    "initDialog": 698780101,
                    "performCfg": "QuestDialogue/Anecdote/Varka_9878/Q6987801",
                    "loadType": "TALK_STORYBOARD",
                }
            ]
        ),
        encoding="utf-8",
    )

    storyboard_dir = tmp_path / "BinOutput" / "Talk" / "Storyboard"
    storyboard_dir.mkdir(parents=True)
    (storyboard_dir / "6987801.json").write_text(
        json.dumps({"IOEDPLCPFFB": []}),
        encoding="utf-8",
    )

    payload = _quest_source_resolver(tmp_path).extract_anecdote_payload(
        {
            "IDEHFGDCPDL": 106401,
            "IBGEKMBPNNO": 2416311523,
            "EBDFJDKDDFJ": 3876969701,
            "MCGGPAGBGKO": [510640101],
            "BHAGNOEMPHL": [9878, 9864, 7010],
        }
    )

    assert payload is not None
    assert payload["quest_id"] == 106401
    assert payload["title_text_map_hash"] == 2416311523
    assert payload["desc_text_map_hash"] == 3876969701
    assert payload["talk_rows"] == [(6987801, None, 0)]
    assert payload["source_status"] == ANECDOTE_SOURCE_STATUS_IMPORTABLE
    assert payload["mapping_miss_refs"] == []


def test_extract_anecdote_payload_uses_hashed_storyboard_file_for_107601(monkeypatch, tmp_path):
    excel_dir = tmp_path / "ExcelBinOutput"
    excel_dir.mkdir(parents=True)
    (excel_dir / "TalkExcelConfigData_1.json").write_text(
        json.dumps(
            [
                {
                    "questId": 510760101,
                    "id": 6987810,
                    "initDialog": 698781001,
                    "performCfg": "QuestDialogue/Anecdote/Varka_9878/Q6987810",
                    "loadType": "TALK_STORYBOARD",
                }
            ]
        ),
        encoding="utf-8",
    )

    storyboard_dir = tmp_path / "BinOutput" / "Talk" / "Storyboard"
    storyboard_dir.mkdir(parents=True)
    (storyboard_dir / "a8e1ffaf.json").write_text(
        json.dumps({"AADKDKPMGNO": 6987810, "GALIDJOEHOC": []}),
        encoding="utf-8",
    )

    payload = _quest_source_resolver(tmp_path).extract_anecdote_payload(
        {
            "GBDGFHNLDFF": 107601,
            "BBOMCGBIOFM": [510760101],
        }
    )

    assert payload is not None
    assert payload["talk_rows"] == [(6987810, None, 0)]
    assert payload["source_status"] == ANECDOTE_SOURCE_STATUS_IMPORTABLE
    assert payload["mapping_miss_refs"] == []
    assert "located_talk_refs" not in payload


def test_extract_anecdote_payload_reports_storyboard_missing_for_107501(monkeypatch, tmp_path):
    excel_dir = tmp_path / "ExcelBinOutput"
    excel_dir.mkdir(parents=True)
    (excel_dir / "TalkExcelConfigData_1.json").write_text(
        json.dumps(
            [
                {
                    "questId": 510750101,
                    "id": 6988401,
                    "initDialog": 698840101,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988401",
                    "loadType": "TALK_STORYBOARD",
                },
                {
                    "questId": 510750101,
                    "id": 6988402,
                    "initDialog": 698840201,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988402",
                    "loadType": "TALK_STORYBOARD",
                },
                {
                    "questId": 510750101,
                    "id": 6988403,
                    "initDialog": 698840301,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988403",
                    "loadType": "TALK_STORYBOARD",
                },
            ]
        ),
        encoding="utf-8",
    )

    payload = _quest_source_resolver(tmp_path).extract_anecdote_payload(
        {
            "GBDGFHNLDFF": 107501,
            "BBOMCGBIOFM": [510750101],
        }
    )

    assert payload is not None
    assert payload["talk_rows"] == []
    assert payload["source_status"] == ANECDOTE_SOURCE_STATUS_MAPPING_MISS
    assert payload["mapping_miss_refs"] == ["107501:510750101"]
    assert "located_talk_refs" not in payload


def test_extract_anecdote_payload_falls_back_to_storyboard_group(monkeypatch, tmp_path):
    group_dir = tmp_path / "BinOutput" / "Talk" / "StoryboardGroup"
    group_dir.mkdir(parents=True)
    (group_dir / "510750101.json").write_text(
        json.dumps(
            {
                "NFFIGDHFAJG": [
                    {"NFIEHACCECI": 7001},
                    {"BLKKAMEMBBJ": 7002},
                ]
            }
        ),
        encoding="utf-8",
    )

    payload = _quest_source_resolver(tmp_path).extract_anecdote_payload(
        {
            "GBDGFHNLDFF": 107501,
            "BBOMCGBIOFM": [510750101],
        },
        talk_excel_map={},
        storyboard_file_by_talk_id={},
    )

    assert payload is not None
    assert payload["talk_rows"] == [(7001, None, 0), (7002, None, 0)]
    assert payload["source_status"] == ANECDOTE_SOURCE_STATUS_IMPORTABLE
    assert payload["mapping_miss_refs"] == []
    assert "located_talk_refs" not in payload


def test_import_anecdote_mapping_miss_does_not_duplicate_no_talk(monkeypatch, tmp_path):
    excel_dir = tmp_path / "ExcelBinOutput"
    excel_dir.mkdir(parents=True)
    (excel_dir / "TalkExcelConfigData_1.json").write_text(
        json.dumps(
            [
                {
                    "questId": 510750101,
                    "id": 6988401,
                    "initDialog": 698840101,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988401",
                    "loadType": "TALK_STORYBOARD",
                },
                {
                    "questId": 510750101,
                    "id": 6988402,
                    "initDialog": 698840201,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988402",
                    "loadType": "TALK_STORYBOARD",
                },
                {
                    "questId": 510750101,
                    "id": 6988403,
                    "initDialog": 698840301,
                    "performCfg": "QuestDialogue/Anecdote/Dahlia_9884/Q6988403",
                    "loadType": "TALK_STORYBOARD",
                },
            ]
        ),
        encoding="utf-8",
    )

    resolver = _quest_source_resolver(tmp_path)
    talk_excel_map = resolver.load_storyboard_talk_excel_by_quest_id()
    storyboard_file_by_talk_id = resolver.load_storyboard_file_by_talk_id()

    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_quest_tables(connection)
    _create_text_filter_tables(connection)
    connection.execute(
        "INSERT INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        (999999, 0, 99999901),
    )
    connection.commit()

    no_talk_rows: list[str] = []
    mapping_miss_rows: list[str] = []

    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_get_quest_source_resolver", lambda: resolver)
    questImport._set_talk_dialogue_link_presence(None)

    quest_id, _is_new = questImport.importAnecdote(
        {
            "GBDGFHNLDFF": 107501,
            "BBOMCGBIOFM": [510750101],
            "PPANCKHJOGI": 325970011,
            "AJKAHOPOBJB": 1907257608,
            "OBLBGMIHBHL": 1917204629,
        },
        talk_excel_map=talk_excel_map,
        storyboard_file_by_talk_id=storyboard_file_by_talk_id,
        no_talk_collector=no_talk_rows,
        mapping_miss_collector=mapping_miss_rows,
    )

    assert quest_id == 107501
    assert no_talk_rows == []
    assert mapping_miss_rows == ["107501:510750101"]
    assert connection.execute("SELECT questId, talkId FROM questTalk").fetchall() == []


def _hangout_import_db(monkeypatch, tmp_path):
    """A database written by the old import, which hung chapter 101401 under quest 1014."""
    connection = sqlite3.connect(":memory:")
    _create_dialogue_tables(connection)
    _create_quest_tables(connection)
    connection.executemany(
        "INSERT INTO quest(questId, titleTextMapHash, chapterId, source_type, source_code_raw) VALUES (?,?,?,?,?)",
        [(1014, 11, 1102, "AQ", "AQ"), (1034, None, None, "HANGOUT", "HANGOUT"), (19004, 12, 1900, "HANGOUT", "LQ")],
    )
    connection.executemany(
        "INSERT INTO questTalk(questId, talkId, coopQuestId) VALUES (?,?,?)",
        [(1014, 101401, 0), (1014, 165, 1900401), (1034, 165, 1903401), (19004, 1900499, 0)],
    )
    connection.executemany(
        "INSERT INTO talk_dialogue_link(talkId, coopQuestId, dialogueId) VALUES (?,?,?)",
        [(101401, 0, 1), (165, 1900401, 2), (1900499, 0, 3)],
    )
    coop_dir = tmp_path / "BinOutput" / "Coop"
    talk_dir = tmp_path / "BinOutput" / "Talk" / "Coop"
    coop_dir.mkdir(parents=True)
    talk_dir.mkdir(parents=True)
    (coop_dir / "Coop101401.json").write_text(json.dumps({"IOGFIGKAIEF": {"1900401": {"id": 1900401}}}), encoding="utf-8")
    (talk_dir / "1900401_165.json").write_text(json.dumps({"talkId": 165, "type": "COOP", "dialogList": [
        {"id": 2, "talkContentTextMapHash": 21, "talkRole": {"type": "TALK_ROLE_NPC", "id": "1"}},
    ]}), encoding="utf-8")

    refreshed = []
    monkeypatch.setattr(questImport, "DATA_PATH", str(tmp_path))
    monkeypatch.setattr(questImport, "conn", connection)
    monkeypatch.setattr(questImport, "_build_quest_dialogue_signature", lambda *_args, **_kwargs: "coop")
    monkeypatch.setattr(
        questImport,
        "_refresh_quest_hash_map_for_quest_ids",
        lambda _cursor, quest_ids, **_kwargs: refreshed.append(set(quest_ids)),
    )
    questImport._set_talk_dialogue_link_presence(None)
    questImport._reset_quest_source_caches()
    return connection, coop_dir, refreshed


def _quest_talk_rows(connection):
    return connection.execute(
        "SELECT questId, talkId, coopQuestId FROM questTalk ORDER BY questId, coopQuestId"
    ).fetchall()


def test_hangout_import_moves_talks_from_the_wrong_quest(monkeypatch, tmp_path):
    connection, _coop_dir, refreshed = _hangout_import_db(monkeypatch, tmp_path)

    stats = questImport.importAllHangouts(sync_delete=True)

    assert stats["imported_quest_count"] == 1
    assert stats["missing_coop_count"] == 0
    assert _quest_talk_rows(connection) == [(1014, 101401, 0), (19004, 1900499, 0), (19004, 165, 1900401)]
    assert connection.execute("SELECT questId, source_type, source_code_raw FROM quest ORDER BY questId").fetchall() == [
        (1014, "AQ", "AQ"),
        (19004, "HANGOUT", "LQ"),
    ]
    # Both the quest that gained the talk and the one that lost it need a new hash map.
    assert refreshed == [{1014, 19004}]
    # The signature covers ordinary talks and belongs to the quest file import.
    assert connection.execute("SELECT count(*) FROM quest_text_signature WHERE questId=19004").fetchone() == (0,)


def test_hangout_import_keeps_links_while_a_chapter_file_is_unreadable(monkeypatch, tmp_path):
    connection, coop_dir, _refreshed = _hangout_import_db(monkeypatch, tmp_path)
    (coop_dir / "Coop103401.json").write_text(json.dumps({"RENAMED": {}}), encoding="utf-8")

    stats = questImport.importAllHangouts(sync_delete=True)

    assert stats["missing_coop_count"] == 1
    assert (1014, 165, 1900401) in _quest_talk_rows(connection)

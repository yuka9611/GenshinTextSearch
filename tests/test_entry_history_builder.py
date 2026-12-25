from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys

import pytest

from dbBuild import build_entry_history
from dbBuild.build_entry_history import EntryHistoryBuilder, GitObjectReader
from dbBuild.entry_history_versions import reuse_main_versions
from entry_history_state import decode_state


def _git(repo, *args):
    return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()


def _snapshot(repo, version, files):
    for relative_path, value in files.items():
        path = repo / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        if value is None:
            path.unlink()
        elif isinstance(value, str):
            path.write_text(value, encoding="utf-8")
        else:
            path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "-c", "commit.gpgsign=false", "-c", "user.email=fixture@example.test", "-c", "user.name=Fixture", "commit", "-qm", version)
    return _git(repo, "rev-parse", "HEAD")


def test_builder_projects_only_diff_candidates_and_reuses_main_versions(tmp_path, monkeypatch):
    monkeypatch.setenv("GTS_DB_READ_ONLY", "1")
    repo = tmp_path / "source"
    repo.mkdir()
    _git(repo, "init", "-q")
    textmap = "TextMap/TextMapCHS.json"
    npcs = "ExcelBinOutput/NpcExcelConfigData.json"
    old_text, new_text = "原正文。" * 100, "新版。" * 100
    first = _snapshot(repo, "1.0", {
        textmap: {"101": old_text, "102": "恒定", "103": "移除正文", "201": "更名前", "301": "旧书名"},
        npcs: [{"id": 17, "nameTextMapHash": 201}],
        "Readable/CHS/Stable.txt": "不可读取的未变更对照文档",
        "Readable/CHS/Changed.txt": "旧版书",
        "Readable/CHS/RenamedTitle.txt": "正文保持不变",
        "ExcelBinOutput/DocumentExcelConfigData.json": [{"id": 31, "questIDList": [39], "titleTextMapHash": 301}],
        "ExcelBinOutput/LocalizationExcelConfigData.json": [{"id": 39, "assetPath": "Readable/RenamedTitle.txt"}],
    })
    last = _snapshot(repo, "2.0", {
        textmap: {"101": new_text, "102": "恒定", "104": "首次添加", "201": "更名后", "301": "新书名"},
        "Readable/CHS/Changed.txt": "新版书",
    })

    database = tmp_path / "main.db"
    with sqlite3.connect(database) as db:
        db.executescript("""
            CREATE TABLE app_meta(k, v);
            CREATE TABLE langCode(id, imported, codeName);
            INSERT INTO langCode VALUES (1, 1, 'TextMapCHS.json');
            CREATE TABLE version_dim(id PRIMARY KEY, version_tag, version_sort_key);
            INSERT INTO version_dim VALUES (1, '1.1', 101), (2, '1.2', 102);
            CREATE TABLE textMap(hash, lang, created_version_id, updated_version_id, PRIMARY KEY(hash, lang));
            INSERT INTO textMap VALUES (101, 1, 1, 2), (201, 1, 1, 2);
            CREATE TABLE npc(npcId, created_version_id);
            INSERT INTO npc VALUES (17, 1);
        """)
        db.execute("INSERT INTO app_meta VALUES ('db_current_commit', ?)", (last,))
    original_database = database.read_bytes()

    read_blob = GitObjectReader.read

    def guard(reader, commit, path):
        assert path != "Readable/CHS/Stable.txt"
        return read_blob(reader, commit, path)

    monkeypatch.setattr(GitObjectReader, "read", guard)
    output = tmp_path / "history.db"
    EntryHistoryBuilder(repo, last, database, output, [("1.0", first), ("2.0", last)]).build()
    assert database.read_bytes() == original_database
    with sqlite3.connect(output) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert {name for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")} == {
            "entry_history", "entry_history_latest", "entry_history_meta",
            "entry_history_undo", "entry_history_latest_undo",
        }
        events = {(kind, key): (event, raw) for kind, key, event, raw in db.execute(
            "SELECT kind,entry_key,event_type,state_json FROM entry_history"
        )}
        assert set(events) == {("textmap", "[101]"), ("textmap", "[103]"), ("textmap", "[201]"),
                               ("textmap", "[301]"), ("npc", "[17]"), ("readable", '["Changed.txt"]'),
                               ("readable", '["RenamedTitle.txt"]')}
        event, raw = events[("textmap", "[101]")]
        assert event == "updated" and isinstance(raw, bytes)
        assert decode_state(raw)["before"]["content"] == old_text
        assert decode_state(raw)["after"]["content"] == new_text
        assert decode_state(events[("npc", "[17]")][1])["after"]["title"] == "更名后"
        assert decode_state(events[("readable", '["RenamedTitle.txt"]')][1]) == {
            "before": {"title": "旧书名"}, "after": {"title": "新书名"},
        }
        assert db.execute("SELECT created_version,updated_version,removed_version FROM entry_history_latest "
                          "WHERE kind='textmap' AND entry_key='[101]'").fetchone() == ("1.1", "1.2", None)
        assert db.execute("SELECT created_version,updated_version,removed_version FROM entry_history_latest "
                          "WHERE kind='textmap' AND entry_key='[103]'").fetchone() == (None, None, "2.0")
        assert db.execute("SELECT value FROM entry_history_meta WHERE key='removed_versions'").fetchone() == ('["2.0"]',)


def test_main_versions_use_entry_scope_and_ignore_later_versions_on_archive(tmp_path):
    runtime = tmp_path / "runtime.db"
    with sqlite3.connect(runtime) as db:
        db.executescript("""
            CREATE TABLE version_dim(id INTEGER PRIMARY KEY, version_tag TEXT, version_sort_key INTEGER);
            INSERT INTO version_dim VALUES (1,'1.0',1000),(2,'2.0',2000),(3,'3.0',3000),(4,'1.0',1000);
            CREATE TABLE langCode(id INTEGER PRIMARY KEY, codeName TEXT);
            INSERT INTO langCode VALUES (1,'TextMapCHS.json'),(4,'TextMapEN.json');
            CREATE TABLE textMap(hash INTEGER, lang INTEGER, created_version_id INTEGER, updated_version_id INTEGER);
            INSERT INTO textMap VALUES (10,1,1,2),(10,4,1,3),(11,1,2,3),(12,1,1,4);
            CREATE TABLE readable(fileName TEXT, lang TEXT, created_version_id INTEGER, updated_version_id INTEGER);
            INSERT INTO readable VALUES ('Book.txt','CHS',1,2),('Book.txt','EN',1,3);
            CREATE TABLE subtitle(subtitleKey TEXT, lang INTEGER, created_version_id INTEGER, updated_version_id INTEGER);
            INSERT INTO subtitle VALUES ('Clip|1|1.000|2.000',1,1,2);
            CREATE TABLE quest(questId INTEGER, created_version_id INTEGER);
            INSERT INTO quest VALUES (17,1);
            CREATE TABLE quest_version(questId INTEGER, lang INTEGER, updated_version_id INTEGER);
            INSERT INTO quest_version VALUES (17,1,2),(17,4,3);
            CREATE TABLE npc(npcId INTEGER, created_version_id INTEGER);
            INSERT INTO npc VALUES (18,1);
            CREATE TABLE dialogue(textHash INTEGER,talkId INTEGER,coopQuestId INTEGER,dialogueId INTEGER,
                                  talkerId INTEGER,talkerType TEXT);
            INSERT INTO dialogue VALUES (10,21,NULL,22,18,'TALK_ROLE_NPC'),(11,21,23,24,18,'TALK_ROLE_NPC');
            CREATE TABLE text_source_entity(source_type_code INTEGER, entity_id INTEGER, created_version_id INTEGER,
                                            text_hash INTEGER, title_hash INTEGER);
            INSERT INTO text_source_entity VALUES (4,31,NULL,11,10),(4,32,1,NULL,12);
        """)
    rows = [
        ("voice", "[18,10]", 1, None, "1.0", "2.0"),
        ("story", "[18,10]", 4, "2.0", "1.0", None),
        ("readable", '["Book.txt"]', 4, None, "1.0", "3.0"),
        ("subtitle", '["Clip|1|1.000|2.000"]', 1, None, "1.0", "2.0"),
        ("quest", "[17]", 1, None, "1.0", "2.0"),
        ("npc", "[18]", 1, None, "1.0", "3.0"),
        ("npc_dialogue", "[21,null,null]", 1, None, "1.0", "2.0"),
        ("npc_dialogue", "[null,null,24]", 1, None, "2.0", "3.0"),
        ("catalog", "[4,31]", 1, None, "1.0", "3.0"),
        ("catalog", "[4,32]", 1, None, "1.0", None),
    ]
    with sqlite3.connect(":memory:", uri=True) as db:
        db.execute("CREATE TABLE entry_history_latest(kind TEXT, lookup_key TEXT, lang INTEGER, removed_version TEXT, "
                   "created_version TEXT, updated_version TEXT)")
        db.executemany("INSERT INTO entry_history_latest VALUES (?,?,?,?,NULL,NULL)", (row[:4] for row in rows))
        reuse_main_versions(db, runtime)
        assert db.execute("SELECT * FROM entry_history_latest ORDER BY rowid").fetchall() == rows


@pytest.fixture
def resumable_build(tmp_path, monkeypatch):
    monkeypatch.setenv("GTS_DB_READ_ONLY", "1")
    repo = tmp_path / "source"
    repo.mkdir()
    _git(repo, "init", "-q")
    textmap = "TextMap/TextMapCHS.json"
    # 102 disappears before the interruption and returns after it; the resumed
    # build only sees "restored" when the earlier state was really kept.
    snapshots = [(version, _snapshot(repo, version, {textmap: texts})) for version, texts in (
        ("1.0", {"101": "一", "102": "暂离", "103": "甲"}),
        ("1.1", {"101": "二", "103": "甲"}),
        ("1.2", {"101": "三", "103": "乙"}),
        ("1.3", {"101": "四", "102": "暂离", "103": "乙"}),
    )]
    database = tmp_path / "main.db"
    with closing(sqlite3.connect(database)) as db:
        db.executescript("""
            CREATE TABLE app_meta(k, v);
            CREATE TABLE langCode(id, imported, codeName);
            INSERT INTO langCode VALUES (1, 1, 'TextMapCHS.json');
            CREATE TABLE version_dim(id PRIMARY KEY, version_tag, version_sort_key);
        """)
        db.execute("INSERT INTO app_meta VALUES ('db_current_commit', ?)", (snapshots[-1][1],))
        db.commit()
    monkeypatch.setattr(build_entry_history, "_version_snapshots", lambda *_: snapshots)

    def arguments(output):
        return ["--data-path", str(repo), "--database", str(database), "--output", str(output)]

    return arguments, snapshots


def _index_rows(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return [db.execute(f"SELECT * FROM {table} ORDER BY 1,2,3,4").fetchall()
                if table != "entry_history_meta" else sorted(db.execute(f"SELECT * FROM {table}"))
                for table in ("entry_history", "entry_history_latest", "entry_history_meta")]


def _partial(output):
    return output.with_name(f".{output.name}.partial.tmp")


@pytest.mark.skipif(not hasattr(signal, "SIGKILL"), reason="needs SIGKILL")
@pytest.mark.parametrize("stop", ["mid_version", "before_publish"])
def test_killed_build_resumes_to_the_same_index(stop, resumable_build, tmp_path, capsys):
    arguments, snapshots = resumable_build
    complete, output = tmp_path / "complete.db", tmp_path / "history.db"
    assert build_entry_history.main(arguments(complete)) == 0

    script = """
import json, os, signal, sys
import build_entry_history as b
stop, snapshots, arguments = json.loads(sys.argv[1])
b._version_snapshots = lambda *_: [tuple(row) for row in snapshots]
kill = lambda *_: os.kill(os.getpid(), signal.SIGKILL)
if stop == "before_publish":
    b.os.replace = kill
else:
    compare = b.EntryHistoryBuilder._compare_pair
    def interrupted(self, *args):
        self.db.execute("PRAGMA cache_size=1")
        compare(self, *args)
        if self.current_version == "1.2":
            kill()
    b.EntryHistoryBuilder._compare_pair = interrupted
b.main(arguments)
"""
    source = Path(build_entry_history.__file__).parent
    process = subprocess.run(
        [sys.executable, "-c", script, json.dumps([stop, snapshots, arguments(output)])],
        env={**os.environ, "PYTHONPATH": os.pathsep.join((str(source), str(source.parent)))}, capture_output=True, text=True,
    )
    assert process.returncode == -signal.SIGKILL, process.stderr
    assert _partial(output).exists() and not output.exists()

    capsys.readouterr()
    assert build_entry_history.main(arguments(output)) == 0
    printed = capsys.readouterr().out
    if stop == "mid_version":
        assert "1/3 versions already indexed" in printed
        assert "Indexing 1.1" not in printed and "Indexing 1.2" in printed
    else:
        assert "Indexing" not in printed
    assert _index_rows(output) == _index_rows(complete)
    assert any(row[0:4] == ("textmap", "[102]", 1, "1.3") and row[5] == "restored" for row in _index_rows(output)[0])
    assert not list(tmp_path.glob(".history.db*"))


def test_failed_build_keeps_only_matching_checkpoints(resumable_build, tmp_path, monkeypatch, capsys):
    arguments, _ = resumable_build
    output = tmp_path / "history.db"
    compare = EntryHistoryBuilder._compare_pair

    def fail_at_1_2(self, *args):
        if self.current_version == "1.2":
            raise RuntimeError("source volume lost")
        compare(self, *args)

    def interrupt():
        with monkeypatch.context() as patch:
            patch.setattr(EntryHistoryBuilder, "_compare_pair", fail_at_1_2)
            with pytest.raises(RuntimeError, match="source volume lost"):
                build_entry_history.main(arguments(output))
        assert "resume from" in capsys.readouterr().err

    interrupt()
    with closing(sqlite3.connect(_partial(output))) as other:
        other.execute("PRAGMA locking_mode=EXCLUSIVE")
        other.execute("BEGIN EXCLUSIVE")
        with pytest.raises(RuntimeError, match="another build"):
            build_entry_history.main([*arguments(output), "--restart"])
    assert _partial(output).exists()

    with monkeypatch.context() as patch:
        patch.setattr(build_entry_history, "BUILDER_VERSION", "next")
        assert build_entry_history.main(arguments(output)) == 0
    assert "Indexing 1.1" in capsys.readouterr().out
    output.unlink()

    interrupt()
    assert build_entry_history.main([*arguments(output), "--restart"]) == 0
    assert "Indexing 1.1" in capsys.readouterr().out


def test_finished_index_is_extended_to_the_same_result_as_a_full_build(resumable_build, tmp_path, monkeypatch, capsys):
    arguments, snapshots = resumable_build
    database = tmp_path / "main.db"
    textmap = "TextMap/TextMapCHS.json"
    repo = tmp_path / "source"
    # 201 changes its hash in the newest version and 102 returns there, so undoing
    # that version has to restore moved keys as well as earlier removals.
    older = [*snapshots[:3], ("1.3", _snapshot(repo, "1.3 early", {textmap: {"201": "三", "102": "回来", "103": "丙"}}))]
    hotfix = [*snapshots[:3], ("1.3", _snapshot(repo, "1.3 hotfix", {textmap: {"101": "五", "103": "丁"}}))]
    later = [*hotfix, ("1.4", _snapshot(repo, "1.4", {textmap: {"101": "五", "102": "暂离", "103": "戊"}}))]

    def build(target, output, *options):
        monkeypatch.setattr(build_entry_history, "_version_snapshots", lambda *_: target)
        with closing(sqlite3.connect(database)) as db:
            db.execute("UPDATE app_meta SET v=?", (target[-1][1],))
            db.commit()
        capsys.readouterr()
        assert build_entry_history.main([*arguments(output), *options]) == 0
        return capsys.readouterr().out

    output = tmp_path / "history.db"
    build(snapshots[:3], output)
    for step, (target, first) in enumerate(((older, "1.3"), (hotfix, "1.3"), (later, "1.4"))):
        printed = build(target, output)
        assert "Extending" in printed and printed.count("Indexing") == 1 and f"Indexing {first}" in printed
        full = tmp_path / f"full{step}.db"
        assert "Indexing 1.1" in build(target, full)
        assert _index_rows(output) == _index_rows(full)
    assert not list(tmp_path.glob(".history.db*"))

    # Changes further back, and explicit restarts, cannot reuse the index.
    assert "Extending" not in build([*snapshots[:2], *later[3:]], output)
    assert "Extending" not in build(later, output, "--restart")


def test_dead_git_reader_is_not_reported_as_a_missing_file(tmp_path):
    repo = tmp_path / "source"
    repo.mkdir()
    _git(repo, "init", "-q")
    commit = _snapshot(repo, "1.0", {"a.json": {"a": 1}})
    reader = GitObjectReader(repo)
    assert build_entry_history._read_json(repo, commit, "missing.json", reader) is None
    reader.process.kill()
    reader.process.wait()
    with pytest.raises((RuntimeError, OSError)):
        build_entry_history._read_json(repo, commit, "a.json", reader)
    for stream in (reader.process.stdin, reader.process.stdout, reader.process.stderr):
        try:
            stream.close()
        except BrokenPipeError:
            pass


def test_split_textmaps_and_renumbered_hashes_are_not_reported_as_changes(resumable_build, tmp_path, monkeypatch):
    arguments, _ = resumable_build
    repo = Path(arguments(tmp_path / "unused.db")[1])
    npcs = "ExcelBinOutput/NpcExcelConfigData.json"
    textmap, medium = "TextMap/TextMapCHS.json", "TextMap/TextMap_MediumCHS.json"
    snapshots = [
        ("2.4", _snapshot(repo, "2.4", {textmap: {"1": "旧", "2": "名字", "3": "重复", "4": "重复", "5": "消失"},
                                         npcs: [{"Id": 7, "NameTextMapHash": 2}]})),
        ("2.6", _snapshot(repo, "2.6", {textmap: {"1": "新", "2": "名字", "3": "重复", "4": "重复", "5": "消失"},
                                         npcs: [{"id": 7, "nameTextMapHash": 2}]})),
        # 1 moves to 11 in the split file, 2 to 12, the two equal texts to 13; only 5 is gone.
        ("6.5", _snapshot(repo, "6.5", {textmap: {"12": "名字"}, medium: {"11": "新", "13": "重复"},
                                         npcs: [{"id": 7, "nameTextMapHash": 12}]})),
        ("6.6", _snapshot(repo, "6.6", {medium: {"11": "更新", "13": "重复"}})),
    ]
    database = Path(arguments(tmp_path / "unused.db")[3])
    with closing(sqlite3.connect(database)) as db:
        db.execute("UPDATE app_meta SET v=?", (snapshots[-1][1],))
        db.commit()
    output = tmp_path / "history.db"
    EntryHistoryBuilder(repo, snapshots[-1][1], database, output, snapshots).build()
    with closing(sqlite3.connect(output)) as db:
        assert db.execute("SELECT kind,entry_key,version_tag,event_type FROM entry_history ORDER BY 3,1,2").fetchall() == [
            ("textmap", "[11]", "2.6", "updated"),
            ("textmap", "[5]", "6.5", "removed"),
            ("textmap", "[11]", "6.6", "updated"),
        ]
        assert db.execute("SELECT entry_key,lookup_key FROM entry_history_latest WHERE entry_key='[11]'").fetchall() == [
            ("[11]", "[11]"),
        ]


def test_walking_dialogue_tied_by_number_belongs_to_the_quest_history(resumable_build, tmp_path):
    arguments, _ = resumable_build
    repo = Path(arguments(tmp_path / "unused.db")[1])
    talk = {"talkId": 7321912, "dialogList": [{
        "id": 732191201, "talkContentTextMapHash": 4, "talkRole": {"type": "TALK_ROLE_NPC", "id": "1005"}}]}
    snapshots = [
        ("4.0", _snapshot(repo, "4.0", {
            "TextMap/TextMapCHS.json": {"1": "神殿", "4": "沙堆消散了"},
            "BinOutput/Quest/73219.json": {"id": 73219, "titleTextMapHash": 1, "talks": [], "subQuests": []},
            "BinOutput/Talk/FreeGroup/7321912.json": talk,
        })),
        ("4.1", _snapshot(repo, "4.1", {"TextMap/TextMapCHS.json": {"1": "神殿", "4": "这里的沙堆消散了！"}})),
    ]
    database = Path(arguments(tmp_path / "unused.db")[3])
    with closing(sqlite3.connect(database)) as db:
        db.execute("UPDATE app_meta SET v=?", (snapshots[-1][1],))
        db.execute("CREATE TABLE quest(questId, source_type)")
        db.execute("CREATE TABLE questTalk(questId, talkId, coopQuestId, isInferred)")
        db.execute("INSERT INTO questTalk VALUES (73219, 7321912, 0, 1)")
        db.commit()
    output = tmp_path / "history.db"
    EntryHistoryBuilder(repo, snapshots[-1][1], database, output, snapshots).build()
    with closing(sqlite3.connect(output)) as db:
        assert ("quest", "[73219]", "4.1", "updated") in db.execute(
            "SELECT kind,entry_key,version_tag,event_type FROM entry_history").fetchall()


def test_retimed_subtitles_keep_their_history(resumable_build, tmp_path):
    arguments, _ = resumable_build
    repo = Path(arguments(tmp_path / "unused.db")[1])

    def srt(*lines):
        return "\n\n".join(f"{index}\n00:00:0{start},000 --> 00:00:0{start + 1},000\n{text}"
                           for index, (start, text) in enumerate(lines, 1)) + "\n"

    path = "Subtitle/CHS/Cs_Test_CHS.srt"
    snapshots = [(tag, _snapshot(repo, tag, {"TextMap/TextMapCHS.json": {"1": "一"}, path: text})) for tag, text in (
        ("4.0", srt((1, "旧句"), (3, "重复"), (5, "删去"))),
        ("4.1", srt((1, "新句"), (3, "重复"), (5, "删去"))),
        ("4.2", srt((2, "新句"), (4, "重复"))),
        ("4.3", srt((2, "再改"), (4, "重复"))),
    )]
    database = Path(arguments(tmp_path / "unused.db")[3])
    with closing(sqlite3.connect(database)) as db:
        db.execute("UPDATE app_meta SET v=?", (snapshots[-1][1],))
        db.commit()
    output = tmp_path / "history.db"
    EntryHistoryBuilder(repo, snapshots[-1][1], database, output, snapshots).build()
    with closing(sqlite3.connect(output)) as db:
        rows = db.execute("SELECT version_tag,event_type,entry_key FROM entry_history WHERE kind='subtitle' "
                          "ORDER BY 1,2").fetchall()
    assert [row[:2] for row in rows] == [("4.1", "updated"), ("4.2", "removed"), ("4.3", "updated")]
    assert rows[0][2] == rows[2][2] != rows[1][2]


def test_storage_differences_between_releases_are_not_changes(resumable_build, tmp_path):
    arguments, _ = resumable_build
    repo = Path(arguments(tmp_path / "unused.db")[1])
    excel = "ExcelBinOutput/"
    texts = {"1": "剑", "2": "剑的描述", "3": "矿石", "4": "矿石描述", "5": "书名", "6": "旧句", "7": ""}
    localization = [{"id": 39, "assetPath": "Readable/Book.txt"}]
    snapshots = [
        ("7.0", _snapshot(repo, "7.0", {
            "TextMap/TextMapCHS.json": texts,
            excel + "WeaponExcelConfigData.json": [
                {"awakenMaterial": 0, "id": 11, "nameTextMapHash": 1, "descTextMapHash": 2, "zero": 0},
                {"id": 12, "nameTextMapHash": 1, "descTextMapHash": 2},
            ],
            excel + "MaterialExcelConfigData.json": [
                {"id": 21, "materialType": "MATERIAL_EXCHANGE", "nameTextMapHash": 3, "descTextMapHash": 4}],
            excel + "DocumentExcelConfigData.json": [{"id": 31, "questIDList": [39], "titleTextMapHash": 5}],
            excel + "LocalizationExcelConfigData.json": localization,
            "Readable/CHS/Book.txt": "第一行\n第二行",
        })),
        ("7.1", _snapshot(repo, "7.1", {
            "TextMap/TextMapCHS.json": {key: value for key, value in texts.items() if value} | {"6": "新句"},
            # Fields with default values are left out; only weapon 12 is really gone.
            excel + "WeaponExcelConfigData.json": [{"id": 11, "nameTextMapHash": 1, "descTextMapHash": 2}],
            excel + "MaterialExcelConfigData.json": [{"id": 21, "nameTextMapHash": 3, "descTextMapHash": 4}],
            excel + "DocumentExcelConfigData.json": [{"id": 31, "NIGIKKNDIEN": [39], "titleTextMapHash": 5}],
            "Readable/CHS/Book.txt": "第一行\r\n第二行",
        })),
    ]
    database = Path(arguments(tmp_path / "unused.db")[3])
    with closing(sqlite3.connect(database)) as db:
        db.execute("UPDATE app_meta SET v=?", (snapshots[-1][1],))
        db.commit()
    output = tmp_path / "history.db"
    EntryHistoryBuilder(repo, snapshots[-1][1], database, output, snapshots).build()
    with closing(sqlite3.connect(output)) as db:
        assert db.execute("SELECT kind,entry_key,event_type FROM entry_history ORDER BY 1,2").fetchall() == [
            ("catalog", "[9,12]", "removed"), ("textmap", "[6]", "updated"),
        ]


def test_unreadable_side_does_not_look_like_a_change():
    align = build_entry_history._align_states
    before, after = align("catalog", {"title": "", "fields": ["城堡", "底部"], "extra": ["描述"]},
                          {"title": "底部", "fields": ["底部", "城堡"], "extra": ["描述", "特殊"]})
    assert before == after
    assert align("voice", {"content": "你好", "voicePaths": []}, {"content": "你好", "voicePaths": ["a.wem"]})[0]["voicePaths"] == ["a.wem"]
    before, after = align("quest", {"title": "甲", "dialogues": [], "content": ""},
                          {"title": "乙", "dialogues": [{"content": "台词"}], "lines": ["台词"], "content": "台词"})
    assert before == {**after, "title": "甲"}
    # Dialogue files start in 2.6; "fields" repeats the title, description and lines.
    before, after = align("quest", {"title": "甲", "fields": ["甲"]},
                          {"title": "甲", "fields": ["甲", "台词"], "dialogues": [{"content": "台词"}], "lines": ["台词"]})
    assert before == after
    before, after = align("quest", {"title": "甲", "fields": ["甲", "旧步骤"]}, {"title": "甲", "fields": ["甲", "新步骤"]})
    assert before["fields"] != after["fields"]
    # Renumbered texts only change the order of the lists.
    before, after = align("npc_dialogue", {"fields": ["一", "二"], "speakerNames": ["甲", "乙"], "lines": ["一", "二"]},
                          {"fields": ["二", "一"], "speakerNames": ["乙", "甲"], "lines": ["一", "二"]})
    assert before == after
    before, after = align("npc_dialogue", {"fields": ["一", "二"], "lines": ["一", "二"]},
                          {"fields": ["一", "二"], "lines": ["二", "一"]})
    assert before != after
    assert align("npc", {"title": "", "npcId": 1}, {"title": "名字", "npcId": 1})[0] is None


def test_hangout_file_without_a_readable_owner_is_skipped():
    talk = {"talkId": 545, "dialogList": [{
        "id": 1, "talkContentTextMapHash": 4, "talkRole": {"type": "TALK_ROLE_NPC", "id": "1005"}}]}
    rows = EntryHistoryBuilder._merge_talk_rows(None, {
        "BinOutput/Talk/Coop/e3e71553.json": talk, "BinOutput/Talk/Coop/1906005_545.json": talk,
    }, {})
    assert list(rows) == ["[545,1906005,null]"]

    before = EntryHistoryBuilder._merge_talk_rows(None, {
        "BinOutput/Talk/13cdd32c.json": talk, "BinOutput/Talk/Npc/7.json": {**talk, "talkId": 7},
    }, {})
    EntryHistoryBuilder._drop_scoped_talks(before, rows)
    assert list(before) == ["[7,null,null]"]

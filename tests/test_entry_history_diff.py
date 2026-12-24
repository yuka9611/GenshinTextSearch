from __future__ import annotations

import json
from pathlib import Path
import subprocess

import pytest

from dbBuild.entry_history_diff import (
    HistoryDiffDataError,
    changed_json_records,
    changed_line_ranges,
    identify_json_records,
    select_json_members,
)


def _git(repo: Path, *args: str, input: bytes | None = None) -> str:
    return subprocess.check_output(
        ["git", "-C", str(repo), *args], input=input, text=input is None
    ).strip()


def _commit(repo: Path, files: dict[str, str], message: str) -> str:
    for name, content in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    _git(repo, "add", "--all")
    _git(repo, "-c", "user.name=Test", "-c", "commit.gpgsign=false", "-c", "user.email=test@example.invalid", "commit", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


class _Reader:
    def __init__(self, repo: Path):
        self.repo = repo
        self.reads: list[tuple[str, str]] = []

    def __call__(self, commit: str, path: str) -> bytes | None:
        self.reads.append((commit, path))
        try:
            return subprocess.check_output(["git", "-C", str(self.repo), "show", f"{commit}:{path}"])
        except subprocess.CalledProcessError:
            return None


def _repo(tmp_path: Path) -> Path:
    repo = tmp_path / "data"
    repo.mkdir()
    _git(repo, "init", "-q")
    return repo


def test_changed_json_records_returns_changed_object_keys_and_hydrates_counterparts(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {
        "rows.json": json.dumps({
            "unchanged": {"id": 1, "text": "same"},
            "modified": {"id": 2, "text": "before"},
            "deleted": {"id": 3, "text": "gone"},
        }, indent=2) + "\n"
    }, "before")
    after = _commit(repo, {
        "rows.json": json.dumps({
            "unchanged": {"id": 1, "text": "same"},
            "modified": {"id": 2, "text": "after"},
            "added": {"id": 4, "text": "new"},
        }, indent=2) + "\n"
    }, "after")
    reader = _Reader(repo)

    old_rows, new_rows = changed_json_records(repo, before, after, "rows.json", reader)

    assert old_rows == {
        "modified": {"id": 2, "text": "before"},
        "deleted": {"id": 3, "text": "gone"},
    }
    assert new_rows == {
        "modified": {"id": 2, "text": "after"},
        "added": {"id": 4, "text": "new"},
    }
    assert reader.reads == [(before, "rows.json"), (after, "rows.json")]


def test_changed_object_rows_do_not_decode_unchanged_members(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {
        "rows.json": '{\n  "unchanged_invalid": not-json,\n  "changed": {"text": "before"}\n}\n'
    }, "before")
    after = _commit(repo, {
        "rows.json": '{\n  "unchanged_invalid": not-json,\n  "changed": {"text": "after"}\n}\n'
    }, "after")

    old_rows, new_rows = changed_json_records(repo, before, after, "rows.json", _Reader(repo))

    assert old_rows == {"changed": {"text": "before"}}
    assert new_rows == {"changed": {"text": "after"}}


def test_changed_line_ranges_reports_only_zero_context_lines_and_insertions(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {"rows.txt": "first\nsecond\nthird\n"}, "before")
    after = _commit(repo, {"rows.txt": "first\nnew\nsecond changed\nthird\n"}, "after")

    old_ranges, new_ranges = changed_line_ranges(repo, before, after, "rows.txt")

    assert old_ranges == ((2, 2),)
    assert new_ranges == ((2, 3),)


def test_array_identity_coalesces_unchanged_reordered_rows(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {
        "rows.json": json.dumps([
            {"id": 1, "text": "one"},
            {"id": 2, "text": "two"},
            {"id": 3, "text": "three"},
        ], indent=2) + "\n"
    }, "before")
    after = _commit(repo, {
        "rows.json": json.dumps([
            {"id": 2, "text": "two"},
            {"id": 1, "text": "one"},
            {"id": 3, "text": "three"},
        ], indent=2) + "\n"
    }, "after")

    old_rows, new_rows = changed_json_records(
        repo, before, after, "rows.json", _Reader(repo), identity=lambda row: row["id"]
    )

    assert old_rows == []
    assert new_rows == []


def test_array_identity_pairs_rows_changed_on_one_side_only(tmp_path):
    repo = _repo(tmp_path)
    full = {"a": 0, "id": 1, "text": "same"}
    slim = {"id": 1, "text": "same"}
    commits = [_commit(repo, {"rows.json": json.dumps([row, {"id": 2}], indent=2) + "\n"}, name)
               for name, row in (("full", full), ("slim", slim))]
    for before, after, expected in ((*commits, ([full], [slim])), (*commits[::-1], ([slim], [full]))):
        assert changed_json_records(
            repo, before, after, "rows.json", _Reader(repo), identity=lambda row: row["id"]
        ) == expected


def test_array_identity_keeps_only_changed_add_and_remove_candidates(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {
        "rows.json": json.dumps([
            {"id": 1, "text": "same"},
            {"id": 2, "text": "old"},
            {"id": 3, "text": "removed"},
        ], indent=2) + "\n"
    }, "before")
    after = _commit(repo, {
        "rows.json": json.dumps([
            {"id": 1, "text": "same"},
            {"id": 2, "text": "new"},
            {"id": 4, "text": "added"},
        ], indent=2) + "\n"
    }, "after")

    old_rows, new_rows = changed_json_records(
        repo, before, after, "rows.json", _Reader(repo), identity=lambda row: row["id"]
    )

    assert old_rows == [{"id": 2, "text": "old"}, {"id": 3, "text": "removed"}]
    assert new_rows == [{"id": 2, "text": "new"}, {"id": 4, "text": "added"}]


def test_added_and_deleted_files_use_empty_counterpart(tmp_path):
    repo = _repo(tmp_path)
    added = _commit(repo, {"added.json": '{"a": {"text": "new"}}\n'}, "added")
    reader = _Reader(repo)

    old_rows, new_rows = changed_json_records(repo, None, added, "added.json", reader)

    assert old_rows == {}
    assert new_rows == {"a": {"text": "new"}}

    (repo / "added.json").unlink()
    removed = _commit(repo, {}, "removed")
    old_rows, new_rows = changed_json_records(repo, added, removed, "added.json", reader)
    assert old_rows == {"a": {"text": "new"}}
    assert new_rows == {}


def test_select_json_members_supports_nested_multiline_and_compact_objects():
    pretty = b'''{
  "100": {"text": "first", "nested": {"100": "inner"}},
  "200": {
    "text": "second"
  }
}'''
    compact = b'{"100":{"text":"first"},"200":{"text":"second"}}'

    assert select_json_members(pretty, {"100", "missing"}) == {
        "100": {"text": "first", "nested": {"100": "inner"}}
    }
    assert select_json_members(compact, {"200"}) == {"200": {"text": "second"}}


def test_select_json_members_batched_lookup_decodes_only_requested_values():
    values = {str(index): {"value": index} for index in range(80)}
    raw = (json.dumps(values, indent=2) + "\n").encode("utf-8")
    wanted = {"3", "17", "79", "missing"}

    assert select_json_members(raw, wanted) == {
        "3": {"value": 3},
        "17": {"value": 17},
        "79": {"value": 79},
    }


def test_select_json_members_handles_escaped_keys_and_utf8_values():
    raw = json.dumps({"ключ": {"内容": "旅行者"}, 'escaped"key': 7}).encode("utf-8")
    escaped_ascii = b'{\n  "\\u0061": 8,\n  "b": 9\n}'

    assert select_json_members(raw, {"ключ", 'escaped"key'}) == {
        "ключ": {"内容": "旅行者"},
        'escaped"key': 7,
    }
    assert select_json_members(escaped_ascii, {"a"}) == {"a": 8}


def test_identify_json_records_uses_literal_prefilter_before_decoding_rows():
    raw = b'''[
  {"id": 142, "text": "unrelated"},
  {"id": 42, "text": "target"},
  {"id": 3, "text": "another"}
]'''

    result = identify_json_records(
        raw, lambda row: row["id"] == 42, literals=(b"42",)
    )

    assert result == [{"id": 42, "text": "target"}]


def test_invalid_present_json_is_distinct_from_a_missing_file(tmp_path):
    repo = _repo(tmp_path)
    before = _commit(repo, {"rows.json": '{"row": {"text": "valid"}}\n'}, "before")
    after = _commit(repo, {"rows.json": '{"row": {"text": invalid}}\n'}, "after")

    with pytest.raises(HistoryDiffDataError):
        changed_json_records(repo, before, after, "rows.json", _Reader(repo))

"""Read only JSON rows selected by a Git diff.

The helpers in this module deliberately avoid ``json.loads`` on whole files.
They walk JSON structure to locate top-level value byte ranges, then decode
only values selected by changed Git lines or explicit member keys.
"""

from __future__ import annotations

import bisect
import json
from pathlib import Path
import re
import subprocess
from typing import Any, Callable, Collection, Hashable, Iterable


class HistoryDiffError(RuntimeError):
    """Git could not provide the requested diff."""


class HistoryDiffDataError(ValueError):
    """A present JSON blob is malformed or has an unsupported root shape."""


_HUNK_RE = re.compile(rb"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", re.MULTILINE)
_JSON_STRING_RE = re.compile(
    rb'"(?:[^"\\\x00-\x1f]|\\(?:["\\/bfnrt]|u[0-9A-Fa-f]{4}))*"'
)
_JSON_TOKEN_RE = re.compile(
    rb'"(?:[^"\\\x00-\x1f]|\\(?:["\\/bfnrt]|u[0-9A-Fa-f]{4}))*"|[{}\[\]]'
)
_PRIMITIVE_END_RE = re.compile(rb"[\s,\]}]")
_INTEGER_LITERAL_RE = re.compile(rb"\d+\Z")
_INTEGER_TOKEN_RE = re.compile(rb"(?<![0-9A-Za-z_.+-])([0-9]+)(?![0-9A-Za-z_.+-])")
_WS = b" \t\r\n"


class _Span(tuple):
    __slots__ = ()

    def __new__(cls, key: Any, start: int, value_start: int, end: int):
        return tuple.__new__(cls, (key, start, value_start, end))

    key = property(lambda self: self[0])
    start = property(lambda self: self[1])
    value_start = property(lambda self: self[2])
    end = property(lambda self: self[3])


def _merge_ranges(ranges: Iterable[tuple[int, int]]) -> tuple[tuple[int, int], ...]:
    ordered = sorted((start, end) for start, end in ranges if start <= end)
    merged: list[tuple[int, int]] = []
    for start, end in ordered:
        if merged and start <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return tuple(merged)


def changed_line_ranges(
    repo: Path, before: str | None, after: str, path: str
) -> tuple[tuple[tuple[int, int], ...], tuple[tuple[int, int], ...]]:
    """Return zero-context changed line ranges for ``path`` on both sides.

    Ranges are 1-based and inclusive. A side with no changed lines is empty;
    this includes the absent side of an insertion or deletion. ``before=None``
    compares against Git's empty tree, which is useful for an initial snapshot.
    """
    if before is None:
        try:
            empty_tree = subprocess.check_output(
                ["git", "-C", str(repo), "hash-object", "-t", "tree", "--stdin"],
                input=b"",
                stderr=subprocess.PIPE,
            ).decode("ascii").strip()
        except (OSError, subprocess.CalledProcessError) as exc:
            raise HistoryDiffError(f"Could not find the empty Git tree: {exc}") from exc
        before = empty_tree

    try:
        patch = subprocess.check_output(
            [
                "git", "-C", str(repo), "diff", "--no-ext-diff", "--no-textconv",
                "--no-renames", "--text", "--no-color", "--unified=0",
                before, after, "--", f":(literal){path}",
            ],
            stderr=subprocess.PIPE,
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        raise HistoryDiffError(f"Could not diff {path!r}: {exc}") from exc

    old_ranges: list[tuple[int, int]] = []
    new_ranges: list[tuple[int, int]] = []
    for match in _HUNK_RE.finditer(patch):
        old_start = int(match.group(1))
        old_count = int(match.group(2) or b"1")
        new_start = int(match.group(3))
        new_count = int(match.group(4) or b"1")
        if old_count:
            old_ranges.append((old_start, old_start + old_count - 1))
        if new_count:
            new_ranges.append((new_start, new_start + new_count - 1))
    return _merge_ranges(old_ranges), _merge_ranges(new_ranges)


def _skip_ws(raw: bytes, pos: int) -> int:
    while pos < len(raw) and raw[pos] in _WS:
        pos += 1
    return pos


def _scan_value_end(raw: bytes, pos: int) -> int:
    """Find a JSON value's end without constructing the value."""
    if pos >= len(raw):
        raise HistoryDiffDataError("Expected a JSON value at end of file")
    first = raw[pos]
    if first == ord('"'):
        match = _JSON_STRING_RE.match(raw, pos)
        if not match:
            raise HistoryDiffDataError(f"Malformed JSON string at byte {pos}")
        return match.end()
    if first in (ord("{"), ord("[")):
        stack = [ord("}") if first == ord("{") else ord("]")]
        for match in _JSON_TOKEN_RE.finditer(raw, pos + 1):
            token = raw[match.start()]
            if token == ord('"'):
                continue
            if token == ord("{"):
                stack.append(ord("}"))
            elif token == ord("["):
                stack.append(ord("]"))
            else:
                if not stack or token != stack[-1]:
                    raise HistoryDiffDataError(f"Mismatched JSON delimiter at byte {match.start()}")
                stack.pop()
                if not stack:
                    return match.end()
        raise HistoryDiffDataError("Unclosed JSON object or array")

    match = _PRIMITIVE_END_RE.search(raw, pos)
    end = match.start() if match else len(raw)
    if end == pos:
        raise HistoryDiffDataError(f"Empty JSON primitive at byte {pos}")
    return end


def _top_level_spans(raw: bytes) -> tuple[str, list[_Span]]:
    """Return direct object members or array item byte spans."""
    if raw.startswith(b"\xef\xbb\xbf"):
        raw_offset = 3
    else:
        raw_offset = 0
    pos = _skip_ws(raw, raw_offset)
    if pos >= len(raw) or raw[pos] not in (ord("{"), ord("[")):
        raise HistoryDiffDataError("JSON root must be an object or array")

    root = raw[pos]
    spans: list[_Span] = []
    if root == ord("{"):
        pos = _skip_ws(raw, pos + 1)
        if pos < len(raw) and raw[pos] == ord("}"):
            pos += 1
            root_type = "object"
        else:
            root_type = "object"
            while True:
                key_start = pos
                key_match = _JSON_STRING_RE.match(raw, pos)
                if not key_match:
                    raise HistoryDiffDataError(f"Expected an object key at byte {pos}")
                try:
                    key = json.loads(key_match.group(0))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise HistoryDiffDataError(f"Malformed object key at byte {pos}") from exc
                if not isinstance(key, str):
                    raise HistoryDiffDataError(f"Object key at byte {pos} is not a string")
                colon = _skip_ws(raw, key_match.end())
                if colon >= len(raw) or raw[colon] != ord(":"):
                    raise HistoryDiffDataError(f"Expected ':' after object key at byte {colon}")
                value_start = _skip_ws(raw, colon + 1)
                end = _scan_value_end(raw, value_start)
                spans.append(_Span(key, key_start, value_start, end))
                pos = _skip_ws(raw, end)
                if pos >= len(raw):
                    raise HistoryDiffDataError("Unclosed JSON object")
                if raw[pos] == ord(","):
                    pos = _skip_ws(raw, pos + 1)
                    continue
                if raw[pos] == ord("}"):
                    pos += 1
                    break
                raise HistoryDiffDataError(f"Expected ',' or '}}' at byte {pos}")
    else:
        root_type = "array"
        pos = _skip_ws(raw, pos + 1)
        if pos < len(raw) and raw[pos] == ord("]"):
            pos += 1
        else:
            index = 0
            while True:
                value_start = pos
                end = _scan_value_end(raw, value_start)
                spans.append(_Span(index, value_start, value_start, end))
                index += 1
                pos = _skip_ws(raw, end)
                if pos >= len(raw):
                    raise HistoryDiffDataError("Unclosed JSON array")
                if raw[pos] == ord(","):
                    pos = _skip_ws(raw, pos + 1)
                    continue
                if raw[pos] == ord("]"):
                    pos += 1
                    break
                raise HistoryDiffDataError(f"Expected ',' or ']' at byte {pos}")

    pos = _skip_ws(raw, pos)
    if pos != len(raw):
        raise HistoryDiffDataError(f"Unexpected data after JSON root at byte {pos}")
    return root_type, spans


def _line_ranges_to_offsets(
    raw: bytes, ranges: Iterable[tuple[int, int]]
) -> tuple[tuple[int, int], ...]:
    """Map 1-based changed line ranges to half-open byte ranges."""
    ranges = _merge_ranges(ranges)
    if not ranges or not raw:
        return ()
    line = 1
    cursor = 0
    offsets: list[tuple[int, int]] = []
    for start, end in ranges:
        while line < start:
            newline = raw.find(b"\n", cursor)
            if newline < 0:
                return tuple(offsets)
            cursor = newline + 1
            line += 1
        range_start = cursor
        while line <= end:
            newline = raw.find(b"\n", cursor)
            if newline < 0:
                cursor = len(raw)
                line = end + 1
                break
            cursor = newline + 1
            line += 1
        offsets.append((range_start, cursor))
    return tuple(offsets)


def _json_root_type(raw: bytes) -> str:
    offset = 3 if raw.startswith(b"\xef\xbb\xbf") else 0
    pos = _skip_ws(raw, offset)
    if pos < len(raw) and raw[pos] == ord("{"):
        return "object"
    if pos < len(raw) and raw[pos] == ord("["):
        return "array"
    raise HistoryDiffDataError("JSON root must be an object or array")


def _formatted_child_indent(raw: bytes, root_type: str) -> bytes | None:
    """Return the first child's indentation for ordinary pretty JSON."""
    root_byte = ord("{") if root_type == "object" else ord("[")
    offset = 3 if raw.startswith(b"\xef\xbb\xbf") else 0
    root_start = _skip_ws(raw, offset)
    if root_start >= len(raw) or raw[root_start] != root_byte:
        return None
    child = _skip_ws(raw, root_start + 1)
    expected = ord('"') if root_type == "object" else ord("{")
    if child >= len(raw) or raw[child] != expected:
        return None
    line_start = raw.rfind(b"\n", root_start, child) + 1
    if line_start == 0 or line_start > child:
        return None
    indent = raw[line_start:child]
    if any(byte not in (ord(" "), ord("\t")) for byte in indent):
        return None
    return indent


def _object_member_line_pattern(indent: bytes) -> re.Pattern[bytes]:
    return re.compile(
        rb"(?m)^" + re.escape(indent) + rb"(?P<key>" + _JSON_STRING_RE.pattern + rb")[ \t]*:"
    )


def _has_escaped_object_keys(raw: bytes, indent: bytes) -> bool:
    escaped_key = re.compile(
        rb"(?m)^" + re.escape(indent)
        + rb'"(?:[^"\\]|\\.)*\\(?:[^"\\]|\\.)*"[ \t]*:'
    )
    return escaped_key.search(raw) is not None


def _previous_line_match(
    raw: bytes, offset: int, marker: bytes, pattern: re.Pattern[bytes]
) -> re.Match[bytes] | None:
    line_end = raw.find(b"\n", offset)
    if line_end < 0:
        line_end = len(raw)
    marker_pos = raw.rfind(marker, 0, line_end + 1)
    while marker_pos >= 0:
        match = pattern.match(raw, marker_pos + 1)
        if match:
            return match
        marker_pos = raw.rfind(marker, 0, marker_pos)
    return None


def _object_keys_overlapping_lines(
    raw: bytes, ranges: Iterable[tuple[int, int]]
) -> set[str] | None:
    """Find only formatted object member names surrounding changed lines."""
    indent = _formatted_child_indent(raw, "object")
    if indent is None:
        return None
    intervals = _line_ranges_to_offsets(raw, ranges)
    if not intervals:
        return set()
    pattern = _object_member_line_pattern(indent)
    marker = b"\n" + indent
    keys: set[str] = set()
    for interval_start, interval_end in intervals:
        match = _previous_line_match(raw, interval_start, marker, pattern)
        if not match:
            continue
        while match and match.start() < interval_end:
            try:
                key = json.loads(match.group("key"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise HistoryDiffDataError("Malformed formatted JSON object key") from exc
            keys.add(key)
            match = pattern.search(raw, match.end())
    return keys


def _simple_json_key(key: str) -> bytes | None:
    """Canonical key token for the common unescaped ASCII member spelling."""
    if not key.isascii() or any(ord(char) < 0x20 or char in ('"', "\\", "/") for char in key):
        return None
    return b'"' + key.encode("ascii") + b'"'


def _select_formatted_object_members(
    raw: bytes, keys: Collection[str]
) -> dict[str, Any] | None:
    """Fast member lookup for one-property-per-line JSON objects."""
    indent = _formatted_child_indent(raw, "object")
    if indent is None:
        return None
    wanted = set(keys)
    if not wanted:
        return {}
    if any(_simple_json_key(key) is None for key in wanted):
        return None

    selected: dict[str, Any] = {}
    if len(wanted) <= 32:
        for key in wanted:
            token = _simple_json_key(key)
            pattern = re.compile(
                rb"(?m)^" + re.escape(indent) + re.escape(token or b"") + rb"[ \t]*:"
            )
            for match in pattern.finditer(raw):
                value_start = _skip_ws(raw, match.end())
                span = _Span(key, match.start(), value_start, _scan_value_end(raw, value_start))
                selected[key] = _decode_value(raw, span)
        # Alternate escaped spellings can represent a requested ASCII key;
        # leave those uncommon files to the general structural reader.
        if _has_escaped_object_keys(raw, indent):
            return None
    else:
        # One C-level regex scan beats one whole-file search per hash when a
        # change affects a large TextMap batch. Only selected values are walked.
        pattern = _object_member_line_pattern(indent)
        wanted_tokens = {_simple_json_key(key): key for key in wanted}
        for match in pattern.finditer(raw):
            token = match.group("key")
            if b"\\" in token:
                return None
            key = wanted_tokens.get(token)
            if key is None:
                continue
            value_start = _skip_ws(raw, match.end())
            span = _Span(key, match.start(), value_start, _scan_value_end(raw, value_start))
            selected[key] = _decode_value(raw, span)
    if wanted - selected.keys():
        # A missing plain spelling may have been written with JSON escapes.
        # Check key tokens only (not string values) before deciding the fast
        # path can safely omit those requested keys.
        member_pattern = _object_member_line_pattern(indent)
        if any(b"\\" in match.group("key") for match in member_pattern.finditer(raw)):
            return None
    return selected


def _formatted_array_candidate_spans(
    raw: bytes, ranges: Iterable[tuple[int, int]]
) -> list[_Span] | None:
    """Locate changed object rows in the common pretty-printed array layout."""
    indent = _formatted_child_indent(raw, "array")
    if indent is None:
        return None
    intervals = _line_ranges_to_offsets(raw, ranges)
    if not intervals:
        return []
    item_pattern = re.compile(rb"(?m)^" + re.escape(indent) + rb"(?=\{)")
    marker = b"\n" + indent + b"{"
    by_start: dict[int, _Span] = {}
    for interval_start, interval_end in intervals:
        first_item = _previous_line_match(raw, interval_start, marker[:-1], item_pattern)
        if first_item is None:
            continue
        item_start = first_item.start() + len(indent)
        while item_start < interval_end:
            end = _scan_value_end(raw, item_start)
            if end > interval_start:
                by_start[item_start] = _Span(len(by_start), item_start, item_start, end)
            if end >= interval_end:
                break
            next_match = item_pattern.search(raw, end)
            if not next_match:
                break
            item_start = next_match.start() + len(indent)
    return [by_start[start] for start in sorted(by_start)]


def _spans_overlapping_lines(
    raw: bytes, spans: list[_Span], ranges: Iterable[tuple[int, int]]
) -> list[_Span]:
    offsets = _line_ranges_to_offsets(raw, ranges)
    if not offsets:
        return []
    starts = [start for start, _end in offsets]
    selected: list[_Span] = []
    for span in spans:
        interval = bisect.bisect_left(starts, span.end) - 1
        if interval >= 0 and offsets[interval][1] > span.start:
            selected.append(span)
    return selected


def _decode_value(raw: bytes, span: _Span) -> Any:
    try:
        return json.loads(raw[span.value_start:span.end])
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
        raise HistoryDiffDataError(
            f"Malformed JSON value for top-level member {span.key!r}"
        ) from exc


def select_json_members(raw: bytes, keys: Collection[str]) -> dict[str, Any]:
    """Decode only the requested direct members from a JSON object.

    Missing keys are omitted. Nested members with the same spelling do not
    match. Compact, multiline, escaped-key, and UTF-8 JSON are supported.
    """
    wanted = set(keys)
    if not wanted:
        return {}
    if _json_root_type(raw) != "object":
        raise HistoryDiffDataError("Expected a JSON object for member selection")
    formatted = _select_formatted_object_members(raw, wanted)
    if formatted is not None:
        return formatted
    root_type, spans = _top_level_spans(raw)
    if root_type != "object":
        raise HistoryDiffDataError("Expected a JSON object for member selection")
    selected: dict[str, Any] = {}
    for span in spans:
        if span.key in wanted:
            selected[span.key] = _decode_value(raw, span)
    return selected


def identify_json_records(
    raw: bytes,
    accept: Callable[[dict[str, Any]], bool],
    literals: Collection[bytes] = (),
) -> list[dict[str, Any]]:
    """Return top-level object rows accepted by ``accept``.

    ``literals`` lists the IDs or hashes that accepted rows contain. When all of
    them are decimal integers, only rows with such a token are decoded.
    Otherwise every top-level row is decoded and offered to ``accept``.
    Object roots are treated as keyed rows and array roots as row lists.
    """
    literal_set = tuple(value for value in literals if value)
    numeric_literals = {value for value in literal_set if _INTEGER_LITERAL_RE.fullmatch(value)}
    other_literals = tuple(value for value in literal_set if value not in numeric_literals)
    result: list[dict[str, Any]] = []

    # AnimeGameData config arrays use one object per indented top-level row.
    # Numeric references are found in one C-level regex pass; only the owning
    # row is then located and decoded. This keeps large reference joins sparse.
    if (
        numeric_literals
        and not other_literals
        and _json_root_type(raw) == "array"
    ):
        indent = _formatted_child_indent(raw, "array")
        if indent is not None:
            item_marker = b"\n" + indent + b"{"
            seen: set[int] = set()
            last_start = last_end = -1
            for match in _INTEGER_TOKEN_RE.finditer(raw):
                if match.group(1) not in numeric_literals:
                    continue
                if last_start <= match.start() < last_end:
                    item_start = last_start
                else:
                    marker_pos = raw.rfind(item_marker, 0, match.start() + 1)
                    if marker_pos < 0:
                        continue
                    item_start = marker_pos + 1 + len(indent)
                    item_end = _scan_value_end(raw, item_start)
                    if not item_start <= match.start() < item_end:
                        continue
                    last_start, last_end = item_start, item_end
                if item_start in seen:
                    continue
                seen.add(item_start)
                item_end = last_end
                span = _Span(item_start, item_start, item_start, item_end)
                value = _decode_value(raw, span)
                if isinstance(value, dict) and accept(value):
                    result.append(value)
            return result

    # Matching many text keys against every raw row is far slower than letting
    # the C decoder read the file; ``accept`` makes the actual decision.
    try:
        root = json.loads(raw)
    except ValueError as exc:
        raise HistoryDiffDataError(f"Invalid JSON records: {exc}") from exc
    if not isinstance(root, (dict, list)):
        raise HistoryDiffDataError("Expected a JSON array or object of records")
    rows = root.values() if isinstance(root, dict) else root
    return [row for row in rows if isinstance(row, dict) and accept(row)]


def _read_blob(reader: Any, commit: str, path: str) -> bytes | None:
    if callable(reader):
        result = reader(commit, path)
    else:
        result = reader.read(commit, path)
    if result is not None and not isinstance(result, bytes):
        raise TypeError("read_blob must return bytes or None")
    return result


def _empty_like(root_type: str) -> dict[Any, Any] | list[Any]:
    return {} if root_type == "object" else []


def changed_json_records(
    repo: Path,
    old_commit: str | None,
    new_commit: str,
    path: str,
    reader: Any,
    *,
    identity: Callable[[dict[str, Any]], Hashable] | None = None,
) -> tuple[dict[str, dict[str, Any]] | list[dict[str, Any]], dict[str, dict[str, Any]] | list[dict[str, Any]]]:
    """Read sparse records whose top-level JSON spans overlap Git diff lines.

    JSON object results are keyed by direct member name and include the same
    changed keys from each side where they exist. Arrays return only changed
    object rows. If ``identity`` is supplied, unchanged candidate rows with
    the same identity on both sides are removed, preventing line reorderings
    from appearing as false additions/removals. A row whose lines changed on one
    side only (a release that just adds or drops fields) is paired with its
    counterpart from the other side. A missing blob is an empty side; malformed present data raises
    :class:`HistoryDiffDataError`.
    """
    old_ranges, new_ranges = changed_line_ranges(repo, old_commit, new_commit, path)
    if not old_ranges and not new_ranges:
        return {}, {}

    old_raw = _read_blob(reader, old_commit, path) if old_commit is not None else None
    new_raw = _read_blob(reader, new_commit, path)
    if old_raw is None and new_raw is None:
        return {}, {}
    old_type = _json_root_type(old_raw) if old_raw is not None else None
    new_type = _json_root_type(new_raw) if new_raw is not None else None
    if old_type is not None and new_type is not None and old_type != new_type:
        raise HistoryDiffDataError(
            f"JSON root changed from {old_type} to {new_type} in {path!r}"
        )
    root_type = old_type if old_type is not None else new_type
    if root_type is None:
        return {}, {}

    if root_type == "object":
        old_keys = _object_keys_overlapping_lines(old_raw, old_ranges) if old_raw is not None else set()
        new_keys = _object_keys_overlapping_lines(new_raw, new_ranges) if new_raw is not None else set()
        old_fallback: dict[str, _Span] | None = None
        new_fallback: dict[str, _Span] | None = None
        if old_keys is None and old_raw is not None:
            parsed_type, spans = _top_level_spans(old_raw)
            if parsed_type != "object":
                raise HistoryDiffDataError(f"Expected object records in {path!r}")
            old_keys = {span.key for span in _spans_overlapping_lines(old_raw, spans, old_ranges)}
            old_fallback = {span.key: span for span in spans}
        if new_keys is None and new_raw is not None:
            parsed_type, spans = _top_level_spans(new_raw)
            if parsed_type != "object":
                raise HistoryDiffDataError(f"Expected object records in {path!r}")
            new_keys = {span.key for span in _spans_overlapping_lines(new_raw, spans, new_ranges)}
            new_fallback = {span.key: span for span in spans}
        touched = (old_keys or set()) | (new_keys or set())
        old_selected = (
            {key: _decode_value(old_raw, old_fallback[key]) for key in touched & old_fallback.keys()}
            if old_raw is not None and old_fallback is not None
            else select_json_members(old_raw, touched) if old_raw is not None else {}
        )
        new_selected = (
            {key: _decode_value(new_raw, new_fallback[key]) for key in touched & new_fallback.keys()}
            if new_raw is not None and new_fallback is not None
            else select_json_members(new_raw, touched) if new_raw is not None else {}
        )
        return old_selected, new_selected

    def array_candidates(raw: bytes | None, ranges: tuple[tuple[int, int], ...]) -> list[dict[str, Any]]:
        if raw is None:
            return []
        spans = _formatted_array_candidate_spans(raw, ranges)
        if spans is None:
            parsed_type, all_spans = _top_level_spans(raw)
            if parsed_type != "array":
                raise HistoryDiffDataError(f"Expected array records in {path!r}")
            spans = _spans_overlapping_lines(raw, all_spans, ranges)
        rows = [_decode_value(raw, span) for span in spans]
        if any(not isinstance(row, dict) for row in rows):
            raise HistoryDiffDataError(f"Expected object rows in JSON array {path!r}")
        return rows

    old_selected = array_candidates(old_raw, old_ranges)
    new_selected = array_candidates(new_raw, new_ranges)

    if identity is not None:
        try:
            old_by_id = {identity(row): row for row in old_selected}
            new_by_id = {identity(row): row for row in new_selected}
        except (TypeError, ValueError, KeyError, AttributeError) as exc:
            raise HistoryDiffDataError(f"Could not identify changed rows in {path!r}") from exc
        for raw, found, other in ((old_raw, old_by_id, new_by_id), (new_raw, new_by_id, old_by_id)):
            missing = other.keys() - found.keys()
            if raw is not None and missing:
                found.update((identity(row), row) for row in identify_json_records(
                    raw, lambda row: identity(row) in missing
                ))
        same = {
            key for key in old_by_id.keys() & new_by_id.keys()
            if old_by_id[key] == new_by_id[key]
        }
        old_selected = [row for key, row in old_by_id.items() if key not in same]
        new_selected = [row for key, row in new_by_id.items() if key not in same]
    return old_selected, new_selected

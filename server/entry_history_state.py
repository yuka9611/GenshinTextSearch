"""Encode history payloads while allowing existing JSON-text indexes to be read."""

import json
import zlib


def encode_state(value):
    raw = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if len(raw) < 256:
        return raw
    combined = raw.encode()
    compressed = zlib.compress(combined, level=3)
    return compressed if len(compressed) < len(combined) else raw


def decode_state(value):
    return json.loads(zlib.decompress(value) if isinstance(value, bytes) else value)


def removed_versions(connection):
    """List removal versions, newest first; this reads every row of the latest-state index."""
    return [row[0] for row in connection.execute(
        "SELECT removed_version FROM entry_history_latest "
        "WHERE removed_version IS NOT NULL GROUP BY removed_version ORDER BY MAX(version_order) DESC"
    )]

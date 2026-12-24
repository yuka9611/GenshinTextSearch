import os
import re
import json
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

from lightweight_progress import LightweightProgress

from DBConfig import conn, DATA_PATH, LANG_PATH
import DBBuild
from genshin_data_core.talk import extract_talk_id, is_non_dialog_talk_obj
import voiceItemImport
import readableImport
import readableMetaImport
import subtitleImport
import entitySourceImport
import textMapImport
from git_utils import resolve_commit as _resolve_commit, run_git as _run_git
from import_utils import print_skip_summary as _print_skip_summary
from text_source_path_utils import (
    build_readable_rel_path_from_record as _build_readable_record_rel_path,
    build_subtitle_rel_path_from_record as _build_subtitle_record_rel_path,
    normalize_subtitle_rel_path,
    build_subtitle_rel_path,
)
from textmap_name_utils import parse_textmap_file_name, textmap_file_sort_key, analyze_textmap_version_exceptions, analyze_readable_version_exceptions, analyze_subtitle_version_exceptions, report_version_exceptions
from version_control import (
    ensure_version_schema,
    get_or_create_version_id,
    rebuild_version_catalog,
    set_current_version,
)
from quest_free_talk import refresh_inferred_quest_talks
from quest_version_provenance import (
    prepare_manual_created_version_overrides,
    refresh_quest_text_versions,
)
from versioning import resolve_version_label


SOURCE_REPO_URL = "https://gitlab.com/Dimbreath/animegamedata2.git"
DIFF_RESUME_RANGE_KEY = "db_diffupdate_resume_range"
DIFF_RESUME_STAGE_KEY = "db_diffupdate_resume_stage"
def _print_anomaly_summary(anomalies: list[str]):
    if not anomalies:
        print("[ANOMALY] no non-fatal anomalies detected.")
        return
    print("[ANOMALY] summary:")
    for idx, message in enumerate(anomalies, start=1):
        print(f"  {idx}. {message}")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def _list_remotes(repo_path: str) -> set[str]:
    out = _run_git(repo_path, ["remote"], check=False)
    remotes = {line.strip() for line in out.splitlines() if line.strip()}
    if not remotes:
        remotes.add("origin")
    return remotes


def _normalize_remote_ref(repo_path: str, remote_ref: str) -> tuple[str, str, str | None]:
    """
    Normalize user input remote ref to a resolvable target revision.
    Returns (normalized_ref, remote_name, remote_branch_for_pull).
    """
    remotes = _list_remotes(repo_path)
    raw = (remote_ref or "").strip()
    if not raw:
        raw = "origin/main"

    if raw.startswith("refs/remotes/"):
        # refs/remotes/origin/master -> origin/master
        rest = raw[len("refs/remotes/") :]
        if "/" in rest:
            remote_name, branch = rest.split("/", 1)
            return f"{remote_name}/{branch}", remote_name, branch
        return raw, "origin", None

    if raw.startswith("refs/heads/"):
        # refs/heads/master -> origin/master
        branch = raw[len("refs/heads/") :]
        return f"origin/{branch}", "origin", branch

    if raw.startswith("refs/"):
        # tags or other fully qualified refs
        return raw, "origin", None

    if "/" in raw:
        head, tail = raw.split("/", 1)
        if head in remotes:
            # e.g. origin/master
            return raw, head, tail
        # e.g. branch name containing slash
        return f"origin/{raw}", "origin", raw

    # e.g. "master"/"main" -> "origin/master"/"origin/main"
    return f"origin/{raw}", "origin", raw


def _try_resolve_commit(repo_path: str, rev: str) -> str | None:
    try:
        return _resolve_commit(repo_path, rev)
    except Exception:
        return None


def _pull_remote(repo_path: str, remote_name: str, remote_branch: str | None = None):
    cmd = ["git", "-C", repo_path, "pull", "--ff-only", "--progress", "--prune", remote_name]
    if remote_branch:
        cmd.append(remote_branch)
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    last_progress = 0
    generic_phase = 0
    generic_last_percent = -1
    output_lines: list[str] = []

    def _apply_progress_mapped(mapped: int, status: str = ""):
        nonlocal last_progress
        mapped = max(0, min(100, int(mapped)))
        if mapped > last_progress:
            pbar.update(mapped - last_progress, postfix=status or None)
            last_progress = mapped
        elif status:
            pbar.set_postfix_str(status)

    def _apply_progress(stage: str, percent: int):
        if stage == "Receiving objects":
            mapped = min(70, int(percent * 0.7))
        elif stage == "Resolving deltas":
            mapped = 70 + int(percent * 0.3)
        else:
            # Counting/Compressing stages run before Receiving; keep them below 35%.
            mapped = min(35, int(percent * 0.35))
        _apply_progress_mapped(mapped, f"{stage} {percent}%")

    def _apply_generic_progress(percent: int):
        nonlocal generic_phase, generic_last_percent
        # Localized git output may still contain percentages but not English stage names.
        # Detect phase boundaries by large percent drops (e.g. 100 -> 0).
        if generic_last_percent >= 0 and percent + 5 < generic_last_percent and generic_phase < 3:
            generic_phase += 1
        generic_last_percent = percent
        bases = (0, 15, 35, 70)
        spans = (15, 20, 35, 30)
        mapped = bases[generic_phase] + int(percent * spans[generic_phase] / 100)
        _apply_progress_mapped(mapped, f"{percent}%")

    def _consume_progress_line(line: str):
        if not line:
            return
        output_lines.append(line)
        stage_match = re.search(
            r"(Counting objects|Compressing objects|Receiving objects|Resolving deltas):\s+(\d+)%",
            line,
        )
        if stage_match:
            _apply_progress(stage_match.group(1), int(stage_match.group(2)))
            return
        percent_match = re.search(r"(\d{1,3})%", line)
        if percent_match:
            percent = max(0, min(100, int(percent_match.group(1))))
            _apply_generic_progress(percent)

    with LightweightProgress(100, desc=f"git pull {remote_name}", unit="%") as pbar:
        buffer = ""
        while True:
            chunk = proc.stdout.read(1) if proc.stdout else ""
            if chunk == "":
                break
            if chunk in ("\r", "\n"):
                line = buffer.strip()
                buffer = ""
                _consume_progress_line(line)
            else:
                buffer += chunk

        line = buffer.strip()
        _consume_progress_line(line)

        return_code = proc.wait()
        if return_code == 0 and last_progress < 100:
            pbar.update(100 - last_progress)

    if return_code != 0:
        err_text = "\n".join(output_lines[-20:]).strip()
        raise RuntimeError(err_text or "git pull failed")


def _diff_name_status(repo_path: str, from_commit: str, to_commit: str) -> list[dict]:
    out = _run_git(
        repo_path,
        ["diff", "--name-status", "--find-renames", f"{from_commit}..{to_commit}"],
        check=True,
    )
    if not out:
        return []

    entries = []
    for line in out.splitlines():
        parts = line.split("\t")
        if len(parts) < 2:
            continue
        action = parts[0]
        if action.startswith("R") and len(parts) >= 3:
            entries.append({"action": action, "old_path": parts[1], "new_path": parts[2]})
        elif action == "D":
            entries.append({"action": action, "old_path": parts[1], "new_path": None})
        else:
            entries.append({"action": action, "old_path": None, "new_path": parts[1]})
    return entries


def _ensure_version_tables():
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS app_meta (k TEXT PRIMARY KEY, v TEXT)")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS source_file_version (
            path TEXT PRIMARY KEY,
            created_version TEXT NOT NULL,
            last_updated_version TEXT NOT NULL,
            last_change_type TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    cur.close()


def _meta_get(key: str, default: str | None = None) -> str | None:
    cur = conn.cursor()
    row = cur.execute("SELECT v FROM app_meta WHERE k=?", (key,)).fetchone()
    cur.close()
    return row[0] if row else default


def _meta_set_many(kv: dict[str, str]):
    cur = conn.cursor()
    rows = [(k, v) for k, v in kv.items()]
    cur.executemany("INSERT OR REPLACE INTO app_meta(k, v) VALUES (?, ?)", rows)
    conn.commit()
    cur.close()


def _clear_diff_resume_state():
    _meta_set_many(
        {
            DIFF_RESUME_RANGE_KEY: "",
            DIFF_RESUME_STAGE_KEY: "",
        }
    )


def _record_source_file_versions(diff_entries: list[dict], version_label: str):
    if not diff_entries:
        return

    cur = conn.cursor()
    now_iso = _utc_now_iso()
    upsert_sql = (
        "INSERT INTO source_file_version(path, created_version, last_updated_version, last_change_type, updated_at) "
        "VALUES (?, ?, ?, ?, ?) "
        "ON CONFLICT(path) DO UPDATE SET "
        "last_updated_version=excluded.last_updated_version, "
        "last_change_type=excluded.last_change_type, "
        "updated_at=excluded.updated_at "
        "WHERE "
        "NOT (source_file_version.last_updated_version IS excluded.last_updated_version) "
        "OR NOT (source_file_version.last_change_type IS excluded.last_change_type)"
    )

    # 批量处理
    batch_size = 100
    batch = []
    for entry in diff_entries:
        action = entry["action"]
        path = entry["old_path"] if action == "D" else entry["new_path"]
        if not path:
            continue
        batch.append((path, version_label, version_label, action, now_iso))

        # 达到批量大小，执行批量插入
        if len(batch) >= batch_size:
            cur.executemany(upsert_sql, batch)
            batch = []

    # 处理剩余的记录
    if batch:
        cur.executemany(upsert_sql, batch)

    conn.commit()
    cur.close()


def _align_subtitle_file_created_versions(changed_files: list[str] | set[str]) -> int:
    """Use the earlier of file provenance and the majority text creation version."""
    paths = sorted(set(changed_files or []))
    if not paths:
        return 0

    cur = conn.cursor()
    corrected = 0
    now_iso = _utc_now_iso()
    try:
        for path in paths:
            parsed = normalize_subtitle_rel_path(path)
            if parsed is None:
                raise RuntimeError(f"Invalid changed Subtitle path: {path}")
            lang_name, lang_id, file_name = parsed
            # Diff plans pass language-relative Windows paths, while provenance
            # is recorded under full Git paths. Rebuild the same canonical key.
            provenance_path = build_subtitle_rel_path(file_name, lang_name)
            file_version = cur.execute(
                "SELECT created_version FROM source_file_version WHERE path=?",
                (provenance_path,),
            ).fetchone()
            if file_version is None:
                raise RuntimeError(f"Missing Subtitle file provenance: {provenance_path}")
            file_sort = cur.execute(
                "SELECT version_sort_key FROM version_dim WHERE raw_version=?",
                (file_version[0],),
            ).fetchone()
            if file_sort is None or file_sort[0] is None:
                raise RuntimeError(f"Unresolved Subtitle file creation version: {path}")
            majority = cur.execute(
                """
                SELECT vd.raw_version, vd.version_sort_key
                FROM subtitle AS s
                JOIN version_dim AS vd ON vd.id=s.created_version_id
                WHERE s.fileName=? AND s.lang=?
                GROUP BY s.created_version_id
                ORDER BY COUNT(*) DESC, vd.version_sort_key ASC, vd.id ASC
                LIMIT 1
                """,
                (file_name, lang_id),
            ).fetchone()
            if majority is None:
                continue
            if majority[1] is None:
                raise RuntimeError(f"Unresolved majority Subtitle creation version: {path}")
            if majority[1] < file_sort[0]:
                cur.execute(
                    "UPDATE source_file_version SET created_version=?, updated_at=? WHERE path=?",
                    (majority[0], now_iso, provenance_path),
                )
                corrected += cur.rowcount
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
    return corrected


def _normalize_path(p: str | None) -> str | None:
    if p is None:
        return None
    return p.replace("\\", "/")


def _normalize_talk_rel_path(rel_path: str | None) -> str | None:
    normalized = _normalize_path(rel_path)
    if normalized is None:
        return None
    text = normalized.strip().strip("/")
    if not text:
        return None
    parts = [
        part
        for part in PurePosixPath(text).parts
        if part not in ("", "/", ".")
    ]
    if not parts:
        return None
    return "/".join(parts)


def _resolve_local_talk_path(talk_file_rel: str) -> str | None:
    normalized = _normalize_talk_rel_path(talk_file_rel)
    if normalized is None:
        return None
    parts = [
        part
        for part in PurePosixPath(normalized).parts
        if part not in ("", "/")
    ]
    return os.path.join(DATA_PATH, "BinOutput", "Talk", *parts)


def _resolve_talk_keys(obj: dict):
    if not isinstance(obj, dict):
        return None
    if is_non_dialog_talk_obj(obj):
        return None
    if "talkId" in obj and "PCIAMAFDDAA" in obj:
        return "talkId"
    if "talkId" in obj and "dialogList" in obj:
        return "talkId"
    if "ADHLLDAPKCM" in obj and "MOEOFGCKILF" in obj:
        return "ADHLLDAPKCM"
    if "FEOACBMDCKJ" in obj and "AAOAAFLLOJI" in obj:
        return "FEOACBMDCKJ"
    if "LBPGKDMGFBN" in obj and "LOJEOMAPIIM" in obj:
        return "LBPGKDMGFBN"
    if "AADKDKPMGNO" in obj and "GALIDJOEHOC" in obj:
        return "AADKDKPMGNO"
    if "KFCNJPJOJLA" in obj and "IOEDPLCPFFB" in obj:
        return "KFCNJPJOJLA"
    if "LDLMECNIJFC" in obj and "GDDPNNHLGBL" in obj:
        return "LDLMECNIJFC"
    if "IOKNFDJFGDH" in obj and "PFALHAKIILD" in obj:
        return "IOKNFDJFGDH"
    return None


def _extract_talk_scope(file_name: str, obj: dict):
    talk_key = _resolve_talk_keys(obj)
    talk_id = obj.get(talk_key) if talk_key is not None else extract_talk_id(obj)
    if talk_id is None:
        return None

    normalized_file_name = _normalize_talk_rel_path(file_name) or ""
    coop_match = re.match(r"^Coop[\\/]([0-9]+)_[0-9]+.json$", normalized_file_name)
    # Database and parser scope keys use 0 for ordinary Talk files. Keeping
    # ``None`` here creates mixed ``(talk_id, None)`` / ``(talk_id, int)``
    # tuples for reused IDs, which cannot be sorted on Python 3.
    coop_quest_id = int(coop_match.group(1)) if coop_match else 0
    try:
        return int(talk_id), coop_quest_id
    except (TypeError, ValueError):
        return None


def _collect_local_talk_scope_files() -> dict[tuple[int, int], list[str]]:
    """Index current Talk source files by their logical import scope.

    Talk IDs are not unique across source directories.  Rebuilding an affected
    scope from every current path prevents a changed Activity/FreeGroup/Quest
    file from deleting a different payload that shares the same logical ID.
    """
    talk_root = os.path.join(DATA_PATH, "BinOutput", "Talk")
    scopes: dict[tuple[int, int], list[str]] = {}
    if not os.path.isdir(talk_root):
        return scopes

    for root, _dirs, files in os.walk(talk_root):
        for file_name in sorted(files):
            if not file_name.endswith(".json"):
                continue
            full_path = os.path.join(root, file_name)
            relative = os.path.relpath(full_path, talk_root).replace(os.sep, "/")
            try:
                with open(full_path, encoding="utf-8") as handle:
                    obj = json.load(handle)
            except (OSError, json.JSONDecodeError):
                continue
            scope = _extract_talk_scope(relative, obj)
            if scope is None:
                continue
            scopes.setdefault(scope, []).append(relative)

    for paths in scopes.values():
        paths.sort()
    return scopes


def _rebuild_talk_scope_from_local(
    scope: tuple[int, int],
    source_paths: list[str],
    talk_skipped_files: list[str],
    valid_text_hashes: set[int] | None,
) -> None:
    """Replace one logical Talk scope with normalized current source paths."""
    talk_id, coop_quest_id = scope
    DBBuild.replaceTalkScopeFromFiles(
        talk_id,
        coop_quest_id,
        source_paths,
        commit=False,
        skip_collector=talk_skipped_files,
        valid_text_hashes=valid_text_hashes,
        refresh_hash_map=False,
    )


def _delete_talk_scope(talk_id: int, coop_quest_id: int | None):
    DBBuild.deleteTalkScope(talk_id, coop_quest_id, commit=True)


def _get_blob_json(repo_path: str, commit: str, rel_git_path: str):
    try:
        text = _run_git(repo_path, ["show", f"{commit}:{rel_git_path}"], check=True)
        try:
            return json.loads(text)
        except json.JSONDecodeError as e:
            print(f"[WARN] Failed to parse JSON from {rel_git_path} at commit {commit}: {str(e)}")
            return None
    except Exception as e:
        print(f"[WARN] Failed to get blob {rel_git_path} at commit {commit}: {str(e)}")
        return None


def _delete_talk_file_from_old_commit(repo_path: str, from_commit: str, talk_file_rel: str):
    normalized_talk_file_rel = _normalize_talk_rel_path(talk_file_rel)
    if normalized_talk_file_rel is None:
        return None
    git_path = f"BinOutput/Talk/{normalized_talk_file_rel}"
    obj = _get_blob_json(repo_path, from_commit, git_path)
    if not isinstance(obj, dict):
        return None
    scope = _extract_talk_scope(normalized_talk_file_rel, obj)
    if scope is None:
        return None
    _delete_talk_scope(scope[0], scope[1])
    return scope[0]


def _replace_talk_file_from_local(talk_file_rel: str):
    normalized_talk_file_rel = _normalize_talk_rel_path(talk_file_rel)
    if normalized_talk_file_rel is None:
        return None, False
    full_path = _resolve_local_talk_path(normalized_talk_file_rel)
    if full_path is None:
        return None, False
    if not os.path.isfile(full_path):
        return None, False

    with open(full_path, encoding="utf-8") as f:
        obj = json.load(f)
    if is_non_dialog_talk_obj(obj):
        # 7.0 includes empty/container Talk files in the diff.  They are
        # intentionally not dialogue payloads; keep the second return value
        # as a skip marker so the stage can distinguish them from a real
        # schema/path failure.
        return None, True
    scope = _extract_talk_scope(normalized_talk_file_rel, obj)
    if scope is not None:
        _delete_talk_scope(scope[0], scope[1])
    talk_skipped: list[str] = []
    DBBuild.importTalk(
        normalized_talk_file_rel,
        skip_collector=talk_skipped,
        log_skip=False,
        refresh_hash_map=False,
    )
    if talk_skipped:
        return scope[0] if scope is not None else None, True
    return scope[0] if scope is not None else None, False


def _collect_textmap_groups() -> dict[str, list[str]]:
    groups: dict[str, list[str]] = {}
    if not os.path.isdir(LANG_PATH):
        return groups
    for file_name in os.listdir(LANG_PATH):
        parsed = parse_textmap_file_name(file_name)
        if parsed is None:
            continue
        base_name, _split_part = parsed
        groups.setdefault(base_name, []).append(file_name)
    for base_name in groups:
        groups[base_name].sort(key=textmap_file_sort_key)
    return groups


def _analyze_diff(diff_entries: list[dict]) -> dict:
    """
    分析Git diff结果，生成更新计划

    Args:
        diff_entries: Git diff结果列表

    Returns:
        包含各种文件变更信息的字典
    """
    # 初始化更新计划
    plan = {
        "talk_changed": set(),      # 变更的talk文件
        "talk_deleted": set(),      # 删除的talk文件
        "quest_changed": set(),     # 变更的quest文件
        "quest_deleted": set(),     # 删除的quest文件
        "quest_added": set(),       # 新增的quest文件
        "quest_related": False,     # 是否有quest相关变更
        "avatar": False,            # 是否有avatar变更
        "npc": False,               # 是否有npc变更
        "manual": False,            # 是否有manual变更
        "fetters": False,           # 是否有fetters变更
        "fetter_story": False,      # 是否有fetter_story变更
        "chapter": False,           # 是否有chapter变更
        "voice": False,             # 是否有voice变更
        "readable_changed": set(),  # 变更的readable文件
        "readable_deleted": set(),  # 删除的readable文件
        "readable_mapping_changed": False,  # 是否有readable映射变更
        "readable_meta": False,     # 是否需要刷新readable元数据
        "subtitle_changed": set(),  # 变更的subtitle文件
        "subtitle_deleted": set(),  # 删除的subtitle文件
        "subtitle_mapping_changed": False,  # 是否有subtitle映射变更
        "textmap_bases": set(),     # 变更的textmap基础名称
        "changed_textmap_hashes_by_base": {},  # 实际导入发生变化的 TextMap hash
        "textmap_scope_failed": False,  # changed hash scope 是否收集失败
        "entity_sources": False,    # 是否有entity_source相关Excel变更
    }

    def handle(action: str, rel: str, old_side: bool):
        """
        处理单个文件的变更

        Args:
            action: 变更类型 (A: 新增, D: 删除, M: 修改, R: 重命名)
            rel: 文件相对路径
            old_side: 是否是旧路径（重命名时使用）
        """
        # 处理Talk文件
        if rel.startswith("BinOutput/Talk/") and rel.endswith(".json"):
            file_rel = _normalize_talk_rel_path(rel[len("BinOutput/Talk/") :])
            if file_rel is None:
                return
            if action == "D" or (action.startswith("R") and old_side):
                plan["talk_deleted"].add(file_rel)
            elif not old_side:
                plan["talk_changed"].add(file_rel)
            return

        # 处理Quest文件
        if rel.startswith("BinOutput/Quest/") and rel.endswith(".json"):
            file_rel = rel[len("BinOutput/Quest/") :].replace("/", "\\")
            if action == "D" or (action.startswith("R") and old_side):
                plan["quest_deleted"].add(file_rel)
            elif not old_side:
                plan["quest_changed"].add(file_rel)
                if action == "A":
                    plan["quest_added"].add(file_rel)
            plan["quest_related"] = True
            return

        # 处理QuestBrief文件
        if rel.startswith("BinOutput/QuestBrief/"):
            plan["quest_related"] = True
            return

        if rel == "ExcelBinOutput/AnecdoteExcelConfigData.json":
            plan["quest_related"] = True
            return
        if rel.startswith("ExcelBinOutput/TalkExcelConfigData") and rel.endswith(".json"):
            plan["quest_related"] = True
            return
        if rel == "ExcelBinOutput/MainCoopExcelConfigData.json":
            plan["quest_related"] = True
            return
        if rel == "ExcelBinOutput/CoopExcelConfigData.json":
            plan["quest_related"] = True
            return
        if rel.startswith("BinOutput/Coop/") and rel.endswith(".json"):
            plan["quest_related"] = True
            return
        if rel.startswith("BinOutput/Talk/Coop/") and rel.endswith(".json"):
            plan["quest_related"] = True
            return
        if rel.startswith("BinOutput/Talk/StoryboardGroup/") and rel.endswith(".json"):
            plan["quest_related"] = True
            return

        # 处理Excel配置文件
        if rel == "ExcelBinOutput/AvatarExcelConfigData.json":
            plan["avatar"] = True
            plan["voice"] = True
            return
        if rel == "ExcelBinOutput/NpcExcelConfigData.json":
            plan["npc"] = True
            return
        if rel == "ExcelBinOutput/ManualTextMapConfigData.json":
            plan["manual"] = True
            return
        if rel == "ExcelBinOutput/FettersExcelConfigData.json":
            plan["fetters"] = True
            return
        if rel == "ExcelBinOutput/FetterStoryExcelConfigData.json":
            plan["fetter_story"] = True
            return
        if rel == "ExcelBinOutput/ChapterExcelConfigData.json":
            plan["chapter"] = True
            return

        # 处理Voice文件
        if rel.startswith("BinOutput/Voice/Items/") or rel.startswith("BinOutput/Avatar/"):
            plan["voice"] = True
            return

        # 处理Readable文件
        if rel.startswith("Readable/"):
            file_rel = rel[len("Readable/") :].replace("/", "\\")
            if action == "D" or (action.startswith("R") and old_side):
                plan["readable_deleted"].add(file_rel)
            elif not old_side:
                plan["readable_changed"].add(file_rel)
            plan["readable_meta"] = True
            return

        # 处理Readable映射文件
        if rel == "ExcelBinOutput/DocumentExcelConfigData.json":
            plan["readable_mapping_changed"] = True
            plan["readable_meta"] = True
            return

        # 处理Subtitle文件
        if rel.startswith("Subtitle/"):
            file_rel = rel[len("Subtitle/") :].replace("/", "\\")
            if action == "D" or (action.startswith("R") and old_side):
                plan["subtitle_deleted"].add(file_rel)
            elif not old_side:
                plan["subtitle_changed"].add(file_rel)
            return

        # 处理Localization文件（影响subtitle和readable映射）
        if rel == "ExcelBinOutput/LocalizationExcelConfigData.json":
            plan["subtitle_mapping_changed"] = True
            plan["readable_mapping_changed"] = True
            plan["readable_meta"] = True
            return

        if rel == "ExcelBinOutput/MaterialExcelConfigData.json":
            plan["readable_meta"] = True

        if rel == "ExcelBinOutput/BooksCodexExcelConfigData.json":
            plan["readable_meta"] = True
            return

        # 处理Entity Source相关的Excel文件
        _entity_prefix = "ExcelBinOutput/"
        if rel.startswith(_entity_prefix) and rel.endswith(".json"):
            basename = rel[len(_entity_prefix):]
            if basename in entitySourceImport._ENTITY_EXCEL_FILES:
                plan["entity_sources"] = True
                # don't return – let other detectors run too

        # 处理TextMap文件
        if rel.startswith("TextMap/") and rel.endswith(".json"):
            file_name = rel[len("TextMap/") :]
            parsed = parse_textmap_file_name(file_name)
            if parsed is not None:
                plan["textmap_bases"].add(parsed[0])
                plan["readable_meta"] = True

    # 处理所有diff条目
    for entry in diff_entries:
        action = entry["action"]
        old_path = _normalize_path(entry.get("old_path"))
        new_path = _normalize_path(entry.get("new_path"))
        if old_path:
            handle(action, old_path, True)
        if new_path:
            handle(action, new_path, False)

    return plan


def _init_diff_update():
    """
    初始化diff更新，检查数据库结构
    """
    _ensure_version_tables()
    ensure_version_schema()
    cur = conn.cursor()
    provenance_stats = prepare_manual_created_version_overrides(cur, required=True)
    conn.commit()
    print(
        "Diff update quest provenance gate prepared: "
        f"locked={int(provenance_stats.get('locked_count', 0) or 0)}, "
        f"audit={provenance_stats.get('audit_path', '')}"
    )
    required_tables = ("dialogue", "quest", "textMap", "readable", "subtitle")
    existing = {
        row[0]
        for row in cur.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?,?,?,?)",
            required_tables,
        ).fetchall()
    }
    cur.close()
    missing = [t for t in required_tables if t not in existing]
    if missing:
        raise RuntimeError(
            "Database schema is not initialized. Missing tables: "
            + ", ".join(missing)
            + ". Run DBInit.py + a full DBBuild.py once first."
        )
    readableMetaImport.ensure_readable_meta_schema(conn)


def _prepare_git_operation(repo_path, remote_ref, fetch_remote):
    """
    准备Git操作，包括拉取代码和解析提交
    """
    normalized_remote_ref, remote_name, remote_branch = _normalize_remote_ref(repo_path, remote_ref)
    if normalized_remote_ref != remote_ref:
        print(f"Normalized remote ref: {remote_ref} -> {normalized_remote_ref}")

    if fetch_remote:
        before_head = _try_resolve_commit(repo_path, "HEAD")
        _pull_remote(repo_path, remote_name, remote_branch=remote_branch)
        after_head = _try_resolve_commit(repo_path, "HEAD")
        if before_head and after_head:
            if before_head != after_head:
                print(f"Pulled local HEAD: {before_head[:8]} -> {after_head[:8]}")
            else:
                print(f"Pulled local HEAD: no change ({after_head[:8]})")

    return normalized_remote_ref, remote_name, remote_branch


def _resolve_commits(repo_path, from_commit, to_commit):
    """
    解析提交信息
    """
    target_commit = _resolve_commit(repo_path, to_commit or "HEAD")
    target_version = resolve_version_label(target_commit, repo_path=repo_path)
    base_input = from_commit or _meta_get("db_current_commit") or _meta_get("agd_last_commit")
    if not base_input:
        raise RuntimeError(
            "Missing baseline commit. Use --from-commit or run a full build once to initialize app_meta.db_current_commit."
        )
    base_commit = _resolve_commit(repo_path, base_input)

    return base_commit, target_commit, target_version


def _handle_no_changes(target_commit, normalized_remote_ref, target_version):
    """
    处理无变更的情况
    """
    print(f"No upstream changes. commit={target_commit}")
    set_current_version(target_commit, remote_ref=normalized_remote_ref, version_label=target_version)
    _meta_set_many(
        {
            "agd_last_checked_at": _utc_now_iso(),
        }
    )
    _clear_diff_resume_state()
    _print_anomaly_summary([])


def _process_textmap_stage(plan, prune_missing, target_version):
    """
    处理textmap阶段
    """
    if plan["textmap_bases"]:
        groups = _collect_textmap_groups()
        for base_name in sorted(plan["textmap_bases"]):
            files = groups.get(base_name, [])
            if files:
                changed_hashes = textMapImport.importTextMapForDiff(
                    base_name,
                    files,
                    force_reimport=True,
                    prune_missing=prune_missing,
                    current_version=target_version,
                )
                if changed_hashes is None:
                    plan["textmap_scope_failed"] = True
                    continue
                try:
                    normalized_hashes = {
                        int(raw_hash)
                        for raw_hash in changed_hashes
                    }
                except Exception:
                    plan["textmap_scope_failed"] = True
                    continue
                if normalized_hashes:
                    plan["changed_textmap_hashes_by_base"].setdefault(base_name, set()).update(
                        normalized_hashes
                    )


def _changed_textmap_hashes_by_base(plan) -> dict[str, set[int]]:
    raw_scope = plan.get("changed_textmap_hashes_by_base") or {}
    scoped_hashes: dict[str, set[int]] = {}
    for base_name, raw_hashes in raw_scope.items():
        normalized_hashes: set[int] = set()
        for raw_hash in raw_hashes or ():
            try:
                normalized_hashes.add(int(raw_hash))
            except Exception:
                continue
        if normalized_hashes:
            scoped_hashes[str(base_name)] = normalized_hashes
    return scoped_hashes


def _recover_changed_textmap_hashes_from_main(
    base_commit: str,
    textmap_bases: set[str],
    *,
    temp_db_path: str | None = None,
) -> dict[str, set[int]] | None:
    """Recover the imported hash scope when an atomic temp DB resumes after TextMap."""
    temp_path = Path(temp_db_path or os.environ.get("GTS_DB_PATH", ""))
    if not str(temp_path).endswith(".tmp") or not temp_path.is_file():
        return None
    main_path = Path(str(temp_path)[:-4])
    if not main_path.is_file():
        return None

    connection = sqlite3.connect(f"file:{temp_path}?mode=ro", uri=True)
    try:
        connection.execute("ATTACH DATABASE ? AS prior", (f"file:{main_path}?mode=ro",))
        current_row = connection.execute(
            "SELECT v FROM app_meta WHERE k='db_current_commit'"
        ).fetchone()
        prior_row = connection.execute(
            "SELECT v FROM prior.app_meta WHERE k='db_current_commit'"
        ).fetchone()
        if not current_row or not prior_row or current_row[0] != base_commit or prior_row[0] != base_commit:
            return None
        lang_ids = {
            str(code): int(lang_id)
            for lang_id, code in connection.execute("SELECT id, codeName FROM langCode")
        }
        if not textmap_bases.issubset(lang_ids):
            return None
        result: dict[str, set[int]] = {}
        for base_name in sorted(textmap_bases):
            rows = connection.execute(
                "SELECT current.hash FROM textMap current "
                "LEFT JOIN prior.textMap previous "
                "ON previous.lang=current.lang AND previous.hash=current.hash "
                "WHERE current.lang=? AND (previous.id IS NULL "
                "OR NOT (current.content IS previous.content) "
                "OR NOT (current.created_version_id IS previous.created_version_id) "
                "OR NOT (current.updated_version_id IS previous.updated_version_id))",
                (lang_ids[base_name],),
            )
            changed = {int(row[0]) for row in rows}
            if changed:
                result[base_name] = changed
        print(
            "Diff update recovered TextMap hash scope from original DB: "
            f"{sum(map(len, result.values()))} language-hash pairs",
            flush=True,
        )
        return result
    except sqlite3.DatabaseError as exc:
        print(f"[WARN] TextMap hash scope recovery failed: {exc}", flush=True)
        return None
    finally:
        connection.close()


def _changed_textmap_hashes(plan) -> set[int]:
    hashes: set[int] = set()
    for scoped_hashes in _changed_textmap_hashes_by_base(plan).values():
        hashes.update(scoped_hashes)
    return hashes


def _process_talk_stage(plan, repo_path, base_commit):
    """
    处理talk阶段
    """
    talk_skipped_files: list[str] = []
    intentional_non_dialog_files: list[str] = []
    touched_talk_ids: set[int] = set()
    anomalies = []
    affected_scopes: set[tuple[int, int]] = set()
    local_scope_files = _collect_local_talk_scope_files()

    # 处理删除的talk文件
    for talk_file in sorted(plan["talk_deleted"]):
        normalized_talk_file = _normalize_talk_rel_path(talk_file)
        old_obj = (
            _get_blob_json(
                repo_path,
                base_commit,
                f"BinOutput/Talk/{normalized_talk_file}",
            )
            if normalized_talk_file is not None
            else None
        )
        deleted_scope = (
            _extract_talk_scope(normalized_talk_file, old_obj)
            if normalized_talk_file is not None and isinstance(old_obj, dict)
            else None
        )
        if deleted_scope is not None:
            affected_scopes.add(deleted_scope)
        else:
            anomalies.append(
                f"Failed to process deleted talk file {talk_file}"
            )

    # 处理变更的talk文件
    for talk_file in sorted(plan["talk_changed"]):
        normalized_talk_file = _normalize_talk_rel_path(talk_file)
        full_path = (
            _resolve_local_talk_path(normalized_talk_file)
            if normalized_talk_file is not None
            else None
        )
        try:
            with open(full_path, encoding="utf-8") as handle:
                changed_obj = json.load(handle)
        except (OSError, TypeError, json.JSONDecodeError):
            changed_obj = None

        changed_scope = (
            _extract_talk_scope(normalized_talk_file, changed_obj)
            if normalized_talk_file is not None and isinstance(changed_obj, dict)
            else None
        )
        if changed_scope is not None:
            affected_scopes.add(changed_scope)
            if normalized_talk_file not in local_scope_files.get(changed_scope, []):
                anomalies.append(
                    f"Changed talk file is not available in the local scope index: {talk_file}"
                )
        elif isinstance(changed_obj, dict) and is_non_dialog_talk_obj(changed_obj):
            intentional_non_dialog_files.append(talk_file)
        else:
            anomalies.append(
                f"Failed to process changed talk file {talk_file}"
            )

    # Rebuild each affected logical scope from all current source paths.  This
    # keeps distinct source payloads when a Talk ID is reused by multiple
    # directories, while retaining the existing link-based query semantics.
    valid_text_hashes = DBBuild.loadCurrentTextHashes() if affected_scopes else None
    if affected_scopes:
        print(
            "Diff update Talk valid TextMap hashes: "
            f"{len(valid_text_hashes) if valid_text_hashes is not None else 'unavailable'}",
            flush=True,
        )
    for processed, scope in enumerate(sorted(affected_scopes), start=1):
        _rebuild_talk_scope_from_local(
            scope,
            local_scope_files.get(scope, []),
            talk_skipped_files,
            valid_text_hashes,
        )
        touched_talk_ids.add(int(scope[0]))
        if processed % 500 == 0:
            conn.commit()
            print(f"Diff update Talk scopes: {processed}/{len(affected_scopes)}", flush=True)

    if affected_scopes:
        conn.commit()

    # 刷新quest哈希映射
    if touched_talk_ids:
        try:
            DBBuild.refreshQuestHashMapByTalkIds(touched_talk_ids, commit=True)
        except Exception as exc:
            raise RuntimeError("Failed to refresh quest hash map after Talk replacement") from exc

    _print_skip_summary("diffupdate talk", talk_skipped_files)
    if intentional_non_dialog_files:
        print(
            "[diffupdate talk] intentionally skipped non-dialog/container files: "
            f"{len(intentional_non_dialog_files)}",
            flush=True,
        )

    if talk_skipped_files:
        anomalies.append(
            "Talk files were skipped during diff import; talk schema mapping may need update."
        )

    return anomalies


def _process_quest_stage(plan, target_version, prune_missing):
    """
    处理quest阶段
    """
    quest_file_total = len(plan["quest_changed"]) + len(plan["quest_deleted"])
    if plan["quest_related"]:
        print(
            "Quest files: "
            f"{quest_file_total} (changed={len(plan['quest_changed'])}, deleted={len(plan['quest_deleted'])})"
        )
    else:
        print("Quest files: 0")

    anomalies = []
    if plan["quest_related"]:
        quest_stats = DBBuild.importAllQuestsForDiff(
            current_version=target_version,
            sync_delete=prune_missing,
        ) or {}
        DBBuild.importQuestBriefs()
        hangout_stats = DBBuild.importAllHangoutsForDiff(
            current_version=target_version,
            sync_delete=prune_missing,
        ) or {}
        anecdote_stats = DBBuild.importAllAnecdotesForDiff(
            current_version=target_version,
            sync_delete=prune_missing,
        ) or {}
        quest_added_count = len(plan["quest_added"])
        new_quest_count = int(quest_stats.get("new_quest_count", 0) or 0)
        skipped_quest_count = int(quest_stats.get("skipped_file_count", 0) or 0)
        missing_title_count = int(quest_stats.get("missing_title_count", 0) or 0)
        no_talk_count = int(quest_stats.get("no_talk_count", 0) or 0)
        hangout_missing_title_count = int(hangout_stats.get("missing_title_count", 0) or 0)
        hangout_no_talk_count = int(hangout_stats.get("no_talk_count", 0) or 0)
        hangout_missing_coop_count = int(hangout_stats.get("missing_coop_count", 0) or 0)
        anecdote_missing_title_count = int(anecdote_stats.get("missing_title_count", 0) or 0)
        anecdote_no_talk_count = int(anecdote_stats.get("no_talk_count", 0) or 0)
        anecdote_mapping_miss_count = int(anecdote_stats.get("mapping_miss_count", 0) or 0)

        if skipped_quest_count > 0:
            anomalies.append(
                f"Quest import skipped {skipped_quest_count} files; quest schema mapping may need update."
            )
        if missing_title_count > 0:
            anomalies.append(
                f"Quest import found {missing_title_count} rows without titleTextMapHash."
            )
        if no_talk_count > 0:
            anomalies.append(
                f"Quest import found {no_talk_count} rows without talk ids."
            )
        if hangout_missing_title_count > 0:
            anomalies.append(
                f"Hangout import found {hangout_missing_title_count} rows without titleTextMapHash."
            )
        if hangout_no_talk_count > 0:
            anomalies.append(
                f"Hangout import found {hangout_no_talk_count} rows without coop talk ids."
            )
        if hangout_missing_coop_count > 0:
            anomalies.append(
                f"Hangout import found {hangout_missing_coop_count} missing coop config files."
            )
        if anecdote_missing_title_count > 0:
            anomalies.append(
                f"Anecdote import found {anecdote_missing_title_count} rows without titleTextMapHash."
            )
        if anecdote_no_talk_count > 0:
            anomalies.append(
                f"Anecdote import found {anecdote_no_talk_count} rows without importable talk rows."
            )
        if anecdote_mapping_miss_count > 0:
            anomalies.append(
                f"Anecdote import found {anecdote_mapping_miss_count} source mapping misses."
            )
        # Heuristic anomaly detection for possible mapping mismatch.
        if quest_added_count >= 3 and new_quest_count == 0:
            anomalies.append(
                f"Quest files added in diff={quest_added_count}, but new quest rows=0; please verify quest mapping."
            )
        elif quest_added_count >= 10 and new_quest_count < max(1, int(quest_added_count * 0.2)):
            anomalies.append(
                f"Quest new rows look unusually low: added_files={quest_added_count}, new_rows={new_quest_count}; possible mapping/schema change."
            )

    return anomalies


def _process_quest_by_textmap_stage(plan, target_version):
    """
    处理quest_by_textmap阶段
    """
    # 统一获取quest统计信息的函数
    def get_quest_stats(cursor):
        # 一次执行多个查询，减少数据库访问次数
        total_row = cursor.execute("SELECT COUNT(*) FROM quest").fetchone()
        unresolved_row = cursor.execute(
            "SELECT COUNT(*) FROM quest WHERE created_version_id IS NULL"
        ).fetchone()
        total_quest = int(total_row[0] or 0) if total_row else 0
        unresolved_quest = int(unresolved_row[0] or 0) if unresolved_row else 0
        return total_quest, unresolved_quest

    if plan["textmap_bases"] or plan["quest_related"] or plan["talk_changed"] or plan["talk_deleted"]:
        import history_backfill

        version_id = get_or_create_version_id(target_version)
        if version_id is not None:
            changed_hashes = None
            if plan["textmap_bases"] and not plan.get("textmap_scope_failed"):
                changed_hashes = _changed_textmap_hashes(plan)
            q_cursor = conn.cursor()
            quest_delta_stats = history_backfill.apply_quest_version_delta_from_textmap(
                q_cursor,
                version_id=version_id,
                changed_hashes=changed_hashes,
                version_label=target_version,
                show_progress=False,
            )
            total_quest, unresolved_quest = get_quest_stats(q_cursor)
            q_cursor.close()
            conn.commit()
            _meta_set_many(
                {
                    "quest_version_total_last_count": str(total_quest),
                    "quest_version_unresolved_last_count": str(unresolved_quest),
                    "quest_version_unresolved_created_last_count": str(unresolved_quest),
                    "quest_version_last_fastpath_at": _utc_now_iso(),
                    "quest_version_last_replay_mode": "pending",
                }
            )
            print(
                "Quest textMap fast sync: "
                f"q_tm_upd={int(quest_delta_stats.get('quest_updated_by_textmap', 0))}, "
                f"q_tm_create={int(quest_delta_stats.get('quest_created_backfilled', 0))}, "
                f"q_tm_upfill={int(quest_delta_stats.get('quest_updated_backfilled', 0))}, "
                f"unresolved={unresolved_quest}/{total_quest}, "
                f"created_null={unresolved_quest}"
            )
    else:
        q_cursor = conn.cursor()
        total_quest, unresolved_quest = get_quest_stats(q_cursor)
        q_cursor.close()
        _meta_set_many(
            {
                "quest_version_total_last_count": str(total_quest),
                "quest_version_unresolved_last_count": str(unresolved_quest),
                "quest_version_unresolved_created_last_count": str(unresolved_quest),
                "quest_version_last_fastpath_at": _utc_now_iso(),
                "quest_version_last_replay_mode": "none",
            }
        )


def _process_core_tables_stage(plan, target_version):
    """
    处理核心表阶段
    """
    if plan["avatar"]:
        DBBuild.importAvatars()
    if plan["npc"]:
        DBBuild.importNPCs(current_version=target_version)
    if plan["manual"]:
        DBBuild.importManualTextMap()
    if plan["fetters"]:
        DBBuild.importFetters()
    if plan["fetter_story"]:
        DBBuild.importFetterStories()
    if plan["chapter"]:
        DBBuild.importChapters()


def _process_entity_sources_stage(plan):
    """
    处理entity_sources阶段
    """
    if plan["entity_sources"] or plan["textmap_bases"]:
        entitySourceImport.insertEntitySourcesDelta(commit=True, interactive=True)


def _process_voice_stage(plan, prune_missing):
    """
    处理voice阶段
    """
    if plan["voice"]:
        voiceItemImport.loadAvatars()
        voiceItemImport.importAllVoiceItems(reset=prune_missing)


def _process_readable_stage(plan, target_version):
    """
    处理readable阶段
    """
    readable_changed_files = sorted(plan["readable_changed"])
    readable_deleted_files = sorted(plan["readable_deleted"])
    readable_remap = bool(plan["readable_mapping_changed"])
    if readable_changed_files or readable_deleted_files or readable_remap:
        readableImport.importReadableByFiles(
            readable_changed_files,
            readable_deleted_files,
            current_version=target_version,
            refresh_mapping=readable_remap,
            write_versions=True,
        )


def _process_readable_meta_stage(plan):
    """
    处理readable_meta阶段
    """
    if plan["readable_meta"]:
        readableMetaImport.refresh_readable_meta()


def _process_subtitle_stage(plan, target_version):
    """
    处理subtitle阶段
    """
    subtitle_changed_files = sorted(plan["subtitle_changed"])
    subtitle_deleted_files = sorted(plan["subtitle_deleted"])
    subtitle_remap = bool(plan["subtitle_mapping_changed"])
    if subtitle_changed_files or subtitle_deleted_files or subtitle_remap:
        subtitleImport.importSubtitlesByFiles(
            subtitle_changed_files,
            subtitle_deleted_files,
            current_version=target_version,
            refresh_mapping=subtitle_remap,
            write_versions=True,
        )


def _process_version_catalog_stage(plan, target_commit, base_commit):
    """
    处理version_catalog阶段
    """
    # Reuse history-backfill rules for textMap/quest/readable/subtitle snapshot replay so
    # diff update and history replay share identical version decisions.
    history_backfill = None
    if plan["textmap_bases"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module
        changed_hashes_by_base = _changed_textmap_hashes_by_base(plan)
        if plan.get("textmap_scope_failed"):
            print(
                "[WARN] TextMap changed-hash scope collection failed; "
                "falling back to full TextMap lineage replay."
            )
            history_backfill.backfill_textmap_versions_from_history(
                target_commit=target_commit,
                from_commit=base_commit,
                force=False,
                refresh_version_catalog=False,
            )
        elif changed_hashes_by_base:
            history_backfill.backfill_textmap_versions_from_history(
                target_commit=target_commit,
                from_commit=base_commit,
                force=False,
                refresh_version_catalog=False,
                target_hashes_by_base=changed_hashes_by_base,
            )
        else:
            print("TextMap history authoritative replay skipped: no changed hashes after diff import.")
    unresolved_count = int(_meta_get("quest_version_unresolved_last_count", "0") or 0)
    unresolved_created_raw = _meta_get("quest_version_unresolved_created_last_count", "")
    if unresolved_created_raw and unresolved_created_raw.strip():
        unresolved_created_count = int(unresolved_created_raw or 0)
    else:
        unresolved_created_count = unresolved_count
    total_quest_count = int(_meta_get("quest_version_total_last_count", "0") or 0)
    unresolved_ratio = (
        (float(unresolved_created_count) / float(total_quest_count))
        if total_quest_count > 0
        else 0.0
    )
    if unresolved_created_count <= 0:
        _meta_set_many({"quest_version_last_replay_mode": "none"})
        print(
            "Quest snapshot replay skipped: "
            f"created_null=0 (unresolved_total={unresolved_count}/{total_quest_count})"
        )
    elif plan["textmap_bases"] or plan["quest_related"] or plan["talk_changed"] or plan["talk_deleted"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module
        quest_replay_stats = history_backfill.backfill_quest_versions_from_history(
            target_commit=target_commit,
            from_commit=base_commit,
            force=False,
            unresolved_ratio_threshold=0.05,
            refresh_version_catalog=False,
        )
        replay_mode = str(quest_replay_stats.get("replay_mode", "unknown"))
        _meta_set_many({"quest_version_last_replay_mode": replay_mode})
        print(
            "Quest snapshot replay done: "
            f"mode={replay_mode}, "
            f"unresolved={int(quest_replay_stats.get('unresolved_quests', 0))}/"
            f"{int(quest_replay_stats.get('total_quests', 0))}, "
            f"threshold=5%, pre_ratio(created_null)={unresolved_ratio * 100:.2f}%"
        )
    if plan["readable_changed"] or plan["readable_deleted"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module

        history_backfill.backfill_readable_versions_from_history(
            target_commit=target_commit,
            from_commit=base_commit,
            force=False,
            refresh_version_catalog=False,
        )
    if plan["subtitle_changed"] or plan["subtitle_deleted"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module

        history_backfill.backfill_subtitle_versions_from_history(
            target_commit=target_commit,
            from_commit=base_commit,
            force=False,
            refresh_version_catalog=False,
        )
    if plan["npc"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module

        history_backfill.backfill_npc_versions_from_history(
            target_commit=target_commit,
            from_commit=base_commit,
            force=False,
            refresh_version_catalog=False,
        )
    if plan["entity_sources"]:
        if history_backfill is None:
            import history_backfill as history_backfill_module

            history_backfill = history_backfill_module

        history_backfill.backfill_catalog_entity_versions_from_history(
            target_commit=target_commit,
            from_commit=base_commit,
            force=False,
            refresh_version_catalog=False,
        )

    # 添加版本异常验证和修复
    if history_backfill is None:
        import history_backfill as history_backfill_module
        history_backfill = history_backfill_module

    print("\n=== 版本异常验证和修复 ===")

    # 验证和修复TextMap版本异常
    print("\n验证和修复TextMap版本异常...")
    check_cursor = conn.cursor()
    try:
        exception_data = analyze_textmap_version_exceptions(check_cursor)
        report_version_exceptions(exception_data, "TextMap")

        # 修复创建版本晚于更新版本的记录
        if exception_data['created_after_updated'] > 0:
            print(f"修复 TextMap 中创建版本晚于更新版本的 {exception_data['created_after_updated']} 条记录...")
            fixed = history_backfill.fix_created_after_updated_versions(check_cursor, "textMap", ["lang", "hash"])
            conn.commit()
            print(f"修复完成，共修复 {fixed} 条记录")
    finally:
        check_cursor.close()

    # 验证和修复Readable版本异常
    print("\n验证和修复Readable版本异常...")
    check_cursor = conn.cursor()
    try:
        exception_data = analyze_readable_version_exceptions(check_cursor)
        report_version_exceptions(exception_data, "Readable")

        # 修复创建版本晚于更新版本的记录
        if exception_data['created_after_updated'] > 0:
            print(f"修复 Readable 中创建版本晚于更新版本的 {exception_data['created_after_updated']} 条记录...")
            fixed = history_backfill.fix_created_after_updated_versions(check_cursor, "readable", ["fileName", "lang"])
            conn.commit()
            print(f"修复完成，共修复 {fixed} 条记录")
    finally:
        check_cursor.close()

    # 验证和修复Subtitle版本异常
    print("\n验证和修复Subtitle版本异常...")
    check_cursor = conn.cursor()
    try:
        exception_data = analyze_subtitle_version_exceptions(check_cursor)
        report_version_exceptions(exception_data, "Subtitle")

        # 修复创建版本晚于更新版本的记录
        if exception_data['created_after_updated'] > 0:
            print(f"修复 Subtitle 中创建版本晚于更新版本的 {exception_data['created_after_updated']} 条记录...")
            fixed = history_backfill.fix_created_after_updated_versions(check_cursor, "subtitle", ["subtitleKey"])
            conn.commit()
            print(f"修复完成，共修复 {fixed} 条记录")
    finally:
        check_cursor.close()

    # 验证和修复Quest版本异常
    print("\n验证和修复Quest版本异常...")
    history_backfill.validate_quest_versions(fix=True)

    # 修复创建版本或更新版本为空的条目
    print("\n=== 修复空版本条目 ===")

    # 定义通用的空版本修复函数
    def fix_null_version_entries(table_name, select_sql, build_file_path_fn, update_sql, desc):
        check_cursor = conn.cursor()
        try:
            # 查找创建版本或更新版本为空的记录
            check_cursor.execute(select_sql)
            null_version_records = check_cursor.fetchall()
            if null_version_records:
                print(f"发现 {len(null_version_records)} 条{table_name}空版本记录，尝试修复...")
                # 调用Git回溯函数修复
                history_backfill._backfill_git_versions(
                    check_cursor,
                    table_name,
                    select_sql,
                    build_file_path_fn,
                    update_sql,
                    desc
                )
            else:
                print(f"没有发现{table_name}空版本记录")
        finally:
            check_cursor.close()

    # 修复TextMap空版本条目
    print("\n修复TextMap空版本条目...")
    check_cursor = conn.cursor()
    try:
        # 查找创建版本或更新版本为空的TextMap记录
        check_cursor.execute("SELECT lang, hash FROM textMap WHERE created_version_id IS NULL OR updated_version_id IS NULL")
        null_version_records = check_cursor.fetchall()
        if null_version_records:
            print(f"发现 {len(null_version_records)} 条TextMap空版本记录，尝试修复...")
            # 导入TextMap语言映射
            textmap_lang_map = history_backfill._get_textmap_lang_id_map()
            # 调用Git回溯函数修复
            history_backfill._backfill_textmap_git_versions(check_cursor, textmap_lang_map, desc="TextMap null version fix")
        else:
            print("没有发现TextMap空版本记录")
    finally:
        check_cursor.close()

    # 修复Readable空版本条目
    print("\n修复Readable空版本条目...")
    fix_null_version_entries(
        "Readable",
        "SELECT fileName, lang FROM readable WHERE created_version_id IS NULL OR updated_version_id IS NULL",
        _build_readable_record_rel_path,
        "UPDATE readable SET created_version_id = ?, updated_version_id = ? WHERE fileName = ? AND lang = ?",
        "Readable null version fix"
    )

    # 修复Subtitle空版本条目
    print("\n修复Subtitle空版本条目...")
    fix_null_version_entries(
        "Subtitle",
        "SELECT subtitleKey FROM subtitle WHERE created_version_id IS NULL OR updated_version_id IS NULL",
        _build_subtitle_record_rel_path,
        "UPDATE subtitle SET created_version_id = ?, updated_version_id = ? WHERE subtitleKey = ?",
        "Subtitle null version fix"
    )

    version_scopes: list[str] = []
    if plan["textmap_bases"] or plan["entity_sources"]:
        version_scopes.append("textMap")
    if plan["textmap_bases"] or plan["quest_related"] or plan["talk_changed"] or plan["talk_deleted"]:
        version_scopes.append("quest")
    if plan["subtitle_changed"] or plan["subtitle_deleted"]:
        version_scopes.append("subtitle")
    if plan["readable_changed"] or plan["readable_deleted"]:
        version_scopes.append("readable")
    if plan["npc"]:
        version_scopes.append("npc")
    if plan["entity_sources"] or plan["textmap_bases"]:
        version_scopes.append("text_source_entity")

    if version_scopes:
        catalog_stats = rebuild_version_catalog(version_scopes)
        stat_text = ", ".join(f"{k}={catalog_stats.get(k, 0)}" for k in version_scopes)
        print(f"Version catalog refreshed: {stat_text}")
    else:
        print("Version catalog refresh: no version-table changes detected, skip.")


def _process_finalize_stage(target_commit, normalized_remote_ref, target_version):
    """
    处理finalize阶段
    """
    set_current_version(target_commit, remote_ref=normalized_remote_ref, version_label=target_version)
    _meta_set_many(
        {
            "agd_last_checked_at": _utc_now_iso(),
        }
    )


def run_diff_update(
    *,
    remote_ref: str = "origin/main",
    from_commit: str | None = None,
    to_commit: str | None = None,
    fetch_remote: bool = True,
    prune_missing: bool = True,
):
    """
    执行diff更新
    """
    anomalies: list[str] = []
    _init_diff_update()

    repo_path = DATA_PATH
    normalized_remote_ref, remote_name, remote_branch = _prepare_git_operation(repo_path, remote_ref, fetch_remote)
    base_commit, target_commit, target_version = _resolve_commits(repo_path, from_commit, to_commit)

    if base_commit == target_commit:
        _handle_no_changes(target_commit, normalized_remote_ref, target_version)
        return

    diff_entries = _diff_name_status(repo_path, base_commit, target_commit)
    print(f"Diff range: {base_commit}..{target_commit}, changed files: {len(diff_entries)}")
    plan = _analyze_diff(diff_entries)

    resume_range = f"{base_commit}..{target_commit}|prune={1 if prune_missing else 0}"
    current_resume_range = _meta_get(DIFF_RESUME_RANGE_KEY, "")
    current_resume_stage = _meta_get(DIFF_RESUME_STAGE_KEY, "")
    stage_order = [
        "textmap",
        "talk",
        "talk_cleanup",
        "quest",
        "quest_by_textmap",
        "walking_dialogue",
        "core_tables",
        "entity_sources",
        "voice",
        "readable",
        "readable_meta",
        "subtitle",
        "source_file_version",
        "version_catalog",
        "finalize",
    ]
    stage_index = {name: idx for idx, name in enumerate(stage_order)}
    if current_resume_range != resume_range:
        current_resume_stage = ""
        _meta_set_many(
            {
                DIFF_RESUME_RANGE_KEY: resume_range,
                DIFF_RESUME_STAGE_KEY: "",
            }
        )
    elif current_resume_stage:
        print(f"Diff update resume: continue from stage after '{current_resume_stage}'.")

    state = {"stage": current_resume_stage or ""}

    def stage_done(stage_name: str) -> bool:
        stage = state["stage"]
        if not isinstance(stage, str):
            stage = ""
        return stage_index.get(stage, -1) >= stage_index[stage_name]

    def mark_stage(stage_name: str):
        payload = {
            DIFF_RESUME_RANGE_KEY: resume_range,
            DIFF_RESUME_STAGE_KEY: stage_name,
        }
        _meta_set_many(payload)
        state["stage"] = stage_name

    if plan["textmap_bases"] and stage_done("textmap"):
        recovered_scope = _recover_changed_textmap_hashes_from_main(
            base_commit,
            plan["textmap_bases"],
        )
        if recovered_scope is None:
            plan["textmap_scope_failed"] = True
        else:
            plan["changed_textmap_hashes_by_base"] = recovered_scope

    # Apply textMap changes first so downstream quest version checks can
    # use the latest textMap.updated_version marks for this target version.
    if not stage_done("textmap"):
        _process_textmap_stage(plan, prune_missing, target_version)
        mark_stage("textmap")

    if not stage_done("talk"):
        talk_anomalies = _process_talk_stage(plan, repo_path, base_commit)
        anomalies.extend(talk_anomalies)
        mark_stage("talk")

    if not stage_done("talk_cleanup"):
        if plan["textmap_bases"] or plan["talk_changed"] or plan["talk_deleted"]:
            cleanup_stats = DBBuild.pruneInvalidTalkData(commit=True)
            if cleanup_stats.get("remaining_invalid_content", 0):
                anomalies.append(
                    "Talk cleanup left invalid content rows: "
                    f"{cleanup_stats['remaining_invalid_content']}"
                )
            if cleanup_stats.get("remaining_orphan_links", 0):
                anomalies.append(
                    "Talk cleanup left orphan links: "
                    f"{cleanup_stats['remaining_orphan_links']}"
                )
            print(f"Diff update Talk cleanup: {cleanup_stats}")
        mark_stage("talk_cleanup")

    if not stage_done("quest"):
        quest_anomalies = _process_quest_stage(plan, target_version, prune_missing)
        anomalies.extend(quest_anomalies)
        mark_stage("quest")

    if not stage_done("quest_by_textmap"):
        _process_quest_by_textmap_stage(plan, target_version)
        mark_stage("quest_by_textmap")

    if not stage_done("walking_dialogue"):
        refresh_inferred_quest_talks(commit=True)
        mark_stage("walking_dialogue")

    if not stage_done("core_tables"):
        _process_core_tables_stage(plan, target_version)
        mark_stage("core_tables")

    if not stage_done("entity_sources"):
        _process_entity_sources_stage(plan)
        mark_stage("entity_sources")

    if not stage_done("voice"):
        _process_voice_stage(plan, prune_missing)
        mark_stage("voice")

    if not stage_done("readable"):
        _process_readable_stage(plan, target_version)
        mark_stage("readable")

    if not stage_done("readable_meta"):
        _process_readable_meta_stage(plan)
        mark_stage("readable_meta")

    if not stage_done("subtitle"):
        _process_subtitle_stage(plan, target_version)
        mark_stage("subtitle")

    if not stage_done("source_file_version"):
        _record_source_file_versions(diff_entries, target_version)
        mark_stage("source_file_version")

    if not stage_done("version_catalog"):
        pre_history_cursor = conn.cursor()
        try:
            pre_history_text_stats = refresh_quest_text_versions(pre_history_cursor)
            conn.commit()
        finally:
            pre_history_cursor.close()
        print(
            "Diff update pre-history task-text version alignment: "
            f"hash_rows={pre_history_text_stats.get('association_rows', 0)}, "
            f"shared_conflict_hashes={pre_history_text_stats.get('conflict_hashes', 0)}, "
            f"unresolved={pre_history_text_stats.get('unresolved_rows', 0)}"
        )
        _process_version_catalog_stage(plan, target_commit, base_commit)
        corrected_subtitle_files = _align_subtitle_file_created_versions(
            plan["subtitle_changed"]
        )
        if corrected_subtitle_files:
            print(f"Subtitle file creation versions aligned: {corrected_subtitle_files}")
        mark_stage("version_catalog")

    if not stage_done("finalize"):
        _process_finalize_stage(target_commit, normalized_remote_ref, target_version)
        mark_stage("finalize")

    provenance_cursor = conn.cursor()
    try:
        text_provenance_stats = refresh_quest_text_versions(provenance_cursor)
        conn.commit()
    finally:
        provenance_cursor.close()
    print(
        "Diff update task-text version alignment: "
        f"hash_rows={text_provenance_stats.get('association_rows', 0)}, "
        f"adjustments={text_provenance_stats.get('textmap_adjustment_rows', 0)}, "
        f"shared_conflict_hashes={text_provenance_stats.get('conflict_hashes', 0)}, "
        f"unresolved={text_provenance_stats.get('unresolved_rows', 0)}"
    )

    _clear_diff_resume_state()
    _print_anomaly_summary(anomalies)
    print("Diff update finished.")

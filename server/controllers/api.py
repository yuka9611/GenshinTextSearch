import os
import sqlite3
import importlib
import time
from flask import Blueprint, current_app, g, request, jsonify

from fts_tokenizer import LiteralSearchKeyword, search_with_punctuation
from cloud_runtime import (
    cloud_feature_forbidden,
    is_cloud_mode,
    local_features_enabled,
    public_runtime_payload,
    settings_writable,
    voice_playback_enabled,
)
from utils.browser_session import (
    disconnect_browser_client,
    is_browser_auto_shutdown_enabled,
    touch_browser_client,
)
from utils.helpers import getLangFromRequest, normalizeSearchTerm, getLanguageName
from utils.cache import search_cache
import entry_history

_controllers_module = None
_database_helper_module = None
MAX_KEYWORD_QUERY_PAGE_SIZE = 100
MAX_KEYWORD_QUERY_CANDIDATES = 5000

def _startup_profile_enabled() -> bool:
    return os.environ.get("GTS_STARTUP_PROFILE", "").strip() == "1"


def _log_startup_profile(label: str, elapsed_seconds: float) -> None:
    if not _startup_profile_enabled():
        return
    message = f"[startup-profile] {label}: {elapsed_seconds * 1000:.1f} ms"
    print(message, flush=True)


def _get_controllers():
    global _controllers_module
    if _controllers_module is None:
        started = time.perf_counter()
        _controllers_module = importlib.import_module("controllers.common")
        _log_startup_profile("import controllers.common", time.perf_counter() - started)
    return _controllers_module


def _get_database_helper():
    global _database_helper_module
    if _database_helper_module is None:
        started = time.perf_counter()
        _database_helper_module = importlib.import_module("databaseHelper")
        _log_startup_profile("import databaseHelper", time.perf_counter() - started)
    return _database_helper_module


def selectTextMapFromKeywordPaged(*args, **kwargs):
    return _get_database_helper().selectTextMapFromKeywordPaged(*args, **kwargs)


def selectVoiceFromKeywordPaged(*args, **kwargs):
    return _get_database_helper().selectVoiceFromKeywordPaged(*args, **kwargs)


def getVoicePath(*args, **kwargs):
    return _get_database_helper().getVoicePath(*args, **kwargs)


def getTextMapByHash(*args, **kwargs):
    return _get_database_helper().getTextMapByHash(*args, **kwargs)


def getVersionData(*args, **kwargs):
    return _get_database_helper().getVersionData(*args, **kwargs)


def getLangCodeMap(*args, **kwargs):
    return _get_database_helper().getLangCodeMap(*args, **kwargs)


def _get_config_payload():
    import config

    if is_cloud_mode():
        cfg = {
            key: config.config.get(key)
            for key in ("resultLanguages", "defaultSearchLanguage", "sourceLanguage", "isMale")
        }
        cfg["assetDir"] = ""
        cfg["assetDirValid"] = False
    else:
        cfg = dict(config.config)
        cfg["assetDirValid"] = config.isAssetDirValid()
    cfg.update(public_runtime_payload())
    return cfg


# 构建语言代码到语言ID的映射
lang_code_map = None
def get_lang_id(lang_code: str) -> int:
    """
    将语言代码字符串转换为语言ID整数
    """
    global lang_code_map
    if lang_code_map is None:
        # 初始化语言代码映射
        code_map = getLangCodeMap()
        # 构建反向映射
        lang_code_map = {v.lower(): k for k, v in code_map.items()}

    # 默认语言为中文
    return lang_code_map.get(lang_code.lower(), 1)

api_bp = Blueprint('api', __name__)


@api_bp.before_request
def _apply_request_display_preferences():
    payload = request.get_json(silent=True)
    if isinstance(payload, dict) and "displayPreferences" in payload:
        import config

        g.gts_display_preferences_token = config.push_request_display_preferences(
            payload.get("displayPreferences")
        )
    return None


@api_bp.teardown_request
def _reset_request_display_preferences(_error):
    token = getattr(g, "gts_display_preferences_token", None)
    if token is not None:
        import config

        config.reset_request_display_preferences(token)
        del g.gts_display_preferences_token
    history = g.pop("gts_entry_history", None)
    if history is not None:
        history.close()


def _history_index():
    if "gts_entry_history" not in g:
        g.gts_entry_history = entry_history.open_index()
    return g.gts_entry_history


def _entry_history_unavailable(selection, history):
    if selection.include_removed and history is None:
        return jsonify({"data": None, "code": 503, "msg": "条目历史暂不可用"}), 503
    return None


def _entry_history_lang(lang):
    if lang:
        return int(lang)
    import config

    return config.getSourceLanguage()


def _search_handler(controller, history):
    # With an index, punctuation fallback is decided for the combined scope.
    return getattr(controller, "__wrapped__", controller) if history else controller


@api_bp.route("/api/entryHistoryMeta", methods=["GET"])
def entryHistoryMeta():
    history = _history_index()
    return jsonify({"data": history.info() if history else entry_history.UNAVAILABLE, "code": 200, "msg": "ok"})


@api_bp.route("/api/entryHistory", methods=["POST"])
def entryHistory():
    history = _history_index()
    if history is None:
        return jsonify({"data": None, "code": 503, "msg": "条目历史暂不可用"}), 503
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({"data": None, "code": 400, "msg": "需要条目标识"}), 400
    history_id = payload.get("entryHistoryId")
    try:
        if not isinstance(history_id, str) or not history_id or len(history_id) > 2048:
            raise ValueError
        lang = int(payload.get("langCode") or 0)
        page = max(1, min(100000, int(payload.get("page") or 1)))
        size = max(1, min(100, int(payload.get("pageSize") or 20)))
    except (TypeError, ValueError):
        return jsonify({"data": None, "code": 400, "msg": "无效的历史详情参数"}), 400
    result = history.detail(history_id, lang, page, size)
    if result is None:
        return jsonify({"data": None, "code": 404, "msg": "未找到条目历史"}), 404
    return jsonify({"data": result, "code": 200, "msg": "ok"})


def _get_browser_client_id() -> str:
    payload = request.get_json(silent=True)
    if isinstance(payload, dict):
        client_id = payload.get("clientId", "")
        if isinstance(client_id, str):
            client_id = client_id.strip()
            if client_id:
                return client_id

    client_id = request.form.get("clientId", "").strip()
    if client_id:
        return client_id

    return request.args.get("clientId", "", type=str).strip()


def _is_database_corruption_error(error: sqlite3.DatabaseError) -> bool:
    message = str(error).lower()
    return (
        "database disk image is malformed" in message
        or "malformed" in message
        or "file is not a database" in message
    )


@api_bp.errorhandler(sqlite3.DatabaseError)
def handle_sqlite_database_error(error: sqlite3.DatabaseError):
    current_app.logger.exception("SQLite database error during API request")
    if _is_database_corruption_error(error):
        message = (
            "server/data.db is corrupted. Rebuild or replace the database file, "
            "then restart the server."
        )
    else:
        message = "Database query failed. Check server/data.db and retry."
    return jsonify({
        "data": None,
        "code": 500,
        "msg": message,
    })

@api_bp.route('/api/search', methods=['GET'])
def search_text():
    """
    搜索文本
    """
    keyword = request.args.get('keyword', '', type=str)
    page = request.args.get('page', 1, type=int)
    size = request.args.get('size', 10, type=int)
    lang = getLangFromRequest()

    # 生成缓存键
    cache_key = f"search:{keyword}:{page}:{size}:{lang}"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 标准化搜索词
    normalized_keyword = normalizeSearchTerm(keyword)

    # 转换语言代码为整数
    lang_id = get_lang_id(lang)

    # 计算偏移量
    offset = (page - 1) * size
    # 执行搜索
    def search(term):
        if isinstance(term, LiteralSearchKeyword):
            return _get_database_helper().selectTextMapFromKeywordPagedWithCount(
                term, lang_id, size, offset
            )
        rows = selectTextMapFromKeywordPaged(term, lang_id, size, offset)
        return rows, len(rows)

    rows, _total = search_with_punctuation(normalized_keyword, search, lambda result: result[1] > 0)

    # 将元组列表转换为字典列表
    results = []
    for text_hash, content, created_version, updated_version in rows:
        results.append({
            'hash': text_hash,
            'content': content,
            'createdVersion': created_version,
            'updatedVersion': updated_version
        })

    # 构建响应
    response = {
        'keyword': keyword,
        'lang': lang,
        'page': page,
        'size': size,
        'total': len(results),
        'results': results
    }

    # 缓存结果
    search_cache.set(cache_key, response)

    return jsonify(response)

@api_bp.route('/api/voice', methods=['GET'])
def search_voice():
    """
    搜索语音
    """
    keyword = request.args.get('keyword', '', type=str)
    page = request.args.get('page', 1, type=int)
    size = request.args.get('size', 10, type=int)
    lang = getLangFromRequest()

    # 生成缓存键
    cache_key = f"voice:{keyword}:{page}:{size}:{lang}"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 标准化搜索词
    normalized_keyword = normalizeSearchTerm(keyword)

    # 转换语言代码为整数
    lang_id = get_lang_id(lang)

    # 执行搜索
    def search(term):
        rows = selectVoiceFromKeywordPaged(term, page, size, lang_id)
        if isinstance(term, LiteralSearchKeyword) and not rows and page > 1:
            # An empty page can follow earlier literal results.
            return rows, bool(selectVoiceFromKeywordPaged(term, 1, 1, lang_id))
        return rows, bool(rows)

    results, _has_matches = search_with_punctuation(normalized_keyword, search, lambda result: result[1])

    # 构建响应
    response = {
        'keyword': keyword,
        'lang': lang,
        'page': page,
        'size': size,
        'total': len(results),
        'results': results
    }

    # 缓存结果
    search_cache.set(cache_key, response)

    return jsonify(response)

@api_bp.route('/api/voice/path', methods=['GET'])
def get_voice_path_api():
    """
    获取语音路径
    """
    if not voice_playback_enabled():
        return cloud_feature_forbidden("Voice playback")

    voice_hash = request.args.get('hash', '', type=str)
    lang = getLangFromRequest()

    # 生成缓存键
    cache_key = f"voice_path:{voice_hash}:{lang}"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 转换语言代码为整数
    lang_id = get_lang_id(lang)

    # 获取语音路径
    path = getVoicePath(voice_hash, lang_id)

    # 构建响应
    response = {
        'hash': voice_hash,
        'lang': lang,
        'path': path
    }

    # 缓存结果
    search_cache.set(cache_key, response)

    return jsonify(response)

@api_bp.route('/api/textmap', methods=['GET'])
def get_text_map_api():
    """
    获取文本映射
    """
    hash_val = request.args.get('hash', '', type=str)
    lang = getLangFromRequest()

    # 生成缓存键
    cache_key = f"textmap:{hash_val}:{lang}"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 转换语言代码为整数
    lang_id = get_lang_id(lang)

    # 获取文本映射
    text = getTextMapByHash(hash_val, lang_id)

    # 构建响应
    response = {
        'hash': hash_val,
        'lang': lang,
        'text': text
    }

    # 缓存结果
    search_cache.set(cache_key, response)

    return jsonify(response)

@api_bp.route('/api/version', methods=['GET'])
def get_version_api():
    """
    获取版本数据
    """
    # 获取当前语言
    lang = getLangFromRequest()

    # 生成缓存键
    cache_key = f"version_data:{lang}"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 转换语言代码为整数
    lang_id = get_lang_id(lang)

    # 获取版本数据
    version_data = getVersionData(lang_id, include_current=True)

    # 缓存结果
    search_cache.set(cache_key, version_data)

    return jsonify(version_data)

@api_bp.route('/api/languages', methods=['GET'])
def get_languages_api():
    """
    获取语言列表
    """
    # 生成缓存键
    cache_key = "languages"

    # 尝试从缓存获取结果
    cached_result = search_cache.get(cache_key)
    if cached_result:
        return jsonify(cached_result)

    # 构建语言列表
    languages = [
        {"code": "zh-cn", "name": getLanguageName("zh-cn")},
        {"code": "en-us", "name": getLanguageName("en-us")},
        {"code": "ja-jp", "name": getLanguageName("ja-jp")},
        {"code": "ko-kr", "name": getLanguageName("ko-kr")}
    ]

    # 缓存结果
    search_cache.set(cache_key, languages)

    return jsonify(languages)


# ----------------------------
# Startup / Settings APIs
# ----------------------------
@api_bp.route("/api/startupStatus")
def startupStatus():
    import config
    runtime = public_runtime_payload()
    return jsonify({
        "data": {
            "assetDirValid": config.isAssetDirValid() if local_features_enabled() else False,
            "assetDir": config.getAssetDir() if local_features_enabled() else "",
            "browserAutoShutdownEnabled": is_browser_auto_shutdown_enabled(),
            **runtime,
        },
        "code": 200,
        "msg": "ok"
    })


@api_bp.route("/api/browser-session/heartbeat", methods=["POST"])
def browserSessionHeartbeat():
    client_id = _get_browser_client_id()
    if not client_id:
        return jsonify({"data": None, "code": 400, "msg": "Missing clientId"})

    active_clients = touch_browser_client(client_id)
    return jsonify({
        "data": {
            "activeClients": active_clients,
            "autoShutdownEnabled": is_browser_auto_shutdown_enabled(),
        },
        "code": 200,
        "msg": "ok",
    })


@api_bp.route("/api/browser-session/disconnect", methods=["POST"])
def browserSessionDisconnect():
    client_id = _get_browser_client_id()
    if not client_id:
        return jsonify({"data": None, "code": 400, "msg": "Missing clientId"})

    active_clients = disconnect_browser_client(client_id)
    return jsonify({
        "data": {
            "activeClients": active_clients,
            "autoShutdownEnabled": is_browser_auto_shutdown_enabled(),
        },
        "code": 200,
        "msg": "ok",
    })

@api_bp.route("/api/setAssetDir", methods=["POST"])
def setAssetDir():
    if not local_features_enabled():
        return cloud_feature_forbidden("Asset directory changes")

    import config
    import languagePackReader

    assetDir = request.json.get("assetDir")
    if not assetDir or not os.path.isdir(assetDir):
        return jsonify({"data": None, "code": 400, "msg": "Invalid directory"})

    config.setAssetDir(assetDir)
    config.saveConfig()

    # 重新加载语音包
    languagePackReader.reloadLangPackages()

    return jsonify({
        "data": {
            "assetDir": config.getAssetDir(),
            "assetDirValid": config.isAssetDirValid()
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/pickAssetDir", methods=["POST"])
def pickAssetDir():
    if not local_features_enabled():
        return cloud_feature_forbidden("Asset directory picker")

    import config
    import languagePackReader

    controllers = _get_controllers()
    dialog_error = getattr(controllers, "AssetDirDialogUnavailableError", RuntimeError)
    try:
        picked = controllers.pickAssetDirViaDialog() # type: ignore
    except dialog_error as exc:
        current_app.logger.warning("Asset directory dialog is unavailable: %s", exc)
        return jsonify({
            "data": {
                "cancel": False,
                "dialogUnavailable": True,
                "assetDir": config.getAssetDir(),
                "assetDirValid": config.isAssetDirValid()
            },
            "code": 501,
            "msg": "Asset directory dialog is unavailable"
        })

    if not picked:
        return jsonify({
            "data": {
                "cancel": True,
                "dialogUnavailable": False,
                "assetDir": config.getAssetDir(),
                "assetDirValid": config.isAssetDirValid()
            },
            "code": 200,
            "msg": "ok"
        })

    if not os.path.isdir(picked):
        return jsonify({"data": None, "code": 400, "msg": "Invalid directory"})

    config.setAssetDir(picked)
    config.saveConfig()
    languagePackReader.reloadLangPackages()

    return jsonify({
        "data": {
            "cancel": False,
            "dialogUnavailable": False,
            "assetDir": config.getAssetDir(),
            "assetDirValid": config.isAssetDirValid()
        },
        "code": 200,
        "msg": "ok"
    })

# ----------------------------
# Existing APIs
# ----------------------------
@api_bp.route("/api/getImportedTextLanguages")
def getImportedTextLanguages():
    return jsonify({
        "data": _get_controllers().getImportedTextMapLangs(), # type: ignore
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getImportedVoiceLanguages")
def getImportedVoiceLanguages():
    if not voice_playback_enabled():
        return jsonify({"data": {}, "code": 200, "msg": "ok"})

    return jsonify({
        "data": _get_controllers().getLoadedVoicePacks(), # type: ignore
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getAvailableVersions")
def getAvailableVersions():
    return jsonify({
        "data": _get_controllers().getAvailableVersions(), # type: ignore
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getAvailableVersionFilters")
def getAvailableVersionFilters():
    return jsonify({
        "data": _get_controllers().getAvailableVersionFilters(), # type: ignore
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/keywordQuery", methods=["POST"])
def keywordQuery():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    langCode = int(request.json["langCode"])
    keyword: str = request.json["keyword"]
    speaker = request.json.get("speaker")
    createdVersion = request.json.get("createdVersion")
    updatedVersion = request.json.get("updatedVersion")
    sourceType = request.json.get("sourceType")
    page = request.json.get("page", 1)
    pageSize = request.json.get("pageSize", 50)
    voiceFilter = request.json.get("voiceFilter", "all")

    page = max(1, int(page) if page else 1)
    pageSize = max(1, int(pageSize) if pageSize else 50)

    if (
        pageSize > MAX_KEYWORD_QUERY_PAGE_SIZE
        or page * pageSize > MAX_KEYWORD_QUERY_CANDIDATES
    ):
        return jsonify({"data": None, "code": 400, "msg": "Pagination limit exceeded"}), 400

    if voiceFilter not in ("all", "with", "without"):
        voiceFilter = "all"

    has_keyword = keyword.strip() != ""
    has_speaker = speaker and speaker.strip() != ""
    has_created = createdVersion and str(createdVersion).strip() != ""
    has_updated = updatedVersion and str(updatedVersion).strip() != ""
    has_source_type = sourceType and str(sourceType).strip() != ""
    has_voice_filter = voiceFilter in ("with", "without")
    if not (has_keyword or has_speaker or has_created or has_updated or has_source_type or has_voice_filter or selection.include_removed):
        return jsonify({
            "data": {
                "contents": [],
                "total": 0,
                "page": page,
                "pageSize": pageSize,
                "time": 0
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    controllers = _get_controllers()
    search = _search_handler(controllers.getTranslateObj, history)
    payload = dict(request.json, voiceFilter=voiceFilter)
    if history and sourceType:
        payload["sourceType"] = controllers._normalize_source_type_filter(sourceType)
    contents, total = entry_history.search_page(
        history, selection, "text", ("textmap", "readable", "subtitle"), langCode, keyword, payload, page, pageSize,
        lambda term: search(
            term, langCode, speaker, page=page, page_size=pageSize, voice_filter=voiceFilter,
            created_version=createdVersion, updated_version=updatedVersion, source_type=sourceType,
        ),
    )
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "total": total,
            "page": page,
            "pageSize": pageSize,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getVoiceOver", methods=["POST"])
def getVoiceOver():
    from flask import send_file, make_response

    if not voice_playback_enabled():
        return cloud_feature_forbidden("Voice playback")

    try:
        langCode = int(request.json["langCode"])
    except Exception:
        return jsonify({"data": None, "code": 400, "msg": "Invalid langCode"})

    voicePath = request.json["voicePath"]
    wemStream = _get_controllers().getVoiceBinStream(voicePath, langCode) # type: ignore

    if wemStream is None:
        resp = make_response("Audio File Not Found")
        resp.headers["Access-Control-Expose-Headers"] = "Error"
        resp.headers["Error"] = "True"
        return resp

    return send_file(
        wemStream,
        download_name=os.path.basename(voicePath),
        mimetype="application/octet-stream"
    )

@api_bp.route("/api/getTalkFromHash", methods=["POST"])
def getTalkFromHash():
    import time

    textHash: int = request.json["textHash"]
    searchLang = request.json.get("searchLang")
    page = request.json.get("page")
    pageSize = request.json.get("pageSize", 200)
    if searchLang:
        searchLang = int(searchLang)
    if page is not None and str(page).strip() != "":
        try:
            page = int(page)
        except Exception:
            page = None
    else:
        page = None
    try:
        pageSize = int(pageSize)
    except Exception:
        pageSize = 200
    if pageSize < 1:
        pageSize = 200

    try:
        start = time.time()
        contents = _get_controllers().getTalkFromHash( # type: ignore
            textHash,
            searchLang,
            page=page,
            page_size=pageSize,
        )
        end = time.time()
    except Exception as e:
        return jsonify({"data": None, "code": 114, "msg": str(e)})

    return jsonify({
        "data": {
            "contents": contents,
            "total": contents.get("total", len(contents.get("dialogues", []))),
            "page": contents.get("page", 1),
            "pageSize": contents.get("pageSize", pageSize),
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getDialogueGroup", methods=["POST"])
def getDialogueGroup():
    import time

    talkId = request.json.get("talkId", 0)
    coopQuestId = request.json.get("coopQuestId")
    dialogueIdFallback = request.json.get("dialogueIdFallback")
    searchLang = request.json.get("searchLang")
    page = request.json.get("page", 1)
    pageSize = request.json.get("pageSize", 200)

    try:
        talkId = int(talkId or 0)
    except Exception:
        talkId = 0
    if coopQuestId is not None and str(coopQuestId).strip() != "":
        try:
            coopQuestId = int(coopQuestId)
        except Exception:
            coopQuestId = None
    else:
        coopQuestId = None
    if dialogueIdFallback is not None and str(dialogueIdFallback).strip() != "":
        try:
            dialogueIdFallback = int(dialogueIdFallback)
        except Exception:
            dialogueIdFallback = None
    else:
        dialogueIdFallback = None
    if searchLang:
        searchLang = int(searchLang)
    try:
        page = int(page)
    except Exception:
        page = 1
    try:
        pageSize = int(pageSize)
    except Exception:
        pageSize = 200
    if pageSize < 1:
        pageSize = 200

    try:
        start = time.time()
        contents = _get_controllers().getDialogueGroup(  # type: ignore
            talkId,
            coopQuestId=coopQuestId,
            dialogueIdFallback=dialogueIdFallback,
            searchLang=searchLang,
            page=page,
            page_size=pageSize,
        )
        end = time.time()
    except Exception as e:
        return jsonify({"data": None, "code": 114, "msg": str(e)})

    return jsonify({
        "data": {
            "contents": contents,
            "total": contents.get("total", len(contents.get("dialogues", []))),
            "page": contents.get("page", 1),
            "pageSize": contents.get("pageSize", pageSize),
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getSubtitleContext", methods=["POST"])
def getSubtitleContext():
    import time

    fileName = request.json.get("fileName")
    subtitleId = request.json.get("subtitleId")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)
    if subtitleId is not None and str(subtitleId).strip() != "":
        subtitleId = int(subtitleId)
    else:
        subtitleId = None

    start = time.time()
    contents = _get_controllers().getSubtitleContext(fileName, subtitleId, searchLang) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/nameSearch", methods=["POST"])
def nameSearch():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    langCode = int(request.json["langCode"])
    keyword: str = request.json.get("keyword", "")
    createdVersion = request.json.get("createdVersion")
    updatedVersion = request.json.get("updatedVersion")
    questSourceType = request.json.get("questSourceType")
    speakerKeyword = request.json.get("speakerKeyword", "")
    readableCategory = request.json.get("readableCategory")

    has_keyword = keyword.strip() != ""
    has_created = createdVersion and str(createdVersion).strip() != ""
    has_updated = updatedVersion and str(updatedVersion).strip() != ""
    has_source_type = questSourceType and str(questSourceType).strip() != ""
    has_speaker = speakerKeyword and str(speakerKeyword).strip() != ""
    has_readable_category = readableCategory and str(readableCategory).strip() != ""
    if not (has_keyword or has_created or has_updated or has_source_type or has_speaker or has_readable_category or selection.include_removed):
        return jsonify({
            "data": {
                "contents": {
                    "quests": [],
                    "readables": []
                },
                "time": 0
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    search = _search_handler(_get_controllers().searchNameEntries, history)
    scopes = {"quests": "quest", "readables": "readable"}
    mode = request.json.get("nameMode")
    if history:
        if mode == "quest" or (not mode and (has_source_type or has_speaker)):
            scopes = {"quests": "quest"}
        elif mode == "readable" or (not mode and has_readable_category):
            scopes = {"readables": "readable"}
    contents = entry_history.search_lists(
        history, selection, langCode, keyword, request.json, scopes,
        lambda term: search(
            term, langCode, created_version=createdVersion, updated_version=updatedVersion,
            quest_source_type=questSourceType, speaker_keyword=speakerKeyword, readable_category=readableCategory,
        ),
    )
    contents = {"quests": [], "readables": [], **contents}
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/npcDialogueSearch", methods=["POST"])
def npcDialogueSearch():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    langCode = int(request.json["langCode"])
    keyword: str = request.json.get("keyword", "")
    npcCreatedVersion = request.json.get("npcCreatedVersion")
    npcUpdatedVersion = request.json.get("npcUpdatedVersion")

    has_keyword = keyword.strip() != ""
    has_created = npcCreatedVersion and str(npcCreatedVersion).strip() != ""
    has_updated = npcUpdatedVersion and str(npcUpdatedVersion).strip() != ""
    if not (has_keyword or has_created or has_updated or selection.include_removed):
        return jsonify({
            "data": {
                "contents": {
                    "npcs": []
                },
                "time": 0
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    search = _search_handler(_get_controllers().searchNpcDialogueEntries, history)
    contents = entry_history.search_lists(
        history, selection, langCode, keyword, request.json, {"npcs": "npc"},
        lambda term: search(term, langCode, npc_created_version=npcCreatedVersion, npc_updated_version=npcUpdatedVersion),
        limit=200,
    )
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/npcDialogues", methods=["POST"])
def npcDialogues():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    npc_ids_input = request.json.get("npcIds")
    npcIds: list[int] = []
    if isinstance(npc_ids_input, list):
        for item in npc_ids_input:
            try:
                npc_value = int(item)
            except Exception:
                continue
            if npc_value > 0 and npc_value not in npcIds:
                npcIds.append(npc_value)

    npcId_raw = request.json.get("npcId")
    try:
        npcId = int(npcId_raw) if npcId_raw is not None else None
    except Exception:
        npcId = None
    searchLang = request.json.get("searchLang")
    dialogueCreatedVersion = request.json.get("dialogueCreatedVersion")
    dialogueUpdatedVersion = request.json.get("dialogueUpdatedVersion")
    page = request.json.get("page", 1)
    pageSize = request.json.get("pageSize", 20)
    if searchLang:
        searchLang = int(searchLang)
    try:
        page = int(page)
    except Exception:
        page = 1
    try:
        pageSize = int(pageSize)
    except Exception:
        pageSize = 20

    start = time.time()
    contents = {}

    def active(_term=""):
        contents.update(_get_controllers().getNpcDialogues(
            npcId, npcIds=npcIds, searchLang=searchLang,
            dialogue_created_version=dialogueCreatedVersion, dialogue_updated_version=dialogueUpdatedVersion,
            page=page, page_size=pageSize,
        ))
        return contents["groups"], contents["totalGroups"]

    if history:
        if not npcIds and not npcId:
            return jsonify({"data": None, "code": 400, "msg": "需要 NPC 标识"}), 400
        history_lang = _entry_history_lang(searchLang)
        if selection.include_removed:
            page, pageSize = max(1, min(page, 100000)), max(1, min(pageSize, 100))
            groups, total = entry_history.search_page(
                history, selection, "npc_dialogue", ("npc_dialogue",), history_lang, "",
                dict(request.json, npcIds=npcIds, npcId=npcId), page, pageSize, active,
            )
            if not contents:
                contents = {"npcId": (npcIds or [npcId])[0], "npcIds": npcIds or [npcId], "npcName": request.json.get("npcName", "")}
            contents.update(groups=groups, totalGroups=total, page=page, pageSize=pageSize)
        else:
            groups, total = active()
            visible = history.decorate("npc_dialogue", groups, history_lang)
            contents.update(groups=visible, totalGroups=total - (len(groups) - len(visible)))
    else:
        active()
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/avatarSearch", methods=["POST"])
def avatarSearch():
    import time

    langCode = int(request.json["langCode"])
    keyword: str = request.json["keyword"]

    if keyword.strip() == "":
        return jsonify({
            "data": {
                "avatars": []
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    contents = _get_controllers().searchAvatarEntries(keyword, langCode) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })


def _avatar_history_contents(kind, avatar_id, search_lang):
    payload = request.json
    selection = entry_history.Selection.from_payload(payload)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return None, unavailable
    controllers = _get_controllers()
    method, field, limit = (
        (controllers.getAvatarVoices, "voices", 400) if kind == "voice" else
        (controllers.getAvatarStories, "stories", 800)
    )
    created = entry_history.version_tag(payload.get("createdVersion"))
    updated = entry_history.version_tag(payload.get("updatedVersion"))

    def active(_term):
        result = method(avatar_id, search_lang)
        if created or updated:
            entries = [row for row in result[field] if controllers._entry_version_match(row, created, updated)]
            result = {**result, field: entries}
        return result

    result = entry_history.search_lists(
        history, selection, _entry_history_lang(search_lang), "", dict(payload, avatarIds=[avatar_id]),
        {field: kind}, active, limit=limit, owner=avatar_id,
    )
    if "avatarId" not in result:
        result["avatarId"] = avatar_id
        result["avatarName"] = next((row["avatarName"] for row in result[field] if row.get("avatarName")), "")
    return result, None


@api_bp.route("/api/avatarVoice", methods=["POST"])
def avatarVoice():
    import time

    avatarId = request.json.get("avatarId")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    if avatarId is None:
        return jsonify({"data": None, "code": 400, "msg": "avatarId is required"})

    avatarId = int(avatarId)

    start = time.time()
    contents, unavailable = _avatar_history_contents("voice", avatarId, searchLang)
    if unavailable:
        return unavailable
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/avatarVoiceSearch", methods=["POST"])
def avatarVoiceSearch():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    titleKeyword = request.json.get("titleKeyword", "")
    avatar_ids = request.json.get("avatarIds")
    if avatar_ids is not None and not isinstance(avatar_ids, list):
        return jsonify({"data": None, "code": 400, "msg": "avatarIds must be an array"}), 400
    createdVersion = request.json.get("createdVersion")
    updatedVersion = request.json.get("updatedVersion")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    has_title = str(titleKeyword).strip() != ""
    has_created = createdVersion and str(createdVersion).strip() != ""
    has_updated = updatedVersion and str(updatedVersion).strip() != ""
    if not (has_title or has_created or has_updated or selection.include_removed):
        return jsonify({
            "data": {
                "contents": {
                    "voices": []
                },
                "time": 0
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    search = _search_handler(_get_controllers().searchAvatarVoicesByFilters, history)
    contents = entry_history.search_lists(
        history, selection, _entry_history_lang(searchLang), titleKeyword, request.json, {"voices": "voice"},
        lambda term: search(title_keyword=term, searchLang=searchLang, created_version=createdVersion,
                            updated_version=updatedVersion, avatar_ids=avatar_ids),
    )
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/avatarStory", methods=["POST"])
def avatarStory():
    import time

    avatarId = request.json.get("avatarId")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    if avatarId is None:
        return jsonify({"data": None, "code": 400, "msg": "avatarId is required"})

    avatarId = int(avatarId)

    start = time.time()
    contents, unavailable = _avatar_history_contents("story", avatarId, searchLang)
    if unavailable:
        return unavailable
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/avatarStorySearch", methods=["POST"])
def avatarStorySearch():
    import time

    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    titleKeyword = request.json.get("titleKeyword", "")
    avatar_ids = request.json.get("avatarIds")
    if avatar_ids is not None and not isinstance(avatar_ids, list):
        return jsonify({"data": None, "code": 400, "msg": "avatarIds must be an array"}), 400
    createdVersion = request.json.get("createdVersion")
    updatedVersion = request.json.get("updatedVersion")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    has_title = str(titleKeyword).strip() != ""
    has_created = createdVersion and str(createdVersion).strip() != ""
    has_updated = updatedVersion and str(updatedVersion).strip() != ""
    if not (has_title or has_created or has_updated or selection.include_removed):
        return jsonify({
            "data": {
                "contents": {
                    "stories": []
                },
                "time": 0
            },
            "code": 200,
            "msg": "ok"
        })

    start = time.time()
    search = _search_handler(_get_controllers().searchAvatarStoriesByFilters, history)
    contents = entry_history.search_lists(
        history, selection, _entry_history_lang(searchLang), titleKeyword, request.json, {"stories": "story"},
        lambda term: search(title_keyword=term, searchLang=searchLang, created_version=createdVersion,
                            updated_version=updatedVersion, avatar_ids=avatar_ids),
        limit=1600,
    )
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getReadableContent", methods=["POST"])
def getReadableContent():
    import time

    readableId = request.json.get("readableId")
    fileName = request.json.get("fileName")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)
    if readableId is not None:
        readableId = int(readableId)

    start = time.time()
    contents = _get_controllers().getReadableContent(readableId, fileName, searchLang) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getQuestDialogues", methods=["POST"])
def getQuestDialogues():
    import time

    questId = request.json.get("questId")
    searchLang = request.json.get("searchLang")
    page = request.json.get("page", 1)
    pageSize = request.json.get("pageSize", 200)
    if searchLang:
        searchLang = int(searchLang)

    if questId is None:
        return jsonify({"data": None, "code": 400, "msg": "questId is required"})

    questId = int(questId)
    try:
        page = int(page)
    except Exception:
        page = 1
    try:
        pageSize = int(pageSize)
    except Exception:
        pageSize = 200
    if page < 1:
        page = 1
    if pageSize < 1:
        pageSize = 200

    start = time.time()
    contents, total = _get_controllers().getQuestDialogues(questId, searchLang, page, pageSize) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "total": total,
            "page": page,
            "pageSize": pageSize,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })


@api_bp.route("/api/getEntityTexts", methods=["POST"])
def getEntityTexts():
    import time

    sourceTypeCode = request.json.get("sourceTypeCode")
    entityId = request.json.get("entityId")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    if sourceTypeCode is None or entityId is None:
        return jsonify({"data": None, "code": 400, "msg": "sourceTypeCode and entityId are required"})

    start = time.time()
    contents = _get_controllers().getEntityTexts(int(sourceTypeCode), int(entityId), searchLang) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })


@api_bp.route("/api/getTextEntitySources", methods=["POST"])
def getTextEntitySources():
    import time

    textHash = request.json.get("textHash")
    searchLang = request.json.get("searchLang")
    if searchLang:
        searchLang = int(searchLang)

    if textHash is None:
        return jsonify({"data": None, "code": 400, "msg": "textHash is required"})

    start = time.time()
    contents = _get_controllers().getTextEntitySources(int(textHash), searchLang) # type: ignore
    end = time.time()

    return jsonify({
        "data": {
            "contents": contents,
            "time": (end - start) * 1000
        },
        "code": 200,
        "msg": "ok"
    })


@api_bp.route("/api/catalogSearch", methods=["POST"])
def catalogSearch():
    selection = entry_history.Selection.from_payload(request.json)
    history = _history_index()
    unavailable = _entry_history_unavailable(selection, history)
    if unavailable:
        return unavailable
    keyword = request.json.get("keyword", "").strip()
    langCode = request.json.get("langCode")
    sourceTypeCode = request.json.get("sourceTypeCode")
    subCategory = request.json.get("subCategory")
    createdVersion = request.json.get("createdVersion", "")
    updatedVersion = request.json.get("updatedVersion", "")
    page = int(request.json.get("page", 1))
    pageSize = int(request.json.get("pageSize", 50))

    if langCode is None:
        return jsonify({"data": None, "code": 400, "msg": "langCode is required"})

    stc = int(sourceTypeCode) if sourceTypeCode is not None and sourceTypeCode != "" else None
    sub = int(subCategory) if subCategory is not None and subCategory != "" else None
    has_created = bool(str(createdVersion or "").strip())
    has_updated = bool(str(updatedVersion or "").strip())

    if not (keyword or stc is not None or sub is not None or has_created or has_updated or selection.include_removed):
        return jsonify({"data": None, "code": 400, "msg": "keyword or a filter is required"})

    controller = _get_controllers().searchCatalog
    if not history:
        result = controller(keyword, int(langCode), stc, sub, page, pageSize,
                            createdVersion=createdVersion or None, updatedVersion=updatedVersion or None)
    else:
        start = time.perf_counter()
        page, pageSize = max(1, min(100000, page)), max(1, min(100, pageSize))
        search = _search_handler(controller, history)

        def active(term):
            result = search(term, int(langCode), stc, sub, page, pageSize,
                            createdVersion=createdVersion or None, updatedVersion=updatedVersion or None)
            return result["contents"], result["total"]

        contents, total = entry_history.search_page(
            history, selection, "catalog", ("catalog",), int(langCode), keyword,
            dict(request.json, sourceTypeCode=stc, subCategory=sub), page, pageSize, active,
        )
        result = {"contents": contents, "total": total, "page": page, "pageSize": pageSize,
                  "time": (time.perf_counter() - start) * 1000}
    return jsonify({"data": result, "code": 200, "msg": "ok"})


@api_bp.route("/api/catalogMeta", methods=["GET"])
def catalogMeta():
    controllers = _get_controllers()
    return jsonify({
        "data": {
            "mainCategories": controllers.getCatalogMainCategories(),  # type: ignore
            "subCategories": controllers.getCatalogSubCategories(),  # type: ignore
            "subCategoryGroups": controllers.getCatalogSubCategoryGroups(),  # type: ignore
            "uncategorizedSubCategory": controllers.getCatalogUncategorizedSubCategory(),  # type: ignore
        },
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/saveSettings", methods=["POST"])
def saveSettings():
    if not settings_writable():
        return cloud_feature_forbidden("Settings changes")

    import config

    newConfig = request.json["config"]
    if "defaultSearchLanguage" in newConfig:
        config.setDefaultSearchLanguage(newConfig["defaultSearchLanguage"])

    if "resultLanguages" in newConfig:
        config.setResultLanguages(newConfig["resultLanguages"])

    if "sourceLanguage" in newConfig:
        config.setSourceLanguage(newConfig["sourceLanguage"])

    if "isMale" in newConfig:
        config.setIsMale(newConfig["isMale"])

    config.saveConfig()
    search_cache.increment_version()
    return jsonify({
        "data": _get_config_payload(),
        "code": 200,
        "msg": "ok"
    })

@api_bp.route("/api/getSettings")
def getConfigApi():
    return jsonify({
        "data": _get_config_payload(),
        "code": 200,
        "msg": "ok"
    })

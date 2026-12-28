"""WSGI entry point for the cloud API service."""

import logging
import os
import threading
import time

import controllers.common as common_controller
import databaseHelper
from server import create_app


app = create_app()

_LOGGER = logging.getLogger(__name__)


def _warmup_runtime() -> None:
    try:
        databaseHelper.warmup_runtime_caches()
    except Exception:
        _LOGGER.warning("Background database cache warmup failed", exc_info=True)
    try:
        common_controller.getAvailableVersionFilters()
    except Exception:
        _LOGGER.warning("Background version filter warmup failed", exc_info=True)


def _page_cache_refresh_interval() -> float:
    """Seconds between page-cache refreshes; 0 turns them off."""
    try:
        return max(0.0, float(os.environ.get("GTS_CACHE_REFRESH_SECONDS", "300")))
    except ValueError:
        return 300.0


def _run_warmup_worker() -> None:
    _warmup_runtime()
    interval = _page_cache_refresh_interval()
    while interval > 0:
        try:
            databaseHelper.refresh_search_page_cache()
        except Exception:
            _LOGGER.warning("Search page cache refresh failed", exc_info=True)
        time.sleep(interval)


def _start_warmup_thread() -> None:
    if os.environ.get("GTS_DISABLE_WARMUP") == "1":
        return
    worker = threading.Thread(target=_run_warmup_worker, name="gts-warmup", daemon=True)
    worker.start()


_start_warmup_thread()

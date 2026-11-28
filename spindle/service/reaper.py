"""后台维护线程：成员判死、保留期回收、压缩型主题的段压缩。

它和写路径完全解耦：只在分区锁的临界区内做"删段/换段"这类指针级操作，
不做全量拷贝；压缩时先写临时文件再原子替换，读请求永远看不到半成品。
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any

from ..config import Settings
from ..service.admin import AdminService
from ..service.consumer import ConsumerService

LOGGER = logging.getLogger("spindle.reaper")


class Reaper:
    def __init__(
        self,
        settings: Settings,
        admin: AdminService,
        consumer: ConsumerService,
    ) -> None:
        self.settings = settings
        self.admin = admin
        self.consumer = consumer
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.rounds = 0
        self.last_run: dict[str, Any] | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._loop, name="spindle-reaper", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def _loop(self) -> None:
        interval = max(0.1, self.settings.reaper_interval_ms / 1000.0)
        while not self._stop.wait(interval):
            try:
                self.run_once()
            except Exception:  # pragma: no cover - 后台线程不应因单次失败退出
                LOGGER.exception("维护轮次失败")

    def run_once(self) -> dict[str, Any]:
        self.rounds += 1
        expired = self.consumer.sweep_expired()
        purged = self.admin.purge_deleted_topics()
        compact = self.rounds % 5 == 0
        result = self.admin.run_maintenance(compact=compact, actor="reaper")
        self.last_run = {
            "round": self.rounds,
            "expired_members": len(expired),
            "purged_topics": purged["purged"],
            "at": int(time.time() * 1000),
            **result,
        }
        return self.last_run

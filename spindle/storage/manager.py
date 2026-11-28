"""分区日志的生命周期管理：按主题/分区懒加载并缓存 ``PartitionLog``。

分区数量由元数据决定（SQLite 是唯一事实来源），这里只负责文件系统层面的打开/关闭/
删除。首次访问某个分区时才扫描段文件，避免启动时把所有主题都加载进内存。
"""

from __future__ import annotations

import re
import shutil
import threading
from pathlib import Path
from typing import Iterable

from ..config import Settings
from ..errors import NotFound, ValidationError
from .partition import PartitionLog

TOPIC_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


class LogManager:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._logs: dict[tuple[str, int], PartitionLog] = {}

    # ---------------------------------------------------------------- 校验

    def validate_topic_name(self, name: str) -> str:
        if not name or len(name) > self.settings.topic_name_max:
            raise ValidationError(f"主题名长度需在 1..{self.settings.topic_name_max} 之间")
        if not TOPIC_PATTERN.match(name):
            raise ValidationError("主题名只允许字母、数字、点、下划线、短横线，且必须以字母或数字开头")
        if ".." in name or "/" in name or "\\" in name:
            raise ValidationError("主题名不得包含路径分隔符")
        return name

    def topic_dir(self, topic: str) -> Path:
        return self.settings.log_root / topic

    def partition_dir(self, topic: str, partition: int) -> Path:
        return self.topic_dir(topic) / str(partition)

    # ---------------------------------------------------------------- 打开/关闭

    def ensure_topic(self, topic: str, partitions: int) -> None:
        """建目录但不预加载日志对象（分区多时开机成本要低）。"""
        self.validate_topic_name(topic)
        for partition in range(partitions):
            self.partition_dir(topic, partition).mkdir(parents=True, exist_ok=True)

    def get(self, topic: str, partition: int) -> PartitionLog:
        key = (topic, partition)
        with self._lock:
            log = self._logs.get(key)
            if log is not None:
                return log
            path = self.partition_dir(topic, partition)
            if not path.exists():
                raise NotFound("分区不存在", detail={"topic": topic, "partition": partition})
            log = PartitionLog(
                path,
                partition=partition,
                segment_bytes=self.settings.segment_bytes,
                index_interval_bytes=self.settings.index_interval_bytes,
                fsync=self.settings.fsync_on_append,
            ).open()
            self._logs[key] = log
            return log

    def partitions(self, topic: str) -> list[PartitionLog]:
        root = self.topic_dir(topic)
        if not root.exists():
            return []
        indexes = sorted(int(p.name) for p in root.iterdir() if p.is_dir() and p.name.isdigit())
        return [self.get(topic, idx) for idx in indexes]

    def cached(self) -> Iterable[tuple[tuple[str, int], PartitionLog]]:
        with self._lock:
            return list(self._logs.items())

    def drop_topic(self, topic: str) -> None:
        """删除主题目录。失败时抛 OSError，由调用方决定是否重试（两阶段删除）。"""
        with self._lock:
            for key in [k for k in self._logs if k[0] == topic]:
                log = self._logs.pop(key)
                try:
                    log.close()
                except OSError:
                    pass
            root = self.topic_dir(topic)
            if root.exists():
                shutil.rmtree(root)

    def close(self) -> None:
        with self._lock:
            for log in self._logs.values():
                try:
                    log.close()
                except OSError:
                    pass
            self._logs.clear()

    # ---------------------------------------------------------------- 统计

    def total_bytes(self) -> int:
        return sum(log.size_bytes for _, log in self.cached())

    def total_partitions(self) -> int:
        return len(self.cached())

    def state(self, topic: str, partitions: int) -> list[dict[str, object]]:
        out: list[dict[str, object]] = []
        for partition in range(partitions):
            out.append(self.get(topic, partition).state())
        return out

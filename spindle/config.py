"""运行配置。所有参数都可通过环境变量覆盖，便于容器化部署与测试注入。"""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from pathlib import Path


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


def _bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    """Spindle 全局配置。

    存储被刻意分成两半：**日志数据**（大、顺序写、不可变段文件）落在 ``data_dir``，
    **元数据**（主题定义、消费组、位点、审计）落在 SQLite。两者生命周期不同，
    分开后日志文件可以用追加写 + 段替换的方式管理，元数据则享受事务与索引。
    """

    data_dir: Path
    db_path: Path
    segment_bytes: int = 4 * 1024 * 1024
    index_interval_bytes: int = 4096
    max_record_bytes: int = 1024 * 1024
    max_batch_records: int = 1000
    default_retention_ms: int = 7 * 24 * 3600 * 1000
    default_retention_bytes: int = 1024 * 1024 * 1024
    session_timeout_ms: int = 10_000
    reaper_interval_ms: int = 2_000
    fetch_max_wait_ms: int = 5_000
    fetch_default_max_records: int = 200
    fetch_default_max_bytes: int = 512 * 1024
    quota_enabled: bool = True
    fsync_on_append: bool = True
    topic_name_max: int = 64

    @property
    def log_root(self) -> Path:
        return self.data_dir / "logs"

    def with_overrides(self, **kwargs: object) -> "Settings":
        return replace(self, **kwargs)

    @classmethod
    def from_env(cls) -> "Settings":
        data_dir = Path(os.environ.get("SPINDLE_DATA_DIR", "./data")).resolve()
        db_path = Path(os.environ.get("SPINDLE_DB_PATH", str(data_dir / "spindle.db")))
        if not db_path.is_absolute():
            db_path = data_dir / db_path
        return cls(
            data_dir=data_dir,
            db_path=db_path,
            segment_bytes=_int("SPINDLE_SEGMENT_BYTES", 4 * 1024 * 1024),
            index_interval_bytes=_int("SPINDLE_INDEX_INTERVAL", 4096),
            max_record_bytes=_int("SPINDLE_MAX_RECORD_BYTES", 1024 * 1024),
            max_batch_records=_int("SPINDLE_MAX_BATCH_RECORDS", 1000),
            default_retention_ms=_int("SPINDLE_RETENTION_MS", 7 * 24 * 3600 * 1000),
            default_retention_bytes=_int("SPINDLE_RETENTION_BYTES", 1024 * 1024 * 1024),
            session_timeout_ms=_int("SPINDLE_SESSION_TIMEOUT_MS", 10_000),
            reaper_interval_ms=_int("SPINDLE_REAPER_INTERVAL_MS", 2_000),
            fetch_max_wait_ms=_int("SPINDLE_FETCH_MAX_WAIT_MS", 5_000),
            quota_enabled=_bool("SPINDLE_QUOTA_ENABLED", True),
            fsync_on_append=_bool("SPINDLE_FSYNC", True),
            topic_name_max=_int("SPINDLE_TOPIC_NAME_MAX", 64),
        )

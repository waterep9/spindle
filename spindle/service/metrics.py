"""进程内指标注册表：计数器、带标签计数、延迟直方图、回调式 gauge。

不引入 Prometheus 客户端：依赖越少越好，而且这里只需要文本暴露格式的一小块子集。
直方图用固定容量的环形样本数组，按需排序算分位数——采样有偏但足够定位问题，
且避免了 HDR Histogram 的额外依赖（取舍见 ARCHITECTURE.md）。
"""

from __future__ import annotations

import threading
from collections import deque
from typing import Callable, Iterable

_MAX_SAMPLES = 4096


def _label_key(name: str, labels: dict[str, str]) -> str:
    if not labels:
        return name
    inner = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
    return f"{name}{{{inner}}}"


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, float] = {}
        self._samples: dict[str, deque[float]] = {}
        self._gauges: dict[str, Callable[[], float]] = {}

    # ---------------------------------------------------------------- 写入

    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        key = _label_key(name, labels)
        with self._lock:
            self._counters[key] = self._counters.get(key, 0.0) + value

    def observe(self, name: str, value: float, **labels: str) -> None:
        key = _label_key(name, labels)
        with self._lock:
            bucket = self._samples.get(key)
            if bucket is None:
                bucket = deque(maxlen=_MAX_SAMPLES)
                self._samples[key] = bucket
            bucket.append(float(value))

    def gauge(self, name: str, provider: Callable[[], float]) -> None:
        with self._lock:
            self._gauges[name] = provider

    # ---------------------------------------------------------------- 读取

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            counters = dict(self._counters)
            samples = {k: list(v) for k, v in self._samples.items()}
            gauges = dict(self._gauges)
        out: dict[str, object] = {"counters": counters, "gauges": {}, "latency": {}}
        for name, provider in gauges.items():
            try:
                out["gauges"][name] = float(provider())
            except Exception:  # pragma: no cover - gauge 不应影响主流程
                out["gauges"][name] = -1.0
        for key, values in samples.items():
            if not values:
                continue
            ordered = sorted(values)
            out["latency"][key] = {
                "count": len(ordered),
                "p50_ms": round(_quantile(ordered, 0.50), 3),
                "p95_ms": round(_quantile(ordered, 0.95), 3),
                "p99_ms": round(_quantile(ordered, 0.99), 3),
                "max_ms": round(ordered[-1], 3),
            }
        return out

    def render(self) -> str:
        snap = self.snapshot()
        lines: list[str] = []
        counters: dict[str, float] = snap["counters"]  # type: ignore[assignment]
        for key in sorted(counters):
            base = key.split("{", 1)[0]
            lines.append(f"# TYPE spindle_{base}_total counter")
            lines.append(f"spindle_{key} {counters[key]:g}")
        gauges: dict[str, float] = snap["gauges"]  # type: ignore[assignment]
        for name in sorted(gauges):
            lines.append(f"# TYPE spindle_{name} gauge")
            lines.append(f"spindle_{name} {gauges[name]:g}")
        latency: dict[str, dict[str, float]] = snap["latency"]  # type: ignore[assignment]
        for key in sorted(latency):
            base = key.split("{", 1)[0]
            lines.append(f"# TYPE spindle_{base}_milliseconds gauge")
            for stat, value in latency[key].items():
                if stat == "count":
                    continue
                lines.append(f'spindle_{key}{{quantile="{stat[:-3]}"}} {value:g}')
        return "\n".join(lines) + "\n"


def _quantile(ordered: Iterable[float], q: float) -> float:
    values = list(ordered)
    if not values:
        return 0.0
    if len(values) == 1:
        return values[0]
    position = q * (len(values) - 1)
    lower = int(position)
    upper = min(lower + 1, len(values) - 1)
    fraction = position - lower
    return values[lower] + (values[upper] - values[lower]) * fraction


class TokenBucket:
    """按字节计费的令牌桶。容量为速率的 2 倍，允许短时突发。"""

    def __init__(self, rate_per_sec: int) -> None:
        self.rate = float(max(0, rate_per_sec))
        self.capacity = max(self.rate * 2, 1.0)
        self.tokens = self.capacity
        self.updated = 0.0
        self._lock = threading.Lock()

    def consume(self, amount: int, now: float) -> float:
        """尝试消费 ``amount`` 字节；成功返回 0，失败返回需要等待的秒数。"""
        if self.rate <= 0:
            return 0.0
        with self._lock:
            if self.updated == 0.0:
                self.updated = now
            elapsed = max(0.0, now - self.updated)
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            self.updated = now
            if self.tokens >= amount:
                self.tokens -= amount
                return 0.0
            missing = amount - self.tokens
            return missing / self.rate

"""Spindle 应用工厂。

依赖装配集中在这里：数据库、日志管理器、三个服务、后台维护线程。路由只依赖
``app.state``，因此测试可以传入定制 ``Settings``（小段文件、关闭后台线程）得到
一个完全独立的实例。
"""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response

from .api import routes_admin, routes_data, routes_groups
from .config import Settings
from .errors import QuotaExceeded, SpindleError
from .meta.db import Database
from .meta.repository import MetaStore
from .service.admin import AdminService
from .service.consumer import ConsumerService
from .service.metrics import Metrics
from .service.producer import ProducerService
from .service.reaper import Reaper
from .storage.manager import LogManager

LOGGER = logging.getLogger("spindle.api")
WEB_DIR = Path(__file__).parent / "web"


def _configure_logging() -> None:
    root = logging.getLogger("spindle")
    if root.handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-5s %(name)s %(message)s"))
    root.addHandler(handler)
    root.setLevel(logging.INFO)


def create_app(settings: Settings | None = None) -> FastAPI:
    _configure_logging()
    settings = settings or Settings.from_env()
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.log_root.mkdir(parents=True, exist_ok=True)

    db = Database(settings.db_path)
    meta = MetaStore(db)
    logs = LogManager(settings)
    metrics = Metrics()
    producer = ProducerService(settings, meta, logs, metrics)
    consumer = ConsumerService(settings, meta, logs, metrics)
    admin = AdminService(settings, meta, logs, metrics, consumer)
    reaper = Reaper(settings, admin, consumer)
    started_at = time.time()

    metrics.gauge("topics", lambda: float(meta.counts()["topics"]))
    metrics.gauge("groups", lambda: float(meta.counts()["groups"]))
    metrics.gauge("live_partitions", lambda: float(logs.total_partitions()))
    metrics.gauge("log_bytes", lambda: float(logs.total_bytes()))
    metrics.gauge("consumer_lag", lambda: float(_total_lag(meta, logs, consumer)))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # 上次运行可能停在"已标记删除但文件未清理"的中间态，启动时补完
        try:
            purged = admin.purge_deleted_topics()
            if purged["purged"] or purged["failed"]:
                LOGGER.info("启动清理 deleting 主题: %s", purged)
        except Exception:  # pragma: no cover - 清理失败不应阻止服务启动
            LOGGER.exception("启动清理 deleting 主题失败")
        if settings.reaper_interval_ms > 0:
            reaper.start()
        LOGGER.info("Spindle 启动 data_dir=%s db=%s", settings.data_dir, settings.db_path)
        try:
            yield
        finally:
            reaper.stop()
            logs.close()
            db.close()
            LOGGER.info("Spindle 已停止")

    app = FastAPI(
        title="Spindle",
        version="0.1.0",
        description="轻量分区事件流平台：追加日志、消费组协调、位点管理、保留与压缩",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.db = db
    app.state.meta = meta
    app.state.logs = logs
    app.state.metrics = metrics
    app.state.producer = producer
    app.state.consumer = consumer
    app.state.admin = admin
    app.state.reaper = reaper
    app.state.started_at = started_at

    @app.middleware("http")
    async def observe(request: Request, call_next):
        request_id = request.headers.get("X-Request-Id") or uuid.uuid4().hex[:12]
        started = time.perf_counter()
        try:
            response = await call_next(request)
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000
        route = request.scope.get("route")
        path = getattr(route, "path", request.url.path)
        if path == "/{full_path:path}":
            path = request.url.path
        metrics.inc("api_requests_total", 1, path=path, status=str(response.status_code))
        metrics.observe("api_latency", elapsed_ms, path=path)
        response.headers["X-Request-Id"] = request_id
        response.headers["X-Elapsed-Ms"] = f"{elapsed_ms:.2f}"
        LOGGER.info(
            "%s %s -> %s %.1fms rid=%s", request.method, request.url.path, response.status_code, elapsed_ms, request_id
        )
        return response

    @app.exception_handler(SpindleError)
    async def handle_domain_error(request: Request, exc: SpindleError) -> JSONResponse:
        headers = {}
        if isinstance(exc, QuotaExceeded):
            retry = exc.detail.get("retry_after_ms")
            if retry:
                headers["Retry-After"] = str(max(1, int(int(retry) / 1000)))
        if exc.status >= 500:
            LOGGER.error("领域错误 %s: %s", exc.code, exc.message)
        return JSONResponse(status_code=exc.status, content=exc.to_payload(), headers=headers)

    @app.exception_handler(RequestValidationError)
    async def handle_validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={
                "error": {
                    "code": "validation_error",
                    "message": "请求参数校验失败",
                    "detail": {"errors": exc.errors()},
                }
            },
        )

    @app.exception_handler(Exception)
    async def handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        LOGGER.exception("未处理异常 path=%s", request.url.path)
        return JSONResponse(
            status_code=500,
            content={"error": {"code": "internal_error", "message": "服务内部错误", "detail": {}}},
        )

    app.include_router(routes_admin.router)
    app.include_router(routes_data.router)
    app.include_router(routes_groups.router)

    @app.get("/healthz", tags=["ops"])
    def healthz() -> dict:
        return {"status": "ok", "uptime_ms": int((time.time() - started_at) * 1000)}

    @app.get("/readyz", tags=["ops"])
    def readyz() -> Response:
        try:
            meta.counts()
            writable = settings.log_root.exists()
        except Exception as exc:  # pragma: no cover
            return JSONResponse(status_code=503, content={"status": "unavailable", "reason": str(exc)})
        if not writable:
            return JSONResponse(status_code=503, content={"status": "unavailable", "reason": "日志目录不可写"})
        return JSONResponse(status_code=200, content={"status": "ready"})

    @app.get("/metrics", tags=["ops"], response_class=PlainTextResponse)
    def prometheus_metrics() -> PlainTextResponse:
        return PlainTextResponse(metrics.render(), media_type="text/plain; version=0.0.4")

    @app.get("/favicon.ico", include_in_schema=False)
    def favicon() -> Response:
        return Response(status_code=204)

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def console() -> HTMLResponse:
        html = (WEB_DIR / "index.html").read_text(encoding="utf-8")
        return HTMLResponse(html, headers={"Cache-Control": "no-store"})

    return app


def _total_lag(meta: MetaStore, logs: LogManager, consumer: ConsumerService) -> int:
    """只统计已加载分区的滞后，避免 /metrics 触发全量分区加载。"""
    cached = dict(logs.cached())
    total = 0
    for group in meta.list_groups():
        committed = meta.committed_offsets(group["id"])
        topic = group["topic"]
        for (name, partition), log in cached.items():
            if name != topic:
                continue
            position = committed.get(partition, log.first_offset)
            total += max(0, log.next_offset - position)
    return total


app = create_app

"""dbt 与 MetricFlow 共用的串行、取消和进程环境保护。"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import threading
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import ParamSpec, TypeVar, cast

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.platform.execution_profile import PROFILE_SECRETS
from dbt_metricflow_service.settings import DBT_SERVICE_TOKEN
from dbt_metricflow_service.storage.records import JobErrorDetail

from .logs import EngineLog
from .output import REDACTION_MARKER, SECRET_ENVIRONMENT_PREFIX, _RedactingTailBuffer

LOG_SINK_FAILED = "Engine log capture failed: %s"
RUNTIME_PATH_MARKER = "[runtime]"

# 共享线程调度只保留调用方的返回类型，不解释引擎请求或结果。
P = ParamSpec("P")
T = TypeVar("T")


class ExecutionError(RuntimeError):
    """向 worker 提供稳定错误码和可以安全保存的引擎诊断。"""

    def __init__(self, code: str, payload: JobErrorDetail | None = None, *, stopped: bool = True) -> None:
        super().__init__(code)
        self.code = code
        self.payload = payload or JobErrorDetail()
        self.stopped = stopped


def build_engine_environment(project: Path, profiles: Path, schema: str, target: str) -> dict[str, str]:
    """构建 dbt 与 MetricFlow 共用的引擎环境。"""
    return {
        **os.environ,
        strings.DBT_PROJECT_DIR: str(project),
        strings.DBT_PROFILES_DIR: str(profiles),
        strings.DBT_TARGET_PATH: str(project / strings.TARGET_DIRECTORY),
        strings.DBT_PLATFORM_SCHEMA: schema,
        strings.DBT_SEND_ANONYMOUS_USAGE_STATS: "false",
        strings.DBT_TARGET: target,
        "PYTHONUTF8": "1",
    }


async def _finish_task(task: asyncio.Task[T]) -> T:
    """重复取消只延迟调用者返回，不中断已经开始的清理或文件读写。"""
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(task)
            break
        except asyncio.CancelledError:
            cancelled = True
            if task.cancelled():
                raise
        except Exception:
            if cancelled:
                raise asyncio.CancelledError from None
            raise
    if cancelled:
        raise asyncio.CancelledError
    return result


async def run_in_thread(function: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """取消时等待读写线程退出，防止清理后仍向已删除目录写入。"""
    return await _finish_task(asyncio.create_task(asyncio.to_thread(function, *args, **kwargs)))

# 锁属于整个服务进程，多个 Runtime 或事件循环也不能同时修改 dbt 全局状态。
ENGINE_LOCK = threading.Lock()
LOCK_POLL_SECONDS = 0.01
UTF8 = "utf-8"
NEWLINE = "\n"
NO_LOGGING = "none"
ENGINE_ENVIRONMENT_KEYS = (
    strings.DBT_PROJECT_DIR, strings.DBT_PROFILES_DIR, strings.DBT_TARGET_PATH,
    strings.DBT_PLATFORM_SCHEMA, strings.DBT_TARGET,
    strings.DBT_SEND_ANONYMOUS_USAGE_STATS, "PYTHONUTF8",
)
ENGINE_LOGGERS = (
    "dbt",
    "dbt_common",
    "dbt_metricflow",
    "metricflow",
    "metricflow_semantics",
)


class _EngineLogHandler(logging.Handler):
    """将引擎的普通 Python 日志和异常也送入受限脱敏缓冲区。"""

    def __init__(self, capture: Callable[[EngineLog], None]) -> None:
        super().__init__()
        # 与 dbt 事件共用同一输出边界，不向宿主 root logger 传播原文。
        self.capture = capture

    def emit(self, record: logging.LogRecord) -> None:
        self.capture(EngineLog(
            event_time=datetime.fromtimestamp(record.created, UTC), level=record.levelname.lower(),
            message=self.format(record), event_name=record.name, thread_name=record.threadName or "",
        ))


async def _settle(task: asyncio.Task[T]) -> T:
    # 重复取消不能越过线程退出屏障，避免释放锁或删除仍被使用的工作目录。
    while True:
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            if task.done():
                return task.result()


async def run_serialized(
    invoke: Callable[[], T],
    before_start: Callable[[], Awaitable[None]] | None = None,
) -> T:
    """获得串行槽位后校验租约，返回调用结果；取消也须等线程退出。"""
    # 等待锁时保持可取消，不占用线程池或阻塞服务心跳。
    while not ENGINE_LOCK.acquire(blocking=False):
        await asyncio.sleep(LOCK_POLL_SECONDS)
    try:
        if before_start is not None:
            await before_start()
        task = asyncio.create_task(asyncio.to_thread(invoke))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            try:
                await _settle(task)
            except Exception:
                # 引擎已在执行上下文中记录错误；迟到错误不覆盖调用方取消。
                pass
            raise
    finally:
        ENGINE_LOCK.release()


def create_output(max_output_bytes: int) -> _RedactingTailBuffer:
    """为一次引擎调用创建有界且已登记环境秘密的日志缓冲区。"""
    secrets = [value for name, value in os.environ.items() if name.startswith(SECRET_ENVIRONMENT_PREFIX) and value]
    secrets.extend(PROFILE_SECRETS.get())
    return _RedactingTailBuffer(max_output_bytes, secrets)


@contextmanager
def engine_environment(
    environment: Mapping[str, str], output: _RedactingTailBuffer,
    log_sink: Callable[[EngineLog], None] | None = None,
) -> Iterator[Callable[[EngineLog], None]]:
    """隔离引擎全局状态并提供脱敏日志入口；调用方必须已经持有串行锁。"""
    from dbt.adapters.factory import reset_adapters
    from dbt.flags import get_flags, set_flags
    from dbt_common.events.event_manager import EventManager, IEventManager
    from dbt_common.events.event_manager_client import ctx_set_event_manager, get_event_manager

    original_environment = dict(os.environ)
    original_flags = get_flags()
    original_events = get_event_manager()
    event_lock = threading.Lock()
    secrets = {value for name, value in os.environ.items() if name.startswith(SECRET_ENVIRONMENT_PREFIX) and value}
    secrets.update(PROFILE_SECRETS.get())
    runtime_paths = {
        spelling
        for name in (strings.DBT_PROJECT_DIR, strings.DBT_PROFILES_DIR, strings.DBT_TARGET_PATH)
        if (path := environment.get(name))
        for spelling in (path, path.replace("\\", "/"), path.replace("\\", "\\\\"))
    }
    path_pattern = (
        re.compile("|".join(re.escape(p) for p in sorted(runtime_paths, key=len, reverse=True)))
        if runtime_paths else None
    )
    secret_pattern = (
        re.compile("|".join(re.escape(s) for s in sorted(secrets, key=len, reverse=True)))
        if secrets else None
    )
    sink_failed = False

    def capture_text(entry: EngineLog) -> None:
        nonlocal sink_failed
        with event_lock:
            message = entry.message
            if path_pattern is not None:
                message = path_pattern.sub(RUNTIME_PATH_MARKER, message)
            if secret_pattern is not None:
                message = secret_pattern.sub(REDACTION_MARKER, message)
            safe = replace(entry, message=message)
            output.feed((safe.message + NEWLINE).encode(UTF8))
            if log_sink is not None and not sink_failed:
                try:
                    log_sink(safe)
                except Exception as error:
                    # 日志接收失败不影响引擎结果，也不暴露数据库或异常原文。
                    sink_failed = True
                    logging.getLogger(__name__).warning(LOG_SINK_FAILED, type(error).__name__)

    handler = _EngineLogHandler(capture_text)
    logger_states: list[tuple[logging.Logger, list[logging.Handler], int, bool]] = []

    try:
        # 使用显式工程路径，不修改进程 cwd；只覆盖引擎所需环境项。
        # 服务间凭据只供 HTTP 入口校验，不向工程模板和执行子进程暴露。
        os.environ.pop(DBT_SERVICE_TOKEN, None)
        for name in ENGINE_ENVIRONMENT_KEYS:
            if name in environment:
                os.environ[name] = environment[name]
        os.environ[strings.DBT_LOG_LEVEL] = NO_LOGGING
        os.environ[strings.DBT_LOG_LEVEL_FILE] = NO_LOGGING
        # 仅接管引擎命名空间，保持 HTTP/worker 等宿主日志配置不变。
        for name in ENGINE_LOGGERS:
            logger = logging.getLogger(name)
            logger_states.append((logger, logger.handlers[:], logger.level, logger.propagate))
            logger.handlers = [handler]
            logger.setLevel(logging.INFO)
            logger.propagate = False
        # 上游实际实现满足管理器接口，其 Protocol 的可变属性声明与 property 不一致。
        ctx_set_event_manager(cast(IEventManager, EventManager()))
        reset_adapters()
        yield capture_text
    finally:
        try:
            reset_adapters()
        finally:
            ctx_set_event_manager(original_events)
            set_flags(original_flags)
            for logger, handlers, level, propagate in logger_states:
                logger.handlers = handlers
                logger.setLevel(level)
                logger.propagate = propagate
            handler.close()
            # SDK 也可能读取 dotenv 并追加环境项；退出前恢复调用前的完整环境。
            for name in set(os.environ) - original_environment.keys():
                del os.environ[name]
            os.environ.update(original_environment)

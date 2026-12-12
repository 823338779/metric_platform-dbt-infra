from __future__ import annotations

import hashlib
import logging
import os
import tempfile
from pathlib import Path
from typing import Final, overload

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.models.configuration import (
    DBT_PROFILES_ADAPTER,
    EXECUTION_CREDENTIALS_ADAPTER,
    EXECUTION_INSTANCES_ADAPTER,
    ConfigurationScalar,
    DbtProfiles,
    ExecutionCredential,
    ExecutionInstance,
    ServiceConfiguration,
)

INVALID_LISTEN_ADDRESS: Final[str] = "server host must be nonempty and port must be between 1 and 65535"
INVALID_WORKER_TIMING: Final[str] = "worker concurrency and heartbeat must be positive"
INVALID_LEASE_DURATION: Final[str] = "lease must cover at least three heartbeat intervals"
INVALID_STORAGE_LIMITS: Final[str] = "runtime storage limits must be positive"
INVALID_CONFIGURATION_YAML: Final[str] = "服务配置文件不是有效 YAML"
INVALID_CONFIGURATION_VALUES: Final[str] = "服务配置结构或配置值无效"
AMBIGUOUS_PROFILE_CONFIGURATION: Final[str] = "配置文件不能同时指定 DBT_PROFILES 和 DBT_PROFILES_DIR"

logger = logging.getLogger(__name__)

DEFAULT_PROFILES_DIR = "profiles"
DEFAULT_MAX_OUTPUT_BYTES = 1_048_576
DEFAULT_CONFIG_FILE = Path(__file__).resolve().parents[2] / "config" / "service.yaml"
DBT_SERVICE_TOKEN = "DBT_SERVICE_TOKEN"


def _materialize_profiles(profiles: DbtProfiles, temp_root: Path) -> Path:
    # 保留 Jinja 模板，密码和任务 schema 仍由 dbt 进程从环境读取。
    content = yaml.safe_dump(
        DBT_PROFILES_ADAPTER.dump_python(profiles), allow_unicode=True, sort_keys=True,
    ).encode("utf-8")
    # 内容变化使用新目录，避免管理命令或另一实例改写正在执行任务的连接配置。
    directory = temp_root / DEFAULT_PROFILES_DIR / hashlib.sha256(content).hexdigest()
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / strings.DBT_PROFILES_FILE
    if destination.exists() and destination.read_bytes() == content:
        return directory
    # 同目录临时文件原子替换，防止并发加载时 dbt 读取半写入的 YAML。
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="wb", dir=directory, delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(content)
        temporary.replace(destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return directory


class Settings(BaseModel):
    """Runtime paths and resource limits for one service process."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    profiles_dir: Path
    max_output_bytes: int
    database_url: str | None = Field(default=None, repr=False)
    temp_root: Path = Path("runtime-tmp")
    worker_concurrency: int = 2
    lease_seconds: int = 90
    heartbeat_seconds: int = 15
    toolchain_version: str | None = None
    max_result_bytes: int = 8 * 1024 * 1024
    max_artifact_file_bytes: int = 64 * 1024 * 1024
    max_artifact_bytes: int = 256 * 1024 * 1024
    server_host: str = "0.0.0.0"
    server_port: int = 8000
    service_token: str | None = Field(default=None, repr=False)
    execution_instances: dict[str, ExecutionInstance] = Field(default_factory=dict)
    execution_credentials: dict[str, ExecutionCredential] = Field(default_factory=dict, repr=False)

    @model_validator(mode="after")
    def validate_bounds(self) -> Settings:
        if not self.server_host or not 1 <= self.server_port <= 65535:
            raise ValueError(INVALID_LISTEN_ADDRESS)
        if self.worker_concurrency < 1 or self.heartbeat_seconds <= 0:
            raise ValueError(INVALID_WORKER_TIMING)
        if self.lease_seconds < self.heartbeat_seconds * 3:
            raise ValueError(INVALID_LEASE_DURATION)
        if min(self.max_result_bytes, self.max_artifact_file_bytes, self.max_artifact_bytes) <= 0:
            raise ValueError(INVALID_STORAGE_LIMITS)
        return self

    @classmethod
    def from_file(cls, config_file: Path | None = None) -> Settings:
        """服务和管理命令共享启动文件，环境变量覆盖文件中的配置。"""
        selected = (
            config_file
            if config_file is not None
            else Path(os.getenv(strings.SERVICE_CONFIG_FILE, str(DEFAULT_CONFIG_FILE)))
        )
        return cls.from_environment(config_file=selected)

    @classmethod
    def from_environment(cls, *, config_file: Path | None = None) -> Settings:
        """Build settings from environment, optionally over a YAML configuration file."""
        config = ServiceConfiguration()
        base_dir = Path.cwd()
        if config_file is not None:
            config_file = config_file.resolve()
            base_dir = config_file.parent
            try:
                config = ServiceConfiguration.model_validate(yaml.safe_load(config_file.read_text(encoding="utf-8")))
            except yaml.YAMLError:
                raise ValueError(INVALID_CONFIGURATION_YAML) from None
            except ValidationError:
                raise ValueError(INVALID_CONFIGURATION_VALUES) from None
        profiles = config.DBT_PROFILES
        if profiles is not None and config.DBT_PROFILES_DIR is not None:
            raise ValueError(AMBIGUOUS_PROFILE_CONFIGURATION)

        @overload
        def value(name: str, configured: ConfigurationScalar, default: str) -> str: ...

        @overload
        def value(name: str, configured: ConfigurationScalar, default: None = None) -> str | None: ...

        def value(name: str, configured: ConfigurationScalar, default: str | None = None) -> str | None:
            return os.getenv(name, str(configured) if configured is not None else default)

        def path(name: str, configured: ConfigurationScalar, default: str) -> Path:
            selected = Path(value(name, configured, default))
            return (selected if name in os.environ else base_dir / selected).resolve()

        instances = (
            EXECUTION_INSTANCES_ADAPTER.validate_json(os.environ[strings.EXECUTION_INSTANCES])
            if strings.EXECUTION_INSTANCES in os.environ
            else config.EXECUTION_INSTANCES
        )
        credentials = (
            EXECUTION_CREDENTIALS_ADAPTER.validate_json(os.environ[strings.EXECUTION_CREDENTIALS])
            if strings.EXECUTION_CREDENTIALS in os.environ
            else config.EXECUTION_CREDENTIALS
        )
        settings = cls(
            service_token=os.getenv(DBT_SERVICE_TOKEN),
            execution_instances=instances,
            execution_credentials=credentials,
            profiles_dir=path(strings.DBT_PROFILES_DIR, config.DBT_PROFILES_DIR, DEFAULT_PROFILES_DIR),
            max_output_bytes=int(
                value(strings.MAX_OUTPUT_BYTES, config.MAX_OUTPUT_BYTES, str(DEFAULT_MAX_OUTPUT_BYTES)),
            ),
            database_url=value(strings.SERVICE_DATABASE_URL, config.SERVICE_DATABASE_URL) or None,
            temp_root=path(strings.SERVICE_TEMP_ROOT, config.SERVICE_TEMP_ROOT, "runtime-tmp"),
            worker_concurrency=int(value(strings.WORKER_CONCURRENCY, config.WORKER_CONCURRENCY, "2")),
            lease_seconds=int(value(strings.JOB_LEASE_SECONDS, config.JOB_LEASE_SECONDS, "90")),
            heartbeat_seconds=int(value(strings.JOB_HEARTBEAT_SECONDS, config.JOB_HEARTBEAT_SECONDS, "15")),
            toolchain_version=value(strings.SERVICE_TOOLCHAIN_VERSION, config.SERVICE_TOOLCHAIN_VERSION) or None,
            max_result_bytes=int(value(strings.MAX_RESULT_BYTES, config.MAX_RESULT_BYTES, str(8 * 1024 * 1024))),
            max_artifact_file_bytes=int(
                value(strings.MAX_ARTIFACT_FILE_BYTES, config.MAX_ARTIFACT_FILE_BYTES, str(64 * 1024 * 1024)),
            ),
            max_artifact_bytes=int(
                value(strings.MAX_ARTIFACT_BYTES, config.MAX_ARTIFACT_BYTES, str(256 * 1024 * 1024)),
            ),
            server_host=value(strings.SERVICE_HOST, config.SERVICE_HOST, "0.0.0.0"),
            server_port=int(value(strings.SERVICE_PORT, config.SERVICE_PORT, "8000")),
        )
        if profiles is not None and strings.DBT_PROFILES_DIR not in os.environ:
            settings = settings.model_copy(update={"profiles_dir": _materialize_profiles(profiles, settings.temp_root)})
        return settings

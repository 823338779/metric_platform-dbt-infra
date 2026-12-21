from __future__ import annotations

import gzip
import hashlib
import io
import mimetypes
import os
import stat
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final
from uuid import uuid4

import yaml
from pydantic import Field
from sqlalchemy import delete, exists, func, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.models.native import ROOT_PROJECT_FILES, NativePackages, NativeProject
from dbt_metricflow_service.storage.entities import (
    ArtifactFile,
    ArtifactSet,
    Build,
    RuntimeAttempt,
)
from dbt_metricflow_service.storage.postgres import Database
from dbt_metricflow_service.storage.records import ArtifactMetadata

ARTIFACT_CHANGED_MESSAGE: Final = "artifact file changed during capture"
ARTIFACT_CHECKSUM_MESSAGE: Final = "artifact checksum or size mismatch"
ARTIFACT_EXCLUDED_LINK_MESSAGE: Final = "artifact symlink refers to an excluded file"
ARTIFACT_FILE_LIMIT_MESSAGE: Final = "artifact file size limit exceeded"
ARTIFACT_LINK_CYCLE_MESSAGE: Final = "artifact directory contains a symlink cycle"
ARTIFACT_LINK_ESCAPE_MESSAGE: Final = "artifact symlink escapes the allowed input root"
ARTIFACT_PARENT_CONFLICT_MESSAGE: Final = "artifact file conflicts with a parent directory"
ARTIFACT_SET_DIGEST_MESSAGE: Final = "artifact set digest mismatch"
ARTIFACT_SET_LIMIT_MESSAGE: Final = "artifact size limit exceeded"
ARTIFACT_SET_SIZE_MESSAGE: Final = "artifact set size or file count mismatch"
ARTIFACT_STORED_SIZE_MESSAGE: Final = "artifact stored size mismatch"
INVALID_ARTIFACT_INPUT_MESSAGE: Final = "artifact input must be an ordinary file"
INVALID_ARTIFACT_LIMITS_MESSAGE: Final = "artifact limits must be positive"
INVALID_ARTIFACT_SOURCE_MESSAGE: Final = "artifact source must be a regular directory"
INVALID_DEPENDENCY_MESSAGE: Final = "invalid dependency declaration"
LINKED_ARTIFACT_DESTINATION_MESSAGE: Final = "artifact destination cannot contain links"
LINKED_PROJECT_CONFIG_MESSAGE: Final = "dbt project configuration cannot be linked"
MISSING_ARTIFACT_FILE_MESSAGE: Final = "artifact file does not exist"
NONEMPTY_ARTIFACT_DESTINATION_MESSAGE: Final = "artifact destination must be an empty directory"
RELATIVE_ARTIFACT_PATH_MESSAGE: Final = "artifact path must be a relative POSIX path"
UNSAFE_ARTIFACT_PATH_MESSAGE: Final = "artifact path contains unsafe segments"
UNSEALABLE_ARTIFACT_SET_MESSAGE: Final = "artifact set cannot be sealed"
UNSEALED_ARTIFACT_FILE_MESSAGE: Final = "only strings.SEALED artifact files can be read"
UNSEALED_ARTIFACT_SET_MESSAGE: Final = "only strings.SEALED artifact sets can be materialized"
UNSUPPORTED_ARTIFACT_CODEC_MESSAGE: Final = "artifact codec is unsupported"
UNSUPPORTED_ARTIFACT_KIND_MESSAGE: Final = "artifact kind is unsupported"

# 快照边界限定数据库占用，以及还原时单文件解压的最大内存。
MAX_FILE_BYTES = 64 * 1024 * 1024
MAX_SET_BYTES = 256 * 1024 * 1024
EXECUTION = strings.EXECUTION
RAW = "raw"
GZIP = "gzip"
UTF8 = "utf-8"
DEFAULT_MEDIA_TYPE = "application/octet-stream"
ROOT_FILES = ROOT_PROJECT_FILES
EXCLUDED_PARTS = frozenset(
    {
        ".git",
        ".venv",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        "logs",
        strings.DBT_PROFILES_FILE,
        "partial_parse.msgpack",
        "request.json",
        "project-path.json",
        ".env",
    }
)
# 执行快照只从输出目录显式选取这几种文件，编译目录和运行日志不在清单内。
TARGET_FILES = frozenset({
    "manifest.json", "semantic_manifest.json", "catalog.json",
})
LIVE_ATTEMPT_STATES = (strings.EXECUTING, strings.EXPIRED_UNCONFIRMED)


class ArtifactProject(NativeProject):
    """dbt projection with the artifact capture defaults kept explicit."""

    docs_paths: list[str] = Field(default_factory=list, alias="docs-paths")
    asset_paths: list[str] = Field(default_factory=list, alias="asset-paths")
    target_path: str = Field(default=strings.TARGET_DIRECTORY, alias="target-path")


def _is_link(path: Path) -> bool:
    is_symlink = path.is_symlink()
    if is_symlink or os.name != "nt":
        return is_symlink
    is_junction = getattr(os.path, "isjunction", None)
    if is_junction is not None:
        return bool(is_junction(path))
    try:
        return bool(path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT)
    except (AttributeError, FileNotFoundError):
        return False


def _relative(value: str) -> PurePosixPath:
    """所有平台使用同一套严格相对路径，拒绝规范化会隐藏的穿越。"""
    if (not value or "\\" in value or ":" in value or "\x00" in value
            or PureWindowsPath(value).drive or value.startswith("/")):
        raise ValueError(RELATIVE_ARTIFACT_PATH_MESSAGE)
    if any(part in {"", ".", ".."} for part in value.split("/")):
        raise ValueError(UNSAFE_ARTIFACT_PATH_MESSAGE)
    return PurePosixPath(value)


def _check_paths(paths: list[str]) -> None:
    # 校验路径合法性与父文件冲突，防止还原时文件覆盖目录。
    seen: set[str] = set()
    for value in paths:
        normalized = _relative(value).as_posix()
        if normalized in seen:
            raise ValueError(ARTIFACT_PARENT_CONFLICT_MESSAGE)
        seen.add(normalized)
    for value in seen:
        if any(parent.as_posix() in seen for parent in PurePosixPath(value).parents):
            raise ValueError(ARTIFACT_PARENT_CONFLICT_MESSAGE)


@dataclass(slots=True)
class _CaptureFile:
    relative_path: str
    path: Path
    raw_size: int
    raw_sha256: str
    executable: bool


def _digest(files: Sequence[_CaptureFile | ArtifactFile]) -> str:
    digest = hashlib.sha256()
    # 按相对路径排序后计算集合摘要，校验时不依赖数据库返回文件的顺序。
    for item in sorted(files, key=lambda item: item.relative_path):
        for value in (item.relative_path, item.raw_sha256, str(item.raw_size)):
            digest.update(value.encode(UTF8))
            digest.update(b"\0")
    return digest.hexdigest()


def _files(directory: Path, kind: str, max_file_bytes: int) -> list[tuple[str, Path]]:
    # 项目目录作为唯一允许根；配置不能引入根目录以外的输入。
    root = directory.resolve(strict=True)
    if _is_link(directory) or not root.is_dir():
        raise ValueError(INVALID_ARTIFACT_SOURCE_MESSAGE)
    config_path = root / strings.DBT_PROJECT_FILE
    if _is_link(config_path):
        raise ValueError(LINKED_PROJECT_CONFIG_MESSAGE)
    if config_path.stat().st_size > max_file_bytes:
        raise ValueError(ARTIFACT_FILE_LIMIT_MESSAGE)
    # 从 dbt_project.yml 读取扫描范围，采集时仍保留包含扩展字段的原文件。
    config = ArtifactProject.model_validate(yaml.safe_load(config_path.read_bytes()))
    # 从工程根目录的配置清单开始，再加入资源目录和项目依赖。
    inputs = set(ROOT_FILES)
    # 与 Git 读取一致，把工程内本地依赖也纳入可重启源码快照。
    for filename in ("packages.yml", "dependencies.yml"):
        dependency_file = root / filename
        if dependency_file.is_file():
            if dependency_file.stat().st_size > max_file_bytes or _is_link(dependency_file):
                raise ValueError(INVALID_DEPENDENCY_MESSAGE)
            dependencies = NativePackages.model_validate(yaml.safe_load(dependency_file.read_bytes()) or {})
            for package in dependencies.packages:
                if package.local is not None:
                    inputs.add(_relative(package.local).as_posix())
    # SOURCE 和 EXECUTION 都采集工程文件，因此同一模型可以出现在两个集合中。
    inputs.update(_relative(path).as_posix() for path in config.resource_paths())
    # 使用工程配置中的输出目录，区分原始输入与 dbt 生成的文件。
    target = _relative(config.target_path).as_posix()
    packages = _relative(config.packages_install_path).as_posix()
    log_path = _relative(config.log_path).as_posix()
    inputs.add(packages)
    # 执行完成后再额外采集存在的目标文件，内存中的 Manifest 会在 capture 中覆盖同名条目。
    if kind == EXECUTION:
        inputs.update(f"{target}/{name}" for name in TARGET_FILES)
    result: dict[str, Path] = {}

    def visit(path: Path, ancestry: frozenset[Path]) -> None:
        # 统一用正斜杠记录工程相对路径，使不同平台的读取方可以使用相同的键。
        relative = path.relative_to(root).as_posix()
        parts = _relative(relative).parts
        # 过滤 .git、profiles.yml、.env 等目录或文件，避免把本地配置带入快照。
        if any(part.casefold() in EXCLUDED_PARTS for part in parts):
            return
        if relative == log_path or relative.startswith(log_path + "/"):
            return
        # 源码快照排除整个输出目录，防止上次构建生成的文件混入本次输入。
        if kind == strings.SOURCE and (relative == target or relative.startswith(target + "/")):
            return
        # 检查链接解析后的真实路径，防止通过工程内的链接读取目录外的文件。
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise ValueError(ARTIFACT_LINK_ESCAPE_MESSAGE)
        resolved_relative = resolved.relative_to(root).as_posix()
        if (any(part.casefold() in EXCLUDED_PARTS for part in resolved.relative_to(root).parts)
                or resolved_relative == log_path or resolved_relative.startswith(log_path + "/")
                or (kind == strings.SOURCE
                    and (resolved_relative == target or resolved_relative.startswith(target + "/")))):
            raise ValueError(ARTIFACT_EXCLUDED_LINK_MESSAGE)
        if resolved in ancestry:
            raise ValueError(ARTIFACT_LINK_CYCLE_MESSAGE)
        # 递归收集资源目录下的文件，保留 SQL、YAML、CSV 等文件各自的相对路径。
        if path.is_dir():
            for child in sorted(path.iterdir()):
                visit(child, ancestry | {resolved})
        elif path.is_file() and stat.S_ISREG(path.stat().st_mode):
            result[relative] = path
        else:
            raise ValueError(INVALID_ARTIFACT_INPUT_MESSAGE)

    for relative in sorted(inputs):
        candidate = root.joinpath(*_relative(relative).parts)
        # 工程配置可以声明尚未创建的目录，只访问磁盘上实际存在的条目或链接。
        if candidate.exists() or candidate.is_symlink():
            visit(candidate, frozenset({root}))
    _check_paths(list(result))
    return sorted(result.items())


def _decode(row: ArtifactFile, max_file_bytes: int) -> bytes:
    # 限制解压输出，且逐文件核对长度和原始摘要，拒绝损坏与解压炸弹。
    size = row.raw_size
    if size < 0 or size > max_file_bytes or row.stored_size > max_file_bytes:
        raise ValueError(ARTIFACT_FILE_LIMIT_MESSAGE)
    content = bytes(row.content)
    if len(content) != row.stored_size:
        raise ValueError(ARTIFACT_STORED_SIZE_MESSAGE)
    # 根据文件记录中的 codec 判断是否需要解压，raw 文件直接使用原始字节。
    if row.codec == GZIP:
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as stream:
            content = stream.read(max_file_bytes + 1)
    elif row.codec != RAW:
        raise ValueError(UNSUPPORTED_ARTIFACT_CODEC_MESSAGE)
    # 按未压缩的长度和摘要核验内容，读取单个文件和还原整个工程都走这一步。
    if len(content) != size or hashlib.sha256(content).hexdigest() != row.raw_sha256:
        raise ValueError(ARTIFACT_CHECKSUM_MESSAGE)
    return content


class ArtifactFormatMismatch(ValueError):
    """集合未使用调用方要求的受信产物格式。"""


class ArtifactStore:
    def __init__(self, database: Database, *, max_file_bytes: int = MAX_FILE_BYTES,
                 max_set_bytes: int = MAX_SET_BYTES) -> None:
        # 数据库为唯一持久事实来源，本地路径不会保存为集合定位符。
        self.database = database
        # 同时约束导入与还原；配置仅能收紧格式的硬上限。
        self.max_file_bytes = min(max_file_bytes, MAX_FILE_BYTES)
        self.max_set_bytes = min(max_set_bytes, MAX_SET_BYTES)
        if self.max_file_bytes <= 0 or self.max_set_bytes <= 0:
            raise ValueError(INVALID_ARTIFACT_LIMITS_MESSAGE)

    def capture(self, project_id: str, directory: Path, *, producer_attempt_id: str | None = None,
                kind: str = strings.SOURCE, metadata: ArtifactMetadata | None = None,
                memory_files: dict[str, bytes] | None = None) -> str:
        if kind not in {strings.SOURCE, EXECUTION}:
            raise ValueError(UNSUPPORTED_ARTIFACT_KIND_MESSAGE)
        # SOURCE 完全取自磁盘，只有 EXECUTION 接受 SDK 或服务在内存中生成的文件。
        if memory_files and kind != EXECUTION:
            raise ValueError(UNSUPPORTED_ARTIFACT_KIND_MESSAGE)
        metadata = metadata or ArtifactMetadata()
        files: list[_CaptureFile] = []
        total = 0
        # 先收集路径并检查容量，写入时再逐个读取文件，整个集合在同一个事务中保存。
        paths = dict(_files(Path(directory), kind, self.max_file_bytes))
        memory_files = memory_files or {}
        # 将内存文件按工程相对路径合并到清单，同一路径只会写入一行。
        for relative in memory_files:
            paths[relative] = Path(directory).joinpath(*_relative(relative).parts)
        _check_paths(list(paths))
        for relative, path in sorted(paths.items()):
            # 内存文件即使在磁盘上没有对应文件，也可以直接按字节长度检查大小。
            from_memory = relative in memory_files
            size = len(memory_files[relative]) if from_memory else path.stat().st_size
            # 按原始大小累计整个集合的容量，压缩不会放宽限额。
            total += size
            if size > self.max_file_bytes or total > self.max_set_bytes:
                raise ValueError(ARTIFACT_SET_LIMIT_MESSAGE)
            files.append(_CaptureFile(
                relative_path=relative, path=path, raw_size=size, raw_sha256="",
                executable=False if from_memory else bool(path.stat().st_mode & stat.S_IXUSR),
            ))
        # 每次采集分配独立的 set_id，同一路径在不同构建或不同集合中分别保存。
        set_id = str(uuid4())
        with self.database.session() as session:
            # 先在 runtime_artifact_set 中记录集合的来源和用途，初始状态为 STAGING。
            artifact_set = ArtifactSet(
                set_id=set_id,
                project_id=project_id,
                producer_attempt_id=producer_attempt_id,
                kind=kind,
                state=strings.STAGING,
                # 构建输出在这里记录对应的 SOURCE 集合 ID，便于发布时核对输入。
                source_set_id=metadata.source_set_id,
                source_commit_sha=metadata.source_commit_sha,
                project_digest=metadata.project_digest,
                toolchain_version=metadata.toolchain_version,
                format_version=metadata.format_version,
                content_digest="",
                file_count=len(files),
                raw_bytes=total,
            )
            session.add(artifact_set)
            # 文件行通过 set_id 引用集合，先把父记录写入当前事务，等整批采集结束才提交。
            session.flush()
            for item in files:
                # Manifest 和字段清单优先使用本次执行提供的内存内容，忽略磁盘同名文件。
                if item.relative_path in memory_files:
                    content = memory_files[item.relative_path]
                else:
                    # 模型 SQL 等工程文件按二进制读取，保留原始注释、Jinja、空白和换行。
                    with item.path.open("rb") as stream:
                        # 在大小上限之外再读一个字节，以便发现预检后变得超限的文件。
                        content = stream.read(self.max_file_bytes + 1)
                # 预先记录的长度与实际读到的长度不一致时，放弃整次采集。
                if len(content) != item.raw_size:
                    raise ValueError(ARTIFACT_CHANGED_MESSAGE)
                # 摘要基于原始内容计算，后续即使采用 gzip 也可验证解压后的字节。
                item.raw_sha256 = hashlib.sha256(content).hexdigest()
                # 磁盘文件按 raw 保存，只有内存文件会尝试压缩。
                stored_content, codec = content, RAW
                if item.relative_path in memory_files:
                    compressed = gzip.compress(content, compresslevel=6, mtime=0)
                    # 小文件可能因 gzip 头部变大；只保留确实节省空间的压缩结果。
                    if len(compressed) < len(content):
                        stored_content, codec = compressed, GZIP
                # 每个文件对应一条 runtime_artifact_file 记录，主键由集合 ID 和相对路径组成。
                session.add(ArtifactFile(
                    set_id=set_id, relative_path=item.relative_path, content=stored_content, codec=codec,
                    raw_sha256=item.raw_sha256, raw_size=len(content), stored_size=len(stored_content),
                    media_type=mimetypes.guess_type(item.relative_path)[0] or DEFAULT_MEDIA_TYPE,
                    executable=item.executable,
                ))
                # 逐个刷新文件行，避免 Session 同时持有整批待写入的二进制内容。
                session.flush()
            # 所有文件的原始摘要齐备后，才能计算整个集合的摘要。
            artifact_set.content_digest = _digest(files)
            # 封存时会重新查询集合，先将计算出的摘要同步到当前事务。
            session.flush()
            # 构建时 SOURCE 直接封存，带 producer_attempt_id 的 EXECUTION 留给 JobStore.finish 封存。
            if producer_attempt_id is None:
                self.seal(set_id, session)
        # 返回集合 ID，调用方用它关联构建的 input_set_id 或 output_set_id。
        return set_id

    def seal(self, set_id: str, session: Session) -> None:
        # 调用方负责租约校验；同一事务锁定集合并核对完整内容后才能发布。
        row = session.get(ArtifactSet, set_id, with_for_update=True, populate_existing=True)
        if row is None or row.state not in {strings.STAGING, strings.SEALED}:
            raise ValueError(UNSEALABLE_ARTIFACT_SET_MESSAGE)
        # 从数据库读回集合内的全部文件，包括来自磁盘和内存的内容。
        files = list(session.scalars(
            select(ArtifactFile).where(ArtifactFile.set_id == set_id).order_by(ArtifactFile.relative_path)))
        # 只有路径、大小、文件数和摘要通过校验，集合才能变为可读的 SEALED 状态。
        self._validate(row, files)
        if row.state == strings.STAGING:
            session.execute(update(ArtifactSet).where(ArtifactSet.set_id == set_id)
                               .values(state=strings.SEALED, sealed_at=func.clock_timestamp()))

    def _validate(self, metadata: ArtifactSet, files: list[ArtifactFile]) -> None:
        # 再次检查库中的相对路径，避免还原时两个文件占用同一路径或文件与目录冲突。
        _check_paths([row.relative_path for row in files])
        # 文件数和原始总字节数都应与采集时写入的集合记录一致。
        total = sum(row.raw_size for row in files)
        if total > self.max_set_bytes or total != metadata.raw_bytes or len(files) != metadata.file_count:
            raise ValueError(ARTIFACT_SET_SIZE_MESSAGE)
        # 集合摘要校验路径与文件摘要的对应关系，逐个解码再核对实际内容。
        if _digest(files) != metadata.content_digest:
            raise ValueError(ARTIFACT_SET_DIGEST_MESSAGE)
        for row in files:
            _decode(row, self.max_file_bytes)

    def read_file(self, set_id: str, relative_path: str, *, required_format: str | None = None) -> bytes:
        # 仅读取指定文件即可进行 API 前置校验，不必还原整个项目目录。
        relative_path = _relative(relative_path).as_posix()
        with self.database.session() as session:
            # 读取期间持有集合行的共享锁，避免校验和取文件之间集合被清理。
            metadata = session.get(ArtifactSet, set_id, with_for_update={"read": True})
            if metadata is None or metadata.state != strings.SEALED:
                raise ValueError(UNSEALED_ARTIFACT_FILE_MESSAGE)
            # 先核对数据库记录里的格式，再读取仅该版本才可信的文件。
            if required_format is not None and metadata.format_version != required_format:
                raise ArtifactFormatMismatch()
            # 按复合主键精确定位文件，例如通过 input_set_id 和 models/orders.sql 读取模型原文。
            row = session.get(ArtifactFile, (set_id, relative_path))
            if row is None:
                raise ValueError(MISSING_ARTIFACT_FILE_MESSAGE)
            # 返回校验后的原始字节，由调用方决定是否按文本解码。
            return _decode(row, self.max_file_bytes)

    def materialize(self, set_id: str, destination: Path) -> None:
        # 目标只能是空的普通目录，所有上级路径也不得借链接跳转。
        destination = Path(destination)
        if any(_is_link(path) for path in (destination, *destination.parents)):
            raise ValueError(LINKED_ARTIFACT_DESTINATION_MESSAGE)
        # 只在空目录中还原，避免上次运行遗留的文件影响 dbt 解析。
        if destination.exists() and (not destination.is_dir() or any(destination.iterdir())):
            raise ValueError(NONEMPTY_ARTIFACT_DESTINATION_MESSAGE)
        with self.database.session() as session:
            metadata = session.get(ArtifactSet, set_id, with_for_update={"read": True})
            # 构建执行时传入 input_set_id，只有封存完成的集合才能还原到磁盘。
            if metadata is None or metadata.state != strings.SEALED:
                raise ValueError(UNSEALED_ARTIFACT_SET_MESSAGE)
            files = list(session.scalars(
                select(ArtifactFile).where(ArtifactFile.set_id == set_id).order_by(ArtifactFile.relative_path)))
            # 先校验完整快照，再创建文件，避免把缺失或损坏的输入交给 dbt。
            self._validate(metadata, files)
            destination.mkdir(parents=True, exist_ok=True)
            for row in files:
                # 按保存的相对路径重建工程目录结构，使 dbt_project.yml 中的路径仍然有效。
                target = destination.joinpath(*_relative(row.relative_path).parts)
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("xb") as stream:
                    # 以二进制方式写回解压后的原始内容，避免平台自动转换换行符。
                    stream.write(_decode(row, self.max_file_bytes))
                # 还原采集时记录的可执行权限。
                if row.executable:
                    target.chmod(target.stat().st_mode | stat.S_IXUSR)

    def delete_unreferenced(self, set_id: str) -> bool:
        # 引用外键与集合行锁共同阻止 GC 删除正在发布或仍被任务引用的版本。
        try:
            with self.database.session() as session:
                return self.delete_in_transaction(session, set_id)
        except IntegrityError as error:
            if error.orig.pgcode == "23503":
                return False
            raise

    @staticmethod
    def delete_in_transaction(session: Session, set_id: str) -> bool:
        # 同一事务持有集合锁并检查所有引用，调用方决定提交边界。
        if session.get(ArtifactSet, set_id, with_for_update=True) is None:
            return False
        referenced = or_(
            exists().where(or_(Build.input_set_id == set_id, Build.output_set_id == set_id)),
            exists().where(ArtifactSet.source_set_id == set_id),
            exists().where(RuntimeAttempt.attempt_id == ArtifactSet.producer_attempt_id,
                           ArtifactSet.set_id == set_id, RuntimeAttempt.state.in_(LIVE_ATTEMPT_STATES)),
        )
        if session.scalar(select(referenced)):
            return False
        session.execute(update(ArtifactSet).where(ArtifactSet.set_id == set_id).values(state=strings.DELETING))
        session.execute(delete(ArtifactFile).where(ArtifactFile.set_id == set_id))
        session.execute(delete(ArtifactSet).where(ArtifactSet.set_id == set_id))
        return True

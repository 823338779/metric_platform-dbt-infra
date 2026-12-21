"""受控 Git 源码读取与只读分支/祖先核对；不创建分支或合并代码。"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path
from subprocess import CalledProcessError

import yaml

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.models.contracts import SHA_REGEX, JsonObject
from dbt_metricflow_service.models.native import ROOT_PROJECT_FILES, NativePackages, NativeProject

PROJECT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}\Z")
GIT_OPTIONS = (
    "-c", "protocol.ext.allow=never",
    "-c", "core.hooksPath=/dev/null",
    "-c", "core.fsmonitor=false",
)
MAX_TREE_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class ProjectBinding:
    """服务配置拥有的 Git 和 profile 绑定。"""

    project_id: str
    remote: str
    project_subdir: str
    profile_binding_id: str
    schema_name: str | None = None


def binding_digest(binding: JsonObject) -> str:
    return hashlib.sha256(json.dumps(binding, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _git(directory: Path, *args: str, limit: int = MAX_TREE_BYTES) -> bytes:
    command = ["git", *GIT_OPTIONS, "-C", str(directory), *args]
    environment = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    try:
        # 保留 Git 的标准输出字节，读取 blob 时避免文本解码或换行转换改变文件内容。
        process = subprocess.run(command, capture_output=True, timeout=60, env=environment, check=True)
    except (OSError, subprocess.SubprocessError) as error:
        raise ValueError("Git 固定版本读取失败") from error
    if len(process.stdout) > limit:
        raise ValueError("Git 输出超限")
    return process.stdout


def _prefix(value: str) -> str:
    if not value or value.isspace() or value.startswith("/") or value.endswith("/") or "\\" in value or ":" in value:
        raise ValueError("dbt 项目路径无效")
    if value == ".":
        return ""
    if any(part in {"", ".", ".."} for part in value.split("/")):
        raise ValueError("dbt 项目路径无效")
    return f"{value}/"


def remote_head(repository: str, branch_name: str, temp_root: Path) -> str | None:
    """成功读取但 ref 不存在返回 None；网络失败保持异常，不能当删除。"""
    temp_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="head-", dir=temp_root) as directory:
        # 先用 ls-remote 查询指定分支的提交号，这一步只取引用信息。
        raw = _git(Path(directory), "ls-remote", "--heads", "--", repository, "refs/heads/" + branch_name)
    rows = [line.split() for line in raw.decode().splitlines() if line]
    exact = [parts[0] for parts in rows if len(parts) == 2 and parts[1] == "refs/heads/" + branch_name]
    if not exact:
        return None
    if len(exact) != 1 or not SHA_REGEX.fullmatch(exact[0]):
        raise ValueError("invalid remote branch response")
    return exact[0]


def is_ancestor(repository: str, ancestor: str, descendant: str, temp_root: Path) -> bool:
    """读取两份固定提交的共同祖先，不将分支可变名称作为输入。"""
    if not SHA_REGEX.fullmatch(ancestor) or not SHA_REGEX.fullmatch(descendant):
        raise ValueError("full commit SHA is required")
    temp_root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="ancestry-", dir=temp_root) as directory:
        root = Path(directory)
        _git(root, "init", "--bare")
        _git(root, "fetch", "--no-tags", "--", repository, ancestor, descendant)
        try:
            bases = _git(root, "merge-base", ancestor, descendant).decode().splitlines()
        except ValueError as error:
            # merge-base 的 1 明确表示无共同祖先，不等于网络观察失败。
            if isinstance(error.__cause__, CalledProcessError) and error.__cause__.returncode == 1:
                return False
            raise
        return ancestor in bases


def resolve_revision(binding: ProjectBinding, commit_sha: str, expected_digest: str, work_root: Path) -> Path:
    """从受控 remote 读取固定 Git 树，核对摘要后安全写入任务目录。"""
    if not SHA_REGEX.fullmatch(commit_sha) or not DIGEST_PATTERN.fullmatch(expected_digest):
        raise ValueError("固定版本或项目摘要无效")
    return _resolve_revision(binding, commit_sha, expected_digest, work_root)[0]


def resolve_commit(binding: ProjectBinding, commit_sha: str, work_root: Path) -> tuple[Path, str]:
    """读取受控 remote 的精确提交并计算源码摘要。"""
    if not SHA_REGEX.fullmatch(commit_sha):
        raise ValueError("固定版本无效")
    # 首次准备源码时还没有预期摘要，本次计算的摘要将随源码集合关联到构建记录。
    return _resolve_revision(binding, commit_sha, None, work_root)


def _resolve_revision(
    binding: ProjectBinding, commit_sha: str, expected_digest: str | None, work_root: Path,
) -> tuple[Path, str]:
    # 将仓库内的工程目录转成路径前缀，仓库根目录对应空前缀。
    prefix = _prefix(binding.project_subdir)
    if not binding.remote or not binding.project_id or not binding.profile_binding_id:
        raise ValueError("平台项目绑定无效")
    root = work_root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    # 临时裸仓库只用于读取 Git 对象，离开此作用域就会清理。
    with tempfile.TemporaryDirectory(prefix="git-", dir=root) as cache_name:
        cache = Path(cache_name)
        # 裸仓库没有工作树，后面按 dbt 工程配置挑选需要导出的文件。
        _git(cache, "init", "--bare")
        # 按构建已固定的 SHA 拉取提交，避免再次解析可能已变化的分支。
        _git(cache, "fetch", "--no-tags", "--", binding.remote, commit_sha)
        # 读取本次 fetch 得到的提交号，再和请求的 SHA 逐字比较。
        fetched = _git(cache, "rev-parse", "--verify", "FETCH_HEAD").decode().strip()
        if not SHA_REGEX.fullmatch(fetched):
            raise ValueError("Git 版本无效")
        if fetched != commit_sha:
            raise ValueError("Git did not return the requested commit")
        # 递归列出该提交下的文件，-z 用空字节分隔条目，文件名中的空格和换行会保留。
        raw = _git(cache, "ls-tree", "-r", "-z", commit_sha, "--", prefix[:-1] if prefix else ".")
        # 用工程相对路径索引文件模式和 blob ID，此时还没有把文件内容写到磁盘。
        entries: dict[str, tuple[str, str]] = {}
        for item in raw.split(b"\0"):
            if not item:
                continue
            try:
                metadata, raw_path = item.decode("utf-8").split("\t", 1)
                mode, kind, blob = metadata.split(" ")
            except ValueError as error:
                raise ValueError("dbt 项目输入无效") from error
            # 只接收普通文件和可执行文件，拒绝符号链接、子模块等条目。
            if kind != "blob" or mode not in {"100644", "100755"} or not SHA_REGEX.fullmatch(blob):
                raise ValueError("dbt 项目输入无效")
            if prefix and not raw_path.startswith(prefix):
                continue
            # 去掉仓库内的工程前缀，使路径与 dbt 的 original_file_path 对应。
            relative = raw_path[len(prefix):]
            if any(part in {"", ".", ".."} for part in relative.split("/")):
                raise ValueError("dbt 项目输入无效")
            entries[relative] = (mode, blob)
        if strings.DBT_PROJECT_FILE not in entries:
            raise ValueError("dbt_project.yml 缺失")
        # 先从 Git 对象库读取 dbt_project.yml，确定模型、宏、测试等资源目录。
        project_yaml = NativeProject.model_validate(
            yaml.safe_load(_git(cache, "cat-file", "-p", entries[strings.DBT_PROJECT_FILE][1]))
        )
        # 遵循项目自定义的 model-paths 等配置，避免只采集默认的 models 目录。
        folders = [_prefix(value) for value in project_yaml.resource_paths()]
        # 单次 build 不安装依赖；工程中已提交的安装目录必须随固定源码还原。
        folders.append(_prefix(project_yaml.packages_install_path))
        # 本地依赖同属固定 Git 工程，允许受控根内路径，不能静默漏掉非模型目录。
        for filename in ("packages.yml", "dependencies.yml"):
            if filename not in entries:
                continue
            dependencies = NativePackages.model_validate(
                yaml.safe_load(_git(cache, "cat-file", "-p", entries[filename][1])) or {}
            )
            for package in dependencies.packages:
                if package.local is not None:
                    folders.append(_prefix(package.local))
        # 保留工程根配置文件以及资源和依赖目录下的文件，排除仓库中其余内容。
        entries = {path: item for path, item in entries.items()
                   if path in ROOT_PROJECT_FILES or any(path.startswith(folder) for folder in folders)}
        digest = hashlib.sha256()
        # 按固定顺序对路径、文件模式和 blob ID 求摘要，用于核对构建输入和输出的来源。
        for relative, (mode, blob) in sorted(entries.items()):
            digest.update(relative.encode("utf-8") + b"\0" + f"{mode} {blob}".encode("utf-8") + b"\0")
        if expected_digest is not None and digest.hexdigest() != expected_digest:
            raise ValueError("dbt 项目摘要不匹配")
        # Git 允许跨平台不安全的路径；在任何落盘之前执行 artifact 相同边界检查。
        from ..storage.artifacts import _check_paths

        _check_paths(list(entries))
        # 导出目录独立于临时裸仓库，保留到 BuildExecutor 完成 SOURCE 采集。
        destination = Path(tempfile.mkdtemp(prefix="run-", dir=root))
        try:
            for relative, (mode, blob) in entries.items():
                # 复用工程相对路径，以便后续在 runtime_artifact_file 中按同一路径检索。
                target = destination.joinpath(*relative.split("/"))
                target.parent.mkdir(parents=True, exist_ok=True)
                # 以二进制方式独占创建文件，保留 Git 中的编码、空白和原始换行。
                with target.open("xb") as stream:
                    # cat-file 直接返回该 blob 的字节，模型中的 Jinja 表达式此时尚未渲染。
                    stream.write(_git(cache, "cat-file", "-p", blob))
                # Git 将可执行位记录在文件模式中，导出时单独恢复。
                if mode == "100755":
                    target.chmod(0o755)
            return destination, digest.hexdigest()
        except Exception:
            # 导出中途失败时调用方尚未拿到目录路径，由这里清理已写出的文件。
            shutil.rmtree(destination)
            raise

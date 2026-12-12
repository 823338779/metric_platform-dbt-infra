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
    return _resolve_revision(binding, commit_sha, None, work_root)


def _resolve_revision(
    binding: ProjectBinding, commit_sha: str, expected_digest: str | None, work_root: Path,
) -> tuple[Path, str]:
    prefix = _prefix(binding.project_subdir)
    if not binding.remote or not binding.project_id or not binding.profile_binding_id:
        raise ValueError("平台项目绑定无效")
    root = work_root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="git-", dir=root) as cache_name:
        cache = Path(cache_name)
        _git(cache, "init", "--bare")
        _git(cache, "fetch", "--no-tags", "--", binding.remote, commit_sha)
        fetched = _git(cache, "rev-parse", "--verify", "FETCH_HEAD").decode().strip()
        if not SHA_REGEX.fullmatch(fetched):
            raise ValueError("Git 版本无效")
        if fetched != commit_sha:
            raise ValueError("Git did not return the requested commit")
        raw = _git(cache, "ls-tree", "-r", "-z", commit_sha, "--", prefix[:-1] if prefix else ".")
        entries: dict[str, tuple[str, str]] = {}
        for item in raw.split(b"\0"):
            if not item:
                continue
            try:
                metadata, raw_path = item.decode("utf-8").split("\t", 1)
                mode, kind, blob = metadata.split(" ")
            except ValueError as error:
                raise ValueError("dbt 项目输入无效") from error
            if kind != "blob" or mode not in {"100644", "100755"} or not SHA_REGEX.fullmatch(blob):
                raise ValueError("dbt 项目输入无效")
            if prefix and not raw_path.startswith(prefix):
                continue
            relative = raw_path[len(prefix):]
            if any(part in {"", ".", ".."} for part in relative.split("/")):
                raise ValueError("dbt 项目输入无效")
            entries[relative] = (mode, blob)
        if strings.DBT_PROJECT_FILE not in entries:
            raise ValueError("dbt_project.yml 缺失")
        project_yaml = NativeProject.model_validate(
            yaml.safe_load(_git(cache, "cat-file", "-p", entries[strings.DBT_PROJECT_FILE][1]))
        )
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
        entries = {path: item for path, item in entries.items()
                   if path in ROOT_PROJECT_FILES or any(path.startswith(folder) for folder in folders)}
        digest = hashlib.sha256()
        for relative, (mode, blob) in sorted(entries.items()):
            digest.update(relative.encode("utf-8") + b"\0" + f"{mode} {blob}".encode("utf-8") + b"\0")
        if expected_digest is not None and digest.hexdigest() != expected_digest:
            raise ValueError("dbt 项目摘要不匹配")
        # Git 允许跨平台不安全的路径；在任何落盘之前执行 artifact 相同边界检查。
        from ..storage.artifacts import _check_paths

        _check_paths(list(entries))
        destination = Path(tempfile.mkdtemp(prefix="run-", dir=root))
        try:
            for relative, (mode, blob) in entries.items():
                target = destination.joinpath(*relative.split("/"))
                target.parent.mkdir(parents=True, exist_ok=True)
                with target.open("xb") as stream:
                    stream.write(_git(cache, "cat-file", "-p", blob))
                if mode == "100755":
                    target.chmod(0o755)
            return destination, digest.hexdigest()
        except Exception:
            shutil.rmtree(destination)
            raise

"""构建源码准备、dbt 执行与 Manifest 持久化。"""
from __future__ import annotations

from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Final, cast

import yaml

from dbt_metricflow_service import constants as strings
from dbt_metricflow_service.engines.dbt import DbtClient
from dbt_metricflow_service.models.execution import SNAPSHOT_TARGET
from dbt_metricflow_service.models.native import load_dbt_project
from dbt_metricflow_service.platform.manifest_capture import ManifestCapture
from dbt_metricflow_service.platform.policy_catalog import capture_policy_catalog
from dbt_metricflow_service.settings import Settings
from dbt_metricflow_service.storage.artifacts import ArtifactStore
from dbt_metricflow_service.storage.execution_logs import ExecutionLogStore
from dbt_metricflow_service.storage.jobs import JobStore
from dbt_metricflow_service.storage.records import ArtifactMetadata, LeasedBuild

from .dbt import dbt_execution
from .embedded import ExecutionError, build_engine_environment, run_in_thread, run_serialized
from .log_writer import ExecutionLogWriter
from .workspace import attempt_workspace

SOURCE_BRANCH_MISSING: Final[str] = "source branch does not exist"
PROJECT_DIRECTORY = "project"
MISSING_MANIFEST = "successful dbt build did not return a manifest"


@dataclass(frozen=True, slots=True)
class ExecutionResult:
    """执行完成的产物身份；只有 worker 的带租约事务能封存产物。"""

    output_set_id: str


class BuildExecutor:
    """在一次 attempt 的独立目录中执行已认领任务，不管理公开队列。"""

    def __init__(self, settings: Settings, jobs: JobStore, artifacts: ArtifactStore) -> None:
        # 配置与持久仓储共享于本实例的执行槽位。
        self.settings = settings
        self.jobs = jobs
        self.artifacts = artifacts

    async def execute(self, job: LeasedBuild) -> ExecutionResult:
        """还原固定输入，等待执行退出，再删除可重建的本地目录。"""

        # 每次尝试独占一个临时目录，Git 导出的文件和 dbt 的执行副本都放在这里。
        with attempt_workspace(self.settings.temp_root, job.build_id, job.attempt_id) as attempt:
            # 等待 SDK 和文件操作结束后再清理目录，调用方只拿到数据库中的输出集合 ID。
            return await self._build(job, attempt)

    async def _build(self, job: LeasedBuild, attempt: Path) -> ExecutionResult:
        # 先确定本次构建使用的 SOURCE 集合，准备阶段的重试可以复用已有快照。
        job = await self._prepare_build_source(job, attempt)
        # project 是 dbt 可写的工作目录，与导出 Git 文件的临时目录分开。
        project = attempt / PROJECT_DIRECTORY
        # 按相对路径把已封存的源码写回磁盘，让首次执行和重试使用同一份输入。
        await run_in_thread(self.artifacts.materialize, cast(str, job.input_set_id), project)

        from ..platform.execution_profile import materialized_profile
        # 按受理时固定的快照和凭据引用生成临时 dbt profile，限定本次构建实际连接的目标。
        profile = materialized_profile(job.execution, attempt, self.settings, project)
        # 连接配置只在本次执行期间有效，退出上下文时清理。
        with profile as profiles:
            return await execute_build(self, job, project, profiles=profiles)

    async def _prepare_build_source(self, job: LeasedBuild, attempt: Path) -> LeasedBuild:
        """受理之后获取固定源码；所有慢 I/O 均在短事务之外。"""
        import shutil

        from ..platform.git import ProjectBinding, remote_head, resolve_commit

        if job.input_set_id:
            # 准备阶段重试可直接恢复已经关联的源码快照，即使远端分支移动也使用同一份源码。
            return job
        try:
            # 优先使用请求指定的提交，或上一次尝试已经固定的提交。
            sha = job.commit_sha
            if not sha:
                # 只给分支时先查远端 HEAD，后续按这个 SHA 取文件。
                sha = await run_in_thread(remote_head, job.repository, job.branch_name, attempt)
                if sha is None:
                    raise ValueError(SOURCE_BRANCH_MISSING)
            # 拉取前将 SHA 写入构建记录，即使拉取中断，重试也能定位到同一提交。
            await run_in_thread(self.jobs.pin_source, job.build_id, sha, job.lease_token)
            await run_in_thread(self.jobs.phase, job.build_id, job.lease_token, strings.FETCHING_SOURCE)
            # "." 表示从仓库根目录的 dbt_project.yml 确定工程文件范围。
            binding = ProjectBinding(job.project_id, job.repository, ".", SNAPSHOT_TARGET)
            # resolve_commit 将选中的 Git 文件导出到临时目录，并返回这批文件的工程摘要。
            directory, digest = await run_in_thread(resolve_commit, binding, sha, attempt)
            try:
                # 此时尚未执行 dbt。capture 从磁盘读取 SQL、YAML 等文件，封存后返回 SOURCE 集合 ID。
                source = await run_in_thread(
                    self.artifacts.capture, job.project_id, directory, metadata=ArtifactMetadata(
                    source_commit_sha=sha, project_digest=digest,
                    toolchain_version=job.toolchain_version))
            finally:
                # 采集结束后清理 Git 导出目录。执行用的 project 稍后从快照还原。
                await run_in_thread(shutil.rmtree, directory)
            # 只有仍持有租约的执行者能将 SOURCE 集合绑定到 engine_build.input_set_id。
            if not await run_in_thread(self.jobs.attach_input, job.build_id, job.lease_token, source,
                                     project_digest=digest):
                raise ExecutionError(strings.LEASE_LOST, stopped=True)
            # 同步更新本次执行持有的任务副本，后面还原文件和记录输出来源都要用到这些值。
            return job.model_copy(update={"input_set_id": source, "commit_sha": sha, "project_digest": digest})
        except (ValueError, OSError) as error:
            raise ExecutionError(strings.SOURCE_UNAVAILABLE, stopped=True) from error

    async def _authorize(self, job: LeasedBuild, phase: str, *, external: bool) -> None:
        # 两类引擎都在取得共享串行锁后记录阶段并重新核对租约。
        valid = await run_in_thread(self.jobs.phase, job.build_id, job.lease_token, phase, external=external)
        if not valid:
            raise ExecutionError(strings.LEASE_LOST, stopped=False)

    @staticmethod
    def _metadata(job: LeasedBuild) -> ArtifactMetadata:
        """发布元数据只引用持久集合与配置，不保存绝对路径。"""
        # EXECUTION 通过 source_set_id 关联 SOURCE，封存时还要核对工具链、提交和工程摘要。
        return ArtifactMetadata(
            source_set_id=job.input_set_id,
            toolchain_version=job.toolchain_version,
            source_commit_sha=job.commit_sha,
            project_digest=job.project_digest,
        )


def _normalize_artifact_target(project: Path) -> None:
    # 只修改执行副本的 dbt_project.yml，SOURCE 中保留 Git 提交里的原始文件。
    path = project / strings.DBT_PROJECT_FILE
    configuration = load_dbt_project(project)
    # 让采集器按 dbt build 的 --target-path 找到输出，历史查询还原的工程也使用同一路径。
    configuration.target_path = strings.TARGET_DIRECTORY
    path.write_text(yaml.safe_dump(configuration.native_details(), sort_keys=False), encoding="utf-8")


async def execute_build(
    executor: BuildExecutor, job: LeasedBuild, project: Path, *, profiles: Path,
) -> ExecutionResult:
    settings = executor.settings
    # 把还原后的工程目录和临时连接配置交给同一次 dbt 调用。
    environment = build_engine_environment(
        project, profiles, job.execution.schema_name, SNAPSHOT_TARGET,
    )
    # 构建成功后由这个实例暂存 SDK 返回的 Manifest，稍后随工程文件一起入库。
    capture = ManifestCapture(settings.max_artifact_file_bytes)
    # 回调收到的 dbt 事件单独写入执行日志表，按构建和本次尝试关联。
    writer = ExecutionLogWriter(partial(
        ExecutionLogStore(executor.jobs.db).append, job, strings.BUILDING, "build",
    ))

    def build() -> bytes:
        with dbt_execution(job.project_id, environment, settings.max_output_bytes, writer.emit) as context:
            # dbt 从 project 读取 SQL 和 YAML，在运行过程中通过 callback 发送日志。
            result = DbtClient().build(
                project, profiles, target=SNAPSHOT_TARGET,
                target_path=project / strings.TARGET_DIRECTORY, callbacks=[context.callback],
            )
            # dbt 命令失败时抛出异常，跳过后面的执行产物采集。
            context.check(result)
            # 资源查询依赖本次构建的 Manifest，缺失时不能用磁盘上的同名文件替代。
            if result.manifest is None:
                raise ValueError(MISSING_MANIFEST)
            # 序列化 SDK 返回的资源图。模型节点可含 raw_code 和 compiled_code，完整文件另从磁盘读取。
            capture(result.manifest)
            # 用同一次构建的 Manifest 定位物理表，按目标连接采集可用的字段清单。
            return capture_policy_catalog(
                capture.content, job.execution, settings.execution_credentials.get(job.execution.credential_ref),
            )

    try:
        # 取得进程内引擎锁后再核对租约，并在调用 dbt 前标记本次尝试已进入外部执行阶段。
        policy_catalog = await run_serialized(build, lambda: executor._authorize(job, strings.BUILDING, external=True))
    finally:
        # 取消时串行执行器也会等待引擎退出，之后才关闭日志写入器。
        await run_in_thread(writer.close)
    # 将实际输出目录写入执行副本的配置，供 persist 确定 Manifest 的相对路径。
    await run_in_thread(_normalize_artifact_target, project)
    # persist 再次扫描 project，将磁盘工程文件、内存 Manifest 和字段清单写入同一 EXECUTION 集合。
    output = await run_in_thread(
        capture.persist, executor.artifacts, job.project_id, project,
        producer_attempt_id=job.attempt_id, metadata=executor._metadata(job), policy_catalog=policy_catalog,
    )
    # 此时输出仍为 STAGING，Worker 随后调用 JobStore.finish 校验租约并封存。
    return ExecutionResult(output_set_id=output)

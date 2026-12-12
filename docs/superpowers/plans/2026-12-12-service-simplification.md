# `dbt-metricflow-service` 代码简化与结构归一化实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 按照批准的设计方案，全面清理 `src/dbt_metricflow_service/` 的死代码、过度常量化、逐层重复校验、StarRocks 冗余元数据核对、文件系统/脱敏过度防御、ORM 三层搬运及碎片化模块结构。

**Architecture:** 采用 7 个独立可验证的递增重构任务（死代码 → 常量瘦身 → 重复校验与错误口径统一 → StarRocks 权限精简 → 文件/CLI/脱敏收敛 → ORM 轻量优化 → 模块/Settings/DI 归一化）。每个任务完成后都保持 `ruff check src tests` 与 `pytest -q` 全绿并独立提交，不改动数据库 schema、HTTP 公开契约或 `vendor/` 源码。

**Tech Stack:** Python 3.11–3.14, FastAPI, Pydantic v2, SQLAlchemy 2.0 (PostgreSQL), `sqlglot`, `pytest`, `ruff`, `uv`.

**Spec:** `docs/superpowers/specs/2026-12-12-service-simplification-design.md`

## Global Constraints

- `uv run --frozen ruff check src tests` 必须零告警通过；`src/` 下所有函数参数与返回值须有完整类型标注，禁止 `Any`（`ANN*`、`ANN401`）。
- `uv run --frozen pytest -q` 必须全绿；不修改 `vendor/dbt`、`vendor/metricflow`、`storage/schema.sql` 或 HTTP 公开路由/JSON camelCase 字段。
- 保留进程内串行锁（`ENGINE_LOCK`）、线程取消等待屏障、短 Session 隔离、以及 StarRocks 只读 AST 白名单 + 行列权限子查询包装 + `?` 参数化查询。
- 除明确约定的内部错误口径统一（构建未成功 `409 CATALOG_NOT_READY`、产物已回收 `410 ARTIFACT_UNAVAILABLE`、产物损坏 `503 ARTIFACT_UNAVAILABLE`）外，不改变现有公开行为。

## Review Focus

1. **未成功构建发起查询或维度发现**：当 `build_status` 为 `QUEUED`/`RUNNING`/`FAILED` 时，目录、维度发现、指标查询、SQL 查询均须一致返回 `409 CATALOG_NOT_READY`（而非旧版的 `503`），避免调用方看到分裂状态码。（由 Task 3 的测试固定）
2. **移除 `ASSERT_TRUE` 与回读自检后的 StarRocks 多表/自连接权限拦截**：自连接、CTE 遮蔽、禁用列引用、未许可数据集、`SELECT *` 仍必须被 `403` / `422` 拒绝且不打开数据库连接，合法 SQL 中不再出现 `ASSERT_TRUE` 或 `information_schema`。（由 Task 4 的测试固定）
3. **移除运行时实时 `DESCRIBE` 后的 StarRocks 预编译游标执行**：`query_sql` 与 `StarRocksSqlClient.query` 直接执行预编译语句，不再发送 `DESCRIBE` 查询，且异常不泄露原始 SQL/参数或异常链。（由 Task 4 的测试固定）
4. **简化 `storage/artifacts.py` 后的路径穿越与 symlink 防护**：包含 `..`、绝对路径、反斜杠、或指向外部的 symlink 仍必须被拒绝，不能因去掉 Windows 保留名/大小写折叠而放宽基本路径安全。（由 Task 5 的测试固定）
5. **`Settings` 改写为 Pydantic `BaseModel` 后的环境变量覆盖与路径解析**：环境变量仍优先于 YAML 配置文件、相对路径仍相对于配置文件所在目录解析、`database_url`/`service_token`/`execution_credentials` 仍不出现在 `repr(settings)` 中。（由 Task 7 的测试固定）

---

## 目标文件结构变更总览

- **删除文件**：
  - `src/dbt_metricflow_service/execution/metricflow.py`（死代码）
  - `src/dbt_metricflow_service/execution/artifacts.py`（内联 `_is_link` 至 `storage/artifacts.py`，消除反向依赖）
  - `src/dbt_metricflow_service/execution/errors.py`（并入 `execution/embedded.py`）
  - `src/dbt_metricflow_service/execution/models.py`（`JobRecord`/`JobStatus` 删除，`ExecutionResult` 并入 `execution/build.py`）
  - `src/dbt_metricflow_service/execution/threads.py`（并入 `execution/embedded.py`）
  - `src/dbt_metricflow_service/execution/environment.py`（并入 `execution/embedded.py`）
  - `src/dbt_metricflow_service/application/results.py`（并入 `application/errors.py`）
  - `src/dbt_metricflow_service/adapters/support.py`（并入 `engines/metricflow.py`）
  - `src/dbt_metricflow_service/platform/source.py` + `src/dbt_metricflow_service/platform/bindings.py`（合并为 `platform/git.py`）
- **新增文件**：
  - `src/dbt_metricflow_service/platform/git.py`（统一 Git 只读查询、固定提交拉取及 `dbt_project.yml` 解析）

---

### Task 1: 清理历史死代码与死模型

**Files:**
- Delete: `src/dbt_metricflow_service/execution/metricflow.py`
- Modify: `src/dbt_metricflow_service/execution/models.py`
- Modify: `src/dbt_metricflow_service/models/native.py`
- Modify: `src/dbt_metricflow_service/storage/records.py`
- Modify: `src/dbt_metricflow_service/constants.py`
- Test: `tests/test_service_boundaries.py`

**Interfaces:**
- Produces:
  - `models/native.py` 仅导出 `NativeProjection`, `NativeProject`, `NativePackage`, `NativePackages`。
  - `storage/records.py` 中的 `JobErrorDetail` 移除 `id`, `status`, `submitted_at`, `validation_summary`；移除 `ValidationCheck`, `ValidationSummary`。
  - `execution/models.py` 仅保留 `ExecutionResult`（将在 Task 7 并入 `execution/build.py`）。

- [ ] **Step 1: 删除 `execution/metricflow.py` 与 `execution/models.py` 中的 `JobStatus`/`JobRecord`**
  - 删除 `src/dbt_metricflow_service/execution/metricflow.py`。
  - 精简 `src/dbt_metricflow_service/execution/models.py`，仅保留 `ExecutionResult`。

- [ ] **Step 2: 清理 `models/native.py` 与 `storage/records.py` 中的废弃模型与字段**
  - 在 `models/native.py` 中删除 14 个未使用的投影类，仅保留 `NativeProjection`, `NativeProject`, `NativePackage`, `NativePackages`。
  - 在 `storage/records.py` 中删除 `ValidationCheck`, `ValidationSummary` 以及 `JobErrorDetail` 的 `id`, `status`, `submitted_at`, `validation_summary` 字段和 `JobStatus` 导入。
  - 更新 `tests/test_service_boundaries.py:36`：移除对已删除字段 `{"id", "submitted_at", "status"}` 的 `model_fields_set` 断言，改为断言 `detail` 仅包含预期诊断字段（`exit_code == 2`, `stderr == "ValueError"`）。

- [ ] **Step 3: 删除 `constants.py` 中全部在 `src/` 零引用的死常量**
  - 扫描并删除 `constants.py` 中所有在 `src/` 中未被引用的常量（约 92 个）。

- [ ] **Step 4: 运行全量测试与 Ruff 检查**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。

- [ ] **Step 5: Commit**
  - `git add -A && git commit -m "refactor: remove dead execution, native projection, and constant definitions"`

---

### Task 2: 瘦身 `constants.py` 并消除局部二次别名

**Files:**
- Modify: `src/dbt_metricflow_service/constants.py`
- Modify: 所有引用了标准库/ASGI/Git/单次使用字面量常量的 `src/dbt_metricflow_service/**/*.py`（重点：`api/limits.py`, `storage/artifacts.py`, `settings.py`, `admin.py`, `platform/bindings.py`, `platform/source.py`, `execution/embedded.py`, `models/*.py`）

**Interfaces:**
- Produces:
  - `constants.py` 仅保留跨模块共享的业务错误码、核心状态值、环境变量名、适配器名与公共路由前缀。

- [ ] **Step 1: 内联标准库、框架、ASGI、Git 及单次使用常量**
  - 将 `"rb"`, `"wb"`, `"xb"`, `"utf-8"`, `"json"`, `"forbid"`, `"allow"`, `"store_true"`、ASGI 字段（`"type"`, `"http"`, `"body"`, `"headers"`, `"more_body"`, `"method"`, `"path"`）、Git 子命令与选项（`"git"`, `"fetch"`, `"--no-tags"` 等）及单次使用的 `*_MESSAGE` / 字段名常量直接内联到调用处。
  - 删除 `constants.py` 中对应的冗余定义。

- [ ] **Step 2: 消除各模块顶部的二次别名**
  - 删除诸如 `UTF8 = strings.UTF8`, `SOURCE = strings.SOURCE`, `DELETING = strings.DELETING`, `WRITE_MODE = strings.BINARY_WRITE_MODE`, `MISSING_BUILD_MESSAGE = strings.BUILD_NOT_FOUND_MESSAGE` 等纯转发别名，直接使用字面量或 `strings.<NAME>`。

- [ ] **Step 3: 运行全量测试与 Ruff 检查**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。

- [ ] **Step 4: Commit**
  - `git add -A && git commit -m "refactor: trim constants.py and inline trivial literals and local aliases"`

---

### Task 3: 消除跨层重复校验并统一构建/产物错误口径

**Files:**
- Modify: `src/dbt_metricflow_service/storage/records.py`
- Modify: `src/dbt_metricflow_service/application/catalog.py`
- Modify: `src/dbt_metricflow_service/application/queries.py`
- Modify: `src/dbt_metricflow_service/api/queries.py`
- Modify: `src/dbt_metricflow_service/execution/query.py`
- Modify: `src/dbt_metricflow_service/adapters/starrocks.py`
- Modify: `src/dbt_metricflow_service/models/contracts.py`
- Modify: `src/dbt_metricflow_service/models/native.py`
- Modify: `src/dbt_metricflow_service/platform/bindings.py`
- Modify: `src/dbt_metricflow_service/platform/manifest_capture.py`
- Modify: `src/dbt_metricflow_service/storage/artifacts.py`
- Modify: `src/dbt_metricflow_service/execution/build.py`
- Test: `tests/test_query_execution.py`, `tests/test_catalog_listing.py`, `tests/test_api_contracts.py`

**Interfaces:**
- Produces:
  - `StoredBuild.require_output_set_id(self) -> str`（位于 `storage/records.py` 或 `application/errors.py` 的 `require_build_output(build: StoredBuild) -> str`，推荐使用 `application/errors.py` 中的 `require_build_output(build: StoredBuild) -> str` 以避免 `storage` 反向依赖 `application.errors.ServiceError`）：
    - `build.build_status != "SUCCEEDED"` → `raise ServiceError("CATALOG_NOT_READY", "complete catalog is not available", 409, build_id=build.build_id)`
    - `not build.output_set_id` → `raise ServiceError("ARTIFACT_UNAVAILABLE", "sealed build output has been retired", 410, build_id=build.build_id)`
    - 否则返回 `build.output_set_id`。
  - `models/contracts.py` 导出共享 `SHA_REGEX: Final[re.Pattern[str]]` 与 `ROOT_PROJECT_FILES: Final[frozenset[str]]`。
  - `models/native.py` 导出 `load_dbt_project(path: Path) -> NativeProject`（供 `bindings.py`, `artifacts.py`, `manifest_capture.py`, `execution/build.py` 复用）。

- [ ] **Step 1: 为统一错误口径编写/更新失败测试（覆盖 Review Focus #1）**
  - 在 `tests/test_query_execution.py` 中新增测试 `test_incomplete_build_returns_409_catalog_not_ready`：构造 `build_status="RUNNING"`（`output_set_id=None`）的构建，调用 `QueryExecutor.available_dimensions` 与 `QueryExecutor.execute_query`，断言抛出 `ServiceError`，且 `(error.status, error.error.code) == (409, "CATALOG_NOT_READY")`。
  - Run: `uv run --frozen pytest tests/test_query_execution.py::test_incomplete_build_returns_409_catalog_not_ready -v`
  - Expected: FAIL（当前返回 503 `ARTIFACT_UNAVAILABLE`）。

- [ ] **Step 2: 抽取 `require_build_output(build: StoredBuild) -> str` 并替换两处重复逻辑**
  - 在 `application/errors.py` 中新增 `require_build_output(build: StoredBuild) -> str`。
  - `application/catalog.py`（替代 `CatalogService._output`）和 `execution/query.py`（替代 `_output_set`）统一调用 `require_build_output(build)`。

- [ ] **Step 3: 消除 `policy.build_id` 与 StarRocks 方言重复校验**
  - 在 `api/queries.py` 中移除 `request.policy.build_id != build_id` 判断（保留 `require_credential`）。
  - 在 `execution/query.py` 中移除 `execute_sql` 与 `execute_query` 中重复的 `policy.build_id` 校验（由 `application/queries.py` 的 `QueryService.submit` / `submit_sql` 单点校验）。
  - 在 `adapters/starrocks.py` 的 `query_sql` 中移除重复的 `target.connection.type != STARROCKS_ADAPTER` 校验（保留 `execution/query.py` 的 422 校验）。

- [ ] **Step 4: 归一化 `SHA_REGEX`、`ROOT_PROJECT_FILES` 与 `load_dbt_project(path: Path) -> NativeProject`**
  - 在 `models/contracts.py` 提供编译好的 `SHA_REGEX`；`platform/bindings.py`、`platform/source.py` 复用之。
  - 在 `models/native.py` 提供 `ROOT_PROJECT_FILES` 与 `load_dbt_project(path: Path) -> NativeProject`，替换 `bindings.py`、`artifacts.py`、`manifest_capture.py`、`execution/build.py` 中的重复定义与解析。

- [ ] **Step 5: 运行测试与 Ruff 检查并提交**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。
  - Commit: `git add -A && git commit -m "refactor: deduplicate validations and unify build output error semantics"`

---

### Task 4: 精简 StarRocks SQL 权限链路

**Files:**
- Modify: `src/dbt_metricflow_service/engines/sql_policy.py`
- Modify: `src/dbt_metricflow_service/adapters/starrocks.py`
- Test: `tests/test_sql_policy.py`, `tests/test_starrocks_dataset_policy_integration.py`

**Interfaces:**
- Consumes: `PolicyRelation`（来自 `platform/policy_catalog.py`），`DatasetPolicyContext`（来自 `models/queries.py`）。
- Produces:
  - `engines/sql_policy.py`: `analyze_business_sql(...) -> CheckedQuery` 与 `apply_row_rules(checked: CheckedQuery, policy: DatasetPolicyContext) -> SecuredQuery`（不再注入 `ASSERT_TRUE`/`information_schema` 子查询，不再执行 `parse(rendered)` 回读自检）。
  - `adapters/starrocks.py`: `_policy_cursor(handle: MySQLConnectionAbstract, query: SecuredQuery) -> Iterator[MySQLCursorAbstract]`（移除 `checked` 参数、驱动模块名检查与实时 `DESCRIBE` 核对）。

- [ ] **Step 1: 更新/补充 `tests/test_sql_policy.py`（覆盖 Review Focus #2、#3）**
  - 在 `tests/test_sql_policy.py` 中：
    - 在 `test_each_read_is_restricted_inside_the_outer_join`（或新增 `test_row_rules_emit_clean_sql_without_information_schema_assert`）中断言：`"ASSERT_TRUE" not in query.sql.upper()` 且 `"information_schema" not in query.sql.lower()`，同时保留行过滤参数与子查询包装断言。
    - 从 `test_failure_never_acquires_warehouse_connection` 的参数化列表中移除 `"missed_read"`（对应已移除的回读自检），保留 `"denied"`, `"parse"`, `"generate"`, `"alternate_execute"`, `"dry_run"`。
    - 新增 `test_policy_cursor_executes_without_describe`：用最小假连接验证 `_policy_cursor` 只执行 1 次预编译业务查询，不发送 `DESCRIBE` 语句。
  - Run: `uv run --frozen pytest tests/test_sql_policy.py -v`
  - Expected: 新增断言 FAIL。

- [ ] **Step 2: 精简 `engines/sql_policy.py`**
  - 在 `apply_row_rules` 中移除 `ASSERT_TRUE` / `information_schema.columns` 元数据子查询构造与相关常量（`TYPE_ALIASES`, `ASSERT_TYPE`, `METADATA_SCHEMA`, `METADATA_TABLE`, `TABLE_SCHEMA`, `TABLE_NAME`, `COLUMN_NAME`, `DATA_TYPE`）。
  - 移除 `apply_row_rules` 末尾的 `expected` Counter 收集、`parse(rendered)` 回读与 `actual != expected` 校验。
  - 保留 `analyze_business_sql` 的只读 AST 白名单、列/数据集权限检查、以及 `apply_row_rules` 的子查询包装与按词法位置装配 `?` 参数逻辑。

- [ ] **Step 3: 精简 `adapters/starrocks.py`**
  - 简化 `_policy_cursor(handle: MySQLConnectionAbstract, query: SecuredQuery) -> Iterator[MySQLCursorAbstract]`：移除 `type(handle).__module__ not in DRIVER_MODULES` 校验与逐表 `DESCRIBE` 核对循环，直接创建预编译游标并执行 `cursor.execute(query.sql, query.parameters)`。
  - 更新 `query_sql` 与 `StarRocksSqlClient.query` 中的 `_policy_cursor` 调用签名；同步检查 `tests/test_starrocks_dataset_policy_integration.py` 中如有断言运行期 DDL 触发 `DESCRIBE` 拒绝的用例，调整或标注说明。

- [ ] **Step 4: 运行全量测试与 Ruff 检查并提交**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。
  - Commit: `git add -A && git commit -m "refactor: simplify StarRocks SQL policy rewriting and drop redundant DESCRIBE/ASSERT_TRUE checks"`

---

### Task 5: 收敛文件系统、CLI 与日志脱敏的过度防御

**Files:**
- Modify: `src/dbt_metricflow_service/storage/artifacts.py`
- Modify: `src/dbt_metricflow_service/admin.py`
- Modify: `src/dbt_metricflow_service/execution/embedded.py`
- Test: `tests/test_workspace_cleanup.py`（或新增 `tests/test_artifact_and_redaction.py`）

**Interfaces:**
- Produces:
  - `storage/artifacts.py` 保留 `_relative(value: str) -> PurePosixPath`（拒绝绝对路径、`\`、`\x00`、驱动器前缀、`.`/`..`），拒绝/跳过 symlink，保留单文件与集合字节上限及单文件 SHA256 校验；移除 Windows 保留名、跨平台大小写折叠和捕获期间二次文件变更检测。
  - `admin.py`: `_json(path: Path, maximum: int)` 移除父目录 `_is_link` 遍历检查，保留大小上限与 JSON 类型检查。
  - `execution/embedded.py`: `engine_environment` 在进入上下文时一次性构建脱敏替换器（预编译正则），仅脱敏 `entry.message`。

- [ ] **Step 1: 为路径穿越与日志脱敏编写测试（覆盖 Review Focus #4）**
  - 新增测试验证：
    1. `storage/artifacts.py` 的 `_relative` 仍拒绝 `../a`, `/etc/passwd`, `a\\b`, `a/./b`；允许普通相对路径 `models/orders.sql`。
    2. `engine_environment` 正确将 `entry.message` 中的 `runtime_paths` 替换为 `[runtime]`、将 `secrets` 替换为 `[REDACTED]`，不破坏 `level`/`event_name`。
  - Run: `uv run --frozen pytest -q`（先确认测试能正常收集运行）。

- [ ] **Step 2: 简化 `storage/artifacts.py` 与 `admin.py`**
  - 在 `storage/artifacts.py` 中：
    - `_relative` 移除 `PureWindowsPath(part).is_reserved()` 与尾部空格/点检测，保留绝对路径、`\\`、`:`、`\x00`、`.`/`..` 防护。
    - 移除 `_check_paths` 中的大小写折叠冲突检测，保留重复路径与父目录/文件冲突检测。
    - 简化文件捕获流程，移除捕获中二次 stat 变更检测与冗余的整集二次回读摘要比对（`content_digest` 仍按有序文件摘要计算写入以兼容 `schema.sql`）。
  - 在 `admin.py` 的 `_json()` 中移除 `if any(_is_link(item) for item in (path, *path.parents))` 检查。

- [ ] **Step 3: 优化 `execution/embedded.py` 日志脱敏**
  - 在 `engine_environment` 进入时收集 `runtime_paths` 和 `secrets`，按长度降序编译正则（为空时跳过正则匹配），仅对 `entry.message` 执行一次脱敏替换（不再每条日志扫描 `os.environ`、不再对 `level`/`event_code`/`thread_name` 等 6 个元数据字段做替换）。

- [ ] **Step 4: 运行全量测试与 Ruff 检查并提交**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。
  - Commit: `git add -A && git commit -m "refactor: trim excessive filesystem, CLI link, and hot-path log redaction checks"`

---

### Task 6: ORM 与存储记录层轻量优化

**Files:**
- Modify: `src/dbt_metricflow_service/storage/entities.py`
- Modify: `src/dbt_metricflow_service/storage/records.py`
- Modify: `src/dbt_metricflow_service/storage/execution_logs.py`
- Modify: `src/dbt_metricflow_service/storage/artifacts.py`
- Modify: `src/dbt_metricflow_service/application/builds.py`
- Modify: `src/dbt_metricflow_service/models/builds.py`
- Test: `tests/test_api_contracts.py`, `tests/test_postgres_integration.py`

**Interfaces:**
- Produces:
  - `ExecutionLogStore.list(self, build_id: str, cursor: str | None = None, limit: int = 100) -> tuple[list[ExecutionLogView], str, bool]`（直接在 Session 内转为 `ExecutionLogView`，删除 `StoredExecutionLog`）。
  - `ArtifactDigestEntry`, `CaptureFile`, `StoredArtifactFile` 改为 `@dataclass(frozen=True, slots=True)` 并内联至 `storage/artifacts.py`（从 `storage/records.py` 移除）。
  - `storage/entities.py` 的 `__tablename__` 与 `server_default` 直接使用清晰字面量。

- [ ] **Step 1: 消除 `RuntimeExecutionLog -> StoredExecutionLog -> ExecutionLogView` 三层拷贝**
  - 确保 `ExecutionLogView`（`models/builds.py`）支持 `from_attributes=True` 且能将 `log_id: int` 转为 `str`、时间保持 UTC（可通过 `field_validator`）。
  - 修改 `ExecutionLogStore.list` 在 Session 内直接构建 `ExecutionLogView` 列表并返回；从 `storage/records.py` 删除 `StoredExecutionLog`。
  - 简化 `BuildService.execution_logs` 直接把 `rows` 放入 `ExecutionLogPage(items=rows, ...)`，删除 15 字段手写拷贝。

- [ ] **Step 2: 将产物内部结构体改为轻量 `dataclass` 并清理 `storage/entities.py`**
  - 将 `ArtifactDigestEntry`, `CaptureFile`, `StoredArtifactFile` 迁移为 `storage/artifacts.py` 中的 `@dataclass(frozen=True, slots=True)`，删除 `storage/records.py` 中的对应 Pydantic 类。
  - 清理 `storage/entities.py` 中 `__tablename__` 与 `server_default=text(...)` 对 `constants.py` 的无意义间接引用。

- [ ] **Step 3: 运行全量测试与 Ruff 检查并提交**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。
  - Commit: `git add -A && git commit -m "refactor: streamline ORM-to-view mapping and lightweight artifact dataclasses"`

---

### Task 7: 模块结构、Settings 与依赖注入归一化

**Files:**
- Create: `src/dbt_metricflow_service/platform/git.py`
- Delete: `src/dbt_metricflow_service/platform/source.py`, `src/dbt_metricflow_service/platform/bindings.py`
- Delete: `src/dbt_metricflow_service/execution/artifacts.py`, `src/dbt_metricflow_service/execution/errors.py`, `src/dbt_metricflow_service/execution/models.py`, `src/dbt_metricflow_service/execution/threads.py`, `src/dbt_metricflow_service/execution/environment.py`
- Delete: `src/dbt_metricflow_service/application/results.py`, `src/dbt_metricflow_service/adapters/support.py`
- Modify: `src/dbt_metricflow_service/execution/embedded.py`, `src/dbt_metricflow_service/execution/build.py`, `src/dbt_metricflow_service/execution/dbt.py`, `src/dbt_metricflow_service/execution/query.py`
- Modify: `src/dbt_metricflow_service/application/errors.py`, `src/dbt_metricflow_service/application/builds.py`, `src/dbt_metricflow_service/application/queries.py`, `src/dbt_metricflow_service/application/catalog.py`
- Modify: `src/dbt_metricflow_service/engines/metricflow.py`
- Modify: `src/dbt_metricflow_service/settings.py`, `src/dbt_metricflow_service/models/configuration.py`
- Modify: `src/dbt_metricflow_service/api/app.py`, `src/dbt_metricflow_service/admin.py`, `src/dbt_metricflow_service/workers/build.py`
- Test: `tests/test_service_boundaries.py`, `tests/test_api_contracts.py`, `tests/test_file_credentials.py`, `tests/test_query_execution.py`

**Interfaces:**
- Produces:
  - `platform/git.py`: 统一导出 `ProjectBinding`, `PROJECT_NAME_PATTERN`, `binding_digest`, `resolve_revision`, `resolve_commit`, `remote_head`, `is_ancestor`。
  - `execution/embedded.py`: 合并导出 `ExecutionError`, `run_in_thread`, `build_engine_environment`, `run_serialized`, `create_output`, `engine_environment`。
  - `execution/build.py`: 导出 `ExecutionResult`, `BuildExecutor`。
  - `application/errors.py`: 导出 `ServiceError`, `require_build_output`, `check_result_size`。
  - `settings.py`: `Settings(BaseModel)`（`ConfigDict(frozen=True)`），保持 `Settings.from_env(...)` 与 `Settings.from_file(...)` 类方法签名、`repr` 脱敏及所有属性名不变。
  - `QueryService.__init__(self, builds: BuildService, executor: QueryExecutor, max_result_bytes: int)`。
  - `BuildService.__init__(self, store: BuildStore, deployments: DeploymentStore, logs: ExecutionLogStore, toolchain: str, settings: Settings)`（`deployments`/`logs` 可默认按 `store.db` 初始化以兼容简单测试构造，同时 `api/app.py` 显式注入）。

- [ ] **Step 1: 为 `Settings` Pydantic 化编写验证测试（覆盖 Review Focus #5）**
  - 在 `tests/test_file_credentials.py` 中确认/补充测试：验证环境变量覆盖 YAML、相对路径相对于配置文件目录解析、且 `database_url` / `service_token` / `execution_credentials` 的密文不出现在 `repr(settings)` 中。

- [ ] **Step 2: 合并碎片化模块并消除 `storage -> execution` 反向依赖**
  - 合并 `platform/source.py` + `platform/bindings.py` → `platform/git.py`，更新全库 import。
  - 将 `execution/artifacts.py` 的 `_is_link` 内联至 `storage/artifacts.py` 并删除 `execution/artifacts.py`。
  - 将 `execution/errors.py`、`execution/threads.py`、`execution/environment.py` 并入 `execution/embedded.py`；将 `ExecutionResult` 并入 `execution/build.py` 并删除原 4 个碎文件。
  - 将 `application/results.py` 并入 `application/errors.py`；将 `adapters/support.py` 并入 `engines/metricflow.py`。
  - 同步更新 `src/` 与 `tests/`（包括 `tests/test_service_boundaries.py`）中的 import 路径。

- [ ] **Step 3: 将 `Settings` 归一化为 Pydantic `BaseModel`**
  - 将 `settings.py` 中的 `@dataclass(frozen=True, slots=True)` + `__post_init__` + `object.__setattr__` + 3 个 `TypeAdapter` 改写为 Pydantic `BaseModel`（`model_config = ConfigDict(frozen=True)`），敏感字段使用 `Field(..., repr=False)`，用 `@model_validator(mode="after")` 校验端口、并发、租约和上限，保持 `from_env` 行为与所有字段名完全一致。

- [ ] **Step 4: 统一 `QueryService` 与 `BuildService` 依赖注入**
  - `QueryService` 接收 `executor: QueryExecutor`（或符合所需 3 个方法的执行器对象）替代 3 个零散 `Callable`，更新 `api/app.py` 与相关单测。
  - `BuildService` 在 `__init__` 中持有 `self.deployments` 和 `self.logs`（默认 `DeploymentStore(store.db)` / `ExecutionLogStore(store.db)`，`api/app.py` 显式传入），移除方法体内的重复实例化。

- [ ] **Step 5: 全量回归验证与最终清理**
  - Run: `uv run --frozen pytest -q; uv run --frozen ruff check src tests`
  - Expected: 全部 PASS，Ruff 零告警。
  - 检查 `constants.py` 是否还有本次合并后新增的零引用常量，顺手清理。
  - Commit: `git add -A && git commit -m "refactor: consolidate fragmented modules, migrate Settings to Pydantic, and unify DI"`

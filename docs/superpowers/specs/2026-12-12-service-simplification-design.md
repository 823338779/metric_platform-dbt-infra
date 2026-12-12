# `dbt-metricflow-service` 代码简化与结构归一化设计方案

日期：2026-12-12  
范围：`src/dbt_metricflow_service/` 及其对应的单元测试 `tests/`

---

## 1. 背景与意图

`dbt-metricflow-service` 经过多轮架构演进（移除异步查询、移除旧目录/血缘解析、引入原生维度绑定与 StarRocks 行列权限），目前在 `src/dbt_metricflow_service/` 中积累了大量历史死代码、过度常量化、逐层重复校验、局部过度防御和碎片化文件结构。

本次重构的目标是：**在不削弱核心安全与可靠性底线的前提下，做一次彻底的减法与结构归一化**，显著提升代码可读性与维护效率，消除防御性编程噪音。

---

## 2. 目标、非目标与反目标

### 目标（Goals）
1. 彻底清除历史演进遗留的死代码、死模型与死常量。
2. 大幅瘦身 `constants.py`，消除标准库字面量常量化与文件内二次别名。
3. 消除跨层重复校验，并统一“构建未完成 / 产物已回收 / 产物不可读”的错误码与 HTTP 状态码口径。
4. 精简 StarRocks SQL 权限链路的冗余元数据核对与自检，保留核心只读/行列权限防线。
5. 消除文件系统、CLI、日志脱敏等处的过度防御代码。
6. 轻量优化 ORM 与记录转换链路，消除无意义的三层对象拷贝。
7. 合并过度碎片化的小文件，消除跨层反向依赖，统一 `Settings` 与依赖注入风格。

### 非目标（Non-Goals）
- **不修改** `vendor/dbt` 与 `vendor/metricflow` 源码。
- **不修改** PostgreSQL 数据库表结构（`storage/schema.sql`）、不可变产物触发器与租约/恢复机制。
- **不修改** HTTP 公开路由路径、请求/响应 JSON 字段结构（camelCase 契约）以及 Bearer 鉴权协议。
- **不改变** 进程内串行锁（`ENGINE_LOCK`）与线程取消等待屏障的并发模型。

### 反目标（Anti-Goals）
- **不可破坏静态类型约束**：`pyproject.toml` 中的 Ruff 规则（`ANN*`、`ANN401`，禁止 `Any`）必须保持 100% 通过。
- **不可削弱真实安全防线**：不能把 StarRocks 的只读 AST 白名单退化为容易绕过的黑名单；不能允许路径穿越（`..` / 绝对路径）或放行 symlink 逃逸；不能向 Session 外泄露 ORM 实体导致懒加载错误。

---

## 3. 硬约束

1. **工具链与检查**：修改完成后必须通过 `uv run --frozen ruff check src tests` 与 `uv run --frozen pytest -q`。
2. **契约兼容**：除明确约定统一的内部错误口径（见 5.3）外，所有 HTTP 路由与 OpenAPI 契约保持兼容。
3. **测试同步**：部分单测直接按旧模块路径、旧构造函数签名或 `ASSERT_TRUE` / 运行时 `DESCRIBE` 断言内部实现，重构时同步更新单测，保持业务语义覆盖不降级。

---

## 4. 方案对比与选型

| 方案 | 核心做法 | 权衡 |
| :--- | :--- | :--- |
| **方案 A（选定）**：稳健瘦身 + 结构归一化 + ORM 轻量优化 | 清理死代码与常量；统一重复校验与错误口径；砍掉 StarRocks `ASSERT_TRUE`、查询前实时 `DESCRIBE` 与回读自检，保留 AST 白名单与构建期 `policy_catalog`；简化文件系统/脱敏过度防御；合并碎文件、Pydantic 化 `Settings`、统一依赖注入并消除纯搬运的中间 `Stored*` 模型。 | 在“代码大幅精简”与“守住真实安全边界、控制回归风险”之间达到最佳平衡。 |
| **方案 B**：保守去噪 | 仅删死代码、`constants.py` 瘦身、去重复校验、归一化 `Settings`；不动 `sql_policy.py` 与目录结构。 | 改动小，但三重元数据校验、额外查询 RTT 和 75 个碎文件/反向依赖依然存在，达不到彻底简化目标。 |
| **方案 C**：激进扁平化 | 将 `execution/`、`engines/`、`platform/` 全部拍平，彻底取消 `storage/records.py`，并将 `sql_policy.py` 改为黑名单禁写。 | 外部 `POST /query/sql` 存在黑名单绕过安全风险，且全量拍平导致几乎所有测试 import 断裂，投入产出比低。 |

**最终选定**：**方案 A + 3 项 ORM 轻量优化 + 移除查询前实时 `DESCRIBE`**。

---

## 5. 详细设计

### 5.1 死代码清理
- 删除整个模块 [execution/metricflow.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/execution/metricflow.py)。
- 删除 [execution/models.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/execution/models.py) 中的 `JobStatus`、`JobRecord` 及 10 个字段描述常量（仅保留 `ExecutionResult`，见 5.7 合并）。
- 精简 [models/native.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/models/native.py)：删除未使用的 14 个投影类（`NativeDependencies`、`FreshnessThreshold`、`NativeFreshness`、`NativeConfig`、`NativeReference`、`NativeAggregation`、`NativeCumulative`、`NativeConversion`、`NativeTypeParams`、`NativeDefaults`、`NativeRelation`、`NativeValueMapping`、`NativeColumn`、`NativeNode`、`SemanticManifest`），仅保留 `NativeProjection`、`NativeProject`、`NativePackage`、`NativePackages`；同步调整 `tests/test_manifest_dimensions.py` 中的 1 处引用。
- 删除 [storage/records.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/storage/records.py) 中的 `ValidationCheck`、`ValidationSummary`，以及 `JobErrorDetail` 中不再使用的 `id`、`status`、`submitted_at`、`validation_summary` 字段。
- 删除 [constants.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/constants.py) 中 92 个在 `src/` 内零引用的死常量。

### 5.2 常量与字面量归一化
- **收敛 `constants.py` 边界**：仅保留跨模块共享的**业务错误码、核心状态值、环境变量名、适配器名与公共路由前缀**。
- **直接内联**：
  - Python 标准库与框架通用字面量：`"rb"`、`"wb"`、`"xb"`、`"utf-8"`、`"json"`、`"forbid"`、`"allow"`、`"store_true"`、ASGI 字段（`"type"`/`"http"`/`"body"`/`"headers"`/`"more_body"`）、Git 子命令与选项（`"git"`/`"fetch"`/`"--no-tags"` 等）。
  - 仅在单文件使用一次的 `*_MESSAGE` 错误文案常量与字段名常量。
- **彻底消除模块顶部的二次别名**：删除所有 `UTF8 = strings.UTF8`、`DELETING = strings.DELETING`、`WRITE_MODE = strings.BINARY_WRITE_MODE` 这类无意义重命名。

### 5.3 重复校验消除与错误口径统一
1. **权限 `policy.build_id` 单点校验**：
   - 仅在应用层入口 [application/queries.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/application/queries.py)（`QueryService.submit` 与 `QueryService.submit_sql`）校验 `policy.build_id == build_id` 及 `QUERY` 模式必须携带 `policy`。
   - 移除 [api/queries.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/api/queries.py) 和 [execution/query.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/execution/query.py) 中重复的 `policy.build_id` 校验（API 层只负责 Bearer 鉴权和路由分派）。
2. **StarRocks 方言单点校验**：
   - 保留 [execution/query.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/execution/query.py) 中的 `target.connection.type != "starrocks"`（返回 `422 INVALID_REQUEST`），移除 [adapters/starrocks.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/adapters/starrocks.py) 中 `query_sql` 入口的重复判断。
3. **统一构建与封存产物可用性错误口径**：
   - 抽取统一的校验函数（如 `StoredBuild.require_output_set_id()` 或公共 helper），由 `CatalogService` 与 `QueryExecutor` 共用：
     - `build_status != "SUCCEEDED"` → `409 CATALOG_NOT_READY`（构建尚未成功，产物未就绪）
     - `build_status == "SUCCEEDED"` 且 `output_set_id is None` → `410 ARTIFACT_UNAVAILABLE`（封存产物已回收）
     - 产物读取/反序列化失败 → `503 ARTIFACT_UNAVAILABLE`
4. **消除重复工具与正则**：
   - `SHA_PATTERN` 统一定义在一处（`models/contracts.py`）并由 `platform/git.py` 复用。
   - dbt 根目录输入文件白名单（`ROOT_FILES` / `ROOT_INPUTS`）与 `dbt_project.yml` 读取解析统一为一个共享函数，消除 4 处重复 `yaml.safe_load + NativeProject.model_validate`。

### 5.4 StarRocks SQL 权限链路精简
- **保留的核心安全防线**：
  - `analyze_business_sql` 中的 `SELECT / UNION` 只读 AST 白名单（`SAFE_NODES`、`STRUCTURAL_ARGS`、`JOIN_KINDS`、`JOIN_SIDES`）。
  - 数据集许可清单（`allowed_node_ids`）与列权限拦截（`column_rules`，覆盖 `SELECT *`、别名、CTE、子查询、自连接）。
  - `apply_row_rules` 将每个物理表读取包装为显式投影允许列的子查询，并附加 `?` 参数化 `WHERE col IN (?, ...)` 过滤条件（含整型值范围检查与文本类型校验）。
  - 构建期通过 [platform/policy_catalog.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/platform/policy_catalog.py) `DESCRIBE` 封存的 `policy_catalog`（作为列清单与 `SELECT *` 展开的唯一权威依据）。
- **移除的过度防御**：
  1. **移除 SQL 内联 `ASSERT_TRUE(SELECT COUNT(*) FROM information_schema.columns ...)`**：不再往业务 `WHERE` 子句注入 `information_schema` 元数据子查询，让生成的 SQL 干净可读且避免每次查询额外扫描系统表。
  2. **移除查询前实时 `DESCRIBE` 核对**：删除 [adapters/starrocks.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/adapters/starrocks.py) `_policy_cursor` 中的逐表 `DESCRIBE` 往返；直接信任构建期封存的 `policy_catalog`（表结构发生变更本就需要重新 `dbt build`）。
  3. **移除 `apply_row_rules` 末尾的自检回读**：删除对刚渲染 SQL 再执行 `sqlglot.parse(rendered)` 并比较 `Counter` 的代码。
  4. **移除 `_policy_cursor` 对连接驱动模块名的检查**：删除 `type(handle).__module__ not in DRIVER_MODULES` 校验。

### 5.5 文件系统、CLI 与运行时过度防御收敛
1. **简化 [storage/artifacts.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/storage/artifacts.py)**：
   - **保留**：禁止绝对路径与 `..` / `\` 路径穿越、拒绝/跳过 symlink（防逃逸）、单文件与总集合字节上限、单文件 SHA256 与 gzip 解压。
   - **移除**：Windows 保留设备名检测（`PureWindowsPath.is_reserved()`）、跨平台大小写折叠冲突检测（`_check_paths` 大小写映射）、捕获期间文件二次变更检测，以及冗余的整集双重摘要校验（保留单文件校验即可）。
2. **简化 [admin.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/admin.py)**：
   - 移除 `_json()` 对命令行输入文件所有父目录的 `_is_link` 遍历检查（避免在 `/var -> /private/var` 或容器挂载路径下误杀合法运维操作）；保留文件大小上限检查。
3. **简化 [execution/embedded.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/execution/embedded.py) 日志脱敏**：
   - 在进入 `engine_environment` 时一次性收集 `runtime_paths` 与初始 `secrets` 并构建预编译正则（不再在每条日志产生时全量扫描 `os.environ` 并重复排序）。
   - 仅对 `entry.message` 做脱敏替换，不再对 `level`、`event_name`、`event_code`、`invocation_id`、`node_id`、`thread_name` 逐一遍历替换。

### 5.6 ORM 与存储记录层轻量优化
1. **消除“ORM → `StoredRecord` → `*View`”三层纯搬运拷贝**：
   - `ExecutionLogStore.list` 直接在 Session 内将 `RuntimeExecutionLog` 转换为 `ExecutionLogView`（删除 `StoredExecutionLog` 及 `BuildService.execution_logs` 中 15 字段的逐行手写拷贝）。
   - `DeploymentAttempt` 在不需要中间状态的读取路径直接转为 `DeploymentAttemptView`（仅在部署协调写路径保留必要字段或直接复用）。
   - 仍严格保持短 Session 与 `from_attributes=True`，不向 Session 外泄露 ORM 实例。
2. **存储内部小结构去 Pydantic 化**：
   - `ArtifactDigestEntry`、`CaptureFile`、`StoredArtifactFile` 仅在 `storage/artifacts.py` 内部流转，改为轻量 `@dataclass(frozen=True, slots=True)`，从 `storage/records.py` 迁出或内联至 `storage/artifacts.py`。
3. **清理 [storage/entities.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/storage/entities.py) 常量绕弯**：
   - 表名与 `server_default=text(...)` 直接使用清晰字面量（如 `"runtime_attempt"`、`text("0")`、`text("clock_timestamp()")`）。
4. **保留项**：保留 SQLAlchemy 2.0 短事务模式、核心 `StoredBuild`（强类型解析 `request_json`）以及数据库触发器与锁。

### 5.7 模块结构、配置与依赖注入归一化
1. **合并碎片化文件与消除反向依赖**：
   - 合并 `platform/source.py` + `platform/bindings.py` → `platform/git.py`。
   - 消除 `storage/artifacts.py` 和 `admin.py` 对 `execution/artifacts.py`（仅 16 行，只有 `_is_link`）的反向依赖：将 `_is_link` 直接内联到 `storage/artifacts.py` 并删除 `execution/artifacts.py`。
   - 将过碎的 `execution/` 辅助文件按内聚性合并：
     - `execution/errors.py`（12 行）+ `execution/models.py`（清理后仅剩 `ExecutionResult` 6 行）+ `execution/threads.py`（28 行）+ `execution/environment.py`（17 行）按职责分别并入 `execution/embedded.py` 与 `execution/dbt.py`（或 `execution/build.py`）。
   - 删除 14 行的 `application/results.py`，将 `check_result_size` 并入 `application/errors.py` 或公共模块。
   - `adapters/support.py`（19 行）直接合并进 `engines/metricflow.py` 或 `adapters/starrocks.py`（按实际调用方就近归属）。
2. **`Settings` 归一化为 Pydantic `BaseModel`**：
   - 将 [settings.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/settings.py) 中的 `frozen dataclass` + `__post_init__` + `object.__setattr__` + 3 个 `TypeAdapter` 统一改为单个 Pydantic `BaseModel`（`ConfigDict(frozen=True)`），利用原生字段校验器替代手写校验逻辑，并与 [models/configuration.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/models/configuration.py) 收敛。
3. **统一依赖注入风格**：
   - `QueryService` 直接注入 `QueryExecutor` 对象（替代当前在 [api/app.py](file:///e:/IdeaProjects/agent-root/dbt-metricflow-service/src/dbt_metricflow_service/api/app.py#L44-L45) 拆出 3 个 `Callable` 回调的做法）。
   - `BuildService` 在 `__init__` 中显式持有 `DeploymentStore` 与 `ExecutionLogStore`（或通过同一装配入口传入），不再在方法体内每次临时实例化 `DeploymentStore(self.store.db)`。

---

## 6. 留给实施阶段决定的事项

以下细节不改变整体设计意图，由实施计划与编码阶段按实际代码上下文自主决定：
- 重构分阶段提交顺序（建议按：死代码清理 → 常量与重复校验 → StarRocks 权限精简 → 文件系统/脱敏/ORM → 模块合并与 `Settings`/DI 归一化）。
- 各合并后模块的内部私有函数命名与代码排布。
- 受影响单测的具体断言更新方式（确保核心业务场景和权限拦截用例覆盖完整）。
- `storage/artifacts.py` 中 `ArtifactSet` 表的 `content_digest` 列写入策略（可保留简单的有序文件列表 SHA256 以兼容既有 `schema.sql` 约束，不做多余的二次回读校验）。

---

## 7. 验收标准

1. `uv run --frozen ruff check src tests` 零告警通过（严格满足 `ANN*` 与无 `Any`）。
2. `uv run --frozen pytest -q` 全部通过（无 `DBT_SERVICE_TEST_DSN` 时非 DB 测试全绿；配置测试库时集成测试全绿）。
3. `src/dbt_metricflow_service` 文件数与有效代码行数明显下降，`constants.py` 无未用常量与标准库字面量常量。
4. StarRocks 权限测试确认：非法列、非法数据集、非只读语句仍被拒绝，合法查询不再包含 `ASSERT_TRUE` 子查询且不再触发查询前 `DESCRIBE`。

# 本模块是 dbt-service 与 StarRocks 的 SQL 执行桥梁，有两条不同的入口：
# 1. QueryExecutor.execute_sql -> query_sql：业务直接提交 SQL，检查数据集授权后执行。
# 2. MetricFlowClient._sql_client -> StarRocksSqlClient.query：MetricFlow 完成规划和 SQL 渲染后执行。
# 直接 SQL 与受管指标查询复用 sql_policy.py 做 SQLGlot AST 校验、行权限改写及参数绑定。
# 校验失败时不访问数据库；无策略的指标查询则保留上游 adapter 执行方式。
# 延迟求值类型注解：类型名称用于描述契约，不要求在定义函数时立即解析。
from __future__ import annotations

# Iterator 用于标注上下文管理器 yield 出的对象，而不是表示函数会返回全部查询结果。
from collections.abc import Iterator
# contextmanager 将带 yield 的生成器包装为可通过 with 使用的资源管理器。
from contextlib import contextmanager
# Final 表示这些名称在类型检查层面不应重新赋值，Python 运行时并不强制其不可变。
from typing import Final

# StarRocks 兼容 MySQL 协议，直接 SQL 入口通过此驱动与真实 StarRocks 连接。
import mysql.connector
# dbt adapter 是数据库适配器抽象，负责获取连接、执行 SQL 等数据库相关操作。
from dbt.adapters.base import BaseAdapter
# MetricFlow 上游提供的 dbt adapter 包装器，本模块继承它以满足通用 SQL 客户端接口。
from dbt_metricflow.cli.dbt_connectors.adapter_backed_client import AdapterBackedSqlClient
# MetricFlow 内部的表格结果对象，与 HTTP 返回的 DataQueryResult 不同。
from metricflow.data_table.mf_table import MetricFlowDataTable
# MetricFlow 的 SQL 引擎类型枚举，用于选择引擎相关行为。
from metricflow.protocols.sql_client import SqlEngine
# 复用 DuckDB 的表达式与计划渲染器；渲染器负责生成 SQL 文本，并不执行 SQL。
from metricflow.sql.render.duckdb_renderer import DuckDbSqlExpressionRenderer, DuckDbSqlPlanRenderer
# 单个 SQL 表达式的渲染结果，包含 SQL 字符串和绑定参数集合。
from metricflow.sql.render.expr_renderer import SqlExpressionRenderResult
# MetricFlow 自己的绑定参数集合；不同于本服务策略改写产生的驱动参数。
from metricflow_semantics.sql.sql_bind_parameters import SqlBindParameterSet
# 用于表达生成 UUID 的 SQL 表达式节点，还没有转成具体数据库函数。
from metricflow_semantics.sql.sql_exprs import SqlGenerateUuidExpression
# 连接与游标的抽象类型，覆盖 mysql connector 的不同实现。
from mysql.connector.abstracts import MySQLConnectionAbstract, MySQLCursorAbstract
# 将 MySQL 协议字段类型编号转换为可读的类型名称。
from mysql.connector.constants import FieldType
# SQLGlot 的 AST 表达式类型，下面使用它检查和修改 LIMIT 节点。
from sqlglot import exp

# 本项目统一定义的状态、错误码和 adapter 类型常量。
from dbt_metricflow_service import constants as strings
# ServiceError 是服务层可公开的结构化错误，包含错误码与 HTTP 状态。
from dbt_metricflow_service.application.errors import ServiceError
# 应用层表格 DTO，包含列描述、行数据和是否截断。
from dbt_metricflow_service.engines.models import DataQueryResult
# 将单元格转换为 JSON 可表示的值，例如 Decimal 转字符串保留精度。
from dbt_metricflow_service.engines.results import json_cell
# 权限模块负责校验、改写 SQL，并产出可安全绑定的语句；本文件负责执行。
from dbt_metricflow_service.engines.sql_policy import (
    # 最终 SQL 与按占位符出现顺序排列的绑定值。
    SecuredQuery,
    # 解析业务 SQL、定位封存的物理关系，并校验数据集授权和禁止访问的字段。
    analyze_business_sql,
    # 在各物理读取位置应用行规则及许可字段投影，生成驱动可执行的 SQL。
    apply_row_rules,
    # 统一构造无法确认权限时的 422 错误，阻止继续执行。
    unverifiable,
)
# 执行账号的数据库凭据对象，与前端提交的业务查询参数分开。
from dbt_metricflow_service.models.configuration import ExecutionCredential
# 固定构建的执行配置快照，提供真实目标 catalog、schema 和连接地址等信息。
from dbt_metricflow_service.models.execution import ExecutionSnapshot
# 分别表示数据集权限上下文、结果列描述、直接 SQL 查询请求。
from dbt_metricflow_service.models.queries import DatasetPolicyContext, ResultColumn, SqlQueryRequest
# 封存的物理关系证据（catalog、schema、identifier、列类型等），供策略模块匹配。
from dbt_metricflow_service.platform.policy_catalog import PolicyRelation

# 受管 MetricFlow 查询使用的 dbt 命名连接名称，不是 schema 或数据库名。
POLICY_CONNECTION: Final = "metricflow_policy_query"
# mysql connector 的 C 扩展连接类所在模块，用于区分两种驱动实现。
DRIVER_C_EXT: Final = "mysql.connector.connection_cext"
# 默认没有 MetricFlow 自带的绑定参数；受管查询另外生成自己的权限绑定值。
EMPTY_BINDS: Final = SqlBindParameterSet()
# 构造 SQL client 时校验 adapter 类型失败所用的错误信息。
STARROCKS_ADAPTER_REQUIRED_MESSAGE: Final[str] = '此客户端只接受 StarRocks adapter'

# StarRocks adapter 的类型标识须与 adapter.type() 返回值一致。
STARROCKS_ADAPTER = strings.STARROCKS_ADAPTER
# UUID AST 节点在 StarRocks 中最终应渲染为调用原生 UUID() 函数。
STARROCKS_UUID_SQL: Final[str] = 'UUID()'


# 两条受管执行路径共用此方法，统一用预编译游标执行带权限参数的 SQL。
# 调用方通过 with _policy_cursor(...) as cursor 取得已经 execute 的游标。
# handle 是已打开的数据库连接；query 是完成策略改写的 SQL 与参数。
@contextmanager
def _policy_cursor(handle: MySQLConnectionAbstract, query: SecuredQuery) -> Iterator[MySQLCursorAbstract]:
    # Linux C 扩展的 buffered=False 无法覆盖 dbt 连接的 buffered=True；
    # 用公开的 cursor_class 参数选择二进制预编译游标，纯 Python 驱动可直接覆盖。
    # 检查实际连接类所属模块，按 C 扩展和纯 Python 实现选择游标。
    if type(handle).__module__ == DRIVER_C_EXT:
        # 仅 C 扩展分支导入其专用预编译游标，避免另一实现不需要的导入。
        from mysql.connector.cursor_cext import CMySQLCursorPrepared

        # 显式指定游标类型，避免连接默认 buffered=True 与预编译游标发生冲突。
        prepared = handle.cursor(cursor_class=CMySQLCursorPrepared)
    # 非 C 扩展时，直接通过公开的 cursor 参数配置预编译游标。
    else:
        # prepared=True 使用预编译协议；buffered=False 不要求驱动一次缓冲全部行。
        prepared = handle.cursor(prepared=True, buffered=False)
    # 进入游标的上下文；离开 with 时由游标负责释放自身资源。
    with prepared as cursor:
        # SQL 模板与权限值分开传给驱动，例如 store_id IN (?) 与参数元组 ('001',)。
        cursor.execute(query.sql, query.parameters)
        # 把已执行的游标交给调用者读取列描述和结果；调用方退出 with 后结束上下文。
        yield cursor


# 直接 SQL 入口，由 execution/query.py 的 QueryExecutor.execute_sql 调用。
# request 带 SQL、授权模型 ID 和行列策略；catalog/target 来自固定构建；credential 来自服务配置。
def query_sql(request: SqlQueryRequest, catalog: dict[str, PolicyRelation], target: ExecutionSnapshot,
              credential: ExecutionCredential) -> DataQueryResult:
    # 在建立数据库连接前分析 SQL：解析失败、非法结构、字段越权或关系无法定位都会拒绝。
    checked = analyze_business_sql(
        # 默认 catalog/schema 用于解释未写完整物理关系名的 SQL；物理关系必须在固定目录内匹配。
        request.sql, catalog, request.policy, default_catalog=target.catalog, default_schema=target.schema_name,
        # 将授权的数据集节点 ID 转为集合，要求直接 SQL 的每个物理读取都在授权范围内。
        allowed_node_ids=set(request.allowed_dataset_node_ids),
    )
    # 在已验证的顶层 AST 限制返回行数，保留用户的 OFFSET 和更小的 LIMIT。
    # 多取一行作为探针：例如 limit=1000，最多取 1001 行，用额外的一行判断是否截断。
    fetch_limit = request.limit + 1
    # 检查用户 SQL 顶层是否已有 LIMIT；checked.tree 是上一步验证后的 AST。
    original_limit = checked.tree.args.get("limit")
    # 存在原 LIMIT 时，必须尊重用户给出的更小上限。
    if original_limit is not None:
        # 取出 LIMIT 的数量表达式，而不是用字符串搜索 SQL 中的 LIMIT。
        count = original_limit.expression
        # 只接受整数常量形式，无法验证的表达式不能直接执行。
        if not isinstance(count, exp.Literal) or not count.is_int:
            # 权限/结构确认失败，尚未获取数据库连接。
            raise unverifiable()
        # 整数转换和容量计算放在异常边界内，处理无法合法转换的字面量。
        try:
            # 实际 SQL 上限取用户原 LIMIT 与服务探针上限的较小值，绝不扩大原限制。
            fetch_limit = min(fetch_limit, int(count.this))
        # 如果整数转换失败，不能推测原 SQL 的真实取数上限。
        except ValueError:
            # 抛出统一 422 错误并抑制原异常的展示。
            raise unverifiable() from None
    # 替换 AST 顶层 LIMIT 节点；原 OFFSET、筛选、分组和排序等保持原状。
    checked.tree.set("limit", exp.Limit(expression=exp.Literal.number(fetch_limit)))
    # 对校验过的每处物理读取施加行规则，生成 SQL 文本及参数；异常时不进入连接流程。
    query = apply_row_rules(checked, request.policy)
    # 以下是实际数据库 I/O 的错误边界；上面的权限错误不会被当成数据库执行失败。
    try:
        # 直接使用目标 StarRocks 的 MySQL 协议地址与服务端已解析的凭据建立连接。
        # connection_timeout 为建连超时，read_timeout 为读取超时，退出 with 关闭连接。
        with mysql.connector.connect(host=target.connection.host, port=target.connection.port, user=credential.user,
                                     password=credential.password, connection_timeout=5, read_timeout=10) as handle:
            # 复用预编译游标：进入上下文时已执行改写后的 SQL，不执行原始未改写 SQL。
            with _policy_cursor(handle, query) as cursor:
                # cursor.description 是列元数据；field[0] 为列名、field[1] 为类型编号。
                # 优先用驱动提供的类型名称，若没有对应名称则保留编号的字符串表示。
                columns = [ResultColumn(name=field[0], type=FieldType.get_info(field[1]) or str(field[1]))
                           for field in cursor.description]
                # 实际最多读取 limit+1 行，避免把整个游标结果当成业务响应。
                rows = cursor.fetchmany(request.limit + 1)
                # 构建标准表格结果：按请求 limit 切片，每个单元格通过 json_cell 转为 JSON 值。
                return DataQueryResult(columns=columns, rows=[[json_cell(cell) for cell in row]
                                                              for row in rows[:request.limit]],
                                       # 只有探针多读到了第 limit+1 行，才标记返回结果被截断。
                                       truncated=len(rows) > request.limit)
    # 已构造的 ServiceError 保持原错误码和 HTTP 状态。
    except ServiceError:
        # 原样向上层传播，不把业务错误统一吞成执行失败。
        raise
    # 数据库驱动、读取、结果转换等其他异常走统一的安全错误出口。
    except Exception:
        # 先退出 except 块，不向上层附带可能含 SQL、凭据或数据的原异常。
        pass
    # 返回 503 的稳定错误；这里不是返回空结果，也不会用原 SQL 重试。
    raise ServiceError(strings.COMMAND_FAILED, "SQL 查询执行失败", 503)


# 表达式渲染器：继承 DuckDB 版本，只改写本项目需要的 StarRocks UUID 表达式。
class StarRocksExpressionRenderer(DuckDbSqlExpressionRenderer):
    """漏斗的购买事件去重需要 StarRocks 的原生 UUID 函数。"""

    # MetricFlow 的访问者机制根据 SqlGenerateUuidExpression 节点调用这一方法，生成方言 SQL。
    def visit_generate_uuid_expr(self, node: SqlGenerateUuidExpression) -> SqlExpressionRenderResult:
        # 返回 UUID() 字符串，不执行函数，且此表达式本身不需要绑定参数。
        return SqlExpressionRenderResult(sql=STARROCKS_UUID_SQL, bind_parameter_set=SqlBindParameterSet())


# 执行计划渲染器：复用 DuckDB 的 SQL 计划节点渲染策略，将表达式交给专用 renderer。
class StarRocksPlanRenderer(DuckDbSqlPlanRenderer):
    # 替换类级别的表达式渲染器实例，使计划中的 UUID 节点使用上面的 StarRocks 实现。
    EXPR_RENDERER = StarRocksExpressionRenderer()


# MetricFlow SQL 客户端：由 engines/metricflow.py 的 MetricFlowClient._sql_client 构造。
# MetricFlow 先基于 semantic manifest 生成最终 SQL，再通过此客户端对真实 StarRocks 执行查询。
class StarRocksSqlClient(AdapterBackedSqlClient):
    """通过 dbt-starrocks 执行 MetricFlow 的标准聚合 SQL。"""

    # adapter 是 dbt-starrocks 已初始化的实例；policy/catalog 是同一次请求的固定构建权限证据。
    def __init__(self, adapter: BaseAdapter, *, policy: DatasetPolicyContext | None = None,
                 catalog: dict[str, PolicyRelation] | None = None) -> None:
        # MetricFlow 0.213.0 没有 StarRocks 枚举；DuckDB 渲染器用于本项目验证过的聚合与时间分组。
        # 只接受 StarRocks adapter，避免误用其他数据库连接执行此方言的 SQL。
        if adapter.type() != STARROCKS_ADAPTER:
            # 类型不符时初始化失败，不创建可执行的 StarRocks 客户端。
            raise ValueError(STARROCKS_ADAPTER_REQUIRED_MESSAGE)
        # 策略和固定构建目录只在当前请求持有。
        # 保存本次查询的策略；None 表示不经过下面的策略执行分支。
        self._policy = policy
        # 保存封存的物理关系目录；缺省为空字典，不从其他构建猜测关系。
        self._catalog = catalog or {}
        # 保存真实 dbt-starrocks adapter，后续连接与结果读取均依赖它。
        # 此构造器不调用父类初始化，因为父类支持的 adapter 枚举尚不包含 StarRocks。
        self._adapter = adapter
        # 向 MetricFlow 暴露已有的 DuckDB 引擎枚举，仅用于其规划/渲染兼容逻辑，不代表改用 DuckDB 执行。
        self._sql_engine_type = SqlEngine.DUCKDB
        # 设置本项目的计划渲染器，父类 sql_plan_renderer 属性将提供它给 MetricFlow。
        self._sql_plan_renderer = StarRocksPlanRenderer()

    # 此处接收已经由 MetricFlow 渲染出的最终 SQL，而不是指标名称或尚未渲染的 DataflowPlan。
    def query(
        self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS,
    ) -> MetricFlowDataTable:
        # 普通查询没有策略上下文时，沿用上游 AdapterBackedSqlClient 的查询流程。
        if self._policy is None:
            # 父类通过真实 dbt adapter.execute(fetch=True) 查询，并把 agate 结果转成 MetricFlowDataTable。
            return super().query(stmt, sql_bind_parameter_set)
        # 受管路径暂不支持 MetricFlow 本身额外提供的绑定参数；否则无法安全合并两套参数的顺序。
        if sql_bind_parameter_set.param_dict:
            # 此时直接拒绝，不能跳过这些参数或降级到无策略执行。
            raise unverifiable()
        # 先完成全部业务字段与行过滤检查，再向本请求的 adapter 获取物理连接。
        # 从真实 adapter 的配置中读取 catalog/schema 默认值，供权限解析定位物理关系。
        credentials = self._adapter.config.credentials
        # 分析 MetricFlow 的最终 SQL，包括引用关系、作用域及禁用列。这里使用同一构建的目录。
        checked = analyze_business_sql(stmt, self._catalog, self._policy,
                                       default_catalog=credentials.catalog, default_schema=credentials.schema)
        # 在物理表读取处应用行规则和许可列投影，返回含问号占位符的 SQL 与参数。
        query = apply_row_rules(checked, self._policy)
        # 只有前面全部校验和改写成功，才进入数据库执行与结果读取。
        try:
            # 进入 dbt adapter 的命名连接上下文，沿用 dbt 的连接生命周期管理。
            with self._adapter.connection_named(POLICY_CONNECTION):
                # 取 adapter 的 connection manager；它负责线程连接的管理、结果转换等工作。
                manager = self._adapter.connections
                # 取得当前线程已绑定的真实驱动连接 handle，并在下面用原生预编译游标执行。
                handle = manager.get_thread_connection().handle
                # 用与直接 SQL 入口相同的游标逻辑执行改写后语句。
                with _policy_cursor(handle, query) as cursor:
                    # 由 dbt connection manager 将游标结果转换成 agate.Table。
                    # limit=None 表示本步骤不额外裁剪结果；不是 query_sql 那种 limit+1 探针。
                    table = manager.get_result_from_cursor(cursor, limit=None)
                # 从 agate 表取列名和每行的值，创建 MetricFlow 内部表格；上层再负责业务结果序列化。
                return MetricFlowDataTable.create_from_rows(table.column_names, [row.values() for row in table.rows])
        # 保持已经构造好的服务错误。
        except ServiceError:
            # 保留原错误向上传播。
            raise
        # 统一处理其他执行异常，例如驱动错误或结果转换错误。
        except Exception:
            # 离开异常处理块后才构造新的错误，避免公开原异常中的查询细节。
            pass
        # 驱动错误可能携带语句、绑定值或数据；丢弃异常链后提供稳定错误。
        # 503 表示指标查询执行失败，不返回未授权数据，也不自动改走普通查询。
        raise ServiceError(strings.COMMAND_FAILED, "指标查询执行失败", 503)

    # execute 是父类无返回结果的 SQL 执行入口，区别于 query 的表格查询。
    def execute(self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS) -> None:
        # 一旦存在受管策略，该入口没有上述完整校验与改写流程，因此不允许调用。
        if self._policy is not None:
            # 直接拒绝替代执行路径，防止绕过 query 的权限检查。
            raise unverifiable()
        # 普通无策略路径才委托父类执行，父类负责 adapter 调用和必要的提交。
        super().execute(stmt, sql_bind_parameter_set)

    # dry_run 是上游用于验证 SQL 可执行性的入口，父类可能发送 EXPLAIN 到仓库。
    def dry_run(self, stmt: str, sql_bind_parameter_set: SqlBindParameterSet = EMPTY_BINDS) -> None:
        # 受管请求禁止走这个未改写的验证入口。
        if self._policy is not None:
            # 权限不可验证时直接拒绝；此方法本身不是应用层 EXPLAIN 接口。
            raise unverifiable()
        # 无策略时保留原生 dry_run 行为。
        super().dry_run(stmt, sql_bind_parameter_set)

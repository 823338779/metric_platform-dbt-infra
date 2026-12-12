from types import SimpleNamespace

import pytest
from sqlglot import exp, parse_one

from dbt_metricflow_service.application.errors import ServiceError

ORDERS = "model.fixture.orders"
DAILY = "model.fixture.daily"
REL = "default_catalog.market.orders"
CATALOG = {
    ORDERS: {
        "catalog": "default_catalog",
        "schema": "market",
        "identifier": "orders",
        "columns": {"amount": "INT", "cost": "INT", "store": "VARCHAR(20)", "dept": "INT"},
    },
    DAILY: {"catalog": "default_catalog", "schema": "market", "identifier": "daily", "columns": {"amount": "INT"}},
}


def rules(*, stores=("001",), departments=None, deny=("cost",)):
    rows = []
    for col, dtype, values in (("store", "VARCHAR(20)", stores), ("dept", "INT", departments)):
        if values is not None:
            rows.append(
                SimpleNamespace(node_id=ORDERS, column_name=col, column_type=dtype, operator="IN", values=values)
            )
    columns = [SimpleNamespace(node_id=ORDERS, columns=deny)] if deny else []
    return SimpleNamespace(row_rules=rows, column_rules=columns)


def secure(sql, policy=None, catalog=CATALOG, **defaults):
    from dbt_metricflow_service.engines.sql_policy import analyze_business_sql, apply_row_rules

    policy = rules() if policy is None else policy
    return apply_row_rules(analyze_business_sql(sql, catalog, policy, **defaults), policy)


@pytest.mark.parametrize(
    "template",
    [
        "SELECT cost FROM {}",
        "SELECT SUM(cost) FROM {}",
        "SELECT amount FROM {} WHERE cost > 1",
        "SELECT a.amount FROM {} a JOIN default_catalog.market.daily b ON a.cost = b.amount",
        "SELECT SUM(amount) FROM {} GROUP BY cost",
        "SELECT SUM(amount) FROM {} HAVING MAX(cost)>0",
        "SELECT amount FROM {} ORDER BY cost",
        "SELECT ROW_NUMBER() OVER (ORDER BY cost) FROM {}",
        "SELECT cost AS amount FROM {}",
        "SELECT amount FROM (SELECT cost AS amount FROM {}) b",
        "WITH b AS (SELECT cost FROM {}) SELECT cost FROM b",
        "SELECT * FROM {}",
        "SELECT o.* FROM {} o",
    ],
)
def test_denied_business_reference(template):
    with pytest.raises(ServiceError) as denied:
        secure(template.format(REL))
    assert (denied.value.status, denied.value.error.code) == (403, "COLUMN_ACCESS_DENIED")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT amount FROM orders",
        "SELECT amount FROM market.orders",
        "SELECT name FROM default_catalog.market.orders",
        "SELECT amount FROM default_catalog.market.orders a JOIN default_catalog.market.daily b ON a.amount=b.amount",
        "SELECT 1; SELECT 2",
        "DELETE FROM default_catalog.market.orders",
        "SELECT unknown_fn(amount) FROM " + REL,
        "SELECT * FROM missing_table",
        "SELECT amount FROM " + REL + " a JOIN default_catalog.market.daily b USING(amount)",
    ],
)
def test_unknown_query_fails_closed(sql):
    with pytest.raises(ServiceError) as rejected:
        secure(sql)
    assert rejected.value.error.code == "DATASET_POLICY_UNVERIFIABLE"


def test_shadowing_cte_is_distinct_from_physical_relation():
    query = secure(f"WITH orders AS (SELECT amount FROM {REL}) SELECT amount FROM orders")
    assert query.parameters == ("001",)
    assert "001" not in query.sql


def test_each_read_is_restricted_inside_the_outer_join():
    sql = f"SELECT COUNT(*) FROM {REL} a LEFT JOIN {REL} b ON a.amount=b.amount"
    query = secure(sql, rules(departments=(1,), deny=("cost", "store")))
    assert query.parameters == ("001", "1", "001", "1")
    wrappers = {sub.alias: sub.this for sub in parse_one(query.sql, read="starrocks").find_all(exp.Subquery)
                if sub.alias}
    assert set(wrappers) == {"a", "b"}
    for read in wrappers.values():
        assert {predicate.this.name for predicate in read.args["where"].find_all(exp.In)} == {"store", "dept"}
    assert secure("SELECT COUNT(*) FROM market.orders", default_catalog="default_catalog").parameters == ("001",)
    assert not secure(f"SELECT COUNT(*) FROM {REL}", rules(stores=())).parameters


@pytest.mark.parametrize("value", [None, True, 1.1, 2**31])
def test_invalid_integer_values_rejected_before_execution(value):
    with pytest.raises(ServiceError):
        secure(f"SELECT COUNT(*) FROM {REL}", rules(departments=(value,)))


def test_count_star_uses_no_business_column_when_all_denied():
    policy = rules(deny=("cost", "store", "dept", "amount"))
    result = secure(f"SELECT COUNT(*) FROM {REL}", policy)
    assert "__dbt_policy_count" in result.sql
    assert result.parameters == ("001",)
    with pytest.raises(ServiceError) as denied:
        secure(f"SELECT o.COST FROM {REL} o", policy)
    assert denied.value.error.code == "COLUMN_ACCESS_DENIED"
    with pytest.raises(ServiceError):
        secure("SELECT amount FROM default_catalog.Market.orders")


@pytest.mark.parametrize("sql,allowed,expected", [
    ("SELECT amount FROM orders", [], "DATASET_ACCESS_DENIED"),
    ("SELECT a.amount FROM orders a JOIN daily b ON a.amount=b.amount", [ORDERS], "DATASET_ACCESS_DENIED"),
    ("SELECT amount FROM (SELECT amount FROM daily) d", [ORDERS], "DATASET_ACCESS_DENIED"),
    ("WITH d AS (SELECT amount FROM daily) SELECT amount FROM d", [ORDERS], "DATASET_ACCESS_DENIED"),
    ("SELECT amount FROM orders UNION ALL SELECT amount FROM daily", [ORDERS], "DATASET_ACCESS_DENIED"),
    ("SELECT 1", [ORDERS], "DATASET_POLICY_UNVERIFIABLE"),
    ("SELECT amount FROM missing", [ORDERS], "DATASET_POLICY_UNVERIFIABLE"),
])
def test_raw_sql_empty_policy_still_checks_all_reads_before_connect(monkeypatch, sql, allowed, expected):
    from uuid import uuid4

    from dbt_metricflow_service.adapters.starrocks import query_sql
    from dbt_metricflow_service.models.queries import SqlQueryRequest

    target = SimpleNamespace(connection=SimpleNamespace(type="starrocks"), catalog="default_catalog",
                             schema_name="market")
    request = SqlQueryRequest(sql=sql, allowedDatasetNodeIds=allowed,
                              policy={"buildId": uuid4(), "rowRules": [], "columnRules": []})
    monkeypatch.setattr("mysql.connector.connect", lambda **kwargs: pytest.fail("opened warehouse connection"))
    with pytest.raises(ServiceError) as caught:
        query_sql(request, CATALOG, target, SimpleNamespace(user="user", password=""))
    assert caught.value.error.code == expected


@pytest.mark.parametrize("mode", ["denied", "parse", "generate", "alternate_execute", "dry_run"])
def test_failure_never_acquires_warehouse_connection(monkeypatch, mode):
    from dbt_metricflow_service.adapters.starrocks import StarRocksSqlClient
    from dbt_metricflow_service.engines import sql_policy

    calls = []
    adapter = SimpleNamespace(
        type=lambda: "starrocks",
        config=SimpleNamespace(credentials=SimpleNamespace(catalog="default_catalog", schema="market")),
        connection_named=lambda name: calls.append(name),
    )
    client = StarRocksSqlClient(adapter, policy=rules(), catalog=CATALOG)
    sql = f"SELECT COUNT(*) FROM {REL} a JOIN {REL} b ON a.amount=b.amount"
    if mode == "denied":
        sql = f"SELECT cost FROM {REL}"
    if mode == "parse":
        sql = "SELECT ("
    if mode == "generate":

        def fail(_):
            raise RuntimeError("untrusted debug value")

        monkeypatch.setattr(sql_policy, "_render", fail)
    operation = {"alternate_execute": client.execute, "dry_run": client.dry_run}.get(mode, client.query)
    with pytest.raises(ServiceError) as failure:
        operation(sql)
    assert failure.value.__context__ is None
    assert not calls


def test_row_rules_emit_clean_sql_without_information_schema_assert():
    query = secure(f"SELECT amount FROM {REL}", rules(stores=("001",), departments=(7,)))
    assert query.parameters == ("001", "7")
    assert "ASSERT_TRUE" not in query.sql.upper()
    assert "information_schema" not in query.sql.lower()


def test_policy_cursor_executes_without_describe():
    from dbt_metricflow_service.adapters.starrocks import _policy_cursor
    from dbt_metricflow_service.engines.sql_policy import SecuredQuery

    executed = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params=()):
            executed.append((sql, params))

    class FakeConnection:
        def cursor(self, **kwargs):
            return FakeCursor()

    query = SecuredQuery("SELECT 1 WHERE store IN (?)", ("001",))
    with _policy_cursor(FakeConnection(), query):
        pass
    assert executed == [("SELECT 1 WHERE store IN (?)", ("001",))]

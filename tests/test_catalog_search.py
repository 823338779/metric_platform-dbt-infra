import json
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from dbt_metricflow_service.api.catalog import router
from dbt_metricflow_service.api.errors import register_exception_handlers
from dbt_metricflow_service.application import catalog_index
from dbt_metricflow_service.application.catalog import CatalogService
from dbt_metricflow_service.application.errors import ServiceError


def test_search_pages_and_resolves_metrics():
    build_id = str(uuid4())
    metrics = {}
    for index in range(5):
        uid = f"metric.demo.sales{index}"
        metrics[uid] = {"unique_id": uid, "name": f"sales{index}", "resource_type": "metric",
                            "label": "销售额", "description": "渠道" * 45}
    build = SimpleNamespace(build_id=build_id, build_status="SUCCEEDED", output_set_id="sealed")
    manifests = {"sealed": json.dumps({"metrics": metrics, "nodes": {}}).encode()}
    builds = {build_id: build}
    service = CatalogService(SimpleNamespace(get=builds.get),
                             SimpleNamespace(read_file=lambda set_id, _: manifests[set_id]),
                             lambda *_: list(metrics.values()), 850)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router(service))
    http = TestClient(app)
    catalog = f"/builds/{build_id}/catalog"
    assert http.get(catalog).json()["error"]["code"] == "RESULT_TOO_LARGE"
    url = catalog + "/search"
    params = {"keyword": "销售", "resourceType": "metric"}
    seen = []
    while True:
        response = http.get(url, params=params)
        assert response.status_code == 200
        assert len(response.content) <= 850
        page = response.json()
        seen.extend(item["resourceId"] for item in page["items"])
        if not page["nextCursor"]:
            break
        params["cursor"] = page["nextCursor"]
        assert http.get(url, params={**params, "keyword": "other"}).status_code == 422
    assert seen == sorted(metrics)
    exact = http.get(url, params={"resourceId": seen[-1], "resourceType": "metric"})
    assert exact.json()["items"][0]["queryNameUnique"] is True
    assert http.get(url, params={"resourceId": "unknown"}).status_code == 404
    assert not http.get(url, params={"keyword": "missing"}).json()["items"]
    metrics[seen[0]]["name"] = metrics[seen[-1]]["name"]
    changed = str(uuid4())
    manifests["changed"] = json.dumps({"metrics": metrics}).encode()
    builds[changed] = SimpleNamespace(build_id=changed, build_status="SUCCEEDED", output_set_id="changed")
    assert not http.get(f"/builds/{changed}/catalog/search", params={"resourceId": seen[-1]}).json()[
        "items"][0]["queryNameUnique"]
    service.max_result_bytes = 30
    assert http.get(url, params={"keyword": "sales"}).json()["error"]["code"] == "RESULT_TOO_LARGE"


def test_search_reuses_manifest_and_preserves_pages():
    # Search, paging and exact lookup reuse the same immutable build input.
    build_id = uuid4()
    build = SimpleNamespace(build_id=build_id, build_status="SUCCEEDED", output_set_id="sealed")
    ids = ["metric.demo.a", "metric.demo.b"]
    content = json.dumps({"metrics": {
        uid: {"resource_type": "metric", "name": "sales", "description": "渠道"} for uid in ids
    }}).encode()
    manifest_reads = 0

    def read(*_):
        nonlocal manifest_reads
        manifest_reads += 1
        return content

    service = CatalogService(SimpleNamespace(get=lambda _: build), SimpleNamespace(read_file=read),
                             lambda *_: [], 4096)
    cold_page = service.search(build_id, "渠道", None, "metric", None, 1)
    warm_page = service.search(build_id, "渠道", None, "metric", None, 1)
    second = service.search(build_id, "渠道", None, "metric", cold_page.next_cursor, 1)
    exact = service.search(build_id, None, ids[0], "metric", None, 1)
    assert cold_page == warm_page
    assert [row.resource_id for row in cold_page.items + second.items] == ids
    assert exact.items[0].query_name_unique is False
    assert cold_page.items[0].query_name_unique is None
    assert manifest_reads == 1

    # Dropping an output reference must stop a hot cache lookup.
    build.output_set_id = None
    with pytest.raises(ServiceError) as retired:
        service.search(build_id, "渠道", None, "metric", None, 1)
    assert retired.value.status == 410
    assert retired.value.error.code == "ARTIFACT_UNAVAILABLE"


def test_concurrent_cold_search_retries_after_loader_error(monkeypatch):
    entered, waiting, finish = Event(), Event(), Event()
    cache = catalog_index.CatalogIndexCache()
    key = ("build", "output")
    reads = 0

    class ObservedFuture(Future):
        def result(self, timeout=None):
            waiting.set()
            return super().result(timeout)

    def invalid():
        nonlocal reads
        reads += 1
        entered.set()
        assert finish.wait(5)
        raise ValueError("corrupt")

    monkeypatch.setattr(catalog_index, "Future", ObservedFuture)
    with ThreadPoolExecutor(2) as executor:
        first = executor.submit(cache.get, key, invalid)
        try:
            assert entered.wait(5)
            second = executor.submit(cache.get, key, invalid)
            assert waiting.wait(5)
        finally:
            finish.set()
        for result in (first, second):
            with pytest.raises(ValueError, match="corrupt"):
                result.result(timeout=5)
    assert reads == 1
    assert cache.get(key, lambda: b"{}").match("sales", None) == []


def test_large_index_is_served_without_being_cached():
    cache = catalog_index.CatalogIndexCache(max_weight=1)
    assert cache.get(("b", "o"), lambda: b"{}") is not cache.get(("b", "o"), lambda: b"{}")


@pytest.mark.parametrize(("max_entries", "max_weight"), [(2, 99), (9, 4)])
def test_index_eviction_uses_recency_and_weight(max_entries, max_weight):
    cache = catalog_index.CatalogIndexCache(max_entries=max_entries, max_weight=max_weight)

    def get(name):
        return cache.get((name, "o"), lambda: b"{}")

    first, second = get("a"), get("b")
    assert get("a") is first
    get("c")
    assert get("a") is first
    assert get("b") is not second

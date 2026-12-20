"""Ray Data 第四课。同一份订单结果，既要逐批查明细，也要按状态统计。"""
import os
from collections.abc import Iterable
from typing import TypedDict, cast

import pandas as pd
import ray
from ray import data
from ray._private.worker import BaseContext
from ray.data.block import DataBatch
from ray.data.dataset import MaterializedDataset
from ray.data.expressions import col
from ray.data.grouped_data import GroupedData


class Order(TypedDict):
    order_id: int
    status: str


# Ray 的计数列名包含括号，用这种写法标注每行的两个字段。
StatusCount = TypedDict("StatusCount", {"status": str, "count()": int})


def main() -> None:
    rows: list[Order] = [
        {"order_id": 1, "status": "ok"},
        {"order_id": 2, "status": "invalid_input"},
        {"order_id": 3, "status": "invalid_input"},
        {"order_id": 4, "status": "ok"},
        {"order_id": 5, "status": "ok"},
        {"order_id": 6, "status": "ok"},
        {"order_id": 7, "status": "cancelled"},
    ]
    with connect_ray():
        data.DataContext.get_current().enable_progress_bars = False
        source: MaterializedDataset = data.from_items(rows, override_num_blocks=2)
        plan: data.Dataset = source.filter(expr=col("status") != "cancelled")

        # ① 执行过滤，保留结果块。下面两条路径都复用 cached。
        cached: MaterializedDataset = plan.materialize()
        total: int = cached.count()
        print(f"原始 {len(rows)} 单，排除取消订单后 {total} 单")

        # ② 读明细。reader 是读取入口，循环中的 batch 才是一张本地小表。
        reader: data.DataIterator = cached.iterator()
        batches: Iterable[DataBatch] = reader.iter_batches(batch_size=4, batch_format="pandas")
        seen: list[int] = []
        for batch in batches:
            assert isinstance(batch, pd.DataFrame)
            ids: list[int] = batch["order_id"].tolist()
            seen.extend(ids)
            print(f"本批 {len(ids)} 单，编号 {ids}")

        # ③ 用同一份数据做统计。先指明分组列，再指定每组要算什么。
        groups: GroupedData = cached.groupby("status", num_partitions=2)
        summary: data.Dataset = groups.count()
        result: list[StatusCount] = cast(list[StatusCount], summary.take_all())
        print("各状态的订单数", result)
        counts: dict[str, int] = {row["status"]: row["count()"] for row in result}
        assert sorted(seen) == [1, 2, 3, 4, 5, 6]
        assert counts == {"ok": 4, "invalid_input": 2}
        assert sum(counts.values()) == total


def connect_ray() -> BaseContext:
    try:
        return ray.init(address="auto", log_to_driver=False)
    except ConnectionError:
        return ray.init(address="local", num_cpus=3, include_dashboard=True, dashboard_port=8266, log_to_driver=False)


if __name__ == "__main__":
    if os.name == "nt":
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    main()

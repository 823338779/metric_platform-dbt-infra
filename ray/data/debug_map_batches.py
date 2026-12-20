"""Ray Data 第二课。Driver 提交计算计划，Worker 分批求和并返回执行记录。"""
import os
import time
from typing import TypedDict, cast

import numpy as np
import ray
from numpy.typing import NDArray
from ray import data
from ray._private.worker import BaseContext
from ray.data.block import DataBatch

N: int = 4096
BLOCKS: int = 10
BATCH_SIZE: int = 64


class Report(TypedDict):
    task: str
    pid: int
    first: int
    rows: int
    total: int
    start: float
    end: float


def main() -> None:
    driver_pid: int = os.getpid()
    print(f"Driver PID={driver_pid}")
    with connect_ray():
        data.DataContext.get_current().enable_progress_bars = False
        rows: list[dict[str, int]] = [{"id": i} for i in range(N)]
        dataset: data.Dataset = data.from_items(rows, override_num_blocks=BLOCKS)
        # 传入函数本身，先描述要做什么。
        plan: data.Dataset = dataset.map_batches(
            sum_batch, batch_size=BATCH_SIZE, batch_format="numpy", num_cpus=1
        )
        # 读取结果时，Ray Data 才提交任务。这里只收集每批一行的简短记录。
        reports: list[Report] = cast(list[Report], plan.take_all())
        show_results(reports, driver_pid)


def sum_batch(batch: DataBatch) -> dict[str, NDArray[np.int64 | np.float64 | np.str_]]:
    """在 Worker 中执行。一次任务可以多次调用这个函数。"""
    pid: int = os.getpid()
    task: str | None = ray.get_runtime_context().get_task_id()
    assert task is not None
    assert isinstance(batch, dict)  # batch_format="numpy" 时，每一列是一个数组。
    ids: NDArray[np.int64] = batch["id"]
    start: float = time.perf_counter()
    total: int = int(ids.sum())
    time.sleep(0.05)  # 模拟耗时操作，便于观察并发。时间包含等待，不用于测速。
    end: float = time.perf_counter()
    # Ray Data 按列接收返回值。每列只有一个元素，合起来就是一行。
    return {
        "task": np.array([task]),
        "pid": np.array([pid]),
        "first": ids[:1],
        "rows": np.array([len(ids)]),
        "total": np.array([total]),
        "start": np.array([start]),
        "end": np.array([end]),
    }


def show_results(reports: list[Report], driver_pid: int) -> None:
    """回到 Driver，按任务整理每批的记录。时间只在这台电脑上比较。"""
    by_task: dict[str, list[Report]] = {}
    for report in sorted(reports, key=lambda r: r["start"]):
        by_task.setdefault(report["task"], []).append(report)

    origin: float = min(r["start"] for r in reports)
    print("任务前缀   Worker PID   起止时间(秒)    首个编号   每次调用收到的行数")
    for task, calls in by_task.items():
        first: Report = calls[0]
        start: float = first["start"] - origin
        end: float = calls[-1]["end"] - origin
        sizes: list[int] = [r["rows"] for r in calls]
        print(f"{task[:8]}   {first['pid']:>8}    {start:5.2f}–{end:5.2f}   {first['first']:>6}     {sizes}")

    pids: set[int] = {r["pid"] for r in reports}
    overlap: bool = any(
        a["pid"] != b["pid"] and a["start"] < b["end"] and b["start"] < a["end"]
        for a in reports for b in reports
    )
    count: int = sum(r["rows"] for r in reports)
    total: int = sum(r["total"] for r in reports)
    assert driver_pid not in pids
    assert count == N and total == sum(range(N))
    print(f"Worker 进程={len(pids)}  任务={len(by_task)}  函数调用={len(reports)}  跨进程时间重叠={overlap}")
    print(f"校验通过，输入 {count} 行，编号总和 {total}")


def connect_ray() -> BaseContext:
    """优先连接常驻集群。没有运行中的集群时，仍可独立调试。"""
    try:
        return ray.init(address="auto", log_to_driver=False)
    except ConnectionError:
        return ray.init(address="local", num_cpus=3, include_dashboard=True, dashboard_port=8266, log_to_driver=False)


if __name__ == "__main__":
    if os.name == "nt":
        os.environ["_CLUSTER_NETWORK_NAME_"] = "localhost"
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    main()

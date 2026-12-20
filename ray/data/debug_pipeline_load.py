"""在一个本机 Ray 节点上，用两个繁忙的分词进程和一个轻载的汇总进程观察流水线。"""
import os
import time
from collections.abc import Iterable
from typing import TypedDict, cast

import numpy as np
import ray
from numpy.typing import NDArray
from ray import data
from ray._private.worker import BaseContext
from ray.data.block import DataBatch

BLOCKS: int = 24000        # 两个上游各处理约一半，默认运行约两分钟。
BATCH_SIZE: int = 64
SECONDS_PER_BATCH: float = 0


class Report(TypedDict):
    first_id: int
    rows: int
    tokens: int
    upstream_pid: int
    downstream_pid: int


def main() -> None:
    with connect_ray():
        data.DataContext.get_current().enable_progress_bars = False
        if ray.cluster_resources().get("CPU", 0) < 3:
            raise RuntimeError("这个实验需要至少 3 个 Ray 逻辑 CPU。")

        # 每块 64 条文本，两个上游进程各自处理不同的块。
        texts: list[str] = [f"Ray Data sample {i}" for i in range(BLOCKS * BATCH_SIZE)]
        source: data.Dataset = data.from_items(texts, override_num_blocks=BLOCKS)
        tokenized: data.Dataset = source.map_batches(
            UpstreamTokenizer, compute=data.ActorPoolStrategy(size=1),
            num_cpus=0.1, batch_size=BATCH_SIZE, batch_format="numpy",
        )
        reports: data.Dataset = tokenized.map_batches(
            DownstreamCounter, compute=data.ActorPoolStrategy(size=1),
            num_cpus=0.1, batch_size=BATCH_SIZE, batch_format="numpy",
        )

        print("打开 http://127.0.0.1:8266/#/cluster ，展开节点，按下方 PID 观察 CPU。", flush=True)
        # 开始消费才触发执行。流式显示进度，不等全部处理完。
        observe(cast(Iterable[Report], reports.iter_rows()))


class UpstreamTokenizer:
    def __call__(self, batch: DataBatch) -> dict[str, NDArray[np.int64]]:
        assert isinstance(batch, dict)
        texts: list[str] = batch["item"].tolist()
        # 教学用：反复做同一批分词，持续占用约一个 CPU 核；只发送一次结果。
        deadline: float = time.perf_counter() + SECONDS_PER_BATCH
        while True:
            words: list[list[str]] = [text.lower().split() for text in texts]
            if time.perf_counter() >= deadline:
                break
        return {
            "id": np.array([int(row[-1]) for row in words], dtype=np.int64),
            "tokens": np.array([len(row) for row in words], dtype=np.int64),
            "upstream_pid": np.full(len(words), os.getpid(), dtype=np.int64),
        }


class DownstreamCounter:
    def __call__(self, batch: DataBatch) -> dict[str, NDArray[np.int64]]:
        assert isinstance(batch, dict)
        # 不主动休眠。加完 64 个数后，下游自然要等上游提供下一批。
        return {
            "first_id": batch["id"][:1],
            "rows": np.array([len(batch["id"])], dtype=np.int64),
            "tokens": np.array([batch["tokens"].sum()], dtype=np.int64),
            "upstream_pid": batch["upstream_pid"][:1],
            "downstream_pid": np.array([os.getpid()], dtype=np.int64),
        }


def observe(reports: Iterable[Report]) -> None:
    upstream: set[int] = set()
    downstream: set[int] = set()
    starts: list[int] = []
    tokens: int = 0
    for report in reports:
        upstream.add(report["upstream_pid"])
        downstream.add(report["downstream_pid"])
        starts.append(report["first_id"])
        tokens += report["tokens"]
        assert report["rows"] == BATCH_SIZE
        if len(starts) <= 3 or len(starts) % 10 == 0:
            print(f"完成 {len(starts)}/{BLOCKS} 批  上游 PID={sorted(upstream)}  下游 PID={sorted(downstream)}", flush=True)

    assert sorted(starts) == list(range(0, BLOCKS * BATCH_SIZE, BATCH_SIZE))
    assert tokens == BLOCKS * BATCH_SIZE * 4
    print(f"已核对 {len(starts)} 批，共 {tokens} 个词。")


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

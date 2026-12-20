"""用每批 64 条样本，对照普通 Task 和 Actor 怎样累计样本数。"""

import ray
from ray.actor import ActorHandle

from train_local import start_ray


@ray.remote
def add_batch(total: int, size: int) -> int:
    return total + size


@ray.remote(num_cpus=1)
class SampleCounter:
    def __init__(self) -> None:
        self.total: int = 0

    def add(self, size: int) -> int:
        self.total += size
        return self.total


def main() -> None:
    with start_ray():
        # 两次调用都明确传入起点 0。
        task_refs: list[ray.ObjectRef[int]] = [
            add_batch.remote(0, 64),
            add_batch.remote(0, 64),
        ]
        task_totals: list[int] = ray.get(task_refs)
        print("Task", task_totals)

        # 创建两个实例，主进程各拿到一个句柄。
        a: ActorHandle[SampleCounter] = SampleCounter.remote()
        b: ActorHandle[SampleCounter] = SampleCounter.remote()

        # A 连续收到两批，B 只收到一批。先提交，再一起取结果。
        a_first: ray.ObjectRef[int] = a.add.remote(64)
        a_second: ray.ObjectRef[int] = a.add.remote(64)
        b_first: ray.ObjectRef[int] = b.add.remote(64)
        actor_totals: list[int] = ray.get([a_first, a_second, b_first])
        print("Actor [A1, A2, B1]", actor_totals)

        assert task_totals == [64, 64]
        assert actor_totals == [64, 128, 64]


if __name__ == "__main__":
    main()

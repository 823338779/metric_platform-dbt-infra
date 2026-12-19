"""
05 - @overload 泛型类型重载对照表

要点：
1. 前面的 @overload 只给 IDE / 静态类型检查器查表用（入参特例 -> 精确返回值），运行时不执行。
2. 最后一个不带 @overload 的函数才是运行时唯一执行的实现，其入参和返回值必须是前面所有特例的并集。
3. 通过 @overload 可以避免返回值退化成宽泛的联合类型（如 T | list[T]）。
"""
from typing import Generic, TypeVar, overload

T = TypeVar("T")


# ==========================================
# 1. 函数上的 @overload：根据入参类型精准区分返回值类型
# ==========================================
@overload
def parse_int(raw: str) -> int: ...


@overload
def parse_int(raw: list[str]) -> list[int]: ...


def parse_int(raw: str | list[str]) -> int | list[int]:
    if isinstance(raw, str):
        return int(raw)
    return [int(item) for item in raw]


# ==========================================
# 2. 泛型类方法上的 @overload：传 int 返回 T，传 slice 返回 list[T]
# ==========================================
class SafeList(Generic[T]):
    def __init__(self, items: list[T]) -> None:
        self._items: list[T] = items

    @overload
    def get(self, index: int) -> T: ...

    @overload
    def get(self, index: slice) -> list[T]: ...

    def get(self, index: int | slice) -> T | list[T]:
        return self._items[index]


if __name__ == "__main__":
    # 命中第 1 个 @overload：精确返回 int
    single: int = parse_int("42")
    # 命中第 2 个 @overload：精确返回 list[int]
    many: list[int] = parse_int(["1", "2", "3"])
    print(f"single={single}, many={many}")

    sl: SafeList[str] = SafeList(["a", "b", "c", "d"])
    # 传 int -> 精确返回 str，可以直接调用 str.upper()
    one_item: str = sl.get(0)
    # 传 slice -> 精确返回 list[str]
    sub_items: list[str] = sl.get(slice(1, 3))
    print(f"one_item={one_item.upper()}, sub_items={sub_items}")

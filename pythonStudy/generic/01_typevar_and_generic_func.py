"""
01 - TypeVar 基础与泛型函数（含 Python 3.12+ 新语法对比）

核心规则：
1. TypeVar("T") 里面的字符串必须和左边的变量名完全一致（PEP 484 规范）。
2. 不同函数/类可以放心复用同一个 TypeVar，各自调用时独立推导。
3. 同一个函数签名中，如果需要表示“可以不同的两个类型”，必须使用不同的 TypeVar。
"""
from typing import TypeVar

T = TypeVar("T")
U = TypeVar("U")


# 1. 经典泛型函数（兼容 Python 3.9+）
def first(items: list[T]) -> T:
    return items[0]


def last(items: list[T]) -> T:
    return items[-1]


# 2. 同一函数内：相同 TypeVar 表示类型必须一致；不同 TypeVar 允许类型不同
def pair_same(a: T, b: T) -> tuple[T, T]:
    return (a, b)


def pair_any(a: T, b: U) -> tuple[T, U]:
    return (a, b)


# 3. Python 3.12+ 新语法（无需手动写 TypeVar）
def first_modern[ItemT](items: list[ItemT]) -> ItemT:
    return items[0]


if __name__ == "__main__":
    # 内置泛型容器
    nums: list[int] = [10, 20, 30]
    words: list[str] = ["apple", "banana"]
    scores: dict[str, float] = {"Alice": 95.5, "Bob": 88.0}

    a: int = first(nums)          # T 自动推导为 int
    b: str = last(words)          # T 自动推导为 str（与上面的调用互不影响）
    c: int = first_modern(nums)

    p1: tuple[int, int] = pair_same(1, 2)
    p2: tuple[int, str] = pair_any(1, "hello")

    print(f"a={a}, b={b}, c={c}")
    print(f"p1={p1}, p2={p2}, scores={scores}")

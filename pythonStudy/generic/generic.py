from typing import TypeVar

T = TypeVar("AASDA")
R = TypeVar("AASDA")


def first(items: list[T]) -> T:
    return items[0]


a: int = first([10, 20, 30])      # T 自动推导为 int，返回值精确为 int
b: str = first(["apple", "pear"]) # T 自动推导为 str，返回值精确为 str
"""
04 - 函数类型 Callable、参数规格泛型 ParamSpec 与参数拼接 Concatenate

核心格式：
- Callable[[入参1类型, 入参2类型], 返回值类型]  （注意：只有左边入参带 []，右边返回值不带 []）
- ParamSpec("P")：捕获整套 (*args, **kwargs) 参数签名
- Concatenate[FirstT, P]：把前面的固定参数类型和剩余参数 P 拼接在一起
"""
from typing import Callable, Concatenate, ParamSpec, TypeVar

T = TypeVar("T")
U = TypeVar("U")
P = ParamSpec("P")
R = TypeVar("R")


# ==========================================
# 1. Callable：把函数作为参数传递并保留精确类型
# ==========================================
def transform(value: T, converter: Callable[[T], U]) -> U:
    return converter(value)


# ==========================================
# 2. ParamSpec：透传任意函数签名 (*args, **kwargs)
# ==========================================
def invoke(func: Callable[P, R], *args: P.args, **kwargs: P.kwargs) -> R:
    return func(*args, **kwargs)


# ==========================================
# 3. Concatenate：固定前置参数 + 剩余任意参数 P
# ==========================================
def bind_first(
    func: Callable[Concatenate[T, P], R],
    first_arg: T,
) -> Callable[P, R]:
    def bound(*args: P.args, **kwargs: P.kwargs) -> R:
        return func(first_arg, *args, **kwargs)

    return bound


def format_message(prefix: str, user: str, times: int = 1) -> str:
    return f"[{prefix}] " + (f"Hello {user}! " * times).strip()


def add(a: int, b: int) -> int:
    return a + b


if __name__ == "__main__":
    # 1. Callable 示例
    text: str = transform(123, str)
    length: int = transform("python", len)
    print(f"transform: text={text!r}, length={length}")

    # 2. ParamSpec 示例
    total: int = invoke(add, 10, 20)
    print(f"invoke(add, 10, 20) = {total}")

    # 3. Concatenate 示例：把 prefix 固定为 "INFO"，返回一个只需要 (user, times) 的新函数
    info_msg: Callable[..., str] = bind_first(format_message, "INFO")
    print(info_msg("Alice", times=2))

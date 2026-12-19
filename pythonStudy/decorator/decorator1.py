from functools import wraps
from typing import Callable, Concatenate, ParamSpec, Protocol, TypeVar


class HasLogin(Protocol):
    is_logged_in: bool


SelfT = TypeVar("SelfT", bound=HasLogin)
P = ParamSpec("P")
R = TypeVar("R")


def require_login(
    func: Callable[Concatenate[SelfT, P], R],
) -> Callable[Concatenate[SelfT, P], R]:
    @wraps(func)
    def wrapper(self: SelfT, *args: P.args, **kwargs: P.kwargs) -> R:
        if not self.is_logged_in:
            raise PermissionError("请先登录！")
        return func(self, *args, **kwargs)

    return wrapper
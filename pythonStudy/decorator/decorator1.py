from functools import wraps
from typing import ParamSpec, TypeVar, Callable

P = ParamSpec("P")
R = TypeVar("R")
# Owner = TypeVar("Owner")


def require_login(func:Callable[P, R]) -> Callable[P, R]:
    @wraps(func)
    def wrapper1(self, *args:P.args, **kwargs:P.kwargs)->Callable[P, R]:
        if not self.is_logged_in :
            raise PermissionError()
        return func(self, *args, **kwargs)

    return wrapper1


class BankAccount:
    def __init__(self, balance: float, is_logged_in: bool = False) -> None:
        self.balance: float = balance
        self.is_logged_in: bool = is_logged_in

    @require_login
    def withdraw(self, amount: float) -> float:
        self.balance -= amount
        return self.balance


acc1: BankAccount = BankAccount(balance=100.0, is_logged_in=False)
try:
    acc1.withdraw(20.0)
except PermissionError as e:
    print("拦截成功:", e)  # 拦截成功: 请先登录！

acc2: BankAccount = BankAccount(balance=100.0, is_logged_in=True)
print("剩余余额:", acc2.withdraw(30.0))  # 剩余余额: 70.0
print("方法名:", acc2.withdraw.__name__)  # 方法名: withdraw
"""
01 - 基础装饰器与 @ 语法糖的本质
"""


def my_decorator(func):
    """最简单的装饰器：在原函数执行前后打印提示"""
    def wrapper():
        print("--- 开始执行 ---")
        func()
        print("--- 执行结束 ---")
    return wrapper  # 返回新函数对象（注意不要加括号）


# ==========================================
# 方式一：不用 @ 语法糖（手动包装）
# ==========================================
def say_hello():
    print("Hello!")


# 手动把原函数传给装饰器，并用返回的新函数覆盖原函数名
say_hello = my_decorator(say_hello)


# ==========================================
# 方式二：使用 @ 语法糖（完全等价于方式一）
# ==========================================
@my_decorator
def say_goodbye():
    print("Goodbye!")


if __name__ == "__main__":
    print("【方式一：手动包装】")
    say_hello()

    print("\n【方式二：@ 语法糖】")
    say_goodbye()

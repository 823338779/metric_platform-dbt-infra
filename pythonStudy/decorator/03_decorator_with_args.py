"""
03 - 带参数的装饰器（三层嵌套 & 路由注册原理）
"""
from functools import wraps


# ==========================================
# 1. 三层嵌套：@repeat(times=3)
# ==========================================
def repeat(times):                  # 第 1 层：接收装饰器参数
    def decorator(func):            # 第 2 层：接收被装饰的函数（Python 自动传入）
        @wraps(func)
        def wrapper(*args, **kwargs):  # 第 3 层：接收原函数的调用参数
            result = None
            for i in range(1, times + 1):
                print(f"第 {i}/{times} 次执行 {func.__name__}:")
                result = func(*args, **kwargs)
            return result
        return wrapper
    return decorator


@repeat(times=3)
def greet(name):
    msg = f"Hi, {name}!"
    print("  ", msg)
    return msg


# ==========================================
# 2. 注册型装饰器：不包装，直接返回原函数（Flask/FastAPI 路由原理）
# ==========================================
ROUTES = {}


def route(path):
    def decorator(func):
        print(f"[注册阶段] 将路径 {path!r} 绑定到函数 {func.__name__}")
        ROUTES[path] = func  # 登记到路由表
        return func          # 原封不动返回原函数，零额外调用开销
    return decorator


@route("/home")
def home():
    return "Welcome to Home Page!"


@route("/about")
def about():
    return "About Us"


# 等价于手动执行：
def contact():
    return "Contact: demo@example.com"


temp_dec = route("/contact")  # 第 1 步：传入 path，拿到 decorator
contact = temp_dec(contact)   # 第 2 步：传入 func，完成登记并返回原函数


if __name__ == "__main__":
    print("\n【1. @repeat(times=3) 演示】")
    last_result = greet("Alice")
    print("最后一次返回值:", last_result)

    print("\n【2. @route 路由表模拟请求分发】")
    print("当前路由表:", ROUTES)
    for req_path in ["/home", "/about", "/contact", "/404"]:
        handler = ROUTES.get(req_path)
        if handler:
            print(f"GET {req_path} -> 200 OK: {handler()}")
        else:
            print(f"GET {req_path} -> 404 Not Found")

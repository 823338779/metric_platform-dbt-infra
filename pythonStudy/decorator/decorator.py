ROUTES = {}

def route(path):
    def decorator(func1):
        ROUTES[path] = func1  # 登记一下
        return func1          # 原封不动返回原函数
    return decorator

@route(path="/home")
def home():
    return "Welcome"
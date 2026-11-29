from app import create_app

# gunicorn 入口：单 worker + 多线程，保证租约/事务的内存状态全局一致，
# 同时能并发处理页面轮询与读写请求。
app = create_app()

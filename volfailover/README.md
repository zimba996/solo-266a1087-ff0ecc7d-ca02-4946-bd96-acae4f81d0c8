# 共享卷接管服务（故障迁移独占写演练）

模拟虚机故障迁移场景：两台模拟主机（`host-a` 原主机 / `host-b` 接班主机）
竞争同一个本地数据卷的**独占写权**。服务用 Flask 提供网页与 JSON API，
支持 docker compose 一键启动。

## 它保证的语义

1. **独占写租约（fencing token）**：同一时刻只有一把有效租约；每次「申请」
   产生新代次 `epoch` 和新 token，旧 token 立即永久失效。「续租」不换 token，
   只延长到期时间。
2. **到期即可接管**：租约到期后任何主机都能申请到新代次租约，不需要后台
   回收动作；旧主机存在暂停中的写入也不阻塞接管。
3. **两阶段写入 + 提交前暂停**：写入先 `prepare`（受理，token 固化到事务），
   可 `pause` / `resume`，最后 `commit` 才真正落盘；暂停期间禁止提交。
4. **提交点栅栏**：提交瞬间重新校验受理时的 token。租约已过期或已被新代次
   取代时返回 `409 租约失效`，数据卷保持不变。**即使原主机已重新领到新租约，
   绑定旧 token 的写入照样被拒**。
5. **快照读**：读块在读取开始时锁定当时最新已确认版本号，读取其不可变版本
   文件，返回的一定是读取开始瞬间最近一次确认的完整内容；未提交写入不可见。
6. **真实落盘**：每个数据块在 `data/blocks/<块ID>/` 下按 `v000001、v000002…`
   保存每次确认的完整内容，临时文件 + fsync + 原子 rename，不会读到半块数据。

## 目录结构

```
volfailover/
├── app/
│   ├── __init__.py        # Flask 应用工厂、HTTP 路由、两阶段事务状态机
│   ├── lease.py           # 租约/栅栏令牌管理
│   ├── storage.py         # 本地数据块版本化存储（原子写）
│   └── templates/index.html  # 双主机接管台页面（轮询状态、倒计时、事件日志）
├── tests/
│   ├── test_semantics.py  # 纯标准库语义测试（无需 Flask）
│   ├── test_http_api.py   # Flask test client 端到端 API 测试
│   └── demo_scenario.py   # 对运行中服务的完整故障迁移演练脚本
├── data/                  # 模拟共享数据卷（compose 挂载到容器 /data）
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── wsgi.py                # gunicorn 入口
```

## docker compose 启动

```bash
cd volfailover
docker compose up --build
# 打开 http://localhost:8000
```

页面上每台主机一个面板：申请/续租写权、受理写入、暂停/继续/提交/放弃、
读块；顶部横幅显示当前写权持有者、代次与倒计时，下方列出卷上已确认的块
版本与全量事件日志。租约 TTL 由环境变量 `LEASE_TTL_SECONDS` 控制（默认 20 秒）。

## 不用容器的本地运行

```bash
python -m pip install -r requirements.txt
export VOL_DATA_DIR=./data LEASE_TTL_SECONDS=20
gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 wsgi:app
# 或开发模式：python -m flask --app wsgi run --port 8000
```

注意必须单 worker：租约与暂停事务保存在进程内存中（模拟单一卷管理面）。

## HTTP API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/lease/acquire` | 申请独占写权（无有效租约时才成功，返回新 token） |
| POST | `/api/lease/renew` | 续租（token 不变，延长 TTL） |
| GET  | `/api/state` | 租约状态、进行中事务、块版本、事件日志 |
| POST | `/api/writes/prepare` | 受理写入，事务绑定当前租约 token |
| POST | `/api/writes/<tx>/pause` | 提交前暂停 |
| POST | `/api/writes/<tx>/resume` | 继续暂停的写入 |
| POST | `/api/writes/<tx>/commit` | 提交（token 失效则 409 租约失效） |
| POST | `/api/writes/<tx>/abort` | 放弃写入 |
| GET  | `/api/blocks/<block_id>/read` | 读读取开始时最新确认版的完整内容 |

请求体均为 JSON，写内容用 `data`（UTF-8 文本）或 `data_b64`（二进制）。

## 测试与演练

```bash
# 1) 不依赖 Flask 的核心语义测试（任何 Python 3.11+ 环境）
python3 -I tests/test_semantics.py

# 2) 安装 Flask 后的 API 端到端测试
python3 -I tests/test_http_api.py

# 3) 对已启动服务跑完整故障迁移剧本（约 2*TTL 秒）
python3 -I tests/demo_scenario.py http://127.0.0.1:8000
```

剧本覆盖：A 领租 → 受理写入 → 暂停 → 租约到期 → B 接管并写入确认 →
A 恢复提交被拒（409 租约失效）→ A 重新领到新租约后旧 token 仍被拒 →
读块确认卷上只有 B 的完整确认内容。

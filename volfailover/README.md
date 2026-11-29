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
7. **双块更新（目录块 + 空闲块位图）**：模拟虚机创建文件时同时改写目录块与
   空闲块位图。运维先通过 `read-snapshot` **一次读出两个已有块在同一时点的
   内容与版本**，再带各自读取到的版本号、用有效写租约提交。提交时逐块做
   CAS：任一块自读取后被改写（**哪怕只是被一次单块提交改写**），整组驳回，
   响应里列出冲突块（`details.conflict_blocks`），本次修改均不生效。
8. **组提交的崩溃原子性**：组内所有新内容先写入 `data/journal/staging/` 并
   fsync，再持久化一份 `data/journal/<组>.json` 意图日志，之后才把内容
   rename 到各块并更新 `meta.json`。服务在写入途中退出，重启时
   `BlockStore.recover()` 会按意图日志重做整组，因此这组修改**要么全有、
   要么全无**；已确认的新版重启后仍可读，已有卷可直接继续读写。若应用阶段
   遇到非崩溃的 I/O 错误，则在本进程内回滚整组，同样不留下半组状态。

## 目录结构

```
volfailover/
├── app/
│   ├── __init__.py        # Flask 应用工厂、HTTP 路由、两阶段事务状态机、
│   │                      # 同一时点快照读与双块组提交
│   ├── lease.py           # 租约/栅栏令牌管理
│   ├── storage.py         # 本地数据块版本化存储（原子写、组提交意图日志、恢复）
│   └── templates/index.html  # 双主机接管台 + 双块更新页面
├── tests/
│   ├── test_semantics.py  # 纯标准库语义测试（无需 Flask）
│   ├── test_http_api.py   # Flask test client 端到端 API 测试
│   ├── demo_scenario.py   # 对运行中服务的完整故障迁移 + 双块更新演练脚本
│   └── crash_scenario.py  # 进程级演练：SIGKILL 服务后重启，验证整组全有或全无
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
读块；另有独立的「双块更新」面板：填两个已有块 ID → 同一时点读两块 →
修改两块新内容 → 用当前租约提交，冲突时高亮冲突块。顶部横幅显示当前写权
持有者、代次与倒计时，下方列出卷上已确认的块版本与全量事件日志。租约 TTL
由环境变量 `LEASE_TTL_SECONDS` 控制（默认 20 秒）。

首次使用双块更新前，两个块都需要至少已有 v1：可先用任一主机对两个块各做
一次单块写入并提交。服务只允许更新**已有块**（不存在的块返回 404）。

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
| POST | `/api/writes/prepare-group` | 受理双块更新：每块带 `expected_version`，事务绑定当前租约 token |
| POST | `/api/writes/<tx>/pause` | 提交前暂停 |
| POST | `/api/writes/<tx>/resume` | 继续暂停的写入 |
| POST | `/api/writes/<tx>/commit` | 提交（token 失效则 409 租约失效；双块冲突则 409 并列出冲突块） |
| POST | `/api/writes/<tx>/abort` | 放弃写入 |
| GET  | `/api/blocks/<block_id>/read` | 读读取开始时最新确认版的完整内容 |
| GET  | `/api/blocks/read-snapshot?block_ids=a,b` | 一次读出多个块在同一时点的内容与版本 |

请求体均为 JSON，写内容用 `data`（UTF-8 文本）或 `data_b64`（二进制）。

双块更新的请求示例：

```jsonc
// POST /api/writes/prepare-group
{
  "host_id": "host-a",
  "lease_token": "lease-e000003-...",
  "snapshot_id": "snap-1-ab12cd",              // 可选，来自 read-snapshot
  "blocks": [
    {"block_id": "vol1.dir",    "expected_version": 1, "data": "目录新内容"},
    {"block_id": "vol1.bitmap", "expected_version": 1, "data": "位图新内容"}
  ]
}
```

冲突时提交返回 `409`，`details.conflict_blocks` 形如
`[{"block_id": "vol1.bitmap", "expected_version": 1, "current_version": 2}]`；
组内所有块都保持提交前的版本与内容。

## 测试与演练

```bash
# 1) 不依赖 Flask 的核心语义测试（任何 Python 3.11+ 环境）
python3 -I tests/test_semantics.py

# 2) 安装 Flask 后的 API 端到端测试
python3 -I tests/test_http_api.py

# 3) 对已启动服务跑完整故障迁移 + 双块更新剧本（约 2*TTL 秒）
python3 -I tests/demo_scenario.py http://127.0.0.1:8000

# 4) 进程级崩溃演练：启动真实服务、制造“写入途中退出”的现场、
#    SIGKILL 后重启，验证双块整组全有或全无
python3 -I tests/crash_scenario.py
```

剧本覆盖：A 领租 → 受理写入 → 暂停 → 租约到期 → B 接管并写入确认 →
A 恢复提交被拒（409 租约失效）→ A 重新领到新租约后旧 token 仍被拒 →
读块确认卷上只有 B 的完整确认内容 → 同一时点读双块 → 有效租约提交双块
（同组同时生效）→ 单块改写后双块提交整组驳回并指出冲突块。崩溃演练另外
验证：意图日志落盘后进程被 SIGKILL，重启时整组被补齐，已确认新版仍可读，
旧卷可继续读写。

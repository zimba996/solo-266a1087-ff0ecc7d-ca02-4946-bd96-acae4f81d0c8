"""端到端演练脚本（仅标准库 urllib）：对运行中的服务走一遍故障迁移全流程。

用法：
    python3 -I tests/demo_scenario.py [http://127.0.0.1:8000]

流程：
  1. host-a 申请租约 -> 受理写入 -> 提交前暂停；
  2. 等待租约到期，host-b 申请接管（新代次），写入并提交自己的数据；
  3. host-a 恢复暂停写入并提交 -> 被栅栏拒绝（提示租约失效）；
  4. host-a 自己重新领到新租约，再提交旧事务 -> 仍被拒绝；
  5. 读块确认：卷上是接班主机确认的完整内容。
  6. 双块更新：同一时点读目录块 + 空闲块位图 -> 有效租约提交两块；
     再用单块提交改写其中一块，验证下一次双块提交被整组驳回并指出冲突块。
"""

import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
BLOCK = "vol1.block0"
DIR_BLOCK = "vol1.dir"
BITMAP_BLOCK = "vol1.bitmap"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode())


def step(title):
    print("\n=== " + title)


def main():
    step("0. 健康检查")
    print(call("GET", "/healthz"))
    ttl = call("GET", "/api/state")[1]["lease"]["ttl_seconds"]
    print(f"租约 TTL = {ttl}s")

    step("1. host-a 申请独占写权")
    code, r = call("POST", "/api/lease/acquire", {"host_id": "host-a"})
    print(code, r)
    token_a = r["lease"]["token"]

    step("2. host-a 受理写入并在提交前暂停")
    code, r = call("POST", "/api/writes/prepare",
                   {"host_id": "host-a", "lease_token": token_a,
                    "block_id": BLOCK, "data": "host-a 的暂停写入"})
    print(code, r)
    tx_a = r["transaction"]["transaction_id"]
    print(call("POST", f"/api/writes/{tx_a}/pause", {"host_id": "host-a"}))

    step(f"3. 等待 {ttl + 1}s 让租约到期")
    time.sleep(ttl + 1)

    step("4. host-b（接班主机）申请接管写权")
    code, r = call("POST", "/api/lease/acquire", {"host_id": "host-b"})
    print(code, r)
    assert code == 201, "到期后接班主机应当能立刻领租"
    token_b = r["lease"]["token"]

    step("5. host-b 对同一数据卷实际写入并提交")
    code, r = call("POST", "/api/writes/prepare",
                   {"host_id": "host-b", "lease_token": token_b,
                    "block_id": BLOCK, "data": "host-b 接管后的确认内容"})
    tx_b = r["transaction"]["transaction_id"]
    print(call("POST", f"/api/writes/{tx_b}/commit", {"host_id": "host-b"}))

    step("6. host-a 恢复暂停写入并尝试提交（预期 409 租约失效）")
    print(call("POST", f"/api/writes/{tx_a}/resume", {"host_id": "host-a"}))
    code, r = call("POST", f"/api/writes/{tx_a}/commit", {"host_id": "host-a"})
    print(code, r)
    assert code == 409 and "租约失效" in r["error"]

    step("7. host-b 租约到期，host-a 重新领到新租约；旧事务已终结，旧 token 仍被拒")
    time.sleep(ttl + 1)
    code, r = call("POST", "/api/lease/acquire", {"host_id": "host-a"})
    print(code, r)
    token_a_new = r["lease"]["token"]
    # 7a. 旧事务在首次栅栏时已终结，再次提交返回 404
    code2, r2 = call("POST", f"/api/writes/{tx_a}/commit", {"host_id": "host-a"})
    print("旧事务重试:", code2, r2)
    assert code2 == 404
    # 7b. 关键断言：host-a 现在持有有效新租约，但用受理时的旧 token
    #     发起写入仍被拒「租约失效」
    code3, r3 = call("POST", "/api/writes/prepare",
                     {"host_id": "host-a", "lease_token": token_a,
                      "block_id": BLOCK, "data": "旧 token 的迟到写入"})
    print("旧 token 新写入:", code3, r3)
    assert code3 == 409 and "租约失效" in r3["error"]
    # 7c. 同一台主机用新 token 的新事务完全正常
    code4, r4 = call("POST", "/api/writes/prepare",
                     {"host_id": "host-a", "lease_token": token_a_new,
                      "block_id": "vol1.block1", "data": "新租约新事务"})
    tx_new = r4["transaction"]["transaction_id"]
    print("新 token 新事务:", code4, r4)
    assert code4 == 201
    print(call("POST", f"/api/writes/{tx_new}/commit", {"host_id": "host-a"}))

    step("8. 读块：只应看到 host-b 确认的完整内容")
    code, r = call("GET", f"/api/blocks/{BLOCK}/read")
    print(code, json.dumps(r, ensure_ascii=False, indent=2))
    assert r["data"] == "host-b 接管后的确认内容"

    step("9. 双块更新：先同一时点读出两个已有块的内容与版本")
    # 用当前有效租约（host-a 的新租约）准备两个块
    token = token_a_new
    for block, content in (
        (DIR_BLOCK, "目录：文件 f1 -> 块 0"),
        (BITMAP_BLOCK, "位图：块 0 已占用"),
    ):
        code, r = call("POST", "/api/writes/prepare",
                       {"host_id": "host-a", "lease_token": token,
                        "block_id": block, "data": content})
        if code == 409:  # 租约可能已过期，重新申请一次再继续
            code, r = call("POST", "/api/lease/acquire", {"host_id": "host-a"})
            token = r["lease"]["token"]
            code, r = call("POST", "/api/writes/prepare",
                           {"host_id": "host-a", "lease_token": token,
                            "block_id": block, "data": content})
        assert code == 201, (code, r)
        tx = r["transaction"]["transaction_id"]
        code, r = call("POST", f"/api/writes/{tx}/commit",
                       {"host_id": "host-a"})
        assert code == 201, (code, r)

    code, snap = call(
        "GET", f"/api/blocks/read-snapshot?block_ids={DIR_BLOCK},{BITMAP_BLOCK}")
    print(code, json.dumps(snap, ensure_ascii=False, indent=2))
    assert code == 200 and len(snap["blocks"]) == 2
    versions = {b["block_id"]: b["version"]["version"] for b in snap["blocks"]}
    assert versions[DIR_BLOCK] == 1 and versions[BITMAP_BLOCK] == 1

    step("10. 用有效租约提交两块新内容（同时生效）")
    blocks = [
        {"block_id": DIR_BLOCK, "expected_version": versions[DIR_BLOCK],
         "data": "目录：文件 f1 -> 块 0（新版）"},
        {"block_id": BITMAP_BLOCK, "expected_version": versions[BITMAP_BLOCK],
         "data": "位图：块 0 已占用（新版）"},
    ]
    code, r = call("POST", "/api/writes/prepare-group",
                   {"host_id": "host-a", "lease_token": token,
                    "blocks": blocks, "snapshot_id": snap["snapshot_id"]})
    print(code, r)
    assert code == 201, (code, r)
    txg = r["transaction"]["transaction_id"]
    code, r = call("POST", f"/api/writes/{txg}/commit", {"host_id": "host-a"})
    print(code, r)
    assert code == 201
    group_id = r["group_id"]
    assert {v["version"] for v in r["versions"]} == {2}
    code, snap2 = call(
        "GET", f"/api/blocks/read-snapshot?block_ids={DIR_BLOCK},{BITMAP_BLOCK}")
    assert [b["version"]["version"] for b in snap2["blocks"]] == [2, 2]
    assert {b["version"]["group_id"] for b in snap2["blocks"]} == {group_id}
    assert snap2["blocks"][0]["data"].endswith("（新版）")
    assert snap2["blocks"][1]["data"].endswith("（新版）")

    step("11. 单块提交改写位图后，下一次双块提交被整组驳回")
    code, r = call("POST", "/api/writes/prepare",
                   {"host_id": "host-a", "lease_token": token,
                    "block_id": BITMAP_BLOCK, "data": "位图：被单块提交改写"})
    assert code == 201, (code, r)
    tx_single = r["transaction"]["transaction_id"]
    code, r = call("POST", f"/api/writes/{tx_single}/commit",
                   {"host_id": "host-a"})
    assert code == 201, (code, r)
    # 沿用第 10 步读取到的版本号（目录块 v2、位图 v2）提交，位图已变 v3
    code, r = call("POST", "/api/writes/prepare-group",
                   {"host_id": "host-a", "lease_token": token, "blocks": [
                       {"block_id": DIR_BLOCK, "expected_version": 2,
                        "data": "不应生效的目录"},
                       {"block_id": BITMAP_BLOCK, "expected_version": 2,
                        "data": "不应生效的位图"},
                   ]})
    assert code == 201, (code, r)
    code, r = call(
        "POST", f"/api/writes/{r['transaction']['transaction_id']}/commit",
        {"host_id": "host-a"})
    print(code, r)
    assert code == 409
    assert [c["block_id"] for c in r["details"]["conflict_blocks"]] == [BITMAP_BLOCK]
    # 整组驳回：目录块仍是 v2，本次修改均未生效
    code, snap3 = call(
        "GET", f"/api/blocks/read-snapshot?block_ids={DIR_BLOCK},{BITMAP_BLOCK}")
    assert [b["version"]["version"] for b in snap3["blocks"]] == [2, 3]
    assert snap3["blocks"][0]["data"].endswith("（新版）")

    print("\n全部演练断言通过 ✅")


if __name__ == "__main__":
    main()

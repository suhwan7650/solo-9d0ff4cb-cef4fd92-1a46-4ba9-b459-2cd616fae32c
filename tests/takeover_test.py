#!/usr/bin/env python3
"""接管演练实测脚本(只用标准库,可直接 python3 -I 运行)。

覆盖:
 1. 凭据基础:读盘领凭据,成功接管两块,版本号各 +1;
 2. 同内容写也废凭据:领凭据后对任一目标块写一次"内容相同"的数据,旧凭据提交被拒,
    须重新读盘;写到别的块不影响凭据;
 3. 并发接管:两条链路持同一版凭据并发提交,恰好一方成功,另一方 STALE;
 4. 第二块写盘失败:故障注入后提交,接口 500,两块盘面都恢复原内容、版本回退;
 5. 接管后旧写不回盖:接管前暂扣针对目标块的旧写,接管成功后放行,盘面不变;
 6. 相邻块校验:非相邻/越界块号被拒绝。
"""
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

BASE = os.environ.get("BASE", "http://127.0.0.1:5000")
PASS, FAIL = 0, 0
DETAIL = []


def call(path, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def check(name, cond, extra=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {extra}")
    DETAIL.append((name, bool(cond), extra))


def block_text(b):
    _, r = call("/api/disk")
    blk = next(x for x in r["blocks"] if x["block"] == b)
    return blk["text"], blk["ver"]


def reset():
    call("/api/reset", "POST", {})
    call("/api/takeover/fault", "POST", {"enabled": False})


def scenario_1_basic_takeover():
    print("场景1 凭据领取 + 两块同步成功 + 版本推进")
    reset()
    b = 4
    t0_b1, v0_b1 = block_text(b)
    t0_b2, v0_b2 = block_text(b + 1)
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    check("领取凭据成功", st == 200 and r["ok"], r)
    cred = r["credential"]
    cid = cred["id"]
    check("凭据记录两块版本为初始 v0",
          [x["ver"] for x in cred["blocks"]] == [0, 0], cred)
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": cid,
        "marker_data": "OWNER=host-A", "checkpoint_data": "EPOCH=1;CKPT=ok"})
    check("接管提交成功", st == 200 and r["ok"], r)
    check("返回结果 SUCCESS", r["attempt"]["result"] == "SUCCESS", r)
    t1_b1, v1_b1 = block_text(b)
    t1_b2, v1_b2 = block_text(b + 1)
    check("占用标记块写入新内容", t1_b1 == "OWNER=host-A", t1_b1)
    check("交接检查点块写入新内容", t1_b2 == "EPOCH=1;CKPT=ok", t1_b2)
    check("两块版本各 +1", (v1_b1, v1_b2) == (v0_b1 + 1, v0_b2 + 1),
          (v1_b1, v1_b2))
    # 凭据已失效
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-b", "cred_id": cid,
        "marker_data": "x", "checkpoint_data": "y"})
    check("凭据用过即失效,重复提交被拒(409 STALE)",
          st == 409 and r["attempt"]["result"] == "STALE", (st, r))


def scenario_2_same_content_invalidates():
    print("场景2 任一目标块新写(即使内容相同)废凭据;写别的块不影响")
    reset()
    b = 6
    # 先给两块写点内容,之后才能"写相同内容"
    call("/api/write", "POST", {"link": "link-a", "block": b,
                                "data": "SAME", "mode": "direct"})
    call("/api/write", "POST", {"link": "link-a", "block": b + 1,
                                "data": "SAME2", "mode": "direct"})
    _, before = call("/api/disk")
    ver_b = next(x["ver"] for x in before["blocks"] if x["block"] == b)
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    cid = r["credential"]["id"]
    # 对目标块 b 再写一次完全相同的内容
    st, w = call("/api/write", "POST", {"link": "link-b", "block": b,
                                        "data": "SAME", "mode": "direct"})
    _, after = call("/api/disk")
    ver_b2 = next(x["ver"] for x in after["blocks"] if x["block"] == b)
    txt_b = next(x["text"] for x in after["blocks"] if x["block"] == b)
    check("相同内容写盘后盘面文本不变", txt_b == "SAME", txt_b)
    check("相同内容写盘版本仍 +1", ver_b2 == ver_b + 1, (ver_b, ver_b2))
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": cid,
        "marker_data": "M", "checkpoint_data": "C"})
    check("旧凭据被拒(409 STALE)", st == 409 and r["attempt"]["result"] == "STALE",
          (st, r.get("msg")))
    # 重新读盘 -> 新凭据可用
    st, r2 = call("/api/takeover/credential", "POST", {"marker_block": b})
    cid2 = r2["credential"]["id"]
    # 写到别的块(不相邻)
    other = b + 5
    call("/api/write", "POST", {"link": "link-a", "block": other,
                                "data": "other-block", "mode": "direct"})
    st, r3 = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": cid2,
        "marker_data": "M2", "checkpoint_data": "C2"})
    check("写别的块不影响凭据,新凭据接管成功",
          st == 200 and r3["attempt"]["result"] == "SUCCESS", (st, r3))
    t_b1, _ = block_text(b)
    t_b2, _ = block_text(b + 1)
    check("接管后两块为新内容", (t_b1, t_b2) == ("M2", "C2"), (t_b1, t_b2))


def scenario_3_concurrent():
    print("场景3 两条链路持同一版凭据并发争抢,最多成功一次")
    reset()
    b = 8
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    cid = r["credential"]["id"]
    results = []
    barrier = threading.Barrier(2)

    def worker(link, marker):
        barrier.wait()  # 尽量同时发出
        st, rr = call("/api/takeover/commit", "POST", {
            "link": link, "cred_id": cid,
            "marker_data": marker, "checkpoint_data": "CKPT-" + link})
        results.append((link, st, rr))

    t1 = threading.Thread(target=worker, args=("link-a", "OWNER-A"))
    t2 = threading.Thread(target=worker, args=("link-b", "OWNER-B"))
    t1.start(); t2.start(); t1.join(); t2.join()
    oks = [x for x in results if x[1] == 200 and x[2]["attempt"]["result"] == "SUCCESS"]
    stales = [x for x in results if x[1] == 409 and x[2]["attempt"]["result"] == "STALE"]
    check("并发两方中恰好一方成功", len(oks) == 1, results)
    check("另一方凭据过期失败", len(stales) == 1, results)
    win_link = oks[0][0]
    txt_b, ver_b = block_text(b)
    txt_b2, ver_b2 = block_text(b + 1)
    check("盘面是获胜方内容",
          txt_b == ("OWNER-A" if win_link == "link-a" else "OWNER-B"),
          (win_link, txt_b))
    check("两块版本都只前进一次(各 v1)", (ver_b, ver_b2) == (1, 1),
          (ver_b, ver_b2))
    # 再来一轮:失败方重新读盘后可以接管
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-b", "cred_id": r["credential"]["id"],
        "marker_data": "OWNER-B-2", "checkpoint_data": "CKPT-B2"})
    check("失败方重新读盘后可成功接管",
          st == 200 and r["attempt"]["result"] == "SUCCESS", (st, r))


def scenario_4_second_write_failure():
    print("场景4 第二块写盘故障:整体回滚,两块都读到原内容")
    reset()
    b = 10
    # 预置原内容
    call("/api/write", "POST", {"link": "link-a", "block": b,
                                "data": "ORIG-1", "mode": "direct"})
    call("/api/write", "POST", {"link": "link-a", "block": b + 1,
                                "data": "ORIG-2", "mode": "direct"})
    orig1, v1 = block_text(b)
    orig2, v2 = block_text(b + 1)
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    cid = r["credential"]["id"]
    call("/api/takeover/fault", "POST", {"enabled": True})
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": cid,
        "marker_data": "NEW-1", "checkpoint_data": "NEW-2"})
    check("故障时接口返回 500", st == 500, st)
    check("结果标记 FAILED", r["attempt"]["result"] == "FAILED", r)
    now1, nv1 = block_text(b)
    now2, nv2 = block_text(b + 1)
    check("第一块(标记)回滚为原内容", now1 == orig1 == "ORIG-1", now1)
    check("第二块(检查点)保持原内容", now2 == orig2 == "ORIG-2", now2)
    check("两块版本回退不变", (nv1, nv2) == (v1, v2), (nv1, nv2, v1, v2))
    # 故障是一次性的:版本未变,同一凭据重试应成功
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": cid,
        "marker_data": "NEW-1", "checkpoint_data": "NEW-2"})
    check("故障一次性,重试接管成功",
          st == 200 and r["attempt"]["result"] == "SUCCESS", (st, r))
    t1, _ = block_text(b)
    t2, _ = block_text(b + 1)
    check("重试后两块为新内容", (t1, t2) == ("NEW-1", "NEW-2"), (t1, t2))


def scenario_5_stale_held_writes():
    print("场景5 接管成功后,队列里针对这两块的旧写放行不得回盖")
    reset()
    b = 12
    # 链路闸门暂扣,制造两笔针对目标块的旧写 + 一笔别的块的写
    call("/api/gate/link-a", "POST", {"held": True})
    call("/api/write", "POST", {"link": "link-a", "block": b,
                                "data": "STALE-MARKER", "mode": "direct"})
    call("/api/write", "POST", {"link": "link-a", "block": b + 1,
                                "data": "STALE-CKPT", "mode": "direct"})
    call("/api/write", "POST", {"link": "link-a", "block": b + 3,
                                "data": "OTHER-HELD", "mode": "direct"})
    st, r = call("/api/takeover/credential", "POST", {"marker_block": b})
    cid = r["credential"]["id"]
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-b", "cred_id": cid,
        "marker_data": "FRESH-MARKER", "checkpoint_data": "FRESH-CKPT"})
    check("存在暂扣旧写时接管仍成功",
          st == 200 and r["attempt"]["result"] == "SUCCESS", (st, r))
    check("接管返回作废了 2 笔目标块暂扣写", r["dropped_held"] == 2, r)
    # 放行全部暂扣
    st, r = call("/api/release_all", "POST", {})
    check("全部放行执行成功", st == 200, r)
    t1, _ = block_text(b)
    t2, _ = block_text(b + 1)
    t3, _ = block_text(b + 3)
    check("占用标记块未被旧写回盖", t1 == "FRESH-MARKER", t1)
    check("交接检查点块未被旧写回盖", t2 == "FRESH-CKPT", t2)
    check("别的块暂扣写正常落盘(只拦目标两块)", t3 == "OTHER-HELD", t3)
    # 记录里旧写状态应为 COVERED
    _, stt = call("/api/status")
    recent = stt["recent"]
    covered = [w for w in recent if w["data"] in ("STALE-MARKER", "STALE-CKPT")]
    check("两笔旧写记录状态为被覆盖/作废",
          len(covered) == 2 and all(w["state"] == "COVERED" for w in covered),
          covered)
    call("/api/gate/link-a", "POST", {"held": False})


def scenario_6_validation():
    print("场景6 相邻块与入参校验")
    reset()
    st, r = call("/api/takeover/credential", "POST", {"marker_block": 63})
    check("末块不能作标记块(没有相邻后块)", st == 400, (st, r))
    st, r = call("/api/takeover/credential", "POST", {"marker_block": -1})
    check("负块号被拒", st == 400, (st, r))
    st, r = call("/api/takeover/credential", "POST", {"marker_block": "x"})
    check("非整数块号被拒", st == 400, (st, r))
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": 9999,
        "marker_data": "a", "checkpoint_data": "b"})
    check("不存在的凭据被拒(409 REJECTED)",
          st == 409 and r["attempt"]["result"] == "REJECTED", (st, r))
    st, r = call("/api/takeover/commit", "POST", {
        "link": "link-a", "cred_id": 1,
        "marker_data": "", "checkpoint_data": "b"})
    check("空内容被拒", st == 400, (st, r))
    st, r = call("/api/takeover/fault", "POST", {"enabled": True})
    check("故障注入开关可设置", st == 200 and r["inject_second_fail"] is True, r)
    st, r = call("/api/takeover/fault", "POST", {"enabled": False})
    check("故障注入可关闭", st == 200 and r["inject_second_fail"] is False, r)


def main():
    # 等待服务起来
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            call("/api/status")
            break
        except Exception:
            time.sleep(0.3)
    else:
        print("服务未启动:", BASE)
        sys.exit(2)
    for fn in (scenario_1_basic_takeover, scenario_2_same_content_invalidates,
               scenario_3_concurrent, scenario_4_second_write_failure,
               scenario_5_stale_held_writes, scenario_6_validation):
        fn()
    reset()
    print(f"\n汇总: {PASS} 通过 / {FAIL} 失败")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()

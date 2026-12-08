#!/usr/bin/env python3
"""块盘演练:两条模拟链路共用一个本地盘文件。

演示要点:
- 网页选链路(路径)和块号写入数据,可暂扣或放行写入;
- 随时发起刷盘:发起时已受理(序号 <= 边界)的每笔写入,须已同步到盘文件,
  或被同块后来受理且已同步的写入覆盖,刷盘才报成功;
- 刷盘发起后受理的写入不拖住本轮刷盘;
- 迟到的旧写放行时,若同块已有更新的数据落盘,则丢弃,不得回盖;
- 网页可读取真实盘面(直接从盘文件读出),并显示刷盘结果与仍在等待的写入。

接管演练(两台主机接管共享盘):
- 在网页选相邻两块:前块是"占用标记",后块是"交接检查点";
- 先对两块读盘领取凭据(内容 + 每块单调版本号);任一目标块发生新写落盘,
  哪怕内容完全相同,版本号也会前进,旧凭据即作废,必须重新读盘;
- 再选链路提交两块的新内容:两块版本都与凭据一致才允许进入临界区写盘,
  两条链路凭同一版凭据并发争抢,全局锁 + 乐观版本保证最多一方成功;
- 两块都同步成功才算接管成功;可注入"第二块写盘失败",此时两块整体回滚,
  盘面两块都恢复原内容;
- 接管成功后,队列里针对这两块的旧写一律作废,放行时不得回盖接管结果。
"""
import os
import threading
import time

from flask import Flask, jsonify, render_template, request

DISK_FILE = os.environ.get("DISK_FILE", "/data/disk.img")
BLOCK_SIZE = int(os.environ.get("BLOCK_SIZE", "512"))
NUM_BLOCKS = int(os.environ.get("NUM_BLOCKS", "64"))
LINKS = ("link-a", "link-b")

app = Flask(__name__)
lock = threading.RLock()

STATE = {
    "next_seq": 1,                        # 下一个受理序号(全局递增)
    "writes": [],                         # 全部写入记录(HELD/SYNCED/COVERED)
    "block_seq": [0] * NUM_BLOCKS,        # 每块已落盘的最高受理序号
    "block_ver": [0] * NUM_BLOCKS,        # 每块单调版本:任何落盘(含同内容)都 +1
    "gate": {name: False for name in LINKS},  # True = 链路闸门暂扣中
    "flush": None,                        # 进行中的刷盘
    "flush_history": [],                  # 已完成的刷盘(新的在前)
    "next_flush_id": 1,
    # 接管演练
    "credentials": [],                    # 已领取的凭据(新的在前)
    "next_cred_id": 1,
    "takeover_history": [],               # 已完成的接管尝试(新的在前)
    "next_takeover_id": 1,
    "inject_second_fail": False,          # 故障注入:接管第二块写盘失败
    "log": [],
}


def now():
    return time.time()


def ts(t):
    return time.strftime("%H:%M:%S", time.localtime(t))


def log_event(msg):
    STATE["log"].append({"t": ts(now()), "msg": msg})
    del STATE["log"][:-100]


def ensure_disk():
    """盘文件不存在则创建为零盘;已存在则保留真实盘面,只补齐长度。"""
    os.makedirs(os.path.dirname(DISK_FILE) or ".", exist_ok=True)
    size = BLOCK_SIZE * NUM_BLOCKS
    if not os.path.exists(DISK_FILE):
        with open(DISK_FILE, "wb") as f:
            f.truncate(size)
    elif os.path.getsize(DISK_FILE) < size:
        with open(DISK_FILE, "ab") as f:
            f.truncate(size)


def read_block_raw(b):
    """从盘文件读出一个块的原始字节。"""
    with open(DISK_FILE, "rb") as f:
        f.seek(b * BLOCK_SIZE)
        return f.read(BLOCK_SIZE)


def raw_to_text(raw):
    return raw.split(b"\x00")[0].decode("utf-8", "replace")


def write_block_raw(b, payload):
    """把一个块的原始字节原样写回(接管回滚用)。"""
    with open(DISK_FILE, "r+b") as f:
        f.seek(b * BLOCK_SIZE)
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())


def encode_block(text):
    return text.encode("utf-8", "replace")[:BLOCK_SIZE].ljust(BLOCK_SIZE, b"\x00")


def preview(text, n=24):
    return text if len(text) <= n else text[:n] + "…"


def write_public(w):
    return {
        "seq": w["seq"],
        "link": w["link"],
        "block": w["block"],
        "data": preview(w["data"]),
        "state": w["state"],
        "accepted_at": ts(w["accepted_at"]),
        "note": w.get("note", ""),
    }


def flush_blocking(fl):
    """本轮刷盘仍在等待的写入:序号在边界内且仍被暂扣。"""
    return [w for w in STATE["writes"]
            if w["seq"] <= fl["frontier"] and w["state"] == "HELD"]


def flush_public(fl):
    d = {
        "id": fl["id"],
        "frontier": fl["frontier"],
        "state": fl["state"],
        "started_at": ts(fl["started_at"]),
        "blocking": [write_public(w) for w in
                     sorted(flush_blocking(fl), key=lambda x: x["seq"])]
        if fl["state"] == "OPEN" else [],
    }
    if fl.get("finished_at"):
        d["duration_s"] = round(fl["finished_at"] - fl["started_at"], 1)
    return d


def update_flush():
    """边界内已无暂扣写(均已同步或被覆盖)则本轮刷盘成功。"""
    fl = STATE["flush"]
    if fl and fl["state"] == "OPEN" and not flush_blocking(fl):
        fl["state"] = "DONE"
        fl["finished_at"] = now()
        STATE["flush_history"].insert(0, fl)
        del STATE["flush_history"][10:]
        STATE["flush"] = None
        log_event(
            f"刷盘 #{fl['id']} 成功:序号<={fl['frontier']} 的写入均已落盘或被覆盖,"
            f"耗时 {fl['finished_at'] - fl['started_at']:.1f}s")


def apply_write(w):
    """放行一笔写入。迟到旧写直接丢弃;否则落盘并覆盖同块更旧的暂扣写。须持锁调用。"""
    b = w["block"]
    head = STATE["block_seq"][b]
    if w["seq"] <= head:
        # 同块已有更新的数据落盘,迟到旧写不得回盖
        w["state"] = "COVERED"
        w["resolved_at"] = now()
        w["note"] = f"迟到旧写:块 {b} 已落盘序号 {head},本笔丢弃"
        log_event(f"写入 #{w['seq']}(块{b})是迟到旧写,块上已有序号 {head},丢弃")
        update_flush()
        return
    payload = w["data"].encode("utf-8", "replace")[:BLOCK_SIZE]
    with open(DISK_FILE, "r+b") as f:
        f.seek(b * BLOCK_SIZE)
        f.write(payload.ljust(BLOCK_SIZE, b"\x00"))
        f.flush()
        os.fsync(f.fileno())
    STATE["block_seq"][b] = w["seq"]
    STATE["block_ver"][b] += 1  # 任何新写落盘都推进版本,即使内容与旧内容相同
    w["state"] = "SYNCED"
    w["resolved_at"] = now()
    w["ver_after"] = STATE["block_ver"][b]
    w["note"] = (w["note"] + ";" if w["note"] else "") + \
        f"已同步到盘文件(块{b}版本 v{STATE['block_ver'][b]})"
    log_event(f"写入 #{w['seq']}({w['link']} 块{b})已同步到盘文件,"
              f"块{b}版本推进到 v{STATE['block_ver'][b]}")
    # 同块更旧的暂扣写被本笔覆盖,无需再落盘
    for o in STATE["writes"]:
        if o["state"] == "HELD" and o["block"] == b and o["seq"] < w["seq"]:
            o["state"] = "COVERED"
            o["resolved_at"] = now()
            o["note"] = f"被同块后来受理的序号 {w['seq']} 覆盖"
            log_event(f"暂扣写入 #{o['seq']}(块{b})被同块序号 {w['seq']} 覆盖,免除落盘")
    update_flush()


def prune_writes():
    """记录条数封顶,暂扣中的写永不清理。"""
    ws = STATE["writes"]
    excess = len(ws) - 300
    if excess <= 0:
        return
    kept = []
    for w in ws:
        if excess > 0 and w["state"] != "HELD":
            excess -= 1
            continue
        kept.append(w)
    STATE["writes"] = kept


# ---------------- 页面 ----------------

@app.route("/")
def index():
    return render_template("index.html", links=LINKS,
                           num_blocks=NUM_BLOCKS, block_size=BLOCK_SIZE)


# ---------------- API ----------------

@app.post("/api/write")
def api_write():
    body = request.get_json(force=True, silent=True) or {}
    link = body.get("link")
    data = body.get("data", "")
    mode = body.get("mode", "direct")
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 400
    try:
        block = int(body.get("block"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "msg": "块号须为整数"}), 400
    if not 0 <= block < NUM_BLOCKS:
        return jsonify({"ok": False, "msg": f"块号须在 0~{NUM_BLOCKS - 1} 之间"}), 400
    if not isinstance(data, str) or not data:
        return jsonify({"ok": False, "msg": "数据不能为空"}), 400
    with lock:
        w = {"seq": STATE["next_seq"], "link": link, "block": block,
             "data": data, "state": "HELD", "accepted_at": now(), "note": ""}
        STATE["next_seq"] += 1
        STATE["writes"].append(w)
        prune_writes()
        if len(data.encode("utf-8", "replace")) > BLOCK_SIZE:
            w["note"] = f"超过块长 {BLOCK_SIZE} 字节,落盘时截断;"
        if mode == "hold":
            w["note"] += "提交时暂扣"
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,按请求暂扣")
        elif STATE["gate"][link]:
            w["note"] += "链路闸门暂扣中"
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,链路闸门暂扣")
        else:
            log_event(f"写入 #{w['seq']}({link} 块{block})已受理,直接下发")
            apply_write(w)
        update_flush()
        return jsonify({"ok": True, "write": write_public(w)})


@app.post("/api/release/<int:seq>")
def api_release(seq):
    with lock:
        w = next((x for x in STATE["writes"] if x["seq"] == seq), None)
        if w is None:
            return jsonify({"ok": False, "msg": "写入不存在"}), 404
        if w["state"] != "HELD":
            return jsonify({"ok": False, "msg": "该写入不在暂扣队列"}), 409
        log_event(f"放行写入 #{w['seq']}({w['link']} 块{w['block']})")
        apply_write(w)
        return jsonify({"ok": True, "write": write_public(w)})


@app.post("/api/release_all")
def api_release_all():
    with lock:
        held = [w for w in STATE["writes"] if w["state"] == "HELD"]
        for w in held:
            apply_write(w)
        if held:
            log_event(f"全部放行:{len(held)} 笔暂扣写入已处理")
        return jsonify({"ok": True, "count": len(held)})


@app.post("/api/gate/<link>")
def api_gate(link):
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 404
    body = request.get_json(force=True, silent=True) or {}
    held = bool(body.get("held"))
    with lock:
        STATE["gate"][link] = held
        log_event(f"链路 {link} 闸门:{'暂扣,新写入将排队' if held else '放行'}")
        return jsonify({"ok": True, "link": link, "held": held})


@app.post("/api/flush")
def api_flush():
    with lock:
        update_flush()
        if STATE["flush"] is not None:
            return jsonify({"ok": False, "msg": "已有进行中的刷盘",
                            "flush": flush_public(STATE["flush"])}), 409
        fl = {"id": STATE["next_flush_id"],
              "frontier": STATE["next_seq"] - 1,
              "started_at": now(), "state": "OPEN", "finished_at": None}
        STATE["next_flush_id"] += 1
        STATE["flush"] = fl
        log_event(f"发起刷盘 #{fl['id']}:序号<={fl['frontier']} 的已受理写入须落盘或被覆盖;"
                  f"之后受理的写入不阻塞本轮")
        update_flush()  # 无阻塞时立即成功
        return jsonify({"ok": True})


@app.get("/api/status")
def api_status():
    with lock:
        update_flush()
        held = sorted((w for w in STATE["writes"] if w["state"] == "HELD"),
                      key=lambda x: x["seq"])
        recent = sorted(STATE["writes"], key=lambda x: x["seq"], reverse=True)[:15]
        return jsonify({
            "ok": True,
            "meta": {"disk_file": DISK_FILE, "num_blocks": NUM_BLOCKS,
                     "block_size": BLOCK_SIZE, "next_seq": STATE["next_seq"]},
            "links": [{"name": n, "held": STATE["gate"][n]} for n in LINKS],
            "held": [write_public(w) for w in held],
            "flush": flush_public(STATE["flush"]) if STATE["flush"] else None,
            "last_flush": (flush_public(STATE["flush_history"][0])
                           if STATE["flush_history"] else None),
            "recent": [write_public(w) for w in recent],
            "takeover": {
                "inject_second_fail": STATE["inject_second_fail"],
                "credentials": [cred_public(c) for c in STATE["credentials"][:8]],
                "attempts": [takeover_public(t)
                             for t in STATE["takeover_history"][:8]],
            },
            "log": STATE["log"][-30:][::-1],
        })


@app.get("/api/disk")
def api_disk():
    """读取真实盘面:直接从盘文件读出非零块。"""
    with lock:
        blocks = []
        with open(DISK_FILE, "rb") as f:
            for b in range(NUM_BLOCKS):
                f.seek(b * BLOCK_SIZE)
                raw = f.read(BLOCK_SIZE)
                text = raw.split(b"\x00")[0].decode("utf-8", "replace")
                blocks.append({
                    "block": b,
                    "seq": STATE["block_seq"][b],
                    "ver": STATE["block_ver"][b],
                    "used": len(raw.rstrip(b"\x00")),
                    "text": text[:64],
                    "empty": not any(raw),
                })
        return jsonify({"ok": True, "read_at": ts(now()), "blocks": blocks,
                        "all_versions": STATE["block_ver"][:]})


def cred_public(c):
    return {
        "id": c["id"],
        "marker_block": c["marker_block"],
        "checkpoint_block": c["checkpoint_block"],
        "issued_at": ts(c["issued_at"]),
        "blocks": [
            {"block": x["block"], "role": x["role"], "ver": x["ver"],
             "text": x["text"]}
            for x in c["blocks"]
        ],
        "stale": (c["blocks"][0]["ver"] != STATE["block_ver"][c["marker_block"]]
                  or c["blocks"][1]["ver"] != STATE["block_ver"][c["checkpoint_block"]]),
    }


def takeover_public(t):
    d = {
        "id": t["id"], "link": t["link"],
        "marker_block": t["marker_block"], "checkpoint_block": t["checkpoint_block"],
        "cred_id": t["cred_id"], "result": t["result"],
        "attempted_at": ts(t["attempted_at"]),
        "new_marker": preview(t["new_marker"]),
        "new_checkpoint": preview(t["new_checkpoint"]),
        "detail": t["detail"],
        "vers_after": t.get("vers_after"),
    }
    if t.get("finished_at"):
        d["duration_s"] = round(t["finished_at"] - t["attempted_at"], 2)
    return d


@app.post("/api/takeover/credential")
def api_takeover_credential():
    """读盘领取凭据:对相邻两块真实读盘,记录内容与当前版本。

    任一目标块之后发生新写落盘(哪怕内容相同),其版本号前进,凭据即失效。
    写到别的块不动这两块的版本,不影响凭据。
    """
    body = request.get_json(force=True, silent=True) or {}
    try:
        b1 = int(body.get("marker_block"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "msg": "占用标记块号须为整数"}), 400
    if not 0 <= b1 < NUM_BLOCKS - 1:
        return jsonify({"ok": False,
                        "msg": f"占用标记块号须在 0~{NUM_BLOCKS - 2} 之间,需与后一块相邻"}), 400
    b2 = b1 + 1  # 交接检查点必须是相邻的后一块
    with lock:
        blocks = []
        for b, role in ((b1, "占用标记"), (b2, "交接检查点")):
            raw = read_block_raw(b)
            blocks.append({"block": b, "role": role,
                           "ver": STATE["block_ver"][b],
                           "text": raw_to_text(raw),
                           "_raw": raw})
        cred = {"id": STATE["next_cred_id"], "marker_block": b1,
                "checkpoint_block": b2, "issued_at": now(), "blocks": blocks}
        STATE["next_cred_id"] += 1
        STATE["credentials"].insert(0, cred)
        del STATE["credentials"][20:]
        log_event(f"领取接管凭据 #{cred['id']}:块{b1}(占用标记)v{blocks[0]['ver']}、"
                  f"块{b2}(交接检查点)v{blocks[1]['ver']}")
        return jsonify({"ok": True, "credential": cred_public(cred)})


@app.post("/api/takeover/commit")
def api_takeover_commit():
    """凭凭据提交两块新内容,模拟一台主机接管共享盘。

    - 两块版本都与凭据一致才允许写盘;任一目标块被写过(含同内容写)都须重新读盘;
    - 全局锁 + 乐观版本:两条链路持同一版凭据并发,最多一方成功;
    - 两块都同步成功才算接管成功;第二块故障时两块整体回滚为原内容。
    """
    body = request.get_json(force=True, silent=True) or {}
    link = body.get("link")
    if link not in LINKS:
        return jsonify({"ok": False, "msg": "未知链路"}), 400
    try:
        cred_id = int(body.get("cred_id"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "msg": "凭据号须为整数"}), 400
    new_marker = body.get("marker_data", "")
    new_checkpoint = body.get("checkpoint_data", "")
    if not isinstance(new_marker, str) or not new_marker:
        return jsonify({"ok": False, "msg": "占用标记新内容不能为空"}), 400
    if not isinstance(new_checkpoint, str) or not new_checkpoint:
        return jsonify({"ok": False, "msg": "交接检查点新内容不能为空"}), 400

    attempt = {"id": STATE["next_takeover_id"], "link": link,
               "cred_id": cred_id, "marker_block": None, "checkpoint_block": None,
               "new_marker": new_marker, "new_checkpoint": new_checkpoint,
               "attempted_at": now(), "finished_at": None,
               "result": None, "detail": "", "vers_after": None}
    with lock:
        STATE["next_takeover_id"] += 1
        cred = next((c for c in STATE["credentials"] if c["id"] == cred_id), None)
        if cred is None:
            attempt.update(result="REJECTED", marker_block=-1, checkpoint_block=-1,
                           detail="凭据不存在,请先读盘领取凭据", finished_at=now())
            STATE["takeover_history"].insert(0, attempt)
            del STATE["takeover_history"][20:]
            log_event(f"接管尝试 #{attempt['id']}({link})拒绝:凭据 #{cred_id} 不存在")
            return jsonify({"ok": False, "msg": attempt["detail"],
                            "attempt": takeover_public(attempt)}), 409
        b1, b2 = cred["marker_block"], cred["checkpoint_block"]
        attempt["marker_block"], attempt["checkpoint_block"] = b1, b2
        v1_old, v2_old = cred["blocks"][0]["ver"], cred["blocks"][1]["ver"]
        cur1, cur2 = STATE["block_ver"][b1], STATE["block_ver"][b2]
        if (v1_old, v2_old) != (cur1, cur2):
            changed = [f"块{b1} v{v1_old}→v{cur1}" if cur1 != v1_old else None,
                       f"块{b2} v{v2_old}→v{cur2}" if cur2 != v2_old else None]
            detail = ("凭据已过期:目标块有新写落盘(" +
                      "、".join(x for x in changed if x) + "),请重新读盘领取凭据")
            attempt.update(result="STALE", detail=detail, finished_at=now())
            STATE["takeover_history"].insert(0, attempt)
            del STATE["takeover_history"][20:]
            log_event(f"接管尝试 #{attempt['id']}({link})失败:{detail}")
            return jsonify({"ok": False, "msg": detail,
                            "attempt": takeover_public(attempt)}), 409

        # 版本一致:备份两块原始字节,逐块落盘;任一失败整体回滚
        snap1, snap2 = read_block_raw(b1), read_block_raw(b2)
        fail_injected = STATE["inject_second_fail"]
        try:
            write_block_raw(b1, encode_block(new_marker))
            STATE["block_ver"][b1] += 1
            if fail_injected:
                STATE["inject_second_fail"] = False  # 一次性故障,避免后续演练被卡住
                raise IOError("注入故障:第二块(交接检查点)写盘失败")
            write_block_raw(b2, encode_block(new_checkpoint))
            STATE["block_ver"][b2] += 1
        except OSError as exc:
            # 两块都恢复为接管前的真实内容,版本号也回退
            write_block_raw(b1, snap1)
            write_block_raw(b2, snap2)
            STATE["block_ver"][b1], STATE["block_ver"][b2] = v1_old, v2_old
            detail = (f"第二块写盘失败({exc});两块已整体回滚,盘面恢复原内容,"
                      f"版本保持 v{v1_old}/v{v2_old},凭据仍可复用")
            attempt.update(result="FAILED", detail=detail, finished_at=now(),
                           vers_after=[v1_old, v2_old])
            STATE["takeover_history"].insert(0, attempt)
            del STATE["takeover_history"][20:]
            log_event(f"接管尝试 #{attempt['id']}({link}){detail}")
            return jsonify({"ok": False, "msg": detail,
                            "attempt": takeover_public(attempt)}), 500

        # 两块都同步成功:确认接管。抬高水位并作废针对这两块的暂扣旧写
        watermark = STATE["next_seq"]
        STATE["block_seq"][b1] = max(STATE["block_seq"][b1], watermark)
        STATE["block_seq"][b2] = max(STATE["block_seq"][b2], watermark)
        dropped = 0
        for w in STATE["writes"]:
            if w["state"] == "HELD" and w["block"] in (b1, b2):
                w["state"] = "COVERED"
                w["resolved_at"] = now()
                w["note"] = f"接管 #{attempt['id']} 已成功:块{w['block']} 旧写作废,不得回盖"
                dropped += 1
        detail = (f"两块均同步成功,接管确认;块{b1} v{v1_old}→v{cur1 + 1}、"
                  f"块{b2} v{v2_old}→v{cur2 + 1};队列中 {dropped} 笔针对这两块的旧写已作废")
        attempt.update(result="SUCCESS", detail=detail, finished_at=now(),
                       vers_after=[STATE["block_ver"][b1], STATE["block_ver"][b2]])
        STATE["takeover_history"].insert(0, attempt)
        del STATE["takeover_history"][20:]
        log_event(f"接管 #{attempt['id']}({link})成功:{detail}")
        update_flush()
        return jsonify({"ok": True, "attempt": takeover_public(attempt),
                        "dropped_held": dropped})


@app.post("/api/takeover/fault")
def api_takeover_fault():
    """故障注入开关:开启后,下一次接管提交在写第二块时失败(一次性)。"""
    body = request.get_json(force=True, silent=True) or {}
    enabled = bool(body.get("enabled"))
    with lock:
        STATE["inject_second_fail"] = enabled
        log_event(f"故障注入:第二块写盘失败 {'已开启(下一次接管生效,一次性)' if enabled else '已关闭'}")
        return jsonify({"ok": True, "inject_second_fail": enabled})


@app.post("/api/reset")
def api_reset():
    """清零盘面与全部状态,重新开始一轮演练。"""
    with lock:
        STATE["writes"] = []
        STATE["block_seq"] = [0] * NUM_BLOCKS
        STATE["block_ver"] = [0] * NUM_BLOCKS
        STATE["next_seq"] = 1
        STATE["flush"] = None
        STATE["flush_history"] = []
        STATE["next_flush_id"] = 1
        STATE["gate"] = {n: False for n in LINKS}
        STATE["credentials"] = []
        STATE["next_cred_id"] = 1
        STATE["takeover_history"] = []
        STATE["next_takeover_id"] = 1
        STATE["inject_second_fail"] = False
        with open(DISK_FILE, "r+b") as f:
            f.truncate(0)
            f.truncate(BLOCK_SIZE * NUM_BLOCKS)
            f.flush()
            os.fsync(f.fileno())
        log_event("演练重置:盘面清零,序号与块版本归一,接管凭据清空")
        return jsonify({"ok": True})


ensure_disk()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")),
            threaded=True)

#!/usr/bin/env python3
"""并发压测:N 个线程持同一版凭据同时提交接管,要求恰好 1 成功、N-1 过期。"""
import json
import sys
import threading
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:5000"
N = 8


def call(path, body):
    req = urllib.request.Request(
        BASE + path, data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def main():
    call("/api/reset", {})
    _, r = call("/api/takeover/credential", {"marker_block": 20})
    cid = r["credential"]["id"]
    out = []
    barrier = threading.Barrier(N)

    def worker(i):
        barrier.wait()
        st, rr = call("/api/takeover/commit", {
            "link": "link-a" if i % 2 == 0 else "link-b",
            "cred_id": cid,
            "marker_data": f"OWNER-{i}", "checkpoint_data": f"CKPT-{i}"})
        out.append((i, st, rr["attempt"]["result"]))

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(N)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    success = [x for x in out if x[2] == "SUCCESS"]
    stale = [x for x in out if x[2] == "STALE"]
    print("成功:", success)
    print("过期数:", len(stale))
    req = urllib.request.Request(BASE + "/api/disk")
    disk = json.loads(urllib.request.urlopen(req).read())
    vers = [(b["block"], b["ver"]) for b in disk["blocks"] if b["block"] in (20, 21)]
    print("两块版本:", vers)
    ok = len(success) == 1 and len(stale) == N - 1 and vers == [(20, 1), (21, 1)]
    print("压测结果:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

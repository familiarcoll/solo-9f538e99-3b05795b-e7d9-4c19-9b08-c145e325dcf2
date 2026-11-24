"""实测演示：WebSocket 网关“停读补传”后的换版成功与失败回退。

场景（全部真实子进程 + 真实 WS/HTTP）：
1. 网关经 ws://127.0.0.1:<http>/ws 连接，一次性补传一大批温度，但**完全不读**
   回执（模拟冷库网关先发完再读 / 链路停读）。
2. 服务端 /status 的 ws_accepted_lines 仍应涨满；积压进入 4KiB 内存 + 16KiB
   临时文件队列。
3. 在停读积压上 POST /offset：换版必须快速完成、不被拖住；旧受理行保留旧版号，
   换版后新受理行用新版号；恢复读取后回执 FIFO、不丢不重。
4. 注入新 worker 启动失败，再来一次“停读补传 + /offset”：必须 503 回退，
   WS 与 TCP 都继续按 rev1 服务，积压回执全部 rev1。

运行：
    PYTHONPATH=/tmp/pylibs python tests/ws_manual_reload_demo.py
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, "/tmp/pylibs")

if Path("/tmp/pylibs").is_dir() and "/tmp/pylibs" not in os.environ.get("PYTHONPATH", ""):
    os.environ["PYTHONPATH"] = "/tmp/pylibs" + os.pathsep + os.environ.get("PYTHONPATH", "")

import httpx  # noqa: E402
import websockets  # noqa: E402

from tests.integration_test import Server  # noqa: E402

FAIL_MARKER = Path("/tmp/worker-fail-marker")


async def recv_n(ws, n: int):
    out = []
    for _ in range(n):
        out.append(await asyncio.wait_for(ws.recv(), timeout=30))
    return out


def chunk(text: str, limit: int = 512):
    b = text.encode()
    return [b[i : i + limit].decode() for i in range(0, len(b), limit)]


async def wait_lines(base: str, before: int, delta: int):
    async with httpx.AsyncClient(base_url=base, timeout=5) as cx:
        deadline = time.time() + 20
        while time.time() < deadline:
            st = (await cx.get("/status")).json()
            if st["ws_accepted_lines"] - before >= delta:
                return st
            await asyncio.sleep(0.05)
    raise RuntimeError("accepted lines did not reach target")


async def scenario_success(base: str, port: int) -> None:
    print("\n=== 场景一：停读补传 + 换版成功 ===")
    n_old, n_new = 800, 200
    old_vals = [(-40 + (i % 61)) for i in range(n_old)]
    new_vals = [(i % 61 - 30) for i in range(n_new)]

    st0 = httpx.get(f"{base}/status", timeout=5).json()
    before = st0["ws_accepted_lines"]
    print(f"[初始] pid={st0['pid']} rev={st0['revision']} offset={st0['offset']} "
          f"ws_accepted_lines={before}")

    async with websockets.connect(f"ws://127.0.0.1:{port}/ws", max_size=None) as ws:
        text = "".join(f"{v}\n" for v in old_vals)
        for m in chunk(text):
            await ws.send(m)
        st = await wait_lines(base, before, n_old)
        print(f"[补传] 已发送且服务端受理 {n_old} 行，期间客户端 0 读取；"
              f"/status ws_accepted_lines={st['ws_accepted_lines']} "
              f"ws_sessions={st['ws_sessions']}")

        t0 = time.time()
        r = httpx.post(f"{base}/offset", json={"offset": 5}, timeout=20)
        dt = time.time() - t0
        r.raise_for_status()
        body = r.json()
        print(f"[换版] {dt*1000:.0f}ms -> old_pid={body['old_pid']} "
              f"new_pid={body['pid']} rev={body['revision']} offset={body['offset']} "
              f"（WS 连接留在 HTTP 进程，不随 TCP fd 交接）")
        assert dt < 8

        for v in new_vals:
            await ws.send(f"{v}\n")

        got = await recv_n(ws, n_old + n_new)
    exp = [f"{v},1\n" for v in old_vals] + [f"{v + 5},2\n" for v in new_vals]
    assert got == exp, "success scenario receipt mismatch"
    old_rev = sum(1 for x in got if x.endswith(",1\n"))
    new_rev = sum(1 for x in got if x.endswith(",2\n"))
    print(f"[回执] 恢复读取后收齐 {len(got)} 条，FIFO/不丢不重；"
          f"旧版 rev1={old_rev}（换版前受理），新版 rev2={new_rev}（换版后受理）")
    print("[结论] 停读不阻塞换版，边界版号正确。")


async def scenario_rollback(base: str, port: int) -> None:
    print("\n=== 场景二：停读补传 + 新 worker 失败 -> 回退原版 ===")
    k = 800
    vals = [(-40 + (i % 61)) for i in range(k)]
    st0 = httpx.get(f"{base}/status", timeout=5).json()
    before = st0["ws_accepted_lines"]
    rev0, off0, pid0 = st0["revision"], st0["offset"], st0["pid"]
    async with websockets.connect(f"ws://127.0.0.1:{port}/ws", max_size=None) as ws:
        text = "".join(f"{v}\n" for v in vals)
        for m in chunk(text):
            await ws.send(m)
        await wait_lines(base, before, k)
        print(f"[补传] {k} 行已受理且客户端未读")

        FAIL_MARKER.write_text("x")
        try:
            t0 = time.time()
            r = httpx.post(f"{base}/offset", json={"offset": 99}, timeout=20)
            dt = time.time() - t0
            print(f"[换版] {dt*1000:.0f}ms -> HTTP {r.status_code} {r.text[:120]}")
            assert r.status_code == 503
        finally:
            FAIL_MARKER.unlink(missing_ok=True)

        st = httpx.get(f"{base}/status", timeout=5).json()
        print(f"[回退] status pid={st['pid']} rev={st['revision']} "
              f"offset={st['offset']} alive={st['alive']}")
        assert (st["pid"], st["revision"], st["offset"]) == (pid0, rev0, off0)

        for v in (1, 2, 3):
            await ws.send(f"{v}\n")
        got = await recv_n(ws, k + 3)

    exp = [f"{v + off0},{rev0}\n" for v in vals] + [
        f"{v + off0},{rev0}\n" for v in (1, 2, 3)
    ]
    assert got == exp, "rollback scenario receipt mismatch"
    assert all(x.endswith(f",{rev0}\n") for x in got)
    print(f"[回执] 收齐 {len(got)} 条，全部 rev={rev0}（原版），无丢失/重复")
    print("[结论] 换版失败自动回退，WS 网关连接不断、原版语义不变。")


def main() -> int:
    FAIL_MARKER.unlink(missing_ok=True)

    srv = Server()
    try:
        asyncio.run(scenario_success(srv.base, srv.http_port))
        st = httpx.get(f"{srv.base}/status", timeout=5).json()
        print(f"\n[/status] 当前 rev={st['revision']} "
              f"ws_accepted_lines 累计={st['ws_accepted_lines']}")
    finally:
        srv.stop()

    # 全新进程，干净演示“换版失败 -> 回退原版 rev1”
    srv2 = Server()
    try:
        asyncio.run(scenario_rollback(srv2.base, srv2.http_port))
        st = httpx.get(f"{srv2.base}/status", timeout=5).json()
        print(f"\n[/status] 回退后 rev={st['revision']} offset={st['offset']} "
              f"ws_accepted_lines 累计={st['ws_accepted_lines']}")
        print("\n实测通过：停读补传后的换版与回退均满足要求。")
        return 0
    finally:
        FAIL_MARKER.unlink(missing_ok=True)
        srv2.stop()


if __name__ == "__main__":
    raise SystemExit(main())

"""WebSocket 上报入口端到端 + 缓冲/spool 单元测试（真实子进程 + 真实 WS/HTTP/TCP）。

覆盖任务要求：
- 沿用温度行/回执格式；一条文本消息可多行；半行跨消息补齐；恰好 512B 消息；
- /status 的 WebSocket 累计受理行数；
- 新会话无积压、停读回执发不出去时，仍收完 2048 条 -40..20，并最终 FIFO、
  不丢不重；
- 停读补传积压下换版成功：换版不被拖住，旧受理行旧版、换版后新版；
- 新 worker 失败 -> 503 回退原版，WS 全程原版、不丢不重；
- 慢 WS 不影响其他 WS / TCP 连接；
- 4KiB 应用缓存与 16KiB 临时文件上限、drain/断开清理。

运行：
    PYTHONPATH=/tmp/pylibs python tests/ws_report_test.py
"""
from __future__ import annotations

import asyncio
import os
import socket
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, "/tmp/pylibs")

# 让 spawn 出的服务端子进程也能从 /tmp/pylibs 找到依赖（若依赖已全局安装则无影响）
_extra = "/tmp/pylibs"
if Path(_extra).is_dir() and _extra not in os.environ.get("PYTHONPATH", ""):
    os.environ["PYTHONPATH"] = _extra + os.pathsep + os.environ.get("PYTHONPATH", "")

import httpx  # noqa: E402
import websockets  # noqa: E402

from tests.integration_test import Server, recv_line  # noqa: E402
from app.wsreport import (  # noqa: E402
    ReceiptOutbox,
    WS_SEND_CACHE_CAP,
    WS_SPOOL_CAP,
)

FAIL_MARKER = Path("/tmp/worker-fail-marker")
results: list[tuple[str, bool, str]] = []


def check(name: str, fn) -> None:
    try:
        fn()
        results.append((name, True, ""))
        print(f"PASS  {name}")
    except Exception as exc:  # noqa: BLE001
        results.append((name, False, repr(exc)))
        print(f"FAIL  {name}: {exc!r}")


def ws_url(srv: Server, path: str = "/ws") -> str:
    return f"ws://127.0.0.1:{srv.http_port}{path}"


def status(srv: Server) -> dict:
    return httpx.get(f"{srv.base}/status", timeout=5).json()


async def wait_accepted_async(
    srv: Server, before: int, delta: int, timeout: float = 20
) -> dict:
    deadline = time.time() + timeout
    st: dict = {}
    async with httpx.AsyncClient(base_url=srv.base, timeout=5) as cx:
        while time.time() < deadline:
            st = (await cx.get("/status")).json()
            if int(st.get("ws_accepted_lines", 0)) - before >= delta:
                return st
            await asyncio.sleep(0.05)
    raise AssertionError(
        f"accepted {st.get('ws_accepted_lines')} - {before} < {delta} "
        f"within {timeout}s"
    )


async def recv(ws, t: float = 20.0) -> str:
    return await asyncio.wait_for(ws.recv(), t)


def chunk_text(text: str, limit: int = 512) -> list[str]:
    data = text.encode()
    return [data[i : i + limit].decode() for i in range(0, len(data), limit)]


def list_spool(spool: str) -> list[str]:
    return [f for f in os.listdir(spool) if f.startswith("temp-ws-spool-")]


# ---------------- 1. 帧/格式/半行/512/坏行 ----------------
def t_framing_and_format() -> None:
    srv: Server | None = Server()
    try:
        before = status(srv)["ws_accepted_lines"]

        async def run() -> None:
            async with websockets.connect(ws_url(srv)) as ws:
                await ws.send("25\n-3\n100\n")
                assert await recv(ws) == "25,1\n"
                assert await recv(ws) == "-3,1\n"
                assert await recv(ws) == "100,1\n"

                # 半行跨消息补齐
                await ws.send("4")
                await asyncio.sleep(0.15)
                await ws.send("2\n")
                assert await recv(ws) == "42,1\n"

                # 恰好 512B 的单条消息：256 个 "0\n"
                msg = "0\n" * 256
                assert len(msg.encode()) == 512
                await ws.send(msg)
                for _ in range(256):
                    assert await recv(ws) == "0,1\n"

                # 坏行丢弃，好行照常
                await ws.send("abc\n1_0\n7\n")
                assert await recv(ws) == "7,1\n"

        asyncio.run(run())
        st = status(srv)
        assert st["ws_accepted_lines"] - before == 3 + 1 + 256 + 1
        for key in ("websocket_accepted_lines", "ws_lines_accepted", "ws"):
            assert key in st, key
        srv.stop()
        srv = None
    finally:
        if srv is not None:
            srv.stop()


# ---------------- 2. 2048 条停读补传 ----------------
def t_2048_no_read() -> None:
    spool = tempfile.mkdtemp(prefix="ws-spool-test-")
    os.environ["WS_SPOOL_DIR"] = spool
    srv: Server | None = Server()
    try:
        vals = [-40 + (i % 61) for i in range(2048)]
        before = status(srv)["ws_accepted_lines"]

        async def run() -> list[str]:
            got: list[str] = []
            async with websockets.connect(ws_url(srv), max_size=None) as ws:
                text = "".join(f"{v}\n" for v in vals)
                for m in chunk_text(text, 512):  # 每条 <=512B
                    await ws.send(m)
                # 应用层完全不 recv 回执；/status 受理计数仍须到 2048
                await wait_accepted_async(srv, before, 2048, timeout=20)
                for _ in range(2048):
                    got.append(await recv(ws, 20))
            return got

        t0 = time.time()
        got = asyncio.run(run())
        elapsed = time.time() - t0
        exp = [f"{v},1\n" for v in vals]
        assert len(got) == 2048, len(got)
        assert got == exp, "2048 receipts not exact FIFO/once"
        leftovers = list_spool(spool)  # drain + 断开后临时文件须清干净
        assert not leftovers, f"spool leftovers: {leftovers}"
        print(f"\n    [2048] accepted+drained in {elapsed:.2f}s, spool clean")
        srv.stop()
        srv = None
    finally:
        if srv is not None:
            srv.stop()
        os.environ.pop("WS_SPOOL_DIR", None)


# ---------------- 3. 精确换版边界（两条 WS） ----------------
def t_reload_boundary() -> None:
    srv: Server | None = Server()
    try:
        async def run() -> None:
            async with websockets.connect(ws_url(srv)) as a, \
                       websockets.connect(ws_url(srv)) as b:
                await a.send("25\n")
                assert await recv(a) == "25,1\n"
                await b.send("7")          # 只有半行
                await a.send("30\n")       # 完整行，先不读
                await asyncio.sleep(0.3)    # 确保服务端已读到换行
                r = httpx.post(f"{srv.base}/offset", json={"offset": 10}, timeout=15)
                assert r.status_code == 200, r.text
                assert r.json()["revision"] == 2
                assert await recv(a) == "30,1\n"   # 换版前完整行 -> 旧版
                await b.send("3\n")
                assert await recv(b) == "83,2\n"   # 跨版半行补齐 -> 新版
                await a.send("25\n")
                assert await recv(a) == "35,2\n"

        asyncio.run(run())
        srv.stop()
        srv = None
    finally:
        if srv is not None:
            srv.stop()


# ---------------- 4. 停读积压下换版成功 + 其他连接隔离 ----------------
def t_stopread_reload_success() -> None:
    srv: Server | None = Server()
    try:
        n_old, n_new = 500, 120
        old_vals = [i % 41 - 20 for i in range(n_old)]
        new_vals = [i % 21 for i in range(n_new)]
        before = status(srv)["ws_accepted_lines"]

        async def run() -> None:
            async with websockets.connect(ws_url(srv)) as slow, \
                       websockets.connect(ws_url(srv)) as fast:
                text = "".join(f"{v}\n" for v in old_vals)
                for m in chunk_text(text, 512):
                    await slow.send(m)
                await wait_accepted_async(srv, before, n_old)  # 全部受理，未读回执

                t0 = time.time()
                r = httpx.post(f"{srv.base}/offset", json={"offset": 5}, timeout=20)
                dt = time.time() - t0
                assert r.status_code == 200, r.text
                newrev = r.json()["revision"]
                assert newrev == 2 and dt < 8, f"reload blocked? {dt:.2f}s"

                # 另一条快速 WS 与 TCP 连接不受影响
                await fast.send("10\n")
                assert await recv(fast) == f"15,{newrev}\n"
                ts = socket.create_connection(("127.0.0.1", srv.tcp_port), timeout=5)
                ts.settimeout(5)
                ts.sendall(b"50\n")
                assert recv_line(ts) == f"55,{newrev}\n".encode()
                ts.close()

                for v in new_vals:
                    await slow.send(f"{v}\n")
                got = []
                while len(got) < n_old + n_new:
                    got.append(await recv(slow, 20))

                exp = [f"{v},1\n" for v in old_vals] + [
                    f"{v + 5},{newrev}\n" for v in new_vals
                ]
                assert got == exp, "slow session FIFO/revision mismatch"

        asyncio.run(run())
        srv.stop()
        srv = None
    finally:
        if srv is not None:
            srv.stop()


# ---------------- 5. 换版失败回退，WS 全程原版 ----------------
def t_stopread_rollback() -> None:
    FAIL_MARKER.unlink(missing_ok=True)
    srv: Server | None = Server()
    try:
        k = 500
        vals = [-40 + (i % 61) for i in range(k)]
        before = status(srv)["ws_accepted_lines"]

        async def run() -> None:
            async with websockets.connect(ws_url(srv)) as ws:
                text = "".join(f"{v}\n" for v in vals)
                for m in chunk_text(text, 512):
                    await ws.send(m)
                await wait_accepted_async(srv, before, k)

                FAIL_MARKER.write_text("x")  # 让新 worker 启动即死
                try:
                    r = httpx.post(
                        f"{srv.base}/offset", json={"offset": 99}, timeout=20
                    )
                    assert r.status_code == 503, r.status_code
                finally:
                    FAIL_MARKER.unlink(missing_ok=True)

                st = status(srv)
                assert st["revision"] == 1 and st["offset"] == 0 and st["alive"]

                for v in (1, 2, 3):  # 回退后继续原版受理
                    await ws.send(f"{v}\n")

                got = []
                while len(got) < k + 3:
                    got.append(await recv(ws, 20))
                exp = [f"{v},1\n" for v in vals] + [f"{v},1\n" for v in (1, 2, 3)]
                assert got == exp, "rollback receipts mismatch"

            r = httpx.post(f"{srv.base}/offset", json={"offset": 9}, timeout=20)
            assert r.status_code == 200, r.text
            assert r.json()["revision"] == 2

        asyncio.run(run())
        srv.stop()
        srv = None
    finally:
        FAIL_MARKER.unlink(missing_ok=True)
        if srv is not None:
            srv.stop()


# ---------------- 6. outbox 4KiB/16KiB/FIFO/清理（无需子进程） ----------------
def t_outbox_caps() -> None:
    async def run() -> None:
        d = tempfile.mkdtemp(prefix="ws-outbox-unit-")
        ob = ReceiptOutbox(1, spool_dir=d)

        # 流式写入：内存正文恒 <=4KiB，文件恒 <=16KiB
        for i in range(2000):
            rec = f"{-40 + (i % 61)},1\n".encode()
            await ob.reserve(len(rec))
            ob.put_all([rec])
            assert ob.memory_body_bytes() <= WS_SEND_CACHE_CAP
            assert ob.file_size() <= WS_SPOOL_CAP

        # FIFO 全部读出，内容与顺序一致
        out: list[bytes] = []
        while True:
            r = ob.get_nowait()
            if r is None:
                break
            out.append(r)
        assert out == [f"{-40 + (i % 61)},1\n".encode() for i in range(2000)]
        assert ob.path() is None and ob.file_size() == 0
        assert not list_spool(d)

        # 2048 条最坏 "-40,1\n"（6B）=12288B，一次性预留也必须成立
        recs = [b"-40,1\n"] * 2048
        assert sum(map(len, recs)) == 12288 < WS_SPOOL_CAP
        await ob.reserve(sum(map(len, recs)))
        ob.put_all(recs)
        assert ob.file_size() <= WS_SPOOL_CAP
        n = 0
        while ob.get_nowait() is not None:
            n += 1
        assert n == 2048
        assert not list_spool(d)

        # 背压：占满 16KiB 文件后，新 reserve 必须等待；drain 后唤醒
        d3 = tempfile.mkdtemp(prefix="ws-outbox-bp-")
        ob3 = ReceiptOutbox(3, spool_dir=d3)
        block = b"a" * WS_SPOOL_CAP
        await ob3.reserve(len(block))
        ob3.put_all([block])
        assert ob3.file_size() == WS_SPOOL_CAP

        waiter = asyncio.create_task(ob3.reserve(16))
        await asyncio.sleep(0.1)
        assert not waiter.done(), "reserve should block while spool full"
        drained = ob3.get_nowait()  # 整条读出并删除文件 -> 唤醒
        assert drained == block
        await asyncio.wait_for(waiter, timeout=2)
        ob3.put_all([b"0" * 16])
        assert ob3.memory_body_bytes() == 16

        # close 立即清理文件并唤醒等待者
        d4 = tempfile.mkdtemp(prefix="ws-outbox-close-")
        ob4 = ReceiptOutbox(4, spool_dir=d4)
        big = b"z" * 8000
        await ob4.reserve(len(big))
        ob4.put_all([big])
        assert ob4.path() is not None
        w4 = asyncio.create_task(ob4.reserve(100))
        await asyncio.sleep(0.05)
        ob4.close()
        await asyncio.wait_for(w4, timeout=2)  # 不挂死
        assert not list_spool(d4)

    asyncio.run(run())


# ---------------- 7. 大洪水停读：spool 文件 <=16KiB，断开清理 ----------------
def t_flood_spool_file_and_cleanup() -> None:
    spool = tempfile.mkdtemp(prefix="ws-flood-test-")
    os.environ["WS_SPOOL_DIR"] = spool
    srv: Server | None = Server()
    try:
        async def run() -> bool:
            observed = False
            ws = await websockets.connect(ws_url(srv), max_size=None)
            try:
                i = 0
                deadline = time.time() + 8
                while time.time() < deadline and not observed:
                    # 约 4KiB 一批（超出 512 协议上限，验证服务端宽松不丢；
                    # 常规网关会自行切成 <=512B）
                    buf = "".join(f"{(i + j) % 61 - 40}\n" for j in range(900))
                    i += 900
                    try:
                        await asyncio.wait_for(ws.send(buf), timeout=2)
                    except (asyncio.TimeoutError, websockets.WebSocketException):
                        pass  # 客户端也被背压；spool 大概率已生成
                    for f in list_spool(spool):
                        sz = os.path.getsize(os.path.join(spool, f))
                        assert sz <= WS_SPOOL_CAP, f"spool too big {sz}"
                        observed = True
                        break
                return observed
            finally:
                await ws.close()

        observed = asyncio.run(run())
        assert observed, "never observed a spool file under no-read flood"
        print("\n    [flood] spool observed and always <=16KiB")

        deadline = time.time() + 5
        while time.time() < deadline and list_spool(spool):
            time.sleep(0.1)
        assert not list_spool(spool), "leftover spool after disconnect"
        srv.stop()
        srv = None
    finally:
        if srv is not None:
            srv.stop()
        os.environ.pop("WS_SPOOL_DIR", None)


def main() -> int:
    FAIL_MARKER.unlink(missing_ok=True)
    cases = [
        ("WS framing/multiline/halfline/512/bad-lines", t_framing_and_format),
        ("WS 2048 temperatures accepted while not reading", t_2048_no_read),
        ("WS reload revision boundary", t_reload_boundary),
        ("WS stop-read backlog + successful reload + isolation",
         t_stopread_reload_success),
        ("WS stop-read + failed reload rollback", t_stopread_rollback),
        ("outbox 4KiB/16KiB FIFO and cleanup (unit)", t_outbox_caps),
        ("flood spool <=16KiB and cleanup on disconnect",
         t_flood_spool_file_and_cleanup),
    ]
    for name, fn in cases:
        check(name, fn)
    failed = [(n, err) for n, ok, err in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    for n, err in failed:
        print(" -", n, "->", err)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())

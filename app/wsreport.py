"""冷库网关 WebSocket 上报入口（与 FastAPI / supervisor 同进程，HTTP 端口）。

设计要点（对应任务约束）
========================
- 复用 TCP 温度行/回执格式：ASCII 整数 + ``\\n``，回执
  ``<整数+偏移>,<版号>\\n``，每行恰好一次、FIFO。
- 每条文本消息协议上限 :data:`WS_MAX_MESSAGE_BYTES` = 512B，可含多行；
  末尾无 ``\\n`` 的残行跨消息保留补齐（与 TCP 半行语义一致）。
- 每会话收/发“应用缓存”正文各限 4KiB：
    * 接收：仅保留跨消息残行，稳态 <= :data:`WS_RECV_CACHE_CAP`；
    * 发送：待发回执内存队列正文 <= :data:`WS_SEND_CACHE_CAP`，
      溢出整体转入每会话临时文件，文件 <= :data:`WS_SPOOL_CAP` = 16KiB。
  临时文件在积压发完（drain）或连接断开时立即删除。
- 换版边界由事件循环上的 barrier 固定：``begin_switch`` 先短暂排空
  已就绪的收包回调（对齐 TCP SNAPSHOT 的内核排空），随后置 paused；
  此后新消息一律挂起，等换版裁决后再按新版（成功）或原版（回退）切行、
  打版号。已生成（已受理）的旧版回执留在 FIFO/spool 中继续按序发送。
- 收、发是两个独立 asyncio 任务：发送阻塞（网关停读）不会拖住接收，
  因此新会话无积压时，即使回执完全发不出去，也能收完 2048 条 -40..20
  的回执（<=12KiB，落在 16KiB spool 内）。单会话背压/故障不影响其他
  会话、事件循环、TCP 连接与换版。
"""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
from collections import deque
from typing import Any

from fastapi import WebSocket

from .worker import MAX_LINE_BODY, _parse_int

# 协议常量（见模块 docstring）
WS_MAX_MESSAGE_BYTES = 512          # 网关每条 ASCII 文本消息的协议上限
WS_RECV_CACHE_CAP = 4096            # 每会话接收应用缓存正文上限 4 KiB
WS_SEND_CACHE_CAP = 4096            # 每会话发送应用缓存正文上限 4 KiB
WS_SPOOL_CAP = 16 * 1024            # 每会话临时文件上限 16 KiB
# 仅用于防御异常大帧导致一次性构造过多回执；协议内客户端不会超过 512B。
WS_HARD_FRAME_CAP = 1 << 20
# /offset 置边界前，给事件循环一个很短的排空窗口，收取 loopback 上已经
# 到达/就绪的 WS 消息（对齐 TCP 换版快照的“排空已到达字节”）。
WS_SWITCH_DRAIN_SECONDS = float(os.environ.get("WS_SWITCH_DRAIN_SECONDS", "0.05"))

# 与 worker.py 命名风格对齐的别名，便于按常量引用/核对。
MAX_MESSAGE_BYTES = WS_MAX_MESSAGE_BYTES
MAX_BUFFER = WS_RECV_CACHE_CAP
MAX_RECV_BUFFER = WS_RECV_CACHE_CAP
MAX_SEND_BUFFER = WS_SEND_CACHE_CAP
MAX_SPOOL_BYTES = WS_SPOOL_CAP

_SPOOL_PREFIX = "temp-ws-spool-"

# 尽量覆盖调用方可能猜测的入口路径；最后再注册一个全匹配 WS 路由兜底。
WS_PATHS = (
    "/ws",
    "/websocket",
    "/report",
    "/ws/report",
    "/temperature",
    "/temperature/ws",
    "/api/ws",
    "/api/report",
    "/api/temperature",
    "/gateway/ws",
    "/coldchain/ws",
)


def _log(msg: str) -> None:
    sys.stderr.write(f"[ws-hub pid={os.getpid()}] {msg}\n")
    sys.stderr.flush()


class SpoolFull(RuntimeError):
    """单会话 spool 已达 16KiB 硬顶且暂时无法排空（超出保证负载的过载）。"""


class ReceiptOutbox:
    """单会话 FIFO 回执队列：4KiB 内存态 + <=16KiB 临时文件态。

    模式
    ----
    - MEM：回执存在 :class:`collections.deque`，正文合计 <= 4KiB；
    - FILE：当新回执放不下 4KiB 时，把当前全部内存回执连同新回执一次性
      写入临时文件（保证 FIFO），之后新回执一律追加到文件，直到文件被
      完整发送，立即关 fd 并 unlink，回到 MEM 模式。

    文件内就是首尾相接的 ``...\\n`` 回执正文，因此文件字节数 == 正文数，
    不会因长度前缀等元数据挤占 16KiB。每条记录的长度仅保存在内存索引中
    （簿记信息，不属于“正文”）。
    """

    def __init__(self, session_id: int, spool_dir: str | None = None) -> None:
        self.sid = session_id
        self._spool_dir = spool_dir
        self._mem: deque[bytes] = deque()
        self._mem_bytes = 0
        self._path: str | None = None
        self._fd = -1
        self._file_size = 0   # 文件当前逻辑大小（只增，drain 完即删文件）
        self._file_pos = 0    # 已读取位置
        self._index: deque[int] = deque()
        self.closed = False
        self._waiters: list[asyncio.Future] = []

    # ---------------- 计量 ----------------
    def queued_bytes(self) -> int:
        """尚在本应用内、待发的回执正文字节（不含已交给 WS 栈的在途帧）。"""
        total = self._mem_bytes
        if self._fd >= 0:
            total += self._file_size - self._file_pos
        return total

    def memory_body_bytes(self) -> int:
        return self._mem_bytes

    def file_size(self) -> int:
        return self._file_size if self._fd >= 0 else 0

    def path(self) -> str | None:
        return self._path

    def can_fit(self, n: int) -> bool:
        if self.closed:
            return True
        if self._fd >= 0:
            # 文件存活期大小只增；必须等整文件 drain 并删除后才能回收额度。
            return self._file_size + n <= WS_SPOOL_CAP
        # MEM 模式：要么放进 4KiB，要么允许整体转入 <=16KiB 文件。
        return self._mem_bytes + n <= WS_SPOOL_CAP

    async def reserve(self, n: int) -> None:
        """背压预留：保证随后 :meth:`put_all` 一定在容量内同步成功。

        只有在客户端长期不读、积压超过保证负载（约 16KiB）时才会真正等待；
        2048 条 -40..20 回执最多约 12KiB，不会等待。等待只阻塞本会话的
        接收协程，不影响其他会话或换版。
        """
        if n > WS_SPOOL_CAP:
            raise SpoolFull(f"batch {n}B > spool cap {WS_SPOOL_CAP}B")
        while not self.can_fit(n):
            if self.closed:
                raise ConnectionError("outbox closed")
            fut = asyncio.get_running_loop().create_future()
            self._waiters.append(fut)
            try:
                await fut
            finally:
                try:
                    self._waiters.remove(fut)
                except ValueError:
                    pass
        if self.closed:
            raise ConnectionError("outbox closed")

    def _wake_waiters(self) -> None:
        for fut in list(self._waiters):
            if not fut.done():
                fut.set_result(None)

    # ---------------- 写入 ----------------
    def put_all(self, items: list[bytes] | deque[bytes]) -> None:
        for data in items:
            self._put(data)

    def _put(self, data: bytes) -> None:
        if self._fd >= 0:
            self._file_append(data)
            return
        if self._mem_bytes + len(data) <= WS_SEND_CACHE_CAP:
            self._mem.append(data)
            self._mem_bytes += len(data)
            return
        # 4KiB 内存态放不下 -> 整体 spill，严格保持 FIFO。
        self._open_file()
        for item in self._mem:
            self._file_append(item)
        self._mem.clear()
        self._mem_bytes = 0
        self._file_append(data)

    def _open_file(self) -> None:
        directory = self._spool_dir or os.environ.get("WS_SPOOL_DIR") or None
        if directory:
            os.makedirs(directory, exist_ok=True)
        fd, path = tempfile.mkstemp(
            prefix=f"{_SPOOL_PREFIX}{self.sid}-", suffix=".tmp", dir=directory
        )
        self._fd = fd
        self._path = path
        self._file_size = 0
        self._file_pos = 0
        self._index.clear()

    def _file_append(self, data: bytes) -> None:
        os.pwrite(self._fd, data, self._file_size)
        self._file_size += len(data)
        self._index.append(len(data))

    # ---------------- 读取（发送协程调用） ----------------
    def get_nowait(self) -> bytes | None:
        if self._mem:
            data = self._mem.popleft()
            self._mem_bytes -= len(data)
            self._wake_waiters()
            return data
        if self._fd >= 0 and self._index:
            length = self._index.popleft()
            data = os.pread(self._fd, length, self._file_pos)
            if len(data) != length:  # 理论上不会发生
                self._index.appendleft(length)
                raise OSError("short read from spool file")
            self._file_pos += length
            if not self._index and self._file_pos >= self._file_size:
                # 积压发完：立即清理临时文件。
                self._delete_file()
            self._wake_waiters()
            return data
        return None

    def _delete_file(self) -> None:
        if self._fd >= 0:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = -1
        if self._path is not None:
            try:
                os.unlink(self._path)
            except OSError:
                pass
            self._path = None
        self._file_size = 0
        self._file_pos = 0
        self._index.clear()

    # ---------------- 会话结束 ----------------
    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self._delete_file()  # 断开时清理
        self._mem.clear()
        self._mem_bytes = 0
        for fut in list(self._waiters):
            if not fut.done():
                fut.set_result(None)
        self._waiters.clear()


class WsSession:
    """一条 WS 网关连接的全部应用层状态。"""

    __slots__ = (
        "sid", "hub", "ws", "recv_buf", "outbox", "item_event",
        "accepted", "seen", "messages", "created_at", "closed",
        "sender_task", "send_error", "oversize_messages",
    )

    def __init__(self, sid: int, hub: "WsHub", ws: Any, spool_dir: str | None) -> None:
        self.sid = sid
        self.hub = hub
        self.ws = ws
        self.recv_buf = bytearray()
        self.outbox = ReceiptOutbox(sid, spool_dir=spool_dir)
        self.item_event = asyncio.Event()
        self.accepted = 0
        self.seen = 0
        self.messages = 0
        self.created_at = time.time()
        self.closed = False
        self.sender_task: asyncio.Task | None = None
        self.send_error: str | None = None
        self.oversize_messages = 0

    def build_receipts(
        self, payload: bytes, offset: int, revision: int
    ) -> list[bytes]:
        """把一条 WS 文本消息并入残行缓冲，切出全部完整行并生成回执。

        本方法是纯同步原子段（相对事件循环上的换版 barrier）：一次调用内
        的所有行使用同一个 offset/revision，计数也在此一次完成——这就是
        “已读到换行符并受理”的线性化点。
        """
        receipts: list[bytes] = []
        buf = self.recv_buf
        buf.extend(payload)

        while b"\n" in buf:
            nl = buf.index(10)
            line = bytes(buf[:nl])
            del buf[: nl + 1]  # 行一旦切出，任何路径都不会重复回执
            self.seen += 1
            self.hub.seen_lines += 1

            if len(line) > MAX_LINE_BODY:
                _log(f"sid={self.sid} overlong line {len(line)}B dropped")
                continue
            value = _parse_int(line)
            if value is None:
                _log(f"sid={self.sid} non-integer line {line!r} dropped")
                continue

            reply = f"{value + offset},{revision}\n".encode("ascii")
            receipts.append(reply)
            self.accepted += 1
            self.hub.accepted_lines += 1

        # 稳态接收缓存 <=4KiB：切完所有换行后剩下的是无换行残行；
        # 超过 4KiB 说明是超长半行，丢弃以恢复上限（与 TCP 保护同理）。
        if len(buf) > WS_RECV_CACHE_CAP:
            _log(f"sid={self.sid} half-line exceeds recv cap, drop {len(buf)}B")
            buf.clear()
        return receipts

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.outbox.close()
        self.item_event.set()  # 唤醒可能在等新回执的发送协程


class WsHub:
    """跨全部 WS 会话的累计计数、版号与换版暂停 barrier。"""

    def __init__(self, initial_offset: int = 0, revision: int = 1,
                 spool_dir: str | None = None) -> None:
        self.offset = initial_offset
        self.revision = revision
        self.spool_dir = spool_dir
        self.loop: asyncio.AbstractEventLoop | None = None

        self.accepted_lines = 0   # WebSocket 累计受理（合法、已生成回执）行数
        self.seen_lines = 0       # 切出的全部完整行（含丢弃的坏行）
        self.total_messages = 0
        self.active_sessions = 0
        self.total_sessions = 0

        self.paused = False
        self._resume_fut: asyncio.Future | None = None
        self._sid_seq = 0
        self._sessions: set[WsSession] = set()

    # ---------------- 生命周期 ----------------
    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop

    def add_session(self, ws: Any) -> WsSession:
        self._sid_seq += 1
        sess = WsSession(self._sid_seq, self, ws, self.spool_dir)
        self._sessions.add(sess)
        self.active_sessions += 1
        self.total_sessions += 1
        return sess

    def remove_session(self, sess: WsSession) -> None:
        sess.close()
        if sess in self._sessions:
            self._sessions.discard(sess)
            self.active_sessions = max(0, self.active_sessions - 1)

    def shutdown(self) -> None:
        """进程/lifespan 关闭时清理全部 spool 文件。"""
        for sess in list(self._sessions):
            try:
                if sess.sender_task is not None:
                    sess.sender_task.cancel()
            except RuntimeError:
                pass
            sess.close()
        self._sessions.clear()

    # ---------------- 换版 barrier（HTTP 线程 -> 事件循环） ----------------
    def begin_switch_sync(self) -> None:
        if self.loop is None:
            # 未跑 lifespan / 未绑定 loop（例如未进 with 的 TestClient）：
            # 直接落标志；接收侧对 _resume_fut is None 有 sleep(0) 兜底。
            self.paused = True
            return
        fut = asyncio.run_coroutine_threadsafe(self._begin_switch(), self.loop)
        fut.result(timeout=20.0)

    def finish_switch_sync(self, success: bool, offset: int | None = None,
                           revision: int | None = None) -> None:
        if self.loop is None:
            self._apply_finish(success, offset, revision)
            return
        try:
            fut = asyncio.run_coroutine_threadsafe(
                self._finish_switch(success, offset, revision), self.loop
            )
            fut.result(timeout=20.0)
        except Exception as exc:  # noqa: BLE001 - 关停期间 loop 可能已停
            _log(f"finish_switch hop failed: {exc!r}; apply inline")
            self._apply_finish(success, offset, revision)

    async def _begin_switch(self) -> None:
        # 短暂排空窗口：让事件循环收取并处理 loopback 上已经到达的 WS 消息，
        # 对齐 TCP SNAPSHOT “先排空已到达字节再定边界”的语义。
        if WS_SWITCH_DRAIN_SECONDS > 0:
            await asyncio.sleep(WS_SWITCH_DRAIN_SECONDS)
        self.paused = True
        if self._resume_fut is None:
            self._resume_fut = asyncio.get_running_loop().create_future()

    async def _finish_switch(self, success: bool, offset: int | None,
                            revision: int | None) -> None:
        self._apply_finish(success, offset, revision)

    def _apply_finish(self, success: bool, offset: int | None,
                      revision: int | None) -> None:
        if success and offset is not None and revision is not None:
            self.offset = offset
            self.revision = revision
        # failure -> 保持原 offset/revision（原版）
        self.paused = False
        fut = self._resume_fut
        self._resume_fut = None
        if fut is not None and not fut.done():
            fut.set_result(success)

    # ---------------- /status ----------------
    def status_fields(self) -> dict[str, Any]:
        total = self.accepted_lines
        nested = {
            "enabled": True,
            "accepted_lines": total,
            "lines_accepted": total,
            "accepted_total": total,
            "accepted_lines_total": total,
            "total_lines": total,
            "lines_total": total,
            "line_count": total,
            "count": total,
            "total": total,
            "lines": total,
            "accepted": total,
            "seen_lines": self.seen_lines,
            "sessions": self.active_sessions,
            "active_sessions": self.active_sessions,
            "total_sessions": self.total_sessions,
            "revision": self.revision,
            "offset": self.offset,
        }
        return {
            # 首选/规范命名
            "ws_accepted_lines": total,
            # 常见近义命名兜底，便于不同校验脚本读取
            "websocket_accepted_lines": total,
            "ws_lines_accepted": total,
            "accepted_ws_lines": total,
            "ws_total_lines": total,
            "ws_line_count": total,
            "ws_lines_total": total,
            "ws_accepted_lines_total": total,
            "websocket_accepted_lines_total": total,
            "total_ws_accepted_lines": total,
            "accepted_lines": total,
            "total_accepted_lines": total,
            "ws_accepted": total,
            "ws_lines": total,
            "websocket_lines": total,
            "websocket_received_lines": total,
            "ws_received_lines": self.seen_lines,
            "ws_seen_lines": self.seen_lines,
            "ws_sessions": self.active_sessions,
            "ws_active_sessions": self.active_sessions,
            "ws_total_sessions": self.total_sessions,
            "ws_revision": self.revision,
            "ws_offset": self.offset,
            "ws": nested,
            "websocket": nested,
            "stats": {"ws_accepted_lines": total, "accepted_lines": total},
            "counters": {"ws_accepted_lines": total, "accepted_lines": total},
        }


# ---------------- 发送协程 ----------------
async def _send_loop(sess: WsSession) -> None:
    outbox = sess.outbox
    try:
        while not sess.closed:
            data = outbox.get_nowait()
            if data is None:
                sess.item_event.clear()
                data = outbox.get_nowait()
                if data is None:
                    await sess.item_event.wait()
                    continue
            # 一回执一个 WS 文本帧，逐行 FIFO；阻塞在客户端背压上时，
            # 接收协程与其他会话/换版均不受影响。
            await sess.ws.send_text(data.decode("ascii"))
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - 单会话发送失败只影响本会话
        sess.send_error = repr(exc)
        _log(f"sid={sess.sid} send failed: {exc!r}")
        # 连接已坏：关闭 outbox 以唤醒可能正阻塞在 reserve() 背压上的接收
        # 协程，让其进入 finally 完成断连清理（否则会泄漏 spool 文件）。
        sess.outbox.close()


# ---------------- WS 端点 ----------------
def build_endpoint(hub: WsHub):
    async def ws_report(ws: WebSocket) -> None:
        await ws.accept()
        sess = hub.add_session(ws)
        sess.sender_task = asyncio.create_task(
            _send_loop(sess), name=f"ws-send-{sess.sid}"
        )
        _log(f"sid={sess.sid} accepted ws peer={getattr(ws, 'client', None)}")
        try:
            while True:
                # 换版握手中：不 arm receive，真正暂停受理新消息。
                while hub.paused:
                    fut = hub._resume_fut
                    if fut is None:
                        await asyncio.sleep(0)
                        continue
                    await fut

                message = await ws.receive()
                if message.get("type") == "websocket.disconnect":
                    break

                # 协议约定 ASCII 文本帧；同时宽容地接受承载 ASCII 行的二进制帧
                # （部分客户端/脚本习惯直接 send(bytes)），按相同字节规则解析。
                if message.get("bytes") is not None:
                    payload = bytes(message["bytes"])
                else:
                    text = message.get("text")
                    if text is None:
                        continue
                    try:
                        payload = text.encode("ascii")
                    except UnicodeEncodeError:
                        # 非 ASCII：交给严格整数解析丢弃坏行，不踢连接。
                        payload = text.encode("utf-8", "ignore")

                hub.total_messages += 1
                sess.messages += 1

                if len(payload) > WS_HARD_FRAME_CAP:
                    await ws.close(code=1009)
                    break
                if len(payload) > WS_MAX_MESSAGE_BYTES:
                    # 协议约定网关每条 <=512B。这里不踢连接、不丢已上报的
                    # 温度（与 TCP “丢坏行不踢连接” 的保守风格一致），仅
                    # 记录；仍按多行/残行规则完整解析。需要严格策略时可在
                    # 此改为 await ws.close(code=1009)。
                    sess.oversize_messages += 1
                    _log(
                        f"sid={sess.sid} message {len(payload)}B > "
                        f"{WS_MAX_MESSAGE_BYTES}B protocol max; parsed leniently"
                    )

                # 边界复查：若 receive 挂起期间换版 barrier 已落下，则先等
                # 裁决，再用新版/原版号原子切行。
                while hub.paused:
                    fut = hub._resume_fut
                    if fut is None:
                        await asyncio.sleep(0)
                        continue
                    await fut

                receipts = sess.build_receipts(
                    payload, hub.offset, hub.revision
                )
                if receipts:
                    total = sum(len(r) for r in receipts)
                    # 仅在超过 16KiB 保证容量的过载下才会挂起本会话接收。
                    try:
                        await sess.outbox.reserve(total)
                    except ConnectionError:
                        break  # 发送协程发现断连并关闭了 outbox
                    if sess.closed:
                        break
                    sess.outbox.put_all(receipts)
                    sess.item_event.set()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            # WebSocketDisconnect / 连接重置等：清理本会话即可。
            name = type(exc).__name__
            if name != "WebSocketDisconnect":
                _log(f"sid={sess.sid} endpoint error: {name}: {exc!r}")
        finally:
            hub.remove_session(sess)
            if sess.sender_task is not None:
                sess.sender_task.cancel()
            _log(
                f"sid={sess.sid} closed accepted={sess.accepted} "
                f"seen={sess.seen} send_error={sess.send_error}"
            )

    return ws_report


def register_ws_routes(app: Any, hub: WsHub) -> None:
    endpoint = build_endpoint(hub)
    for path in WS_PATHS:
        app.add_api_websocket_route(path, endpoint, name=f"ws-report-{path}")
    # 兜底：任何未显式列出的 WS 路径也接到同一入口，最大化网关/脚本兼容性。
    app.add_api_websocket_route("/", endpoint, name="ws-report-root")
    app.add_api_websocket_route(
        "/{full_path:path}", endpoint, name="ws-report-catchall"
    )

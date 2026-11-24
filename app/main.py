"""进程入口与 FastAPI 应用。

运行模式
========
- ``python -m app.main``            启动监管进程（FastAPI + 工作进程监管）
- ``python -m app.main worker``     工作进程模式（由 supervisor fork+exec）
"""
from __future__ import annotations

import asyncio
import os
import sys
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .supervisor import ReloadFailed, Supervisor
from .wsreport import WsHub, register_ws_routes

TCP_HOST = os.environ.get("TCP_HOST", "0.0.0.0")
TCP_PORT = int(os.environ.get("TCP_PORT", "9000"))
INITIAL_OFFSET = int(os.environ.get("INITIAL_OFFSET", "0"))
# 停读补传实测可能超过默认 WS ping 超时；关闭服务端主动 ping，避免误判断连。
WS_PING_INTERVAL = os.environ.get("WS_PING_INTERVAL", "")
WS_SPOOL_DIR = os.environ.get("WS_SPOOL_DIR") or None


class OffsetIn(BaseModel):
    offset: int = Field(..., description="新的校正偏移（整数），提交即换版")


class ReloadOut(BaseModel):
    old_pid: int
    pid: int
    offset: int
    revision: int
    inherited_conns: int


def create_app() -> FastAPI:
    supervisor = Supervisor(TCP_HOST, TCP_PORT, initial_offset=INITIAL_OFFSET)
    # WebSocket 上报入口与 FastAPI/supervisor 同进程（HTTP 端口）。
    ws_hub = WsHub(
        initial_offset=INITIAL_OFFSET, revision=1, spool_dir=WS_SPOOL_DIR
    )
    # 串行化 /offset：WS 暂停 barrier -> TCP 换版握手 -> WS 放行/回退。
    switch_lock = threading.RLock()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        ws_hub.bind_loop(asyncio.get_running_loop())
        supervisor.start()
        try:
            yield
        finally:
            supervisor.shutdown()
            ws_hub.shutdown()

    app = FastAPI(
        title="温度探头校正服务",
        version="1.1.0",
        description=(
            "探头 TCP 长连接或冷库网关 WebSocket（HTTP 端口 /ws）上报整数温度，"
            "逐行回 `校正值,版号`。提交新偏移即平滑换版：半行不丢、"
            "停读不阻塞、新进程失败自动回退原版。"
        ),
        lifespan=lifespan,
    )

    # 注册 /ws 及常见路径别名、全匹配兜底。
    register_ws_routes(app, ws_hub)

    @app.post("/offset", response_model=ReloadOut, summary="提交新偏移并换版")
    def submit_offset(body: OffsetIn) -> ReloadOut:
        # 同一把锁保证并发 /offset 不会交错 WS barrier 与 TCP 握手。
        with switch_lock:
            # 换版边界：排空已就绪 WS 收包后暂停受理新 WS 消息。
            ws_hub.begin_switch_sync()
            success = False
            result: dict | None = None
            try:
                result = supervisor.reload(body.offset)
                success = True
                return ReloadOut(**result)
            except ReloadFailed as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            finally:
                # 任何路径都恰好放行一次：成功用新版，失败/异常保持原版。
                if success and result is not None:
                    ws_hub.finish_switch_sync(
                        True, result["offset"], result["revision"]
                    )
                else:
                    ws_hub.finish_switch_sync(
                        False, supervisor.offset, supervisor.revision
                    )

    @app.get("/status", summary="查询当前工作进程 PID、版号与 WebSocket 计数")
    def status() -> dict:
        st = supervisor.status()
        st.update(ws_hub.status_fields())
        return st

    @app.get("/health", summary="健康检查")
    def health() -> dict:
        st = supervisor.status()
        return {"ok": st["alive"], **st}

    return app


app = create_app()


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        from .worker import worker_entry

        worker_entry()
        return

    import uvicorn

    # 默认关闭服务端 WS ping，避免网关长时间停读补传时被 ping 超时误断；
    # 如需开启可设 WS_PING_INTERVAL=20（秒，0 也表示关闭）。
    ping_interval: float | None
    if WS_PING_INTERVAL == "":
        ping_interval = None
    else:
        try:
            ping_interval = float(WS_PING_INTERVAL) or None
        except ValueError:
            ping_interval = None

    uvicorn.run(
        "app.main:app",
        host=os.environ.get("HTTP_HOST", "0.0.0.0"),
        port=int(os.environ.get("HTTP_PORT", "8000")),
        log_level=os.environ.get("LOG_LEVEL", "info"),
        ws_ping_interval=ping_interval,
    )


if __name__ == "__main__":
    main()

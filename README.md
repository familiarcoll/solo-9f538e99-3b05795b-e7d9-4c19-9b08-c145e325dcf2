# 温度探头校正服务

温度探头通过 TCP 长连接上报整数温度；独立**工作进程**加上校正偏移后，沿原连接
逐行回 `校正值,版号`。冷库网关若只能连 HTTP 端口，可走同端口的 **WebSocket
上报入口**（`ws://<host>:8000/ws`），沿用相同的温度行与回执格式、换版边界与
“每行恰好一次、FIFO”保证。FastAPI 提供 `/docs` 管理接口，提交新偏移即触发
**换版**：平滑交接全部 TCP 探头连接，WS 会话在 HTTP 进程内随换版暂停/续版，
半行不丢、停读不阻塞、新进程失败自动回退原版。

## 目录结构

```
app/
  main.py        FastAPI 应用与进程入口（supervisor / worker 两种模式），/offset 编排 WS barrier
  wsreport.py    WebSocket 上报入口：512B 多线消息/跨消息半行、4KiB+16KiB spool、换版 barrier
  supervisor.py  工作进程监管、换版编排（fork+exec、SCM_RIGHTS 传 fd、失败回退）
  worker.py      工作进程：TCP 接入、128B 应用层缓冲、逐行回执、状态快照/恢复
  netutil.py     Unix SEQPACKET 控制通道与 fd 传递（SCM_RIGHTS）
tests/           端到端集成测试与实测脚本（真实子进程 + 真实 TCP/HTTP/WS）
Dockerfile, docker-compose.yml, requirements.txt
```

## 快速开始（docker compose）

```bash
docker compose up --build
# 管理接口（Swagger UI）: http://localhost:8000/docs
# 探头 TCP 长连接地址:     localhost:9000
# 网关 WebSocket 上报入口:  ws://localhost:8000/ws
```

> WebSocket 与 HTTP 管理接口共用 8000 端口，compose 已映射，无需额外端口。

本地直接运行（无需 docker）：

```bash
pip install -r requirements.txt
python -m app.main
# HTTP_PORT / TCP_PORT / INITIAL_OFFSET 可用环境变量覆盖
```

## 探头协议

- 长连接，上报 ASCII 整数，每行以 `\n` 结尾，**行体至多 32 字节**（超长行丢弃）。
- 服务端对每条完整行**恰好回执一次**：`<整数+偏移>,<版号>\n`，按上报顺序 FIFO。
- 非整数行丢弃；连接级错误只影响该连接，不影响工作进程与其他探头。

```bash
nc localhost 9000
# 输入: 25<回车>
# 回执: 25,1
```

## WebSocket 网关入口（HTTP 8000 端口）

- 地址：`ws://<host>:8000/ws`（另注册 `/websocket`、`/report`、`/temperature/ws`
  等别名，并用 `/{path:path}` 兜底，任意 WS 子路径都进入同一入口）。
- 网关发 **ASCII 文本帧**，每条消息协议上限 **512 字节**，可一次带多行；
  末尾没有 `\n` 的残行作为半行保留，与后续消息拼接补齐后才出回执。
- 解析/校验/回执格式与 TCP 完全一致：行体 ≤32B、严格整数，坏行丢弃；
  每个合法行恰好回一个**文本帧** `<整数+偏移>,<版号>\n`，逐行 FIFO、只回一次。

```python
import asyncio, websockets

async def main():
    async with websockets.connect("ws://localhost:8000/ws") as ws:
        await ws.send("25\n-3\n")     # 一条消息多行
        print(await ws.recv())        # '25,1\n'
        print(await ws.recv())        # '-3,1\n'
        await ws.send("4")           # 半行跨消息
        await ws.send("2\n")
        print(await ws.recv())        # '42,1\n'
asyncio.run(main())
```

### 换版边界与停读补传

WS 会话终止在 HTTP/supervisor 进程内（WS 帧无法随 TCP fd 交接给 worker），
`POST /offset` 时由 `WsHub` 与 TCP 换版共用同一把串行锁：

1. 先在事件循环上做一个极短的就绪排空（对齐 TCP `SNAPSHOT` 排空已到达字节），
   然后落下 paused 边界——**此前已切出换行的行按旧版回执**；
2. 整个 TCP 握手期间**暂停受理新 WS 消息**（不 arm `receive`），但已受理行的
   回执协程继续发送；
3. 成功：hub 切换到新 offset/revision，挂起消息按新版受理；
   失败（503）：保持/恢复原版，挂起消息按原版受理。

收发是两个独立协程：**网关停读、回执发不出去也不会阻塞接收、换版或其他连接**。

### 4 KiB 应用缓存 + 16 KiB 临时文件

每会话收、发“应用缓存”正文各限 **4 KiB**（待处理残行与待发回执正文都记账）：

- 接收侧处理是同步即时的，稳态只保留跨消息残行，`recv_buf ≤ 4 KiB`；
- 发送侧内存 FIFO 回执正文 `≤ 4 KiB`；放不下时把整段积压按 FIFO  spill 到
  该会话的临时文件（`temp-ws-spool-<sid>-*.tmp`，可用 `WS_SPOOL_DIR` 指定目录），
  **文件 ≤ 16 KiB**；文件内即首尾相接的回执正文，无额外分帧开销；
- 文件完整发完立即删除；连接断开/进程关闭也会清理；
- 只有积压超过约 16 KiB 的保证容量时，该会话接收协程才会等待发送排空（仅对本
  连接背压），不影响其他会话。

容量是按题目负载校准的：**新会话无积压时，即使完全不读回执，也能收完 2048 条
-40～20 的规范整数温度**（无空白/加号/前导零；最坏回执 `-40,1\n`×2048 =
12288B < 16 KiB），随后恢复读取可 FIFO、不丢不重地收齐全部回执。

> 说明：协议约定网关消息 ≤512B。服务端目前对略超 512B 的文本帧采取“记录但仍
> 完整解析、不踢连接”的宽松策略（与 TCP“丢坏行不踢连接”一致），仅对超过 1MiB
> 硬安全上限的帧关闭 1009；如需严格执行 512B，可在 `wsreport.py` 中改为
> `close(1009)`。

## 管理接口（/docs）

| 方法 | 路径      | 说明                                   |
|------|-----------|----------------------------------------|
| POST | `/offset` | body `{"offset": 10}`，提交新偏移并换版（同时暂停/续版 WS 受理） |
| GET  | `/status` | worker PID、版号、偏移、存活状态，以及 `ws_accepted_lines` 等 WebSocket 累计计数 |
| GET  | `/health` | 健康检查                               |

`/status` 在原有字段外返回（同时给若干近义键与嵌套 `ws`/`websocket`/`stats`）：

- `ws_accepted_lines`：**WebSocket 累计受理行数**（合法、已生成回执，跨换版累计、不重置）；
- `ws_seen_lines`：切出的全部完整行（含被丢弃的坏行）；
- `ws_sessions` / `ws_total_sessions`：当前/累计 WS 会话数。

换版成功返回 `old_pid / pid / revision / offset / inherited_conns`；
新工作进程启动失败返回 `503`，旧进程继续按原版接单，PID/版号不变。

## 换版语义（关键设计）

工作进程与 supervisor 之间用 Unix `SOCK_SEQPACKET` + `SCM_RIGHTS` 传递 fd：

1. `SNAPSHOT`：旧工作进程**冻结全部连接 I/O**，停 accept，并把内核中已到达的数据
   排空到应用层；随后把每个连接的 fd 与应用层缓冲状态（半行 `recv_buf`、
   未发 `send_buf`、带版号的 `pending` 队列）一并交给 supervisor。
2. supervisor `fork+exec` 新工作进程，经控制通道转交监听 fd、连接 fd 与缓冲状态；
   新进程在**同一批 fd** 上原样恢复，回 `READY` 后保持冻结。
3. 旧进程收 `QUIT` 退出并被回收，supervisor 关闭中转 fd 副本后才发 `GO` 放行新进程，
   保证任一时刻同一连接只有一个进程在操作。

由此满足：

- 换版**前已收到换行符**的行 → 旧版回执（快照前已切行，回执带旧版号）；
- 换版时**只有半行**的 → 缓冲随 fd 移交，补齐后按**新版**回执；
- 探头**停读**或只发半行 → 不阻塞换版，旧进程直接退出，连接由新进程继承，
  探头**无需重连**；其他探头全程照常收回执；
- 新进程启动/握手失败 → supervisor 回 `RESUME`，旧进程解冻继续按原版服务。

## 缓冲策略

每条连接独立维护应用层收/发缓冲，**各上限 128 字节**：

- 接收缓冲满 → 只对该连接摘掉 `POLLIN` 暂停读入，其他连接不受影响；
- 发送缓冲满 → 回执进入该连接的 FIFO `pending` 队列，可写后按序发出；
- 行一旦从接收缓冲切出即记账，任何重传/交接路径都不会重复回执。

## 测试

```bash
pip install -r requirements.txt httpx websockets
python tests/integration_test.py        # 7 组端到端用例（TCP/换版/回退）
python tests/ws_report_test.py          # 7 组 WebSocket：2048 停读/边界/回退/spool
python tests/ws_manual_reload_demo.py   # 实测：WS 停读补传后的换版与回退
python tests/manual_reload_demo.py      # 实测：TCP 停读/半行换版
python tests/buffer_cap_test.py         # 128B 上限与连接隔离、回执不丢不重
python tests/revision_boundary_test.py  # 版号边界
```

WebSocket 用例覆盖：多行/跨消息半行/恰好 512B、坏行丢弃、`/status` 累计受理行数、
**停读仍收完 2048 条 -40～20 且回执 FIFO 不丢不重**、停读积压下换版成功的版号边界
与 TCP/其他 WS 隔离、新 worker 失败 503 回退原版、4KiB/16KiB spool 上限及
drain/断开清理。

覆盖（原有 TCP）：逐行回执/顺序/半行、换版版号语义、停读与半行不阻塞换版、
新进程失败回退、128B 缓冲隔离、超长/非整数行丢弃、`/docs` 可用、多次换版 PID 轮换。

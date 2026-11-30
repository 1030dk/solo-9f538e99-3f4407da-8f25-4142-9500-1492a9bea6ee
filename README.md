# 诊断包上传网关（FastAPI + h2）

站点经网关把带编号的诊断包上传到归档接收端。网关与当前接收端之间只建
**一条明文 HTTP/2（h2c）连接**，所有并发上传在该连接上多路复用。旧端
下线演练（暂扣回执 / GOAWAY / 断线）时，网关按规则把在途请求重发到新端。

## 组件

| 进程 | 端口 | 说明 |
|---|---|---|
| `gateway` | 8000 (HTTP/1.1) | FastAPI 网关：`POST /docs`、`GET /gateway/stats`、`GET /gateway/overview`、`POST /gateway/reset` |
| `receiver-old` | 9001 (h2c) / 19001 (控制) | 旧接收端：归档 + 演练控制 |
| `receiver-new` | 9002 (h2c) / 19002 (控制) | 新接收端：归档 + 演练控制 |

## 运行

```bash
# Docker Compose（推荐）
docker compose up --build

# 或本地直接跑
pip install -r requirements.txt
scripts/run_local.sh
```

跑演练（三个阶段：GOAWAY 合写 / GOAWAY 分段放出 / 断线报未知，可重复执行）：

```bash
python3 scripts/demo_drill.py
```

跑测试（标准库 unittest，进程内起全部组件）：

```bash
python3 -m unittest discover -s tests -v
```

## 上传：`POST /docs`

```json
{"id": "pkg-1", "body": "...", "body_base64": false}
```

- 正文按字节计（UTF-8 或 base64 解码后），**单包 > 8 KiB（8192 字节）直接 413 拒收**；
  超过暂存总额度上限的包也 413（永远放不下）。
- 暂存额度**暂时不足时新包等待**（请求挂起），有额度即放行；在途请求不受影响。
- 响应在结果确定后返回：
  - `{"status": "archived", "endpoint": "...", "stream_id": n, "receipt": {...}}`
  - `{"status": "unknown", "note": "..."}`（断线且无回执，归档结果未知）

## 故障转移规则

- 网关始终只与**当前端**保持一条 h2c 连接；初始为旧端。
- 旧端 **GOAWAY(last_stream_id)**：
  - GOAWAY 帧一收齐就生效：流号 **> last_stream_id** 的在途请求带原正文向
    新端**重发一次**；不必等后面的回执收全。
  - 流号 **≤ last_stream_id** 的在途请求：留在旧连接上等回执（旧端之后
    放出暂扣回执即可正常完成）；其正文**立即释放**（已确定无需重发）。
  - 回执与 GOAWAY 在**同一次 TCP 读取**里到达时按线上顺序逐帧处理：GOAWAY
    先判定分流，后续回执仍照常投递给旧流，结果与分次到达完全一致。
- 旧端**断线**：
  - GOAWAY 已收齐：其后的旧流若已收到**完整回执**仍报 archived；回执不全
    的报 **unknown**（不重发，避免双写）。
  - GOAWAY 未收齐（含只收到半个 GOAWAY 帧，或根本没收到）：按原来的
    **直接断线**处理，无回执在途请求一律报 **unknown**，不重发。
  - 两种断线后，后续新包都故障转移到新端。
- **有额度的新包在旧流回执前即可送往新端**（只受暂存额度约束）。
- 两个端点都耗尽后，`POST /docs` 返回 503；`POST /gateway/reset` 可复位
  到第一个端点重新演练（在途请求全部判 unknown，账本与峰值清零）。

## 暂存（为重发保留正文）

- 准入时按实际字节计入暂存，上限 `STAGING_CAP_BYTES`（默认 64 KiB）。
- 释放时机（确定无需重发即释放）：收到回执 / GOAWAY 判定 ≤ last_stream_id /
  最后一次允许的发送完成（发往最终端或重发已完成）/ 判定 unknown。
- `GET /gateway/stats` 的 `staging` 字段给出当前字节、**峰值字节**与上限。

## 接收端演练控制（HTTP/1.1 控制口）

```
POST /control/withhold   {"enabled": true|false}  暂扣/停止暂扣回执（归档照常）
POST /control/release    {"count": n|null}        放出暂扣回执：全部，或前 n 条
POST /control/goaway     {"last_stream_id": n|null,
                          "receipts": "none"|"all"|n}
       每条活动连接发一次 GOAWAY；缺省 last_stream_id = 该连接最后处理的流号。
       receipts 控制与 GOAWAY **同一次写出**的暂扣回执（仅限流号 ≤ last 的）：
         "none"/缺省 = 不发（全部继续暂扣）；"all" = 全部；n = 前 n 条。
       其余仍暂扣，留待值班员再调用 /control/release 放出。
POST /control/disconnect                          立即断掉全部连接（RST）
POST /control/reset                               清空归档与演练状态，断开连接
GET  /stats                                       各包归档次数 + 正文 SHA-256
```

接收端归档是串行处理队列，`ARCHIVE_PROCESS_DELAY_MS` 可给每项加延迟，
让 GOAWAY 演练自然形成"已处理 / 未处理"分流（compose 中旧端为 150ms）。
GOAWAY 后流号 > last 的流即使到达、或已排队但尚未归档，也**不予归档**
（由网关重发到新端），从机制上保证每包全网只归档一次。

## 查询

- `GET /gateway/stats`：暂存当前/峰值/上限、活动端点、各连接状态、各包账本。
- `GET /gateway/overview`：网关暂存 + 两个接收端的各包归档次数与 SHA-256 汇总。
- `GET http://<接收端控制口>/stats`：单端归档明细。

## 环境变量

网关：`ENDPOINTS=name@host:port,...`、`CONTROL_URLS=name=url,...`、
`STAGING_CAP_BYTES`（默认 65536）、`MAX_DOC_BYTES`（默认 8192）、`PORT`。

接收端：`RECEIVER_NAME`、`DATA_PORT`、`CONTROL_PORT`、
`ARCHIVE_PROCESS_DELAY_MS`。

## 实现要点

- 网关 h2 客户端（`gateway/h2client.py`）：单连接多路复用，流控窗口等待。
  读取循环把 TCP 数据切回**完整 h2 帧**，逐帧送入 h2 并按线上顺序派发事件
  （回执 / GOAWAY），因此"GOAWAY 与回执合在一次读取"和"分次到达"走同一
  路径、结果一致。GOAWAY 帧一完整即生效，不必等后续回执；h2 状态机会在
  RECV_GOAWAY 后 CLOSED，这里立即拨回 CLIENT_OPEN 让 GOAWAY 之后的旧流
  继续收尾。断线时仍在缓冲里的半个 GOAWAY 帧不会被当成已收齐。
- 接收端（`receiver/server.py`）：GOAWAY 帧手工构造直接写出，不动 h2
  状态机，连接保持可用于已处理流的回执。`/control/goaway` 的 `receipts`
  把 GOAWAY 与选中的暂扣回执合并成一次写出。处理队列在归档前**再查一次**
  GOAWAY / reset：已排队但尚未归档、又落在 > last 的流不会被旧端归档；
  `reset` 用代际号丢弃旧演练残留的排队项。
- 故障转移与暂存账本在 `gateway/core.py`，全部规则集中在
  `on_goaway` / `on_disconnect` / `_release`。

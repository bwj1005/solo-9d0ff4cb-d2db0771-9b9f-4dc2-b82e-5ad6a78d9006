# 机房值班电话 SIP 抢线演练 + UDP 媒体路径探测

值班电话(控制器)可同时/错开呼叫两部 UDP 样例分机,最终只保留一路通话;
**电话接通后,值班员可按呼叫编号发起 UDP 媒体路径探测**:控制器与接通分机各从
**固定媒体端口**主动发一组带编号测试包,按方向列出"实发包"和"各自时限内收到的包"
(重复包只算一次);一向全部丢包时另一向仍出实测;任一方向收发记录取不到就标
`unknown`;两轮可紧接着测,上一轮晚到的包不改旧结果、不进新一轮。

全程 FastAPI + UDP SIP 信令 + 自研 UDP 媒体探测,`docker compose up` 后从
`http://localhost:8000/docs` 发起呼叫与探测。

## 需求 → 实现对照(SIP 抢线,原有能力)

| 要求 | 实现 |
| --- | --- |
| 呼叫两部分机,只保留一路 | 控制器(UAC)对同一 Call-ID 分叉 INVITE 到 ext-a/ext-b;先到 200 OK 的分支当选,其余拆线 |
| 两部样例分机,接听延迟可调 | `app/extension.py`(UAS),`POST /extensions/{name}/config`(控制器代理)或分机自己的 `/config` 在线改 `answer_delay_ms` |
| 同时呼叫或错开 | `POST /calls` 的 `stagger_ms`:0=同时,>0=第二部 INVITE 错后该毫秒数 |
| 选中一路后,另一部还在响铃就发 CANCEL | 选路瞬间落选分支无 200 OK → 立即发 CANCEL(沿用 INVITE 的 Via,RFC 3261 §9.1) |
| 落选分机回了 200 OK(含发过 CANCEL 的),回 ACK 再 BYE | `on_invite_200`:无论是否已发 CANCEL,先回 ACK,再发 BYE |
| 重发的 200 OK 照常回 ACK | `invite_200_count > 1` 时只补 ACK,不重复选路/拆线 |
| 同一落选分支只发起一次 BYE | `send_bye_once` 以 `bye_count` 兜底,每分支至多 1 次 |
| 返回接通分机和各分支处理结果 | `POST /calls` 同步等待出结果,返回 `winner` + `branches{}`(角色/状态/计数/中文小结)+ 完整事件时间线 |

## 需求 → 实现对照(UDP 媒体路径探测,本次新增)

| 要求 | 实现 |
| --- | --- |
| 接通后按**呼叫编号**检查**接通分机**的媒体路径 | `POST /calls/{call_id}/media-probe`(主入口,/docs 可见);只探测 `call.winner`;未接通返回 409,呼叫不存在返回 404。另有等价别名 `POST /media-probes`(体里带 `call_id`) |
| 控制器与分机各从**固定媒体端口**主动发一组**编号测试包** | 控制器 `MediaHub` 绑 `MEDIA_PORT`(compose 5004);分机各绑 `MEDIA_PORT`(容器内 5004,本机实测 ext-a=5064/ext-b=5065)。每轮双向各发 `packets` 个 `seq=0..N-1` 的 `DMP1` 包,组内间隔 `interval_ms` |
| 按方向列出**实发包**与**时限内收到的包** | 方向以控制器视角分 `c2e`(控制器→分机)与 `e2c`(分机→控制器);结果每向含 `sent.packets[{seq,t_ms,path}]` 与 `received.seqs/unique_count/duplicate_count/missing_seqs/window_ms`;发送方记录与接收方台账分别由两端产生、经分机 HTTP 台账汇总 |
| **重复包只算一次** | 接收台账 `RxRound.seen: dict[seq, 首次到达]`;同 `(round_id,direction,seq)` 再到只累加 `duplicate_count`;有真实 UDP 注入实测(场景 E) |
| 一向**全部丢包**,另一向仍给实测 | 两向台账独立组装、互不阻断;`media_loss_c2e_pct=100` 时 c2e 出 `verdict=all_lost`(实发 8/收 0),e2c 同时出 `delivered`(8/8) |
| 收发记录取不到的方向标**未知** | 分机启动/取记录 HTTP 失败(或分机 `media_probe_enabled=false` 返回 503)时,缺哪段记录就把该向置 `status=unknown` + `missing_records` + 中文原因;接口仍返回 200 完整报告 |
| 两轮紧接测,**上轮晚到包不改结果、不进下轮** | 每轮 `round_id` 全局唯一(`mp{呼叫号}-{轮序号}-{uuid8}`)且写进每个包;接收台账按 `(round_id,direction)` 隔离;时限到 `freeze()` 快照,之后同轮包只进 `late_audit`;回看接口只刷新 late 审计、`directions` 快照深拷贝返回 |
| 样例分机可**按方向模拟丢包** | 分机配置 `media_loss_c2e_pct` / `media_loss_e2c_pct`(0–100,确定性散列,100=全丢);另加 `media_delay_c2e_ms` / `media_delay_e2c_ms` 延迟旋钮确定性复现晚到 |
| Docker Compose 启动,/docs 发起 | `docker-compose.yml` 增加媒体端口与 `MEDIA_*`/`EXT_*_MEDIA` 环境;控制器 `/docs` 中「媒体路径探测」分组下可直接 Execute |

## 组成

```
app/sip.py          极简 SIP 报文解析/构造(UDP、无 SDP)
app/media.py        【新】媒体探测协议 DMP1、MediaHub(UDP 台账/去重/冻结/late 审计)、
                    RxRound 轮次统计、send_burst 编号组发送、确定性丢包/延迟 shim
app/controller.py   控制器:SIP UAC(5060/udp)+ HTTP API(:8000,/docs)
                    + 媒体端点(5004/udp)+ 按呼叫编号的探测编排与结果汇总
app/extension.py    样例分机:SIP UAS + HTTP 管理面;一个镜像跑两份(ext-a/ext-b)
                    + 媒体端点(容器 5004/udp)+ /media/probe 协调与台账接口
Dockerfile          三服务共用一个镜像(媒体功能纯标准库,requirements 不变)
docker-compose.yml  controller(8000,5060/udp,5004/udp)
                    ext-a(8001,5061/udp,5064→5004/udp)
                    ext-b(8002,5062/udp,5065→5004/udp)
scripts/demo.sh            SIP 抢线四场景 curl 复现(回归用)
scripts/media_demo.sh      【新】媒体探测 A 全丢 / B 跨轮迟到 / C unknown 的 curl+jq 复现(带断言)
scripts/media_probe_check.py 【新】媒体端到端试跑与断言(纯标准库,31 项断言)
scripts/test_media_core.py    【新】media.py 核心台账无网络单元核对(29 项)
scripts/run_local.sh       【新】无 Docker 时本机三进程等价启停(环境变量与 compose 对齐)
```

端口一览(媒体为本次新增):

| 服务 | HTTP / docs | SIP UDP | 媒体 UDP(固定端口) |
| --- | --- | --- | --- |
| controller | `localhost:8000` | 宿主 `5060` → 容器 5060 | 宿主 `5004` → 容器 5004(`MEDIA_ADVERTISE=controller:5004`) |
| ext-a | `localhost:8001` | 宿主 `5061` → 5061 | 宿主 `5064` → 容器 5004(`EXT_A_MEDIA=ext-a:5004`) |
| ext-b | `localhost:8002` | 宿主 `5062` → 5062 | 宿主 `5065` → 容器 5004(`EXT_B_MEDIA=ext-b:5004`) |

> 容器之间走 compose 网络用服务名互通(`controller:5004`、`ext-a:5004`…);
> 宿主映射端口仅供从本机直接打 UDP / 排障。

## 启动与演示(SIP 抢线,原有)

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

在控制器 `/docs` 上依次操作(也可直接看 ext-a `:8001/docs`、ext-b `:8002/docs`):

1. `POST /reset` 清场。
2. `POST /extensions/ext-a/config`、`POST /extensions/ext-b/config` 设定接听延迟等旋钮。
3. `POST /calls` 发起呼叫,响应即接通分机与各分支处理结果(含事件时间线)。
4. `GET /calls/{call_id}` 可回看;`GET /extensions` 看分机侧状态。

推荐 SIP 场景(与 `scripts/demo.sh` 一致):

| 场景 | 配置 | 预期 |
| --- | --- | --- |
| 抢接 | a=1000ms,b=3000ms,同时呼 | ext-a 接通;ext-b 响铃中被 CANCEL → 487 → ACK |
| 迟到 | a=b=1000ms,`cancel_race_window_ms=500` | 落选路 200 OK 与 CANCEL 交叉 → ACK → BYE(一次) |
| 重发 | 同上且 `ok_retransmits=2` | 每路 3 份 200 OK 各回 3 次 ACK;落选路 BYE 仍 1 次 |
| 错开 | `stagger_ms=1200`,a=2500ms,b=400ms | 后呼的 ext-b 先接通;ext-a 被 CANCEL |

---

## UDP 媒体路径探测(本次新增)

### 协议与轮次隔离

媒体包是一行明文 UDP 载荷(便于 tcpdump/排障),纯标准库实现:

```
DMP1|<round_id>|<direction>|<seq>|<total>|<tx_ms>\n
例: DMP1|mp001-0002-0a1ff277|e2c|3|6|60\n
```

- `direction` 以控制器视角:`c2e` = 控制器固定媒体端口 → 分机固定媒体端口;`e2c` 反之。
- 一轮探测开始时控制器生成唯一 `round_id`,先武装自己的 `e2c` 接收台账,再 HTTP 通知分机;
  分机武装 `c2e` 接收台账并立即从自己的固定媒体端口发 `e2c` 组;控制器随后发 `c2e` 组。
- 接收方按 `(round_id, direction)` 建 `RxRound`:时限 `window_ms` 内按 seq 去重收录;
  时限到由定时器/汇总调用 `freeze()` 生成快照并置 `finalized`。
- 冻结后到达的同轮包:`late_count/late_seqs` 审计,**不进 `received_seqs`、不改快照**;
  不同轮 `round_id` 不同,晚到包永远只能匹配旧轮台账。
- 控制器汇总时等待 `window_ms + settle_ms`(默认 1000+300ms),确保分机侧已冻结再拉台账。

### /docs 操作与 API

在 `http://localhost:8000/docs` 的「媒体路径探测」分组:

1. 先按上面的 SIP 流程接通(例如 `POST /calls` 得到 `call_id=call-001`,`winner=ext-a`)。
2. 调 `POST /calls/{call_id}/media-probe`,请求体可留空(默认每向 12 包、间隔 20ms、时限 1000ms),
   或显式给参数:

```bash
curl -sS -X POST http://localhost:8000/calls/call-001/media-probe \
  -H 'Content-Type: application/json' \
  -d '{"packets": 8, "interval_ms": 20, "window_ms": 800, "settle_ms": 300, "note": "首次探测"}' | jq
```

3. 结果可回看:`GET /media-probes/{probe_id}`(probe_id 即 round_id)、
   `GET /calls/call-001/media-probes`、`GET /media-probes`;
   控制器媒体台账调试:`GET /media/status`。
4. 分机侧原始台账(不经控制器汇总):`GET http://localhost:8001/media/probes/{round_id}`、
   `GET :8001/media/events`。

请求参数(`MediaProbeRequest`):

| 字段 | 默认 | 范围 | 含义 |
| --- | --- | --- | --- |
| `packets` | 12 | 1–100 | 每方向主动发送的编号包数(双向同数) |
| `interval_ms` | 20 | 1–1000 | 同组相邻包间隔 |
| `window_ms` | 1000 | 50–10000 | 每个方向各自的接收时限;到点冻结 |
| `settle_ms` | 300 | 0–5000 | 时限后额外等待,确保对端定稿/取回 |
| `note` | "" | — | 备注 |

返回的每个方向块(`directions.controller_to_extension` / `extension_to_controller`):

```json
{
  "code": "c2e", "label": "控制器 → 接通分机", "peer": "ext-a:5004",
  "status": "measured",            // measured=收发记录齐全;unknown=记录取不到
  "verdict": "all_lost",           // delivered | partial_loss | all_lost(按时限内收齐/部分/0)
  "sent":     {"available": true, "count": 8, "seqs": [0,1,2,3,4,5,6,7],
               "packets": [{"seq": 0, "t_ms": 0, "path": "sent"}]},
  "received": {"available": true, "unique_count": 0, "seqs": [],
               "duplicate_count": 0, "missing_seqs": [0,1,2,3,4,5,6,7], "window_ms": 800},
  "loss": {"lost_count": 8, "loss_ratio": 1.0, "missing_seqs": [0,1,2,3,4,5,6,7]},
  "summary": "控制器 → 接通分机(对端 127.0.0.1:5064):固定媒体端口主动实发 8 个编号包;……"
}
```

`status=unknown` 时 `sent/received/loss` 为 `null`,带 `missing_records`(缺哪段台账)、
`unknown_reason`(如 `分机媒体面返回 HTTP 503 ...`)与 `partial`(已拿到的碎片)。
顶层另有 `late_audit`(控制器侧各方向冻结后晚到)、`extension_late_audit`(分机侧)
与探测事件时间线 `events`。

### 分机媒体演练旋钮(在线改,无需重启)

经控制器代理 `POST /extensions/ext-a/config`(或直接 `POST :8001/config`):

| 旋钮 | 默认 | 作用 |
| --- | --- | --- |
| `media_loss_c2e_pct` | 0 | 模拟 **c2e(控制器→分机)** 方向丢包百分比;作用于分机媒体接收,`100` = 单向全丢;确定性散列 `(seq*37+13)%100`,可复现 |
| `media_loss_e2c_pct` | 0 | 模拟 **e2c(分机→控制器)** 方向丢包百分比;作用于分机发送 shim(被丢包 `path=sim_dropped`,不上线) |
| `media_delay_c2e_ms` | 0 | c2e 接收侧延迟受理毫秒数(延迟 `ingest`),复现该向晚到 |
| `media_delay_e2c_ms` | 0 | e2c 发送侧延迟上线毫秒数(定时器延迟 `sendto`),复现该向晚到 |
| `media_probe_enabled` | true | 媒体探测总开关;`false` 时分机 `POST /media/probe` 返回 503,用于演练"记录取不到→unknown" |

旋钮也可用环境变量给初始值(`MEDIA_LOSS_C2E_PCT`、`MEDIA_LOSS_E2C_PCT`、
`MEDIA_DELAY_C2E_MS`、`MEDIA_DELAY_E2C_MS`、`MEDIA_PROBE_ENABLED`)。
配置模型允许额外字段并原样转发分机,便于后续扩展故障注入。

### 试跑方法

有 Docker 的机器(交付指定路径):

```bash
docker compose up --build
bash scripts/media_demo.sh                 # 面向 curl/jq 的 A/B/C 复现(BASE 默认 :8000)
python3 scripts/media_probe_check.py       # 31 项断言的权威端到端试跑
```

本环境**没有 Docker 且当前用户无 root**,改用与 compose 完全相同的环境变量在本机起三个进程
(端口按本机拆分为 8000/8001/8002、5060/5061/5062、5004/5064/5065,代码路径与容器一致)。
本机 Python 3.11 无 pip/ensurepip,实际用 uv 建虚拟环境(普通机器上 `python3 -m venv` 亦可):

```bash
# 1) 准备依赖(仅服务进程需要 fastapi/uvicorn/httpx;试跑脚本本身纯标准库)
uv venv /tmp/dutyvenv --python /usr/bin/python3
UV_CACHE_DIR=/tmp/uvcache uv pip install --python /tmp/dutyvenv/bin/python -r requirements.txt
# 2) 一键起三进程(脚本自动探测 /tmp/dutyvenv 或 .venv,也可用 PY=... 覆盖)
PY=/tmp/dutyvenv/bin/python bash scripts/run_local.sh start
# 3) 核对与试跑
python3 scripts/test_media_core.py            # 纯标准库,系统 python3 即可(实测 29 项 PASS)
python3 scripts/media_probe_check.py         # 31 项断言(实测 PASS=31 FAIL=0)
bash scripts/media_demo.sh                   # curl+jq 的 A/B/C 复现(退出码 0)
bash scripts/demo.sh                         # SIP 原四场景回归(退出码 0)
```

## 媒体探测实测结果(本环境真实运行)

运行环境:Linux 6.8 / Python 3.11.2 + requirements 锁定版本(fastapi 0.165.1、
uvicorn 0.55.0、httpx 0.29.0);`scripts/run_local.sh` 起三进程,UDP 媒体端口
5004(控制器)/5064(ext-a)/5065(ext-b)均绑定成功(`GET /media/status` `bound:true`)。

### 单元核对:`scripts/test_media_core.py`

29 项全部 `PASS`,覆盖协议往返/非法报文、重复去重(`dup_count=2`)、冻结快照不可变、
冻结后包判 `late` 且不改快照、两个 round 同 seq 不串轮、未知轮次记 stray、
`sim_drop` 的 0/50/100 确定性与可复现。

### 端到端试跑:`scripts/media_probe_check.py` → `PASS=31 FAIL=0`(退出码 0)

脚本先 `POST /reset` → 把 ext-a 调成 200ms 接听/无重发 → `POST /calls` 真实接通
`call-001 winner=ext-a`,然后依次跑 A/B/C/E(并做 D 恢复)。以下为真实返回摘录。

**场景 A — 单向全丢(`media_loss_c2e_pct=100`,8 包/间隔 20ms/时限 800ms):**

```json
{
  "c2e": {"status": "measured", "verdict": "all_lost",
          "sent_count": 8, "sent_seqs": [0,1,2,3,4,5,6,7],
          "recv_unique": 0, "recv_seqs": [], "dup": 0,
          "loss": {"lost_count": 8, "loss_ratio": 1.0, "missing_seqs": [0,1,2,3,4,5,6,7]}},
  "e2c": {"status": "measured", "verdict": "delivered",
          "sent_count": 8, "sent_seqs": [0,1,2,3,4,5,6,7],
          "recv_unique": 8, "recv_seqs": [0,1,2,3,4,5,6,7], "dup": 0,
          "loss": {"lost_count": 0, "loss_ratio": 0.0}}
}
```

c2e 方向"实发 8、时限内收 0"的完整实测照常产出;**另一向 e2c 同时给出 8/8 实测**;
直连 ext-a `:8001/media/probes/{round}` 复核其 c2e 台账 `received_unique_count=0`、
旋钮回显 `media_loss_c2e_pct=100`。

**场景 B — 跨轮迟到(双向延迟 c2e=1200ms、e2c=1500ms;R1 窗口 500ms 后立即 R2 窗口 2500ms):**

- R1=`mp001-0002-0a1ff277`(耗时 882ms):短窗口下两向冻结结果均为 `received=[]`
  (延迟包尚未到),`verdict=all_lost`——这是"时限内"语义的真实记录。
- R2=`mp001-0003-462a6cb2`(耗时 2882ms):两向均 `delivered`,`received.seqs=[0..5]` 各 6/6。
- R1 六个晚到包在 R2 探测期间陆续到达,但只进旧轮审计(轮询到齐):

```json
R1 控制器侧 late_audit.e2c: {"finalized": true, "late_count": 6, "late_seqs": [0,1,2,3,4,5]}
R1 分机侧   late_audit.c2e: {"finalized": true, "late_count": 6, "late_seqs": [0,1,2,3,4,5]}
```

- 隔 1.5s 两次 `GET /media-probes/mp001-0002-...`,`directions` 快照 JSON 逐字节一致
  ("R1 已出结果在晚到包持续到达后保持不变" PASS);回看 R1 两向接收仍为 0。
- R2 自身 `late_count=0`;控制器 `GET /media/status` 的 `stray_count=0`
  (没有任何包因轮次对不上而游离)。

**场景 C — 记录取不到(`media_probe_enabled=false`):**

```json
{"conclusion": "轮次 mp003-0012-d9f508bf:2 个方向收发记录取不到,已标 unknown(c2e,e2c);另一方向仍按实测给出结果。",
 "c2e": {"status": "unknown", "missing_records": ["分机 ext-a c2e 时限内接收记录"],
         "unknown_reason": "分机媒体面返回 HTTP 503 Service Unavailable(分机 ext-a 媒体探测已被 media_probe_enabled=false 关闭)"},
 "e2c": {"status": "unknown", "missing_records": ["分机 ext-a e2c 实发记录"],
         "unknown_reason": "分机媒体面返回 HTTP 503 Service Unavailable(……)"}}
```

接口 HTTP 状态仍为 200(报告内标 unknown),符合"标为未知"而非整体报错;
恢复开关并清零旋钮后再探(D 轮),两向恢复 `measured` 且 5/5。

**场景 E — 真实 UDP 重复去重:** 用原生 socket 向 ext-a 媒体端口 `127.0.0.1:5064`
注入 5 个 `DMP1` 报文(seq 0 两份、seq 1 两份、seq 2 一份,同一自选 round),
分机冻结台账为 `received_seqs=[0,1,2], received_unique_count=3, duplicate_count=2`。

**curl 复现脚本 `scripts/media_demo.sh`:** 退出码 0,A/B/C 三段内置 jq 断言全部通过
(日志含 R1 冻结 `c2e_recv_seqs: [] / e2c_recv_seqs: []` 与双侧 late 审计 6/6)。

**SIP 回归 `scripts/demo.sh`:** 媒体改动后重跑原四场景,退出码 0,抢接/迟到交叉/
重发/错开结果与改造前一致(控制器与分机仅新增 UDP 端点与 HTTP 路由,SIP 路径未改)。

一次场景 A 完整响应的事件时间线(证据文件 `/tmp/duty-logs/evidence-probe-A.json` 摘要):

```
    0ms 轮次 mp008-0013-795ce8f6 开始:按呼叫 call-008 对接通分机 ext-a(127.0.0.1:5064)双向各发 8 个编号包
  110ms 分机 ext-a 接受本轮探测(其固定媒体端口 5064,e2c 组已发出)
  110ms 控制器从固定媒体端口 udp:127.0.0.1:5004 → 127.0.0.1:5064 发出 c2e 编号组(8 包,间隔 20ms)
 1210ms 控制器 e2c 时限到并冻结:收到 8/8 个不同编号包,重复 0 次
 1303ms 已取回分机侧记录(e2c 实发组 + c2e 时限内接收去重台账)
 1303ms 探测完成,耗时 1303ms
```

## SIP 信令实测结果(原有四场景,改造后回归仍全绿)

本环境无 Docker,原先用与 compose 相同的环境变量在本机直接起三个进程实测,
`bash scripts/demo.sh` 全绿。以下为历史真实返回(时间线有删减),本次媒体改造后复跑仍 exit 0。

### 场景 1 抢接(a=1s, b=3s, 同时呼)

```json
"winner": "ext-a",
"branches": {
  "ext-a": {"role": "winner", "state": "established", "invite_200_ok_received": 2, "ack_sent": 2,
            "handling": "最先应答 → 回 ACK → 作为唯一保留的通话;1 份重发 200 OK 均照常回 ACK"},
  "ext-b": {"role": "loser", "state": "cancelled", "cancel_sent": true, "cancel_200_ok": true,
            "final_response_487": true, "bye_sent": 0,
            "handling": "另一路接通时仍在响铃 → CANCEL → 487 → 回 ACK"}
}
```

```
1001ms [ext-a] ← 200 OK (INVITE) → 回 ACK
1001ms [ext-a] ★ 选中本路,保留通话
1001ms [ext-b] → CANCEL(另一路已接通,本路仍在响铃)
1001ms [ext-b] ← 200 OK (CANCEL)
1001ms [ext-b] ← 487 Request Terminated → 回 ACK,分支结束
1402ms [ext-a] ← 200 OK (INVITE) 重发 #1 → 照常回 ACK(不重复 BYE)
```

### 场景 2 迟到(a=b=1s,竞态窗口 500ms)

落选路 ext-a:`cancel_sent=true` 且 `invite_200_ok_received=2`,`bye_sent=1`,`bye_200_ok=true`;
小结:"响铃中被发 CANCEL,但 200 OK 交叉迟到 → 仍回 ACK → BYE 拆线;1 份重发 200 OK 均照常回 ACK;BYE 发送 1 次"。

```
1000ms [ext-b] ← 200 OK (INVITE) → 回 ACK        ← ext-b 当选
1000ms [ext-a] → CANCEL(另一路已接通,本路仍在响铃)
1000ms [ext-a] ← 200 OK (CANCEL)
1000ms [ext-a] ← 200 OK (INVITE)(与已发出的 CANCEL 交叉) → 回 ACK
1000ms [ext-a] → BYE(落选分支拆线,仅发一次)
1000ms [ext-a] ← 200 OK (BYE) → 分支结束
```

分机 ext-a 侧日志(交叉确证):

```
1319ms tx 200 OK (INVITE)
1319ms rx CANCEL
1319ms tx 200 OK (CANCEL)
1319ms -- CANCEL 与已发出的 200 OK 交叉 -> 不回 487
1319ms rx ACK -> 对话建立
1319ms rx BYE / tx 200 OK (BYE)
1618ms tx 200 OK 重发 #1(演练旋钮,无条件补发)
1619ms rx ACK(状态 terminated)        ← 控制器对 BYE 后迟到的重发仍照回 ACK
```

### 场景 3 重发(a=b=1s,各补发 2 份)

两路 `invite_200_ok_received=3`、`ack_sent=3`(1 原始 + 2 重发,每份都回 ACK);
落选路 `bye_sent=1`(1301/1601ms 的两份重发只补 ACK,未再 BYE)。

### 场景 4 错开(stagger 1.2s;a=2.5s,b=0.4s)

`winner=ext-b`(后呼先通);ext-a 在 1600ms 被 CANCEL → 487 → ACK,未发 BYE。

### 场景 5 无人应答(两路 15s,timeout 2.5s)

`winner=null, timed_out=true`;两路均在 2500ms 被 CANCEL,各回 200 OK(CANCEL)+487,
控制器对 487 回 ACK,未发任何 BYE。

## 关键实现说明(SIP,原有)

- 两分支共用一个 Call-ID(分叉语义),按响应里回显的 **Via branch** 归并到分支;
  CANCEL 响应与 INVITE 响应同 branch,靠 **CSeq 方法名** 区分;BYE 用新 branch 单独匹配。
- ACK 分两种:对 200 OK 的 ACK 是新事务(新 Via branch,RURI 取对端 Contact);
  对 487 的 ACK 属 INVITE 原事务(沿用原 Via branch)。
- 选路在控制器事件循环内串行完成:首个 200 OK 当选并对另一路发 CANCEL;
  落选路的 200 OK(哪怕与 CANCEL 交叉在途)一律 ACK→BYE;`bye_count` 保证 BYE 仅一次。
- `POST /calls` 出结果(接通路 established + 落选路 487/BYE 完成)后再停留
  `settle_ms` 收集重发的 200 OK,然后一次性返回;`timeout_ms` 内无人应答则两路都 CANCEL 收尾。

## 余项 / 限制

- **本环境没有 Docker / podman,当前账号无 root,未实际 `docker compose up --build`**;
  已用 PyYAML 解析 `docker-compose.yml` 并逐项核对环境变量名与代码 `os.getenv` 一致、
  媒体端口发布/服务名接线正确、Dockerfile COPY 路径存在。媒体实测是用
  `scripts/run_local.sh` 以**与 compose 相同的环境变量和同一应用入口**在本机起三进程完成的
  (仅主机端口按本机拆分为 5004/5064/5065;容器内三个服务都用 5004)。
  建议在有 Docker 的机器上执行 `docker compose up --build` 后跑
  `BASE=http://localhost:8000 bash scripts/media_demo.sh` 与
  `python3 scripts/media_probe_check.py` 复验(代码路径与本机实测一致)。
- 媒体协议是**演练级明文文本 UDP(`DMP1`)**,不是标准 RTP/RTCP:不做抖动缓冲、
  乱序重排(乱序到达按 seq 集合正确收录,但不输出到达顺序)、带宽/RTT 统计、
  鉴权与加密;只验证"编号包双向可达性 + 时限内收发台账 + 丢包/迟到/去重/轮次隔离"。
- 媒体记录与 SIP 呼叫记录一样存内存(`PROBES`、分机 `MEDIA_SESSIONS`/`MEDIA_HUB.rx`),
  重启即清;`POST /reset` 会清空呼叫与媒体轮次并取消待定延迟定时器——
  **跨轮测试的两轮之间不要 reset**(脚本 B 场景正是连续两次探测)。
- `unknown` 分支在真实部署中由"分机 HTTP 不可达 / 取记录超时(3s)/ 轮次记录缺失"触发;
  本次端到端用 `media_probe_enabled=false` 的 503 故障旋钮确定性覆盖该路径。
- 丢包模拟是确定性散列而非随机伯努利(便于断言与复现);`media_loss_e2c_pct>0` 时被模拟
  丢弃的包不实际 `sendto`,但仍计入分机发送组台账并标 `path=sim_dropped`;
  要求的"单向全丢"试跑取在 c2e 接收侧(`media_loss_c2e_pct=100`),语义无歧义。
- 探测为同步编排(典型一轮约 0.7–1.3s,含窗口与 settle;参数上限内最长约 20s),
  未加全局探测锁:不同 round_id 可并发/紧接且台账隔离;`POST /calls` 仍保持同一时刻
  只允许一次演练呼叫(并发返回 409)。
- 纯信令 + 媒体探活演练:通话"保留"体现为 SIP 对话 established,媒体探测独立于通话状态机,
  仅以 `call.winner` 决定探测目标;接通路不自动挂机(复位用 `POST /reset`)。
- 仅 UDP、无认证、无 SIPS/TLS;SIP 解析是演练级子集(不处理 Via 堆叠、Record-Route、
  会话计时器等);分机对重复 INVITE 只记录不回送。
- 未提供浏览器内可视化媒体面板,探测发起与结果查看统一走 FastAPI `/docs` 与 JSON 接口;
  `scripts/media_probe_check.py` / `media_demo.sh` 可作为 CI 式回归。

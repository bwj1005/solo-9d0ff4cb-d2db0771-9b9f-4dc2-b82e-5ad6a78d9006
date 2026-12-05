# 机房值班电话 SIP 抢线演练

值班电话(控制器)可同时/错开呼叫两部 UDP 样例分机,最终只保留一路通话。
全程 FastAPI + UDP SIP 信令,`docker compose up` 后从 `http://localhost:8000/docs` 演示。

## 需求 → 实现对照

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

## 组成

```
app/sip.py         极简 SIP 报文解析/构造(UDP、无 SDP)
app/controller.py  控制器:SIP UAC(5060/udp)+ HTTP API(:8000,/docs)
app/extension.py   样例分机:SIP UAS + HTTP 管理面;一个镜像跑两份(ext-a/ext-b)
Dockerfile         三服务共用一个镜像
docker-compose.yml controller(8000,5060/udp)+ ext-a(8001,5061/udp)+ ext-b(8002,5062/udp)
scripts/demo.sh    四个场景的 curl 复现脚本(默认打 http://127.0.0.1:8000)
```

分机演练旋钮(`POST /extensions/{name}/config`):

- `answer_delay_ms`:收到 INVITE 后多久回 200 OK(先回 100/180)。
- `ok_retransmits` / `ok_retransmit_interval_ms`:200 OK 发出后**无条件**补发 N 份,
  模拟重发/在途重复(即使已收 ACK/BYE 也照发,用于确定性压测"重发照回 ACK")。
- `cancel_race_window_ms`:CANCEL 到达时若距计划接听不足该值,视为"摘机已在进行",
  仍发 200 OK 与 CANCEL 交叉(不回 487),用于确定性复现"迟到的 200 OK"。

## 启动与演示

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

在控制器 `/docs` 上依次操作(也可直接看 ext-a `:8001/docs`、ext-b `:8002/docs`):

1. `POST /reset` 清场。
2. `POST /extensions/ext-a/config`、`POST /extensions/ext-b/config` 设定接听延迟等旋钮。
3. `POST /calls` 发起呼叫,响应即接通分机与各分支处理结果(含事件时间线)。
4. `GET /calls/{call_id}` 可回看;`GET /extensions` 看分机侧状态。

推荐场景(与 `scripts/demo.sh` 一致):

| 场景 | 配置 | 预期 |
| --- | --- | --- |
| 抢接 | a=1000ms,b=3000ms,同时呼 | ext-a 接通;ext-b 响铃中被 CANCEL → 487 → ACK |
| 迟到 | a=b=1000ms,`cancel_race_window_ms=500` | 落选路 200 OK 与 CANCEL 交叉 → ACK → BYE(一次) |
| 重发 | 同上且 `ok_retransmits=2` | 每路 3 份 200 OK 各回 3 次 ACK;落选路 BYE 仍 1 次 |
| 错开 | `stagger_ms=1200`,a=2500ms,b=400ms | 后呼的 ext-b 先接通;ext-a 被 CANCEL |

## 关键实现说明

- 两分支共用一个 Call-ID(分叉语义),按响应里回显的 **Via branch** 归并到分支;
  CANCEL 响应与 INVITE 响应同 branch,靠 **CSeq 方法名** 区分;BYE 用新 branch 单独匹配。
- ACK 分两种:对 200 OK 的 ACK 是新事务(新 Via branch,RURI 取对端 Contact);
  对 487 的 ACK 属 INVITE 原事务(沿用原 Via branch)。
- 选路在控制器事件循环内串行完成:首个 200 OK 当选并对另一路发 CANCEL;
  落选路的 200 OK(哪怕与 CANCEL 交叉在途)一律 ACK→BYE;`bye_count` 保证 BYE 仅一次。
- `POST /calls` 出结果(接通路 established + 落选路 487/BYE 完成)后再停留
  `settle_ms` 收集重发的 200 OK,然后一次性返回;`timeout_ms` 内无人应答则两路都 CANCEL 收尾。

## 实测结果

本环境无 Docker,compose 未实际启动;改为用与 compose 相同的环境变量在本机
直接起三个进程(controller :8000/5060,ext-a :8001/5061,ext-b :8002/5062)实测,
`bash scripts/demo.sh` 全绿。以下为真实返回(时间线有删减)。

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

## 余项 / 限制

- 本环境没有 Docker,`docker-compose.yml` 只做了 YAML/结构校验,未实际 `compose up`;
  建议在装有 Docker 的机器上跑一次 `docker compose up --build` 复验(代码路径与本地实测完全一致)。
- 纯信令演练:无 SDP/RTP,通话"保留"体现为对话保持 established,不提供媒体;
  接通路不自动挂机(复位用 `POST /reset`)。
- 仅 UDP、无认证、无 SIPS/TLS;SIP 解析是演练级子集(不处理 Via 堆叠、Record-Route、
  会话计时器等);分机对重复 INVITE 只记录不回送。
- 控制器同一时刻只允许一次演练呼叫(并发返回 409);呼叫记录存内存,重启即清。
- 竞态窗口/无条件补发是分机侧的演练旋钮,非真实话机行为,默认关闭/最小化,
  只在对应场景显式打开。

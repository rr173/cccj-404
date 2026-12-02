# 同传节目多频道撤回系统：可重放多进程模拟

一名听写者同时为两个语言频道（如中文 A、英文 B）推送文字。本项目用**独立进程 +
TCP 通信 + 逻辑钟**模拟主台、边缘节点与观众读端，重点演示：

- 已授权（`APPROVED`）段落可向对应频道听众播放；演练中（`REHEARSAL`）段落独立隐藏；
- 边缘到主台断网期间，边缘继续用本地缓存与**未到期租约**服务其有权服务的频道；
- 授权人撤回段落：撤回**登记 → 传播中 → 已确认**三态可查，可按频道查询仍处于
  失效限制内的频道类型；
- 撤回确认后，受影响频道的原文与边缘已下载的**拼接摘要**在所有节点都不可再读，
  旧分页游标作废；未受影响频道与离线的其他边缘继续服务；
- 租约按频道设置不同租期（TTL），到期后本地强制拒绝，重连 SYNC 后续租；
- 主台重启（WAL 重放 + 纪元/密钥轮换）与边缘重启（冷缓存重同步）均有对应用例；
- 全部时序由逻辑钟驱动，用例可逐字重放，断言结果逐次一致。

## 目录结构

```
simulcast/
├── sim/
│   ├── protocol.py    # NDJSON over TCP、Lamport 钟、租约 HMAC、分页游标、行帧服务器
│   ├── stitch.py      # 频道拼接摘要（纯函数）：授权过滤、撤回剔除、版本化分页
│   ├── main_node.py   # 主台进程：权威状态、私有 WAL、撤回生命周期、失效推送
│   ├── edge_node.py   # 边缘进程：租约缓存、断网闸门、本地撤回执行、纪元心跳
│   ├── client.py      # 主持人/授权人命令行客户端（手工操作与查询）
│   └── runner.py      # 用例编排器：进程启停、全局逻辑钟、断链/重启、断言 DSL
├── scenarios/
│   ├── 01_core_demo.json            # 核心演示（55 断言）
│   ├── 02_multi_edge_isolation.json # 双边缘频道隔离（28 断言）
│   └── 03_restart_recovery.json     # 主台/边缘重启恢复（26 断言）
├── tests/test_stitch.py             # 拼接/游标/令牌纯函数单元测试（9 个）
├── run_replay.py                    # 一键多轮重放，校验确定性
└── README.md
```

## 运行

无第三方依赖，标准库即可（Python 3.10+）。

```bash
# 单元测试
python3 -m unittest tests.test_stitch -v

# 单个场景（--tick-delay 调大可放慢逻辑拍便于观察，默认 0 最快）
python3 -m sim.runner scenarios/01_core_demo.json --run-dir /tmp/run-01
python3 -m sim.runner scenarios/01_core_demo.json --run-dir /tmp/run-01-slow --tick-delay 0.15

# 全部场景 ×3 轮重放，校验每次断言结果一致
python3 run_replay.py --repeat 3
```

每次运行的事件轨迹写入 `<run-dir>/events.log`，各进程 stdout 写入同目录
`*.stdout`；主台 WAL 位于 `<run-dir>/wal-main/main.wal`，**只有主台进程读写**，
边缘与编排器没有任何共享文件（“本地多个进程不共用文件”）。

### 手工操作（客户端）

先启动两个进程（端口任选，输出里的 data 端口供客户端连接）：

```bash
python3 -m sim.main_node --data-port 19001 --ctl-port 19002 --wal-dir /tmp/wal-main
python3 -m sim.edge_node --edge-id edge-1 --main-data-port 19001 \
        --data-port 19101 --ctl-port 19102
```

另一终端中使用 `sim.client`（目标可以是主台或边缘的 data 端口）：

```bash
python3 -m sim.client --addr 127.0.0.1:19001 create-channel --channel A --ttl 6
python3 -m sim.client --addr 127.0.0.1:19001 publish --id p1 --channel A \
        --seq 1 --text "可播放段落" --status APPROVED
python3 -m sim.client --addr 127.0.0.1:19001 register-edge --edge-id edge-1 --data-port 19101
python3 -m sim.client --addr 127.0.0.1:19101 sync
python3 -m sim.client --addr 127.0.0.1:19001 revoke --channel A --paragraph p1   # 登记撤回
python3 -m sim.client --addr 127.0.0.1:19001 rev-status --id rev-1                # 查三态
python3 -m sim.client --addr 127.0.0.1:19001 restrictions                         # 按频道查限制
python3 -m sim.client --addr 127.0.0.1:19101 read-summary --channel A             # 边缘读取
```

逻辑钟 TICK 通过 ctl 端口推进（自动化场景由编排器统一分发），例如：

```bash
python3 -c "from sim.protocol import *; c=LamportClock(); \
rpc('127.0.0.1',19002,'TICK',{'gt':1},c); rpc('127.0.0.1',19102,'TICK',{'gt':1},c)"
```

## 进程与通信模型

- 每个主台/边缘都是独立子进程，各自监听 **data 端口**（业务 RPC）与
  **ctl 端口**（逻辑钟 TICK、断链、重定向、关停）。
- 消息为 TCP 上的行分隔 JSON（NDJSON），每条带 Lamport 时间戳 `lt`；
  编排器维护全局逻辑钟 `gt`，通过 `TICK` 逐拍分发给所有存活进程。
  租约到期、撤回确认时间全部以 `gt` 判定，因此运行结果与墙钟无关、可重放。
- 断网由边缘的 `SET_LINK up/down` 闸门模拟，**双向生效**：边缘主动 SYNC 被拒，
  主台的 INVALIDATE 推送同样进不来；观众到边缘的读取始终可用（受租约约束）。

### 断网窗口内的语义（重要）

网络分区时无法同时保证“撤回即时全网生效”和“边缘继续离线服务”。本模拟的取舍：

1. **主台侧**：撤回登记即刻生效，源头永远不再提供该段，撤回停留在
   `PROPAGATING` 直到所有边缘确认，主持人随时可查哪些频道仍在失效限制内。
2. **离线边缘侧**：在租约未到期前继续用旧缓存服务（含尚未收到的撤回），
   场景 02 显式断言了这一“旧缓存暂时可见”的窗口；同时主台保留该边缘为
   pending，撤回**不会被错误地提前标记为 CONFIRMED**。
3. **重连后**：SYNC 全量快照携带完整撤回集合，边缘立即剔除原文与拼接摘要、
   摘要版本 +1、旧游标作废，主台自动销账并转 `CONFIRMED`。租约到期是离线期间
   的另一道硬边界：即使仍断网，到期频道也会被本地强制拒绝（场景 01、03）。

## 授权与租约（题目不固定隔离方式，这里给一种可演示实现）

- 租约令牌 = `base64url(payload).HMAC-SHA256`，载荷含边缘 id、频道、纪元、
  签发/到期逻辑时间。
- 主台保存不离开进程的主密钥；每个纪元派生出该纪元的租约密钥，随 SYNC 下发给
  边缘。边缘用它**本地验签 + 本地判到期**，断网时也能独立强制执行授权。
- 主台每次重启轮换主密钥并递增纪元；边缘通过 TICK 上的纪元心跳发现换代，
  立即清空缓存与验证密钥，旧令牌在重新 SYNC 前一律失效。
- 不同频道可设置不同 TTL（场景 01 中 A=8、B=20 个逻辑拍）。

## 撤回三态

| 状态 | 含义 | 读端可见性 |
| --- | --- | --- |
| `REGISTERED` | 撤回请求已登记，源头即刻停服（摘要版本 +1），尚未开始全网分发 | 主台已拒绝；边缘尚可能有旧缓存 |
| `PROPAGATING` | 已进入分发，至少一个已注册边缘未确认（离线边缘保持 pending） | 在线边缘已剔除；离线边缘重连后补收 |
| `CONFIRMED` | 所有已知边缘均已确认（ACK 或重连全量 SYNC 销账） | 全网所有受影响频道均不可读 |

- `GET_REVOCATION` 查单条撤回的三态、pending 边缘与 ACK 列表。
- `LIST_RESTRICTIONS` 按频道汇总仍处于限制中的频道类型及其状态集合。
- 边缘确认有两条路径：在线时主台 TICK 重发 INVALIDATE 并收 ACK；离线时
  重连 SYNC 的全量快照自带完整撤回集合，主台据此自动销账。

## 拼接摘要与旧游标失效

- 摘要只拼接 `APPROVED` 且未撤回的段落；撤回即重新拼接并使摘要 `version += 1`。
- 分页游标绑定 `(频道, 版本, 偏移)`。撤回后旧游标返回 `STALE_CURSOR`，
  读端必须用新游标从头读取——场景 01 明确验证“旧读端在确认后再请求，
  读不到受影响摘要”。

## 场景覆盖对照

| 需求点 | 用例 |
| --- | --- |
| 两频道不同租期、单节点缓存两种摘要 | 01 |
| 演练段落两个频道都隐藏 | 01 |
| 断网续服、断网中租约到期本地拒绝 | 01 |
| 撤回三态 + 按频道查限制 | 01、02 |
| 撤回只影响一个频道，另一频道与其他边缘继续服务 | 01、02 |
| 离线边缘重连后补收失效、旧游标 STALE | 01、02 |
| 主台重启 WAL 恢复、纪元轮换、旧令牌作废 | 03 |
| 边缘重启冷缓存、重同步后撤回仍然生效 | 03 |
| 可重放（多轮断言指纹一致） | run_replay.py |

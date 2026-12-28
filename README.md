# 钉钉「aa 线程」自问自答（dingtalk-selfask） <!-- project: path:/root/.openclaw/workspace -->

2026-10-22 落地；2026-10-23 重做成**线程模型**：`aa ` 建一个线程会话，`aa<N> ` 往线程 N 里 push，`aa<N>` 只看现状。
用途：在钉钉里自己发命令，助手在该会话里回话。全程走已登录的 dws 个人身份，不需要机器人 AppKey、不需要企业内部应用审批。

## 命令

| 你发的 | 行为 | 助手回什么 |
| --- | --- | --- |
| `aa` | 本会话线程一览（在跑 / 排队 / 空闲） | 纯列表，一条线程一行 |
| `aa0` | 同 `aa`，但每条线程多打一行**会话 key** | 列表 + `key: dthread-…`，方便复制去 `/fork` |
| `aa <正文>` | 新建线程会话，把正文交给它干活 | `线程会话N 创建成功，正在处理…` |
| `aa<N> <正文>` | push 进线程 N；**跑着就 steer 进当前 run**，可连续多次 | `线程会话N push消息成功`（空闲时改为「刚才空闲…按新一轮开始跑了」） |
| `aa<N>` | 不 push，只报线程 N 现状 | `线程会话N 正在跑（已 Xm，累计 push M 条）` / `现在空闲…` |
| `aa<N> /xxx` | 交给该会话的 OpenClaw 斜杠命令层；`/new`、`/reset`、`/clear` 重置线程 | 命令回显，或重置确认 |
| `aa<N> /his [a]` | 报线程 N 的会话 key + **我自己发过的消息**，一行一个编号（默认最多列 90 条，`SELFASK_HIS_SHOW=n` 可改；`a`/`all` = 忽略上限列全部轮次；读历史最多翻 90 页）；编号是**整条活跃分支的全量序号**；列表里**不插**「⟲ 回退到这儿」 | 列表 + `共 N 条` + **两块独立 text 围栏**：`/rewind <编号>`、`/fork <key> <编号>` 各一条 |
| `aa<N> /rewind` | 不给编号 = 先看切点：列表 + 「⟲ 回退到这儿」默认标记（最后一个可切位置） | 列表 + **两块独立 text 围栏**：`/rewind <编号>` 和 `/fork <key> <编号>` 各一条，方便整行复制 |
| `aa<N> /rewind <编号>` | **就地**回退：保留该条及之前，撤掉它之后的（key 不变，编号来自 `/his`）；被撤掉的条目逐条列出 | `已回退到第 N 条之后…` + `这次撤掉 M 条：` + `#n（HH:MM）正文` |
| `aa<N> /stop` | 本地打断这一轮（`/abort` 同）；先 abort（上下文保留），被拒才 reset（清空） | `已停下，上下文保留` / `…上下文已清空` |
| `aa<N> /fork <会话key>` | 新开线程 N，把指定会话的**整段**上下文复制进来；**源会话只读不写** | `线程会话N 已新开，已复制 … 的上下文；原会话没动。` |
| `aa<N> /fork <会话key> <编号>` | 保留该会话第 N 条及之前，把后面的切给线程 N（编号来自 `/his`）；线程 N 改指新生成的 key，回执附列表 + 「⟲ 分叉点」标记 | `已从 … 的第 N 条之后分叉，线程现在指向 …` |

回执统一格式：**首行固定是「线程会话N」**（`t_reply` 一处加，多线程并行时才分得清谁在说话）。

严格匹配、大小写敏感：`aa` 后必须是半角空格或数字。裸 `/xxx`、`aa /xxx`、`aa `、`aa正文`、`AA `、`aa1x` 都不触发。

`/fork` 与 `/rewind` 的分工：`/fork <key> <n>` 另开一份（新 key，原会话不动，适合试别的走法）；`/rewind <n>` 就地剪回去（key 不变，改完直接重发）。两者都只动上下文，**撤不掉工具副作用**。

**编号语义（2026-10-29 定，2026-10-30 修）**：编号 n 表示「**保留第 n 条及之前**」，切点在 n 与 n+1 之间；也就是说选中的那条不会被撤掉。编号是最后一条时没有可切的位置：`/rewind` 会提示改用 n-1，`/fork <key> <编号>` 会直接按整段复制执行（2026-12-23 起）。

**编号是整条活跃分支的全量序号，不是「最近窗口里的第几条」**（2026-10-30 用户报的 bug）。老实现只读一次 `chat.history`（limit=500，实际按字节只回最新约 200 条），拿到的用户消息从 1 开始编号；一回退，窗口往前滑，`/his` 又列出一批更早的消息、重新从 1 编号——用户看到的是「`/rewind 2` 说撤掉 #3，可 `/his` 还是 5 条」，像完全没生效（真相是那 5 条其实是会话第 12–16 条，回退已经生效，只是编号漂了）。现在 `/his`、`/rewind`、`/fork <key> <n>` 都走 `history_all()` 翻页（`offset`/`nextOffset`，页内正序、页间反序）读整条活跃分支，编号 = 真实序号，回退前后不变。翻到页数上限还没读完时退化成窗口编号，回执会注明。

**回退必须按结果复核**：`sessions.rewind` 报成功不等于真剪了（长会话实测会新开 window 把历史整段复制过来）。复核条件不是「被撤的 entry 还在不在」（分支切换也会让它消失，看着像成功但其实换了另一条分支），而是「剪完的最后一条用户消息就是选中的那条，且被撤的 entry 一条都不在了」；不满足就自动改走 `sessions.fork` 兜底，回执写明线程换了 key。

`/fork` 的约束：
1. 目标线程 N **强制重建**：已有上下文会被替换（旧 transcript 进归档），回执会明确说「原有上下文已替换」。刚 `/new` 过的线程只留下一条 system `Reset`，按空线程处理。
2. 线程 N 正在跑时不许 fork。
3. 源会话按 `parentSessionKey` 只读复制，复制到最后一条完整的助手消息（`forkFrom: "last-completed"`）。
4. 带编号的 fork 走网关 `sessions.fork`（实际下刀在 n+1 那条用户消息之前）：新 key 由网关生成，所以线程 N 会换 key（原 key 的完整历史留着不动）；编号在 `/his` 时就落盘（`his_index.json`），之后会话再多几条也不会指错。
5. 「⟲ 回退到这儿 / 分叉点」标记**只**出现在带编号的 `/fork` 和不带编号的 `/rewind` 回执里；`/his` 是纯清单（2026-10-29 用户要求）。
6. 抄来的 key 少抄了末尾字符时按**唯一前缀**自动补全，回执会注明（2026-12-28：`aa6 /fork agent:main:dashboard:…dbab` 少了末位 `3`，旧版误报「源会话在网关里是空的」）；前缀命中多个会拒绝并列出候选，不猜。

## 触发条件

**本人发送** + 剥掉 `@周后霖` / `<@oid>` 前缀后才判定（这些命令都吃 `aa` 前缀）。

| 正文 | 结果 |
| --- | --- |
| `aa` | ✅ 本会话线程一览 |
| `aa0` | ✅ 线程一览 + 每条会话 key |
| `aa 帮我看看日志` | ✅ 新建线程，任务「帮我看看日志」 |
| `<@self> aa 群里任务` | ✅ 同上（先剥 @） |
| `aa1 再补一句` | ✅ push 进线程 1 |
| `aa1` / `aa1 ` | ✅ 只查线程 1 现状 |
| `aa1 /status` | ✅ 裸发给 1 号线程所在的 OpenClaw 会话 |
| `aa2 /fork dthread-96b3b8fe999a` | ✅ 新建 2 号线程，复制该会话的上下文（源会话不动） |
| `aa1 /new` | ✅ 中断后重置 1 号线程，清空其上下文 |
| `/status` / `aa /status` / `aa ` / `aa正文` / `AA 大写` / `aa1x` | ❌ 不算命令，日志记 `ignore not-aa` / `empty-after-aa` / `slash-ignored` |
| `🤖 回答…` | ❌ 自己的回复，防自激 |

### 订阅范围（实测，决定要不要 @ 自己）

| 场景 | 不 @ 自己 | 带 @ 自己 |
| --- | --- | --- |
| 群聊 | ✅ 能收到（`user_im_message_receive_group_all`） | ✅ 能收到（两个订阅各来一次，按 message_id 去重） |
| 单聊（与自己的会话） | ❌ **收不到**，只有 `at-me` 会投递 | ✅ 能收到 |

实测依据：`--kind all-direct`（`user_im_message_receive_o2o_all`）订阅后向自己单聊发消息，消息 `sendStatus=SUCCESS` 但 consumer 收到 0 条；`--kind sender --open-dingtalk-id <自己>`（`user_im_message_receive_user`）同样 0 条。这两种 kind 都只覆盖「别人发给我」的消息，不覆盖「我自己发出」的单聊消息。

**结论：群里直接打 `aa 任务` 即可；单聊仍需 @ 自己一次（`@周后霖 aa 任务`）。**

## 目录与文件（按职责分层）

- 薄启动入口：`selfask.py`。启动方式仍是 `python3 selfask.py`，`watchdog.sh` 无需改动；同时继续转发既有的 `import selfask` 测试接口（`from selfask_app import *`）。
- 共享配置：`selfask_config.py`。常量、环境变量、开关、代理过滤、二进制路径；不依赖任何模块。
- 小工具：`selfask_util.py`。日志、子进程、时间格式化、连接状态记录（`CONN`）。
- 状态持久化：`selfask_state.py`。`ThreadStore` 负责 `threads.json` 的首次合盘、原子保存、稳定 key 与线程号分配；`seen.json` 与消息去重 `Store` 也在这里。
- 运行时选择：`selfask_runtime.py`。按 `SELFASK_RUNTIME`（默认 `openclaw`）解析并初始化适配器；别名 `open-claw` / `oc` 也认。
- 会话接口门面：`selfask_gateway.py`。对上层保持统一函数签名，内部转发到选中的运行时适配器。
- OpenClaw 适配器：`selfask_runtime_openclaw.py`。RPC 调用、会话读写（`session_state` / `session_send`）、abort→reset 兑底、历史/分叉/问题接口、斜杠回显收取（`await_reply`）。
- Hermes 适配器：`selfask_runtime_hermes.py`。接口预留，尚未实现；选中时初始化阶段明确报错。
- 钉钉 I/O：`selfask_dingtalk.py`。发消息（含群 @ 占位符与幂等键）、长连接子进程、群表、旧监听清理。
- 线程编排：`selfask_threads.py`。`aa` 线程生命周期、push/steer、slash 裸发与回显、reset、监控、本地状态文案；依赖上面全部。
- 命令解析：`selfask_commands.py`。剥 @ 前缀与严格 `aa` / `aa0` / `aa<N>` / slash 解析；纯函数，无状态。
- 装配层：`selfask_app.py`。消息路由（`handle_incoming`）、监听循环、周期补拉、单实例锁、`main()`。
- 离线回归：`test_selfask_regression.py`。覆盖路由语义、薄入口兼容面、纯 load 后 save 不丢 running 线程、`latest_thread` 逃线程。
- 守护脚本：`watchdog.sh`
- 运行日志：`selfask.log`；启动日志：`boot.log`
- 状态：`threads.json`（线程表）、`seen.json`（已处理 message_id，最多 500 条）、`groups.json`（我所在群的 conversationId 缓存）

依赖方向：`selfask.py → selfask_app.py → selfask_threads.py → {selfask_gateway.py → selfask_runtime.py → selfask_runtime_openclaw.py, selfask_dingtalk.py, selfask_state.py} → {selfask_util.py, selfask_config.py}`；`selfask_commands.py` 独立。基础模块不反向导入上层，无循环依赖。

## 依赖

- `dws`（钉钉 CLI，v1.0.64 实测）：收消息（`event consume`）、发消息（`chat message send`）、查历史（`chat +chat-messages`）全靠它
- 已登录的 dws profile（`dws profile list` 有 active，且能 `dws contact user search`）
- 默认运行时 OpenClaw gateway（`openclaw gateway call chat.send / chat.history / sessions.reset`）；换 Hermes 时实现 `selfask_runtime_hermes.py` 即可
- Python 3.9+，只用标准库，无第三方依赖

配置都在仓库根的 `.env`（从 `.env.example` 复制），详见下一节。

## 身份常量

身份**不写死在代码里**，按优先级取：

1. 真实环境变量 `SELFASK_SELF_OID` / `SELFASK_SELF_NAME`（systemd、命令行传的最优先）
2. 仓库根目录的 `.env`（`KEY=VALUE`，已 gitignore）
3. 仓库根目录的 `self_oid.txt` / `self_name.txt`（老写法，仍兼容）

三者都没有就发不出消息，boot 日志会报缺身份。推荐只维护 `.env` 一处。

需要准备的值（用 `dws` 自查，不要抄别人的）：

- 本人 openDingTalkId：`dws profile list` 取 userId，再 `dws contact user search --query "<姓名>"` 对照
- 本人 userId / corpId / dws profile：同上，`dws profile list` 直接给
- 本人姓名：用于剥掉群聊里的 `@名字` 前缀

## 运行时适配器

钉钉层不直接认识 OpenClaw：它只调用 `selfask_gateway` 的统一接口，实际运行时由
`selfask_runtime.get_runtime()` 按配置初始化。默认 `openclaw`，以后接 Hermes 只需
实现 `selfask_runtime_hermes.HermesRuntime` 并把 `SELFASK_RUNTIME` 指过去。

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `SELFASK_RUNTIME` | `openclaw` | `openclaw`（含 `open-claw` / `oc` 别名）或 `hermes`（预留） |

加新运行时的步骤：在 `selfask_runtime.ADAPTERS` 登记模块+类，适配器实现
`selfask_gateway.INTERFACE` 里的同名函数/方法（`session_send`、`session_state`、
`history_all`、`fork_at_message`、`question_pending` 等）。上层代码不改。

## 架构

```
钉钉（本人账号）
  │  @我 / 群消息
  ▼
dws event consume ──► selfask_app：解析 → 路由（本地判定，不进模型）
  │                        ├─ aa          线程一览（读缓存，零网关调用）
  │                        ├─ aaN         单线程详情（chat.history 只读）
  │                        ├─ aaN <正文>  push / steer 进线程 N
  │                        ├─ aa <正文>   新建线程
  │                        └─ aaN /xxx    斜杠命令裸发进网关
  ▼
threads.json（线程账本：state / run / last_msg / preview / 计数）
  │
  ▼
运行时适配器（默认 OpenClaw）  chat.send ──► 线程会话 agent:main:dthread-<hash>
  │                                   │ 跑任务、调工具、改文件
  │                                   ▼
  └─ monitor 每 20s 轮询 chat.history（hasActiveRun + 本轮新正文）
        ├─ 正常收尾 → 取终稿 → send_reply
        ├─ 硬超时   → sessions.abort 后回话
        └─ 进度     → 每 15min 一条

send_reply → dws chat message send（群：--conversation-id + @占位符；单聊同样走 cid）
```

分层与依赖方向单向：`selfask.py → selfask_app.py → selfask_threads.py →
{gateway, dingtalk, state} → {util, config}`，`selfask_commands.py` 独立，无循环依赖。

| 模块 | 职责 |
| --- | --- |
| `selfask.py` | 瘦入口，只调 `main()` |
| `selfask_app.py` | 事件循环、命令路由、消息去重、补拉、网关健康自检 |
| `selfask_commands.py` | 命令解析（`aa` / `aa0` / `aaN` / `aaN 正文` / 斜杠；`/fork` 在 threads 层） |
| `selfask_threads.py` | 线程生命周期：起跑、push/steer、监控、超时、重置、aa 面板文案 |
| `selfask_runtime.py` | 运行时注册表与选择（`SELFASK_RUNTIME`，默认 openclaw） |
| `selfask_gateway.py` | 统一会话接口门面，转发到选中的适配器 |
| `selfask_runtime_openclaw.py` | OpenClaw 实现：`chat.send` / `chat.history` / `sessions.*` / 问题接口 |
| `selfask_runtime_hermes.py` | Hermes 适配器预留（未实现时启动即报错） |
| `selfask_dingtalk.py` | 收发：`event consume` 解析、`chat message send` 分片发送、@ 占位符 |
| `selfask_state.py` | `threads.json` 持久化，多进程安全合并 |
| `selfask_util.py` | 日志、时长格式化等小工具 |

一句话流程：**消息进来先本地判命令；要干活才把正文投给线程会话；线程会话在网关里跑，
守护只负责盯状态、把终稿发回钉钉。**

## 处理链路

1. `dws event consume user_im_message_receive_at user_im_message_receive_group_all --flatten -f ndjson` 常驻监听。两个 event_key 分别覆盖「被 @ 的消息」与「群聊里自己发的所有消息」。
2. 只处理 `sender_open_dingtalk_id == 本人` 的消息；别人发的（含别人 @ 我）一律忽略。
3. 剥 `@` 前缀 → 挡 `🤖` 自发回复 → `parse_cmd()` 判新建、push、状态和 slash 路由 → `message_id` 去重。
4. **不再由主 agent 派子任务**。`aa ` 直接对一个线程会话投消息：`openclaw gateway call chat.send --params '{"sessionKey":"...","message":"...","idempotencyKey":"..."}'`，1 秒返回 `{"runId","status":"started"}`。线程会话 key = `dthread-<sha1(conv#n)[:12]>`，**由会话与线程号派生，重启后不变**，所以 push 才接得上。
5. `aa<N> 正文` 走同一个 `chat.send`，追加 `"queueMode":"steer"`：agent 正在跑时这条会在下一次模型调用前注入当前 run，未开始的工具调用被跳过并给合成结果（transcript 里能看到 `Skipped due to queued user message.`）。会话空闲时 steer 退化成新开一轮——所以回执会照实说「刚才空闲…按新一轮开始跑了」，不假装 push 成功。
6. 监控：`chat.history` 读 `sessionInfo.hasActiveRun`（权威的「有没有在跑」）与最后一段 assistant 正文；`busy_seen` 或本轮有新正文且 `hasActiveRun=false` 即收尾，终稿回推。`chat.send` 起的 run **不进 `openclaw tasks`**，所以不能用 `tasks show` 判终态。
7. 回复：群聊 `--conversation-id <cid> --at-open-dingtalk-ids <oid> --content "<@oid> 🤖 …"`；单聊 `--open-dingtalk-id`。幂等键由 message_id 派生。
8. 补拉：推流外每 30 秒用 `chat message list-all` 回看最近 120 秒（启动首轮 1800 秒）；仍按 message_id 去重，因此只补漏、不重复派发。
9. 网关自检：同一轮 30 秒周期里顺手 `gateway call health`。失败时清掉 libcurl 的 `Ignoring extra certs` 噪声、连续两次后把子进程 CA 路径刷到最新的 `secret-egress-proxy/gateway-*/trust-bundle.pem` 再试一次；连续三次失败按实际时长记 `gateway: ALERT unreachable`。**不自动重启网关**——更新/重启窗口里插手只会更糟，监控只负责把真实原因写清楚。

### 单条回复长度（实测 2026-10-27）

- 切块在 `selfask_dingtalk.chunk_text()`：按行拼接，**字符数与 UTF-8 字节数双限**——`SELFASK_CHUNK`（默认 18000 字符）、`SELFASK_CHUNK_BYTES`（默认 30000 字节）；单行超限按字符硬切（中文 3 字节、emoji 4 字节都要算）。分多条时每条带 `🤖 (i/n) `。含 ``` 的正文整条走 `--markdown`，而钉钉 markdown 单条容量小得多（实测超过 3500 字符客户端只显示前几十行、API 却返回成功），所以这种正文改用 `SELFASK_MD_CHUNK`（默认 1500 字符）/ `SELFASK_MD_CHUNK_BYTES`（默认 4500 字节）切块（2026-12-28 修）。
- 钉钉服务端按**字节**卡：本人身份 `chat message send` 实测 11000 汉字（约 33010 字节）`SUCCESS`；12000 汉字（约 36010 字节）`FAILED`，错误是「转发内容大小超出上限」；18007 汉字（54021 字节）更早失败（139001 `Parameter not found: 1`）。所以中文单条实际约 1 万字封顶，18000 字符只对纯英文/数字成立，30000 字节才是真闸门。
- 只按字符数切会翻车：18000 汉字 = 54KB，SendStatus 必 FAILED，重试 3 次后整条丢。

### 裸 `aa` 的预览排版（2026-10-27 定稿）

纯列表，一条线程一行，不带标题和尾注：

```
• 🟢 aa1 运行中 1m · 这个任务，目前有什么问题
• ⚪ aa2 已完成 20m 前 · 把 pre-delivery 那套跑一遍
• 🔴 aa3 失败 · 先别动 repo-init，只跑 lint
```

- 状态 emoji：🟢 运行中 / ⚪ 已完成 / 🔴 失败（超时、没起来、启动失败都记失败）；重置过的标「已重置」。
- 编号用 `aa<N>`；最近一句取本轮正文首行、去 Markdown、截 46 字。
- 终态时把 `status`（done/timeout/stale/failed/reset）与 `preview` 写进 `threads.json`，
  概览只读缓存；只有「在跑」的线程才调 `chat.history`，线程再多也是毫秒级。
- **钉钉纯文本不认 ``` 代码块，单换行会被压成空格**（2026-10-27 实测发出去就是一整行）。
  所以行间用单换行、靠列表语义分行；`SELFASK_AA_STYLE` 可兜底切换：
  `list`（默认）/ `para`（空行分段，必分行但更高）/ `compact`（全并一行用 ｜ 分隔）。

### 斜杠路由与中断回退

- 所有 `/xxx` 都直接、裸发给 Gateway，避免无人维护命令白名单；不带 `aa<N>` 的 slash 落到本会话最近在用的线程。
- `/new`、`/reset`、`/clear` 是例外：`chat.send` 不能重置非当前 owner 的会话，脚本改走 `sessions.reset`。若该线程在跑，先尝试中断。
- 中断统一走 `stop_run()`：先 `sessions.abort`（CLI 在 loopback + token 下对 abort 类方法申请 `operator.admin`，能跳过 owner 校验，**上下文保留**）；仍被拒才降级 `sessions.reset`（上下文清空）。`aa<N> /stop`、`/abort` 本地拦下走这条路，**不裸发**给网关斜杠层（裸发恒定 `unauthorized`）。

### 为什么不用 `openclaw agent --session-key` 做 push

实测（2026-10-23）：对同一 session-key 再发一条 `openclaw agent --message`，**不会** steer，而是另起一个 run 排在原 run 后面——61 秒才返回，正文落在原 run 结束之后。要插进当前 run，只能走 Gateway 的 `chat.send` + `queueMode:"steer"`。

## 防自激（关键，第一版踩过）

回复正文本身也带 @我，会被 at-me 事件再次捕获，导致「回答自己的回答」链式触发。三道防线：

1. 正文以 `🤖` 开头；判定时必须先剥 @ 前缀再判断 `strip_mention(content).startswith("🤖")`——第一版只判原文开头，因为 `@周后霖 🤖 ...` 开头是 @，漏判，实测触发了一次自激。
2. `message_id` 去重（`seen.json`）。
3. 发送幂等键。

## 坑

- **websocket 走代理必失败**：本机 HTTP_PROXY/HTTPS_PROXY 指向 127.0.0.1:37441，个人 Stream 长连接报 `dial websocket: network error` 无限重连。启动子进程时必须去掉 `HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NODE_USE_ENV_PROXY/NO_PROXY`（脚本内 `ENV` 已过滤），普通 HTTP 命令（send/list/groups）走代理反而正常。
- **openclaw 不在非交互 PATH 里**：`which openclaw` 指向 `/root/.openclaw/tmp/agent-cli/openclaw`（wrapper），但普通 PATH 里没有。脚本里硬编码该路径 + `shutil.which` 兜底，否则 `FileNotFoundError: openclaw`。
- **watchdog 匹配要宽松**：用 `pgrep -f "python3 (.*/)?selfask\.py"`，否则相对路径启动的实例和绝对路径启动的实例互不识别，会跑出两个守护进程、重复回答。
- **补拉批次要按时间正序派发**：`dws chat message list-all` 返回的时间是**倒序**（新的在前），同一会话连发两条时直接遍历会把后发的先投出去。`_backfill_once` 先收集再按 `createTime` 升序稳定排序（同一秒保持接口原顺序），再逐条 `handle_incoming`。
- 用 `setsid nohup ... < /dev/null` 脱离会话，避免被 exec 会话结束带走。
- **后台进程唤醒的续跑要补挂 monitor（2026-12-28 修，丢回复）**：模型在任务里起的 `exec`/`process` 后台进程退出时，网关会自动唤醒同一会话续跑一轮 continuation，这一轮不是 `chat.send` 起的，旧版没有任何 monitor 在看；`aa4` push 撞上它时又因为会话 `hasActiveRun=true` 走了「正跑着 steer」分支，`threads.json` 仍停在 idle，终稿没人转发（19:23 的 `aa4` 提问、19:28 的模型回复整条丢）。修法：`session_state` 带 `activeRunIds`；`push_thread` 发现「会话 active 但账本非 running」时先标 running 并用活跃 runId 起 monitor；补拉主循环每轮调 `adopt_active_runs()` 巡检 `sessions.list`，把 idle 但 `hasActiveRun` 的线程（近 1h 有活动）补挂 monitor，回执 tag 加 `-c<run>` 后缀避免撞同一 mid 的上一轮幂等键。
- **同一会话内 run 会被换掉（2026-12-28 修，no-text）**：`sessions_yield` 或后台进程退出续跑时，活跃 run 的 runId 会从 `dthr-…` 变成新的 continuation runId；monitor 只认最初锁的 runId，终稿全被过滤掉，回执变成「跑完了（10m29s），但没拿到正文输出」（19:43 实测，实际 19:42:56 有形如「修改已完成，并验证通过」的回复）。修法：monitor 每轮拿 `active_runs`，发现当前 runId 不在活跃列表里就把跟踪切到新的活跃 runId（并写回账本 run），随后正常收尾。
- **续跑时 activeRunIds 也不一定换（2026-12-28 再修，no-text）**：20:28 线程 4 又出现同样回执（39m20s）。这轮续跑 runId 从 `dthr-35a77157` 变成 `08eba45b-…`（消息带 `__openclaw.continuation` 标记），但 `sessionInfo.activeRunIds` 仍挂着旧 id，上一条的切换条件没触发，20:26:45 的终稿又被滤掉。修法：`session_state` 给正文带 `cont` 标记，monitor 看到带 continuation 的新 runId 就直接切过去，不再依赖 `activeRunIds` 变化。
- **巡检误接管会发假警报（2026-12-28 三修）**：线程 4 在 20:58 已收尾，21:01 `sessions.list` 那行 `hasActiveRun=true` 但 `activeRunIds` 缺失，`adopt_active_runs` 拿空 runId 挂了 monitor；3 分钟后它把上一轮的 mid 当成新一轮，发出「线程会话4 3 分钟了还没进执行状态」并带上 20:38 的旧 mid。修法：`activeRunIds` 不是非空数组就不接管（协议里缺失=身份未知，空数组=空闲）；adopt 出来的续跑若 180s 没见到 run，安静收摊不发言。
- **续跑切换抖动（2026-12-28 四修，收终稿慢）**：21:23 那轮，历史窗口里留着上一轮的续跑正文（带 `cont`、时间更早），monitor 每轮都在 `754d674 ↔ 7b89c25` 之间来回切，20s 一次刷 `thread monitor switch`；同时 `base_ts` 取的是上一条消息的时间戳（`>=` 会把上一轮终稿算进本轮），给了旧正文可乘之机。修法：只有比当前 run 最新正文**更新**的 continuation 才触发切换；`base_ts` 统一 `+1`，把上一条消息挡在本轮之外。
- **每轮 RPC 起一次 CLI 太慢（2026-12-28 五修）**：`gw_call` 每次 `openclaw gateway call` 都要起一遍 Node CLI，实测 1.4s/次；monitor 一轮要查 `question.list` + `chat.history`，20s 轮询下终稿落盘到转发常要 30s+。在 `src/selfask_runtime_openclaw.py` 里直接实现（纯标准库，不依赖第三方库、也不起 Node 桥）：握手 HTTP Upgrade → `connect.challenge` → `connect`（token 取自 `openclaw.json`），之后全部 RPC 复用同一条 WebSocket 文本帧；实测 1–5ms/次，80 个并发调用 0.02s。`gw_call` 优先走它，连不上退回原 CLI；`SELFASK_POLL` 默认从 20s 降到 3s。
- **短 key 匹配不上问题记录（2026-12-28 六修，ask_user 卡住）**：线程表里老线程的 key 是短名 `dthread-xxx`，而 `question.list` 返回的 `sessionKey` 是完整 `agent:main:dthread-xxx`；`question_pending` 之前直接比等值，永远匹配不上，于是 aa2 停在 `ask_user` 上，钉钉那边什么都收不到。修法：key 比较允许 `:` 后缀互相匹配；`adopt_active_runs` 找活跃行时也加了同样的后缀兜底。

## 并发模型

- 监听主循环只做解析 + 投递，**永不阻塞**：每条命令丢进独立线程后立刻返回。
- 同时在跑的线程数上限 `SELFASK_MAX_CONCURRENCY`（默认 4）；到上限先回「排着」，空位释放再回「轮到它了」。
- `threads.json` 记录每个会话的线程表：`n` / `key` / `state` / `started` / `pushes` / `last_ok`。线程号按「最小空号」分配，跑完不回收。首次读盘（包括仅调用 `conv_threads()`）会合并到内存；纯 `load_threads()` 只解析、不改变合盘标记，所以其后的 `save_threads()` 也不会把磁盘上正在跑的线程写丢。
- 进程重启：`resume_threads()` 读回 `threads.json`，`hasActiveRun=true` 的接着盯（回「重启过但还在跑」），停机期间跑完的把结果补发。

| 项 | 值 | 环境变量 |
| --- | --- | --- |
| 线程硬上限 | 7200s（2h），到点尝试 `sessions.abort`；非 owner 时 reset 兜底并回已有进展 | `SELFASK_TASK_HARD_LIMIT` |
| 进度回报 | 每 300s（5min）一条 | `SELFASK_PROGRESS_EVERY` |
| 状态轮询 | 20s | `SELFASK_POLL` |
| 并发上限 | 4 | `SELFASK_MAX_CONCURRENCY` |

## 守护

- `watchdog.sh`：不在跑就拉起来；由 OpenClaw 自动化 `dingtalk-selfask-watchdog`（id `0542848b-92e2-4851-8574-8141646ad400`，`--every 5m --command "sh .../watchdog.sh"`，`--no-deliver`）定时调用。
- 监听进程异常退出时内部退避重连（5s 起，翻倍至 60s 上限；稳定跑过 60s 则重置）。
- 重启时旧 listener 会变孤儿（ppid=1）继续占同一订阅，事件被随机分流：kill 守护进程后必须再按 PID 清掉残留的 `dws event +listen-im` / `dws event consume`。脚本内 `kill_stale_listeners()` 每次重连前也做同样的事（只杀 consumer，不动 `dws event _bus`）。

## 换机重装步骤

1. `dws auth login --device` 登录（无头 Linux 走设备流，登录时用 `env -u HTTPS_PROXY -u HTTP_PROXY` 绕代理），确认 `dws profile list` 有 active profile。
2. 复制 `selfask.py` + `watchdog.sh`，把 `SELF_OID`/`SELF_NAME`/`OPENCLAW_BIN`/`DWS_BIN` 改成本机值。
3. `sh watchdog.sh` 启动，`tail -f selfask.log` 看 `boot:` 与 `listen: starting`。
4. 在测试群直接发一句 `aa 只回 OK`（不用 @）验证：日志出现 `Q`→`R send_ok=True`→`I ignore own reply`，群里收到 `🤖 OK` 即通过。
5. 加自动化做守护。

## 边界

- 依赖本机在线；关机即停（watchdog 5 分钟内拉起）。
- 每条命令一次模型调用，有数秒延迟；push 会在下一次模型调用前生效，不打断正在跑的工具。
- 只在本人发出、正文以 `aa ` 开头时触发；别人 @我 不会触发。
- 群聊不 @ 也能触发；**单聊必须 @ 自己一次**（见上文实测结论）。
- 每个线程一条会话（`agent:main:dthread-*`），跨任务保留上下文；线程数随使用增长，需要时可清理 `threads.json` 与对应会话。
- 想停：kill `selfask.py` 并禁用自动化 `dingtalk-selfask-watchdog`。

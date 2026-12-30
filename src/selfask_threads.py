#!/usr/bin/env python3
"""dingtalk-selfask 的线程编排层：aa 线程生命周期、push/slash/reset、监控、状态文案。

一个 `aa` 线程 = 一个持久的 gateway 会话。本模块负责：
建线程、投消息、盯到终态、push/steer、斜杠命令裸发与回显收取、
reset、重启续盯、本地状态文案（不进模型）。
"""
import os
import re
import threading
import time

from selfask_config import (TASK_HARD_LIMIT, WAIT_CONT_MAX, PROGRESS_EVERY,
                            POLL_INTERVAL, MAX_CONCURRENCY,
                            LEGACY_NOTE_PREFIX, RESET_CMDS, STOP_CMDS,
                            HIS_SHOW)
from selfask_util import log, human_dur, _hhmm, short_skey
from selfask_state import (thread_get, thread_put, thread_ensure, thread_alloc,
                           conv_threads, thread_key, threads_snapshot,
                           his_put, his_get, his_prune)
from selfask_gateway import (session_state, session_send, session_abort,
                             session_reset, session_recreate, session_new, stop_run,
                             history_raw, await_reply,
                             question_pending, question_resolve,
                             session_fork, history_count, fork_at_message,
                             rewind_at_message, history_all, _msg_text,
                             resolve_skey, session_rows,
                             add_event_listener, subscribe_session)
from selfask_dingtalk import send_reply as _send_reply, check_live_health


def t_reply(n, conv_id, mid, text, groups, tag=""):
    """所有线程回执的唯一出口：首行必须是「线程会话N」。

    多线程并行时，正文里说「已停下」「跑完了」根本分不清是谁，用户
    2026-10-29 要求每条回执都把线程号摆在第一行。已经以「线程会话N」
    开头的文案不再加抬头，免得同一句话出现两遍。
    """
    head = "线程会话%d" % n
    body = text or ""
    # 用「线程会话N 后面不是数字」判定，否则线程 1 会把「线程会话10 …」认成自己的抬头。
    if not re.match(r"线程会话%d(?!\d)" % n, body.lstrip()):
        body = head + "\n\n" + body
    return _send_reply(conv_id, mid, body, groups, tag)

_slots = threading.Semaphore(MAX_CONCURRENCY)   # 同时在跑的线程数上限


def is_slash(text):
    """是不是 OpenClaw 的斜杠命令。"""
    return (text or "").lstrip().startswith("/")


def latest_thread(conv):
    """最近在用的线程号：优先在跑的，其次按最近活动时间。

    裸斜杠命令（不带 `aaN`）要落到某个会话上执行，落「你最近在用的那个」
    比落「随便新建一个」符合直觉。
    """
    row = conv_threads(conv)
    if not row:
        return None
    for n, t in row.items():
        if t.get("state") == "running":
            return n

    def stamp(t):
        return max(t.get("last_push") or 0, t.get("last_ok") or 0,
                   t.get("started") or 0, t.get("created") or 0)
    return max(row, key=lambda n: stamp(row[n]))


def start_thread(conv_id, n, question, mid, groups):
    """`aa ` 建线程后启动：抢并发额度 → 投消息 → 盯到终态。"""
    threading.Thread(target=_run_thread,
                     args=(conv_id, n, question, mid, groups),
                     daemon=True).start()


def _run_thread(conv_id, n, question, mid, groups):
    rec = thread_get(conv_id, n)
    skey = rec.get("key") or thread_key(conv_id, n)
    got = _slots.acquire(blocking=False)
    if not got:
        t_reply(n, conv_id, mid,
                   "线程会话%d 排着：同时在跑的线程已到上限 %d 条，空出来就开跑。"
                   % (n, MAX_CONCURRENCY), groups, "-queued")
        _slots.acquire()
        t_reply(n, conv_id, mid, "线程会话%d 轮到它了，开始跑。" % n, groups, "-turn")

    started = time.time()
    thread_put(conv_id, n, state="running", started=started, last_msg=question[:200],
               pushes=0, deliver=True, last_mid=mid, last_ok=None)
    try:
        before, _ = session_state(skey)
        # +1：把上一条消息（通常就是上一轮的终稿）挡在本轮之外
        base_ts = int((before or {}).get("last_ts") or 0) + 1
        thread_put(conv_id, n, base_ts=base_ts)

        info, err = session_send(skey, question)
        if not info:
            log("thread send fail n=%d %s" % (n, err))
            t_reply(n, conv_id, mid, "线程会话%d 启动失败：%s" % (n, (err or "")[:300]),
                       groups, "-fail")
            thread_put(conv_id, n, state="idle", deliver=False,
                       last_ok=time.time(), status="failed")
            return
        log("thread start conv=%s n=%d run=%s" % (conv_id, n, (info.get("run") or "")[:12]))
        thread_put(conv_id, n, run=info.get("run") or "")
        monitor_thread(conv_id, n, groups, skey, base_ts, started,
                       run_id=info.get("run") or "")
    finally:
        try:
            _slots.release()
        except RuntimeError:
            pass


def _question_tag(q, tag_sfx=""):
    """问题转发的幂等 tag：带问题 id 尾段，同一个 mid 连续两问不会撞车。"""
    return "-question-" + (q.get("id") or "")[-8:] + tag_sfx


def _progress_tag(elapsed, tag_sfx=""):
    """每 5 分钟一次进度回执的幂等 tag：带轮次桶，避免撞同一个 uuid。"""
    return "-progress-%d%s" % (int(elapsed // PROGRESS_EVERY), tag_sfx)


_MONITOR_LOCK = threading.Lock()
_MONITORS = set()

# —— 实时唤醒：网关 WS 订阅会话消息事件，一有动静立刻叫醒对应线程的 monitor ——
# 以前 monitor 只会 time.sleep(POLL_INTERVAL) 干等，终稿落盘后最多晚 3s 才转发；
# 现在 chat(final)/session.message/lifecycle end 事件一到就唤醒，轮询只做兜底。
_WAKE = threading.Condition()
_DIRTY = set()
_SUBSCRIBED = set()


def _wake_key(skey):
    with _WAKE:
        _DIRTY.add(skey)
        _WAKE.notify_all()


def _on_gateway_event(d):
    """网关推送的事件帧里挑出「会话有动静」的信号。"""
    ev = (d or {}).get("event") or ""
    data = (d or {}).get("data") or (d or {}).get("payload") or {}
    if ev == "chat":
        if data.get("state") not in ("final", "error", "aborted"):
            return
    elif ev == "session.message":
        pass
    elif ev == "agent":
        if data.get("stream") != "lifecycle" or \
                (data.get("data") or {}).get("phase") != "end":
            return
    else:
        return
    key = data.get("sessionKey") or (data.get("data") or {}).get("sessionKey")
    if key:
        _wake_key(key)


try:
    add_event_listener(_on_gateway_event)
except Exception:
    pass


def _watch_session(skey):
    """让网关把该会话的实时事件推过来（失败不影响 3s 轮询兜底）。"""
    if not skey or skey in _SUBSCRIBED:
        return
    _SUBSCRIBED.add(skey)

    def _run():
        try:
            rc, out, err = subscribe_session(skey)
            if rc == 0:
                log("watch: subscribed key=%s" % skey[-12:])
            else:
                _SUBSCRIBED.discard(skey)
                log("watch: subscribe fail key=%s rc=%s %s"
                    % (skey[-12:], rc, (err or out or "")[:120]))
        except Exception as e:
            _SUBSCRIBED.discard(skey)
            log("watch: subscribe fail key=%s %r" % (skey[-12:], e))
    threading.Thread(target=_run, daemon=True).start()


def _wait_tick(skey):
    """等下一轮：有事件就先醒，没有就按 POLL_INTERVAL 兜底。"""
    if POLL_INTERVAL <= 0:
        # 测试里把轮询置 0 并换成假时钟，走 sleep 保持行为可测。
        time.sleep(POLL_INTERVAL)
        return
    with _WAKE:
        if skey not in _DIRTY:
            _WAKE.wait(POLL_INTERVAL)
        _DIRTY.discard(skey)


def monitor_active(conv_id, n):
    """这条线程当前有没有 monitor 在盯（同一线程只允许一个）。"""
    with _MONITOR_LOCK:
        return (conv_id, n) in _MONITORS


def monitor_thread(conv_id, n, groups, skey, base_ts, started, mid=None,
                   run_id="", tag_sfx=""):
    """同一线程只允许一个 monitor：并发两只会互相抢 runId，各发一条
    -done-empty（2026-12-30 12:44 实测：push 撞上 yield 空档连开两只，
    13:36 同时报「没拿到正文」）。"""
    key = (conv_id, n)
    with _MONITOR_LOCK:
        if key in _MONITORS:
            log("thread monitor dup n=%d (already watching, skip)" % n)
            return "dup"
        _MONITORS.add(key)
    try:
        return _monitor_thread_impl(conv_id, n, groups, skey, base_ts,
                                    started, mid, run_id, tag_sfx)
    finally:
        with _MONITOR_LOCK:
            _MONITORS.discard(key)


def _monitor_thread_impl(conv_id, n, groups, skey, base_ts, started, mid=None,
                         run_id="", tag_sfx=""):
    """盯一个线程会话直到这一轮结束，把终稿发回钉钉。

    run_id 用来锁定「这一轮」到底是谁的输出。只按时间戳划范围会把同会话里
    别的 run 算进来——实测发 `aa1 /status` 时，上一个任务的 monitor 把
    /status 的回显当成了自己的终稿，又发了一遍。

    tag_sfx 追加到回执 tag 上，给「同一 mid 的第二轮」留独立幂等键
    （后台唤醒的续跑会被 adopt 接手，而上一轮已经用 -done 发过同一 mid）。
    """
    rec = thread_get(conv_id, n)
    mid = mid or rec.get("last_mid") or ("thread-%d" % n)
    run_id = run_id or rec.get("run") or ""
    busy_seen = False
    last_report = time.time()
    cont_wait_since, last_seen_ts = 0, 0
    _watch_session(skey)
    while True:
        _wait_tick(skey)
        # 顺手看一眼长连接；内部节流到 60s 一次，多个 monitor 并发也安全。
        try:
            check_live_health()
        except Exception as e:
            log("health: monitor check fail %r" % e)
        now = time.time()
        elapsed = now - started
        # 线程被 `aaN /new` 重置或手动标成 idle：这一轮已经作废，
        # 不能再拿重置后的空历史去报「跑完了但没正文」。
        if thread_get(conv_id, n).get("state") != "running":
            log("thread monitor stop n=%d (state changed)" % n)
            return "abandoned"
        # ask_user 的问题没有通道可送（dthread 会话不是聊天会话），只能
        # 主动从网关捞出来转发；每个问题只发一次，别每 20s 刷屏。
        q = question_pending(skey)
        if q and thread_get(conv_id, n).get("q_forwarded") != q.get("id"):
            log("question forwarded n=%d id=%s" % (n, q.get("id")))
            # 同一轮可能连续问好几次（第一次答完立刻又弹一个），mid 不变，
            # 若都用 -question 当 tag，第二个问题会被钉钉按重复 uuid 吞掉
            # （2026-12-29 20:02 实测：磁盘方案那问没转发出去）。tag 带上
            # 问题 id 尾段，同题重发仍幂等，不同题一定不同。
            t_reply(n, conv_id, mid, question_prompt(n, q), groups,
                    _question_tag(q, tag_sfx))
            thread_put(conv_id, n, q_forwarded=q.get("id"),
                       q_deadline=q.get("expiresAtMs") or 0)
        if q:
            # 卡在问题上不算「没起来」，也别让心跳插进来刷屏
            last_report = now

        st, err = session_state(skey, since_ms=base_ts)
        # 活跃 run 换人了：`sessions_yield` / 后台进程退出会让同一会话由
        # 新的 run 接着跑（continuation），runId 不再是我们最初锁的那一个。
        # 不跟着切，终稿会被 run_id 过滤掉，回执变成「跑完了但没拿到正文」
        # （2026-12-28 19:43 实测：yield 后续跑 run 51235a4c 的终稿丢了）。
        runs_now = list((st or {}).get("active_runs") or [])
        if (st and st.get("active") and runs_now
                and run_id and run_id not in runs_now):
            log("thread monitor switch n=%d run %s -> %s"
                % (n, run_id[:12], runs_now[0][:12]))
            run_id = runs_now[0]
            thread_put(conv_id, n, run=run_id)
        # 只认本轮 run 的正文；没有 run_id 就退回全部（兼容历史记录）
        texts = list((st or {}).get("texts") or [])
        # 续跑消息自带 continuation 标记：即使 sessionInfo 的 activeRunIds
        # 还挂着旧 runId（实测 20:13 起 08eba45b 续跑，账本里仍是
        # dthr-35a77157，active_runs 没变），也能认出换了 run，跟着切。
        # 只认比当前 run 最新正文还新的续跑：历史窗口里可能还留着上一轮
        # 的续跑正文，不比较时间会来回切（21:23 实测：754d674 ↔ 7b89c25
        # 每 20s 抖一次，直到会话空闲才收终稿，用户等了 7 分钟）。
        cur_ts = max([t.get("ts") or 0 for t in texts
                      if (t.get("run") or "") == run_id] or [0])
        new_run, new_ts = "", cur_ts
        for t in texts:
            if (t.get("cont") and t.get("run")
                    and t.get("run") != run_id
                    and (t.get("ts") or 0) > new_ts):
                new_run = t.get("run") or ""
                new_ts = t.get("ts") or 0
        if new_run:
            log("thread monitor switch n=%d run %s -> %s (continuation)"
                % (n, run_id[:12], new_run[:12]))
            run_id = new_run
            thread_put(conv_id, n, run=run_id)
        mine = [t for t in texts if not run_id or (t.get("run") or "") == run_id]

        if st and st["active"]:
            busy_seen = True
            cont_wait_since = 0

        if elapsed > TASK_HARD_LIMIT:
            session_abort(skey)
            time.sleep(3)
            st2, _ = session_state(skey, since_ms=base_ts)
            t2 = [t for t in ((st2 or {}).get("texts") or [])
                  if not run_id or (t.get("run") or "") == run_id]
            tail = (t2[-1]["text"] if t2 else "") or ""
            msg = ("线程会话%d 跑到 %s 上限，我已中断（不是卡死）。"
                   % (n, human_dur(TASK_HARD_LIMIT)))
            if tail:
                msg += "\n\n中断时已有的进展：\n" + tail[:1200]
            t_reply(n, conv_id, mid, msg, groups, "-timeout" + tag_sfx)
            thread_put(conv_id, n, state="idle", deliver=False, last_ok=now,
                       status="timeout", preview=_preview_line(tail))
            return "timeout"

        # 结束判定不能只靠 busy_seen：`chat.send` 返回后 run 可能已经跑完
        # （实测 20 秒内收尾的小任务，第一次轮询 hasActiveRun 已是 false），
        # 那样会白等 180s 再报「没起来」。所以只要有本轮的新助手正文，
        # 或者之前进过 running、现在不 active，都算这一轮结束。
        # 只把「纯文本、没带 toolCall」的助手消息当终稿。带 toolCall 的只是
        # 中途话：2026-12-29 19:08 实测，sessions_yield 后的空档里
        # hasActiveRun 短暂为 false，monitor 把中途话（「OB 只有 ob-test…先
        # 建库并初始化 auth。＋exec」）当终稿发完就退出，后面 10 次续跑
        # 全没人盯，19:29 的真终稿一条也没转发。
        finals = [t for t in mine if t.get("final", True)]
        pending_cont = bool((st or {}).get("pending_cont"))
        fresh_text = bool(mine)
        if st and not st["active"] and (busy_seen or fresh_text):
            # 最后一步是 executions_yield：会话在等后台进程唤醒续跑，这不算
            # 结束，接着盯下一轮（新 runId 由上面的 continuation 分支接上）。
            if pending_cont:
                # 等续跑最多 15 分钟：后台进程被杀/网关没唤醒时不能无限空转
                # 刷进度（此前 y 空档误收尾的那条 19:08 修复）。
                newest = max([t.get("ts") or 0 for t in texts] or [0])
                if newest != last_seen_ts or not cont_wait_since:
                    last_seen_ts, cont_wait_since = newest, now
                if now - cont_wait_since < WAIT_CONT_MAX:
                    log("thread wait-cont n=%d (yielded, waiting wake)" % n)
                    last_report = now
                    continue
                log("thread wait-cont timeout n=%d" % n)
            text = finals[-1]["text"] if finals else ""
            spent = human_dur(now - started)
            if text:
                log("thread done n=%d in %s" % (n, spent))
                t_reply(n, conv_id, mid, text, groups, "-done" + tag_sfx)
            else:
                log("thread done n=%d in %s (no text)" % (n, spent))
                t_reply(n, conv_id, mid,
                           "线程会话%d 跑完了（%s），但没拿到正文输出。"
                           % (n, spent), groups, "-done-empty" + tag_sfx)
            thread_put(conv_id, n, state="idle", deliver=False, last_ok=now,
                       status="done", preview=_preview_line(text))
            return "done"

        if not q and now - last_report >= PROGRESS_EVERY:
            last_report = now
            bits = ["线程会话%d 还在跑，没停（已 %s）。" % (n, human_dur(elapsed))]
            tail = ((finals[-1]["text"] if finals else
                     (mine[-1]["text"] if mine else "")) or "")
            if tail:
                bits.append("最近输出：" + tail[:300])
            bits.append("要补话就发 `aa%d <正文>`，下一轮工具调用前带上。" % n)
            # 幂等键 = mid + tag，同一轮里每次进度必须带不同 tag，否则第 2 次
            # 起会被钉钉当成重复 uuid 丢掉（日志还显示 send_ok 假成功）。
            t_reply(n, conv_id, mid, "\n".join(bits), groups,
                    _progress_tag(elapsed, tag_sfx))

        # 一直没进入 busy 状态也没有新正文：多半是没起来，别无限等
        if not busy_seen and not fresh_text and elapsed > 180:
            # adopt 是推断出来的续跑（不是用户刚发的一轮），没蹲到就安静
            # 收摊，别拿上一轮的 mid 去报「3 分钟了还没起来」。
            # 2026-12-28 21:04 实测：20:58 已收尾，21:01 巡检误接管，3 分钟
            # 后给用户补发了一条假警报。
            if tag_sfx.startswith("-c"):
                log("thread adopt idle n=%d (no run seen)" % n)
                thread_put(conv_id, n, state="idle", deliver=False,
                           last_ok=now, status="idle")
                return "idle"
            t_reply(n, conv_id, mid,
                       "线程会话%d 3 分钟了还没进执行状态，可能没起来。"
                       "发 `aa%d` 看现状，或 `aa ` 重建一条。" % (n, n),
                       groups, "-stale" + tag_sfx)
            thread_put(conv_id, n, state="idle", deliver=False, last_ok=now,
                       status="stale")
            return "stale"


def _deliver_slash_later(conv_id, n, skey, cmd, mid, groups, seen_ids):
    """线程正忙时提交的斜杠命令：等它的回复出来再发给钉钉。

    这条分支以前是直接 return 的，回执说「已提交」，但没有人去收结果：
    实测会话里 `/status` 的回复确实生成了，钉钉上却永远收不到。
    """
    out = await_reply(skey, seen_ids, timeout=240)
    if not out:
        t_reply(n, conv_id, mid,
                   "线程会话%d `%s` 执行了，但没拿到回显。" % (n, cmd),
                   groups, "-slash-empty")
        return
    t_reply(n, conv_id, mid, out, groups, "-slash")


def slash_thread(conv_id, n, skey, raw, mid, groups):
    """`aaN /xxx`：任何斜杠命令都本地拦截，裸发进网关，让它自己的斜杠层处理。

    为什么不维护命令白名单：OpenClaw 自带几十条斜杠命令，还在增加，逐个枚举
    永远追不上。这里只按「是不是 / 开头」分流，命令本身交给网关认。

    为什么必须裸发：斜杠命令只有**位于整条消息开头**才被识别，任何前缀都会
    让它退化成普通对话内容（2026-10-23 `aa1 /new` 连发三次都没重置，就是
    当时每条消息都拼了无人值守前缀导致的）。

    例外有两族（都有实测依据，不是猜的）：
    - reset 家族：`/new` 走 chat.send 会被网关拒（不是这个会话的 owner），
      必须改用 sessions.reset；
    - stop 家族：`/stop` 交给网关的斜杠层同样会 `unauthorized`（斜杠层拿
      发起 chat.send 的那条连接当 owner，我们是每次新短连接）。本地直接调
      `sessions.abort` 才停得下来，详见 `stop_thread`。
    """
    parts = raw.strip().split(None, 1)
    cmd = parts[0].lower()
    # `/fork` 是本地命令：不交给网关的斜杠层（网关没有这条），而是把指定会话
    # 的上下文复制进线程 N，源会话只读不写。
    if cmd == "/fork":
        fork_thread(conv_id, n, skey, parts[1] if len(parts) > 1 else "",
                    mid, groups)
        return
    if cmd == "/his":
        history_index_thread(conv_id, n, skey, mid, groups)
        return
    # `/rewind` 也必须是本地的：网关的斜杠层同样拿发起 chat.send 的连接当
    # owner，语义也对不上（我们要的是「剪到第 N 条之前」，不是它自己的回退）。
    if cmd == "/rewind":
        rewind_thread(conv_id, n, skey,
                      parts[1] if len(parts) > 1 else "", mid, groups)
        return
    if cmd in STOP_CMDS:
        stop_thread(conv_id, n, skey, mid, groups)
        return
    if cmd in RESET_CMDS:
        reset_thread(conv_id, n, skey, mid, groups)
        return

    st, _ = session_state(skey)
    busy = bool(st and st["active"])
    seen_ids = {_gateway_msg_id(m) for m in history_raw(skey)}

    # 不 steer：斜杠命令是在消息入口被解析的，塞进运行中的 run 里不保证生效
    info, err = session_send(skey, raw)
    if not info:
        t_reply(n, conv_id, mid,
                   "线程会话%d 执行 `%s` 失败：%s" % (n, cmd, (err or "")[:250]),
                   groups, "-slash-fail")
        return
    log("thread slash n=%d cmd=%s run=%s" % (n, cmd, (info.get("run") or "")[:12]))

    if busy:
        t_reply(n, conv_id, mid,
                   "线程会话%d 正跑着，`%s` 已提交，等这一轮结束就执行。"
                   % (n, cmd), groups, "-slash-queued")
        # 不能就此 return：命令的回复确实会产生，得有人去收。
        # 用 id 基线 + runId 为空 两条判定，既不会串台也不会漏。
        threading.Thread(target=_deliver_slash_later,
                         args=(conv_id, n, skey, cmd, mid, groups, seen_ids),
                         daemon=True).start()
        return
    out = await_reply(skey, seen_ids)
    if not out:
        t_reply(n, conv_id, mid,
                   "线程会话%d 已执行 `%s`，没有输出（这条命令本身不返回内容）。"
                   % (n, cmd),
                   groups, "-slash-empty")
        return
    t_reply(n, conv_id, mid, out, groups, "-slash")


def _short_skey(skey):
    """显示/比较用的短 key：`agent:main:dthread-x` → `dthread-x`。

    只剥 `agent:<id>:`，`dashboard:<uuid>` 这类中间段要留着——老实现取
    最后一段，用户复制出去的 uuid 网关解析不到原会话（2026-11-05 bug）。
    """
    return short_skey(skey)


def _same_skey(a, b):
    return bool(a) and bool(b) and _short_skey(a) == _short_skey(b)


def _his_text(m):
    """把一条历史消息压成一行可读文本（剥掉历史遗留的无人值守前缀）。"""
    text = _strip_note(_msg_text(m) or "")
    text = " ".join(text.split())
    return text


def _strip_note(text):
    """剥掉历史遗留的 `[无人值守] …` 前缀，保留正文换行。

    2026-12-18 起新消息不再注入该前缀，但老会话里的消息还带着，`/his` 与
    `/fork`（回显网关原文 `editorText`）都走这里统一剥掉，两边才一致。
    """
    body = (text or "").strip()
    if not body.startswith(LEGACY_NOTE_PREFIX):
        return body
    # 丢掉开头的提示段（到第一个空行）；没有空行说明整条就是提示词，退回原文
    parts = body.split("\n\n", 1)
    if len(parts) == 2 and parts[1].strip():
        return parts[1].lstrip()
    return body


def _collect_items(skey):
    """读出会话里**我自己发过的**消息（剥掉无人值守前缀后非空的）。

    只收 role=user：`sessions.fork` 的切点必须是 user entry，编号表也只该
    包含能当切点的消息。

    返回 (items, complete)。`complete=True` 时 items 是**整个活跃分支**的
    用户消息，编号 = 真实序号，rewind 前后不会变；否则只拿到最新几页，
    调用方必须退化成窗口编号（`with_all` 保留给需要明确区分的地方）。
    **不能只用一次 `chat.history`**：实测 limit=500 也只回最新 ~199 条，
    编号会随窗口滑动重排——用户 2026-10-30 就是被这个坑到（/rewind 2
    报「撤掉 #3」，随后 /his 又列出 5 条、编号全变，看着像没生效）。
    """
    msgs, complete = history_all(skey)
    items = []
    for m in msgs:
        if (m.get("role") or "") != "user":
            continue
        text = _his_text(m)
        if not text:
            continue
        items.append({"id": _gateway_msg_id(m), "text": text[:200],
                      "at": int(m.get("timestamp") or 0)})
    return items, complete


def _tail_items(skey):
    """只读最新一页的用户消息（rewind 后复核用，别为此翻全量历史）。"""
    items = []
    for m in history_raw(skey, limit=1000) or []:
        if (m.get("role") or "") != "user":
            continue
        text = _his_text(m)
        if not text:
            continue
        items.append({"id": _gateway_msg_id(m), "text": text[:200],
                      "at": int(m.get("timestamp") or 0)})
    return items


def _number_items(skey, items):
    """给最近 HIS_SHOW 条编上**全量序号**，并把 entry id 钉进 his_index.json。

    items 是整条活跃分支的用户消息（`_collect_items` 翻页拿全），所以
    `num = i + 1` 就是真实序号：rewind 之后剩下的仍是 #1–#n，不会因为
    窗口滑动重新从 1 开始。HIS_SHOW<=0 表示全列。
    编号在这里落盘（而不是用的时候现数）：用户可能隔几分钟才 `/fork`，
    期间历史增长会重新数错。
    """
    total = len(items)
    shown = items if HIS_SHOW <= 0 else items[-HIS_SHOW:]
    start = total - len(shown)
    numbered = []
    for i, item in enumerate(shown):
        num = start + i + 1
        item["n"] = num
        numbered.append((num, item))
    his_put(skey, [{"n": it["n"], "id": it["id"], "text": it["text"], "at": it["at"]}
                   for _, it in numbered])
    return numbered, total


def _hist_block(n, skey, numbered, keep=None, mark=None):
    """列表本体（整块 text 围栏：等宽、可整块复制，钉钉也不会把「1.」当列表吃掉）。

    `mark` 给了就插在第 `keep` 条之后。只有真要用切点的地方（`/rewind` 不带
    编号、带编号的 `/fork`）才传，`/his` 自己永远不插（用户 2026-10-29 要求）。
    """
    rows = []
    for num, item in numbered:
        stamp = _hhmm(item["at"] / 1000.0) if item["at"] else ""
        # 正文里万一带围栏，先废掉，免得把外层 text 块截断
        body = item["text"][:80].replace("```", "'''")
        rows.append("%d. %s%s" % (num, ("（%s）" % stamp) if stamp else "", body))
        if mark and keep is not None and num == keep:
            rows.append(mark)
    lines = ["线程会话%d · `%s`" % (n, skey), "", "```text"]
    lines.extend(rows)
    lines.append("```")
    return lines


def history_index_thread(conv_id, n, skey, mid, groups):
    """`aaN /his`：报出线程 N 的会话 key + 我自己发过的消息编号。

    **纯清单**：不插「回退到这儿」、也不附现成命令块。切点标记只在真要用
    的时候出现——不带编号的 `/rewind`（看默认切点）、带编号的 `/fork`
    （标出分叉点）。用户 2026-10-29 明确要求把标记从 `/his` 里撤掉。
    """
    items, complete = _collect_items(skey)
    if not items:
        if history_raw(skey, limit=5):
            t_reply(n, conv_id, mid,
                    "线程会话%d 还没有你自己发的消息（`%s`）。"
                    % (n, skey), groups, "-his-none")
        else:
            t_reply(n, conv_id, mid,
                    "线程会话%d 没读到历史（`%s`）。gateway 忙或 key 不对，"
                    "稍后再发一次。" % (n, skey), groups, "-his-empty")
        return
    numbered, total = _number_items(skey, items)
    lines = _hist_block(n, skey, numbered)
    if total > len(numbered):
        lines += ["", "共 %d 条，只列最近 %d 条（编号是全量序号）。"
                  % (total, len(numbered))]
    if not complete:
        lines += ["", "注：历史太长没读全，这次编号只覆盖最近读到的部分。"]
    # 两条命令各自一块 text 围栏（用户 2026-10-29 两次要求「单独 plaintext
    # 方便复制」）：整条消息里有围栏就整体走 --markdown，钉钉才会渲染成代码块。
    # 列表里**不插**「⟲ 回退到这儿」（那个只在 /rewind 与带编号的 fork 里出现）。
    keep = numbered[-2][0] if len(numbered) >= 2 else None
    lines.append("")
    if keep is not None:
        lines += ["就地剪回去（整行复制）：", "```text",
                  "aa%d /rewind %d" % (n, keep), "```", ""]
    lines += ["另开一份（整行复制）：", "```text"]
    if keep is not None:
        lines.append("aa%d /fork %s %d" % (n, _short_skey(skey), keep))
    else:
        lines.append("aa%d /fork %s" % (n, _short_skey(skey)))
    lines.append("```")
    t_reply(n, conv_id, mid, "\n".join(lines), groups, "-his")


def fork_thread(conv_id, n, skey, arg, mid, groups):
    """`aaN /fork <会话key> [编号]`：把源会话的上下文装进线程 N。

    两种用法：
    - `aaN /fork <key>`：整段上下文（`sessions.create` 显式指定线程 key，
      所以线程 key 不变）；
    - `aaN /fork <key> <编号>`：从该会话第 N 条**用户消息之前**切一份
      （`sessions.fork`，编号来自 `aaM /his`）。这条由网关生成本地新 key，
      所以线程 N 会**改指到新 key**，旧 transcript 留在原 key 上不动。

    约束（都是有意的）：
    - **目标线程强制重建**：网关的 `sessions.create` 对已存在的 key 会替换
      transcript。用户 2026-10-29 要求「直接强制新建再 fork」，所以不再因为
      目标有上下文而拒绝；但回执必须写明「原有上下文已被替换」。
    - 目标线程正在跑时仍然拒绝：换 transcript 会让 monitor 的 runId/历史对不上。
    - **源会话只读**。整段 fork 只把它当 parent；按消息 fork 只读它的前缀，
      源会话既不 reset 也不 push。
    """
    toks = (arg or "").replace("`", "").replace("'", "").replace('"', "").split()
    source = toks[0] if toks else ""
    index = toks[1] if len(toks) > 1 else ""
    if index and not index.isdigit():
        t_reply(n, conv_id, mid,
                   "编号要写数字：`aa%d /fork <会话key> <编号>`。"
                   "先发 `aa%d /his` 拿编号。" % (n, n), groups, "-fork-usage")
        return
    if index:
        fork_at_index_thread(conv_id, n, skey, source, int(index), mid, groups)
        return
    if not source:
        t_reply(n, conv_id, mid,
                   "用法：`aa%d /fork <会话key>` 整段复制；"
                   "`aa%d /fork <会话key> <编号>` 从某条消息之前分叉"
                   "（编号先发 `/his` 拿）。发 `aa0` 能看到各线程的 key。" % (n, n),
                   groups, "-fork-usage")
        return
    # 用户抄来的 key 可能只是尾段（Control UI 的 uuid / `dashboard:…`），
    # 先归一到网关认得的完整 key 再判空、再当 parentSessionKey。
    src_key, rerr, src_note = resolve_skey(source)
    if not src_key:
        t_reply(n, conv_id, mid,
                   "找不到会话 `%s`：%s。`aa0` 里的 key 可以直接复制，"
                   "Control UI 里的会话 id 也认。" % (source, rerr or "列表里没有"),
                   groups, "-fork-srcfail")
        return
    source = src_key
    if _same_skey(source, skey):
        t_reply(n, conv_id, mid,
                   "线程会话%d 的 key 就是 `%s`，整段复制到自己身上没有意义。"
                   "想回到以前某一条，用 `aa%d /fork %s <编号>`。"
                   % (n, _short_skey(skey), n, _short_skey(skey)),
                   groups, "-fork-same")
        return
    rec = thread_get(conv_id, n)
    if rec.get("state") == "running":
        t_reply(n, conv_id, mid,
                   "线程会话%d 正在跑，现在不能 fork（换 transcript 会把这一轮"
                   "的上下文弄乱）。等它结束，或先 `aa%d /new`。" % (n, n),
                   groups, "-fork-busy")
        return

    count, err = history_count(skey, limit=1)
    if err or count is None:
        t_reply(n, conv_id, mid,
                   "线程会话%d 查不到状态（%s），这次没 fork。"
                   % (n, (err or "")[:150]), groups, "-fork-fail")
        return
    replaced = bool(count)

    scount, serr = history_count(source, limit=1)
    if serr or scount is None:
        t_reply(n, conv_id, mid,
                   "源会话 `%s` 查不到（%s）。检查 key 是否抄对；`aa0` 里的 key "
                   "可以直接复制。" % (source, (serr or "")[:120]),
                   groups, "-fork-srcfail")
        return
    if not scount:
        if src_note == "unlisted":
            why = "不在会话列表里（可能抄漏了字符），历史也是空的"
        else:
            why = "在网关里是空的"
        t_reply(n, conv_id, mid,
                   "源会话 `%s` %s。"
                   "如果它其实有内容，把完整 key 或 Control UI 的会话 id 发我。"
                   % (_short_skey(source), why), groups, "-fork-empty")
        return

    info, ferr = session_fork(source, skey)
    if not info:
        t_reply(n, conv_id, mid,
                   "线程会话%d fork 失败：%s" % (n, (ferr or "")[:250]),
                   groups, "-fork-fail")
        return
    thread_put(conv_id, n, state="idle", started=None, base_ts=0, status="fork",
               pushes=0, deliver=False, last_ok=time.time(), run="",
               last_msg="fork: " + _short_skey(source),
               preview="fork: " + _short_skey(source),
               forked_from=source, q_forwarded=None, q_deadline=0)
    log("thread fork n=%d src=%s session=%s"
        % (n, _short_skey(source), (info.get("sessionId") or "")[:12]))
    filled = ("\n（你给的 key 少了末尾字符，已按前缀补全为 `%s`。）"
              % _short_skey(source)) if src_note == "prefix" else ""
    t_reply(n, conv_id, mid,
               "线程会话%d 已%s，已复制 `%s` 的上下文；源会话没动。\n"
               "接着发 `aa%d <正文>` 就在这份上下文上继续。%s"
               % (n, "强制新开（原有上下文已替换）" if replaced else "新开",
                  _short_skey(source), n, filled), groups, "-fork")


def rewind_thread(conv_id, n, skey, arg, mid, groups):
    """`aaN /rewind <编号>`：把线程 N 的会话回退到第 N 条用户消息之前。

    与 `/fork` 的分工很关键：
    - `/fork <key> <n>` 是**另开一份**（新 key，原会话不动），用来试别的走法；
    - `/rewind <n>` 是**就地剪回去**（key 不变），被撤掉的那条原文由网关从
      editorText 回给我们，改完直接发就能重来。

    编号来自线程自己的 `aaN /his`，是**全量序号**（整条活跃分支第几条用户
    消息），所以回退前后编号不会漂。回退后 >= 编号的 entry 都不在活跃分支
    上了，顺手把那些编号从表里删掉，避免下次 `/fork <key> <旧编号>` 撞
    `off-active-path`。

    回执必须把「撤掉了几条、分别是哪几条」列出来（2026-10-30 用户报的 bug：
    只回一句「已回退到第 N 条之后」，而 /his 又按滑动的窗口重新编号，
    看着像什么都没发生）。

    注意：rewind 只动上下文，**撤不掉工具副作用**（已经改的文件、跑掉的命令
    都还在），回执里要说清。
    """
    arg = (arg or "").strip().replace("`", "").replace("'", "").replace('"', "")
    if arg and not arg.isdigit():
        t_reply(n, conv_id, mid,
                   "编号要写数字：`aa%d /rewind <编号>`。先发 `aa%d /his` 拿编号。"
                   % (n, n), groups, "-rewind-usage")
        return
    rec = thread_get(conv_id, n)
    st, _ = session_state(skey)
    if rec.get("state") == "running" or (st or {}).get("active"):
        t_reply(n, conv_id, mid,
                   "线程会话%d 正在跑，现在不能回退（网关也会拒：Rewind is "
                   "unavailable while the agent is working）。先 `aa%d /stop`。"
                   % (n, n), groups, "-rewind-busy")
        return
    if not arg:
        # 不给编号 = 先看切点：列表 + 「回退到这儿」标记（用户 2026-10-29
        # 要求标记只在这里和带编号的 fork 里出现，/his 不再插）。
        items, complete = _collect_items(skey)
        if not items:
            t_reply(n, conv_id, mid,
                    "线程会话%d 还没有你自己发的消息，没东西可回退。" % n,
                    groups, "-rewind-empty")
            return
        numbered, total = _number_items(skey, items)
        keep = numbered[-2][0] if len(numbered) >= 2 else None
        if keep is None:
            t_reply(n, conv_id, mid,
                    "线程会话%d 只有一条消息，回退等于清空，没意义。" % n,
                    groups, "-rewind-usage")
            return
        lines = _hist_block(
            n, skey, numbered, keep=keep,
            mark="   ⟲ 回退到这儿（保留第 %d 条，撤掉第 %d 条起）"
                 % (keep, keep + 1))
        if total > len(numbered):
            lines += ["", "共 %d 条，只列最近 %d 条（编号是全量序号）。"
                      % (total, len(numbered))]
        if not complete:
            lines += ["", "注：历史太长没读全，这次编号只覆盖最近读到的部分。"]
        # 两条命令各自一块 text 围栏（用户 2026-10-29 要求「单独 plaintext
        # 方便复制」）：钉钉里点一下就能整行复制，不会把两条连在一起。
        lines += ["", "退回这儿（就地剪，整行复制）：", "```text",
                  "aa%d /rewind %d" % (n, keep), "```",
                  "", "从这儿分叉（另开一份，整行复制）：", "```text",
                  "aa%d /fork %s %d" % (n, _short_skey(skey), keep), "```",
                  "", "想换位置，把末尾编号换成 `aa%d /his` 里的任意一条。"
                  % n]
        t_reply(n, conv_id, mid, "\n".join(lines), groups, "-rewind-list")
        return
    index = int(arg)
    items, complete = _collect_items(skey)
    expected = his_get(skey, index)
    item = None
    nxt = None
    resolved = index
    if complete and items:
        # 编号是全量序号，但 /his 之后历史可能变过（新消息、或换过分支），
        # 所以先在**当前**列表里按 his_index 钉的 entry id 找；找不到再退
        # 「同序号 + 同正文」。都对不上就让用户重发 /his，绝不按错位置下刀。
        if expected and expected.get("id"):
            for j, it in enumerate(items):
                if it["id"] == expected["id"]:
                    resolved = j + 1
                    break
        if not (1 <= resolved <= len(items)):
            t_reply(n, conv_id, mid,
                    "第 %d 条超出当前历史（共 %d 条）。先发 `aa%d /his` 看看。"
                    % (index, len(items), n), groups, "-rewind-noidx")
            return
        if (resolved == index and expected
                and (expected.get("text") or "")[:200] != items[index - 1]["text"]):
            t_reply(n, conv_id, mid,
                    "第 %d 条现在不是 `/his` 里那条了（会话在 /his 之后变过）。"
                    "先发 `aa%d /his` 重新看编号，再按新编号回退。"
                    % (index, n), groups, "-rewind-stale")
            return
        item = items[resolved - 1]
        dropped_items = items[resolved:]
        if not dropped_items:
            t_reply(n, conv_id, mid,
                    "第 %d 条已经是最后一条，后面没有可撤的消息。"
                    "想连它一起重来，用 `aa%d /rewind %d`（保留前一条、撤掉它）。"
                    % (resolved, n, resolved - 1 if resolved > 1 else 1),
                    groups, "-rewind-last")
            return
        nxt = dropped_items[0]
    else:
        # 历史太长没读全，或这次压根没读到：退回「按 his_index 钉的 id 切」
        # 的老路（id 是 /his 当时落盘的，仍然可用），编号只能当窗口序号。
        if not expected:
            t_reply(n, conv_id, mid,
                    ("线程会话%d 读不到历史（gateway 忙或 key 不对），"
                     "也没有编号 %d 的记录；稍后再发一次，或先 `aa%d /his`。"
                     % (n, index, n)) if not items else
                    ("没有编号 %d 的记录：先发 `aa%d /his` 生成编号表"
                     "（编号只在生成时有效，之后新消息不会改动它）。"
                     % (index, n)), groups, "-rewind-noidx")
            return
        item = expected
        nxt = his_get(skey, index + 1)
        if not nxt:
            t_reply(n, conv_id, mid,
                    "第 %d 条已经是最后一条，后面没有可撤的消息。"
                    "想连它一起重来，用 `aa%d /rewind %d`（保留前一条、撤掉它）。"
                    % (index, n, index - 1 if index > 1 else 1), groups,
                    "-rewind-last")
            return
        dropped_items = []
        resolved = index
    info, err = rewind_at_message(item.get("key") or skey, nxt["id"])
    if not info:
        t_reply(n, conv_id, mid,
                   "线程会话%d 回退失败：%s" % (n, (err or "")[:250]),
                   groups, "-rewind-fail")
        return
    # 网关说成功不等于真的剪了：2026-10-30 实测长会话上 sessions.rewind
    # 会新开一个 window 把历史整段复制过来，一条都没裁。所以**按结果复核**：
    # 剪完的列表必须正好是「保留到第 n 条」，最后一条 id 就是选中的那条。
    # 只查「被撤的那条还在不在」不够——分支切换也会让那条 id 消失，
    # 看起来像成功、实际换了另一条分支。
    tail = _tail_items(skey)
    dropped_ids = {it["id"] for it in dropped_items}
    # True=复核通过 / False=明显没生效 / None=这次读不到历史，没法判断。
    # 读不到时**不能**当成没生效去 fork：那会白白把线程换到一个新 key 上。
    verified = None
    if tail:
        verified = (tail[-1]["id"] == item["id"]
                    and not (dropped_ids & {it["id"] for it in tail}))
    swapped = None
    if verified is False:
        log("thread rewind n=%d 原生没落地，改走 fork 兜底" % n)
        finfo, ferr = fork_at_message(skey, nxt["id"])
        if not finfo:
            t_reply(n, conv_id, mid,
                       "线程会话%d 回退没生效：网关报告成功，但历史里第 %d 条之后"
                       "还在；改用分叉兜底也失败（%s）。没有改动线程指向，"
                       "可以再试一次或先 `aa%d /his` 核对。"
                       % (n, resolved, (ferr or "")[:200], n), groups,
                       "-rewind-noeffect")
            return
        swapped = finfo["key"]
        info = finfo
    dropped = his_prune(skey, resolved + 1)
    if swapped:
        his_prune(swapped, resolved + 1)
    thread_put(conv_id, n, state="idle", started=None, base_ts=0,
               status="rewind", pushes=0, deliver=False, last_ok=time.time(),
               run="", last_msg="rewind@%d" % resolved, preview="rewind@%d" % resolved,
               q_forwarded=None, q_deadline=0,
               **({"key": swapped} if swapped else {}))
    log("thread rewind n=%d idx=%d dropped=%d key=%s%s"
        % (n, resolved, dropped, _short_skey(swapped or skey),
           " (fork fallback)" if swapped else ""))
    lines = ["线程会话%d 已回退到第 %d 条之后：保留 #1–#%d，撤掉 #%d 起（`%s`）。"
             % (n, resolved, resolved, resolved + 1,
                _short_skey(info.get("key") or skey)), ""]
    if dropped_items:
        lines.append("这次撤掉 %d 条：" % len(dropped_items))
        for k, it in enumerate(dropped_items[:3]):
            stamp = _hhmm(it["at"] / 1000.0) if it["at"] else ""
            lines.append("#%d%s %s" % (resolved + k + 1,
                                       ("（%s）" % stamp) if stamp else "",
                                       it["text"][:60].replace("```", "'''")))
        if len(dropped_items) > 3:
            lines.append("…以及另外 %d 条。" % (len(dropped_items) - 3))
        lines.append("")
    else:
        cut = _strip_note(info.get("text") or nxt.get("text") or "")
        if cut:
            lines += ["撤掉的第一条原文：", cut[:400], ""]
    lines.append("改完直接发 `aa%d <正文>`，不想改就继续。" % n)
    lines.append("编号是全量序号，`aa%d /his` 现在的编号和这里一致；"
                 ">= %d 的已作废。" % (n, resolved + 1))
    lines.append("提醒：只回退了上下文，**之前跑过的命令、改过的文件还在**。")
    if not complete:
        lines.append("注：历史太长没读全，这次按编号表里的 entry 切的，"
                     "下次 `/his` 的编号可能重新算。")
    if verified is None:
        lines.append("注：这次没读到回退后的历史（gateway 忙），命令已提交但没复核；"
                     "发 `aa%d /his` 确认一下。" % n)
    if swapped:
        lines.append("")
        lines.append("说明：网关原生回退这次没落地（历史没被裁），我改用"
                     "「分叉到同一位置」把它做成了，线程现在指向新会话 "
                     "`%s`；旧会话完整历史留在 `%s`，没删。"
                     % (_short_skey(swapped), _short_skey(skey)))
    t_reply(n, conv_id, mid, "\n".join(lines), groups, "-rewind")


def fork_at_index_thread(conv_id, n, skey, source, index, mid, groups):
    """`aaN /fork <key> <编号>`：从某条用户消息之前分叉，线程 N 改指新会话。

    走网关的 `sessions.fork`：它只接受活跃分支上的 user 消息，子会话 key 由
    网关生成，所以线程 N 必须**换 key**（旧 key 的 transcript 原样保留）。
    编号来自 `aaM /his` 的落盘表，不按当前历史现数。
    """
    rec = thread_get(conv_id, n)
    st, _ = session_state(skey)
    if rec.get("state") == "running" or (st or {}).get("active"):
        t_reply(n, conv_id, mid,
                   "线程会话%d 正在跑，现在不能 fork（换会话会把这一轮弄乱）。"
                   "等它结束，或先 `aa%d /stop`。" % (n, n), groups, "-fork-busy")
        return
    item = his_get(source, index)
    if not item:
        t_reply(n, conv_id, mid,
                   "没有编号 %d 的记录：先在源会话发 `aaM /his` 看编号，"
                   "编号会记在源会话 key 上（`%s`）。" % (index, _short_skey(source)),
                   groups, "-fork-noidx")
        return
    # 语义：**保留**选中的那条，切在它之后（与 /rewind 对齐，用户 2026-10-29
    # 纠正「选择的编号那条也要保留」）。网关只能在 user 消息之前剪，所以真正
    # 下刀的是下一条 user 消息。
    # 编号表里记着完整 key：用户只抄短 key 也能分叉
    source = item.get("key") or source
    nxt = his_get(source, index + 1)
    if not nxt:
        # 选中的是最后一条时，分叉等于整段复制，直接执行整段 fork（用户
        # 2026-12-23 要求：别再回「已经是最后一条」让用户重发）。编号是之前
        # /his 落盘的，期间可能又多了消息，先按当前历史确认一次。
        items, _complete = _collect_items(source)
        ids = [it.get("id") for it in items]
        pos = ids.index(item.get("id")) if item.get("id") in ids else -1
        if pos < 0 or pos >= len(items) - 1:
            fork_thread(conv_id, n, skey, source, mid, groups)
            return
        nxt = items[pos + 1]
    info, err = fork_at_message(source, nxt["id"])
    if not info:
        t_reply(n, conv_id, mid,
                   "线程会话%d 分叉失败：%s" % (n, (err or "")[:250]),
                   groups, "-fork-fail")
        return
    old_key = skey
    thread_put(conv_id, n, key=info["key"], state="idle", started=None,
               base_ts=0, status="fork-msg", pushes=0, deliver=False,
               last_ok=time.time(), run="",
               last_msg="fork@%d: %s" % (index, _short_skey(source)),
               preview="fork@%d: %s" % (index, _short_skey(source)),
               forked_from=source, q_forwarded=None, q_deadline=0)
    log("thread fork@msg n=%d src=%s idx=%d -> %s"
        % (n, _short_skey(source), index, _short_skey(info["key"])))
    lines = ["线程会话%d 已从 `%s` 的第 %d 条之后分叉：保留 #1–#%d，"
             "线程现在指向 `%s`。" % (n, _short_skey(source), index, index,
                                      _short_skey(info["key"])), ""]
    cut = _strip_note(info.get("text") or nxt.get("text") or "")
    if cut:
        lines.append("被切出来的第一条原文：")
        lines.append(cut[:400])
        lines.append("")
    lines.append("接着发 `aa%d <正文>` 就从这儿往下写；不想改就直接继续。" % n)
    if not _same_skey(old_key, info["key"]):
        lines.append("")
        lines.append("原会话 `%s` 没动，完整历史还在那里。"
                     % _short_skey(old_key))
    # 带编号的 fork 才附列表 + 分叉点标记（用户 2026-10-29 要求）：
    # 让用户一眼看到「从哪条之后切开的」，编号取自新会话自己的前缀。
    items, _complete = _collect_items(info["key"])
    if items:
        numbered, _total = _number_items(info["key"], items)
        lines.append("")
        lines.extend(_hist_block(n, info["key"], numbered, keep=index,
                                 mark="   ⟲ 分叉点（第 %d 条之后）" % index))
    t_reply(n, conv_id, mid, "\n".join(lines), groups, "-fork-msg")


def _gateway_msg_id(m):
    """一条消息的稳定标识（网关历史里的），用来做回显收取的 id 基线。"""
    ow = m.get("__openclaw") or {}
    return ow.get("id") or ("ts:%s" % m.get("timestamp"))


def reset_thread(conv_id, n, skey, mid, groups):
    """`aaN /new`：真正重置线程 N 的会话，而不是把 `/new` 当正文发进去。

    为什么不能在 session_send 里直接发 `/new`：斜杠命令必须**位于整条消息
    开头**才被识别，加了前缀就退化成普通正文。2026-10-23 实测 `aa1 /new` 连发三次都没重置，还白白
    steer 进原会话把上下文又搅了一遍。所以这里走 gateway 的 sessions.reset。
    """
    st, _ = session_state(skey)
    was_active = bool((st or {}).get("active"))
    if was_active:
        session_abort(skey)
        time.sleep(2)
    # 用户口径（2026-11-07）：会话存在就直接清空上下文，不存在就新建；
    # 只有 reset 走不通（归档恢复失败/会话损坏）才退回删旧重建。
    ok, err, how = session_new(skey)
    if not ok:
        t_reply(n, conv_id, mid,
                   "线程会话%d 重置失败：%s" % (n, err),
                   groups, "-reset-fail")
        return
    # 必须清掉本线程的运行账：否则 monitor 会拿重置后的空历史报「跑完了没正文」
    thread_put(conv_id, n, state="idle", started=None, base_ts=0, status="reset",
               pushes=0, deliver=False, last_ok=time.time())
    log("thread reset n=%d was_active=%s how=%s" % (n, was_active, how))
    if how == "created":
        msg = ("线程会话%d 原来没有可用会话，已新建一个空的。"
               "接着发 `aa%d <正文>` 就是全新一轮。" % (n, n))
    elif how == "recreated":
        msg = ("线程会话%d 的旧会话重置失败，已删除重建为空会话（旧 transcript 由网关归档）。"
               "接着发 `aa%d <正文>` 就是全新一轮。" % (n, n))
    else:
        msg = ("线程会话%d 已重置，上下文清空。接着发 `aa%d <正文>` 就是全新一轮。"
               % (n, n))
    if was_active:
        msg += "\n（原来那轮还在跑，我先中断再重置的。）"
    t_reply(n, conv_id, mid, msg, groups, "-reset")


_LETTERS = "ABCDEFGH"


def stop_thread(conv_id, n, skey, mid, groups):
    """`aaN /stop`：本地打断线程 N 的这一轮，不交给网关的斜杠层。

    为什么不能裸发：网关的 `/stop` 斜杠命令用「发起 chat.send 的那条连接」
    做 owner 校验（ownerConnId 比对），而本守护每次 `gateway call` 都是新的
    短连接 → 恒定 `unauthorized`（2026-10-29 用户 19:27 实测，用户看到的就是
    「线程会话N 执行 /stop 失败：unauthorized」）。本地调 `sessions.abort`
    走 CLI 的 admin 作用域，owner 校验被跳过，才真停得下来且**不丢上下文**。

    只有当 abort 仍被拒时才会退化成 reset（那才会清空上下文），回执必须把
    这个代价写清楚，不许含糊成「已停止」。
    """
    ok, method, detail = stop_run(skey)
    if not ok:
        t_reply(n, conv_id, mid,
                   "线程会话%d 没停下：%s\n\n"
                   "可以发 `aa%d /new` 强制重置（会清空上下文）。"
                   % (n, detail or "原因不明", n), groups, "-stop-fail")
        return
    if method == "none":
        rec = thread_get(conv_id, n)
        last = _hhmm(rec.get("last_ok")) if rec.get("last_ok") else "刚才"
        t_reply(n, conv_id, mid,
                   "线程会话%d 现在没在跑（上次结束 %s），不用停。"
                   % (n, last), groups, "-stop-idle")
        return
    # 无论走哪条路，这一轮的运行账都要清，否则 monitor 会拿旧 runId 继续盯
    thread_put(conv_id, n, state="idle", deliver=False, last_ok=time.time(),
               status="stopped")
    if method == "reset":
        t_reply(n, conv_id, mid,
                   "线程会话%d 已停下，但网关拒绝了跨连接中断（unauthorized），"
                   "我走的是重置：**上下文已清空**。\n\n"
                   "接着发 `aa%d <正文>` 是全新一轮。" % (n, n),
                   groups, "-stop-reset")
        return
    log("thread stop n=%d via abort" % n)
    t_reply(n, conv_id, mid,
               "线程会话%d 已停下，上下文保留（队列里没开始的补话也一并丢了）。\n\n"
               "接着发 `aa%d <正文>` 就是同一会话的新一轮。" % (n, n),
               groups, "-stop")


def question_prompt(n, q):
    """把待答问题翻成一份适合钉钉读的纯文本（块之间空行，别糊成一段）。"""
    qs = q.get("questions") or []
    left = max(0, int(q.get("expiresAtMs") or 0) / 1000.0 - time.time())
    blocks = ["线程会话%d · 🤖 停下来等你拍板\n\n"
              "约 **%s** 内有效，不回就按默认继续。" % (n, human_dur(left))]
    for i, item in enumerate(qs):
        title = (item.get("header") or "问题").strip()
        if len(qs) > 1:
            title = "%d. %s" % (i + 1, title)
        blocks.append("**【%s】**\n\n%s" % (
            title, (item.get("question") or "").strip().replace("\n", " ")))
        for j, opt in enumerate(item.get("options") or []):
            label = (opt.get("label") or "").strip()
            desc = (opt.get("description") or "").strip().replace("\n", " ")
            mark = _LETTERS[j] if j < len(_LETTERS) else "-"
            one = "**%s.** %s" % (mark, label)
            if desc:
                one += "\n\n　" + desc
            blocks.append(one)
        if not (item.get("options") or []):
            blocks.append("（没有预设选项，直接回文字即可）")
    if len(qs) == 1:
        tail = "**怎么回**：`aa%d A`、`aa%d B`，或直接 `aa%d <你自己的答案>`" % (n, n, n)
    else:
        tail = ("**怎么回**：共 %d 个问题，按顺序用 `|` 隔开："
                "`aa%d 答案1 | 答案2…`" % (len(qs), n))
    blocks.append(tail)
    return "\n\n".join(blocks)


def _norm_answer(text):
    return (text or "").strip()


def _plain_answers(q, text):
    """正文原样当答案：每个问题都填同一句，不再猜选项。

    为什么不猜了：用户要的是「转发给我、我 push 回一句」，不是做选择题。
    猜错的代价（把他正常的一句新指令当成 A/B 选项吞掉）比猜对的价值大，
    所以这里只做透传；能不能收下由网关的 validateAnswers 判，失败就退回普通 push。
    """
    answers = {}
    for item in (q.get("questions") or []):
        qid = item.get("questionId")
        if qid:
            answers[qid] = [_norm_answer(text)]
    return answers


def _answer_pending(conv_id, q, n, text, mid, groups):
    """把 push 正文交回待答问题，返回 (ok, err)。"""
    answers = _plain_answers(q, text)
    if not answers:
        return False, "no-question-id"
    ok, err = question_resolve(q["id"], answers)
    if not ok:
        log("question resolve fail id=%s %s" % (q.get("id"), (err or "")[:160]))
        return False, err or "unknown"
    log("question resolved id=%s answers=%s" % (q.get("id"), answers))
    t_reply(n, conv_id, mid,
               "线程会话%d 已把这条答复交回问题，继续跑，有结果我再发。" % n,
               groups, "-qanswer")
    return True, ""


def push_thread(conv_id, n, question, mid, groups):
    """`aaN 正文`：往线程 N 投一条。跑着就 steer 进当前 run，空闲就开新一轮。

    N 不存在时按这个号新建再投：用户亲口写了 `aa1`，意图就是「用 1 号」，
    回一句「没有，请改用 aa 」只是把活推回给用户。
    """
    rec, created = thread_ensure(conv_id, n)
    if created:
        log("thread ensure n=%d created by push" % n)
    skey = rec["key"]

    # 任何 `/` 开头的一律本地拦截、裸发进网关（见 slash_thread 注释）。
    # 不枚举命令名：OpenClaw 的斜杠命令有几十条，追不全。
    if is_slash(question):
        slash_thread(conv_id, n, skey, question, mid, groups)
        return

    st, err = session_state(skey)
    if err:
        t_reply(n, conv_id, mid,
                   "线程会话%d 查不到状态（%s），这条没发。" % (n, err[:150]),
                   groups, "-fail")
        return
    # monitor 还在盯（yield 空档里 sessionInfo 的 hasActiveRun 会短暂 false）
    # 时也算忙：另起一轮会把账本的 mid/started 重置，还会开第二只 monitor。
    busy = bool(st and st["active"]) or monitor_active(conv_id, n)

    # 线程正卡在 ask_user 上：这条正文就是答案，走 question.resolve 交回去，
    # 不能再当普通消息 push——那只会排在新一轮，原问题继续等超时。
    # 只在 run 还活着时当答案：问题记录可能因 run 被取消而残留到过期，
    # 那种残留不该把用户正常的新任务吞掉。
    q = question_pending(skey) if busy else None
    if q:
        ok, err = _answer_pending(conv_id, q, n, question, mid, groups)
        if ok:
            thread_put(conv_id, n, q_forwarded=None, q_deadline=0)
            return
        # 交不上去（过期/已被答/答案不合法）：退回普通 push，别把话吞掉
        t_reply(n, conv_id, mid,
                   "线程会话%d 的问题没交上去（%s），按普通消息继续。"
                   % (n, (err or "")[:160]), groups, "-qfail")

    info, err2 = session_send(skey, question, steer=busy)
    if not info:
        t_reply(n, conv_id, mid,
                   "线程会话%d push 失败：%s" % (n, (err2 or "")[:300]),
                   groups, "-fail")
        return
    if busy:
        if rec.get("state") != "running":
            # 会话在跑、线程账本却还是 idle：这一轮不是 push 起的（典型是
            # 上个任务的后台进程退出，网关自动唤醒会话续跑），此刻没有
            # monitor 在盯。steer 之后必须自己挂一个，否则终稿没人收
            # （2026-12-28 19:23 实测：19:28 的回复一条都没转发到钉钉）。
            runs = (st or {}).get("active_runs") or []
            rid = runs[0] if runs else ""
            started = time.time()
            base_ts = int(started * 1000)
            t = thread_put(conv_id, n, pushes=(rec.get("pushes") or 0) + 1,
                           last_push=time.time(), last_msg=question[:200],
                           state="running", started=started, base_ts=base_ts,
                           deliver=True, last_mid=mid, run=rid)
            log("thread push-adopt n=%d run=%s pushes=%d"
                % (n, rid[:12], t.get("pushes") or 0))
            t_reply(n, conv_id, mid,
                       "线程会话%d 正跑着（已有任务在跑），这条已经带上；"
                       "我接着盯这一轮。" % n, groups, "-push")
            threading.Thread(target=monitor_thread,
                             args=(conv_id, n, groups, skey, base_ts, started,
                                   mid),
                             kwargs={"run_id": rid}, daemon=True).start()
            return
        t = thread_put(conv_id, n, pushes=(rec.get("pushes") or 0) + 1,
                       last_push=time.time(), last_msg=question[:200])
        log("thread push n=%d run=%s pushes=%d"
            % (n, (info.get("run") or "")[:12], t.get("pushes") or 0))
        t_reply(n, conv_id, mid,
                   "线程会话%d push消息成功（正跑着，这条会在下一次工具调用前带上）。" % n,
                   groups, "-push")
        return
    # 空闲：不装作 push 成功，按实际情况说，并把它当新一轮盯起来
    base_ts = int((st or {}).get("last_ts") or 0) + 1
    started = time.time()
    thread_put(conv_id, n, state="running", started=started, base_ts=base_ts,
               deliver=True, last_mid=mid, run=info.get("run") or "",
               last_msg=question[:200], pushes=(rec.get("pushes") or 0) + 1)
    t_reply(n, conv_id, mid,
               "线程会话%d 刚才空闲（上次结束 %s），这条没接到运行中的任务上，"
               "我按新一轮开始跑了。" % (n, _hhmm(rec.get("last_ok") or started)),
               groups, "-push-idle")
    threading.Thread(target=monitor_thread,
                     args=(conv_id, n, groups, skey, base_ts, started, mid),
                     kwargs={"run_id": info.get("run") or ""},
                     daemon=True).start()


def resume_threads(groups):
    """重启后接着盯还在跑的线程；停机期间跑完的，把结果补发。"""
    snapshot = threads_snapshot()
    for conv_id, row in snapshot.items():
        for n, t in sorted(row.items()):
            if t.get("state") != "running":
                continue
            skey = t.get("key") or thread_key(conv_id, n)
            started = t.get("started") or time.time()
            base_ts = int(t.get("base_ts") or 0)
            mid = t.get("last_mid") or ("thread-%d" % n)
            st, err = session_state(skey, since_ms=base_ts)
            if st and st["active"]:
                log("resume: thread n=%d still running" % n)
                t_reply(n, conv_id, mid,
                           "守护进程重启过，线程会话%d 还在跑（已 %s），我接着盯。"
                           % (n, human_dur(time.time() - started)),
                           groups, "-reattach")
                threading.Thread(target=monitor_thread,
                                 args=(conv_id, n, groups, skey, base_ts, started, mid),
                                 daemon=True).start()
            else:
                text = (st or {}).get("last") or ""
                log("resume: thread n=%d finished while down" % n)
                if text and t.get("deliver"):
                    t_reply(n, conv_id, mid, text, groups, "-done")
                thread_put(conv_id, n, state="idle", deliver=False,
                           last_ok=time.time(), preview=_preview_line(text))


def adopt_active_runs(groups, max_age=3600):
    """把「网关会话在跑、线程账本还是 idle」的活跃 run 补挂 monitor。

    典型来源：上个任务里起的后台进程（exec/process）退出时，网关会自动
    唤醒同一会话续跑一轮 continuation。这一轮不是 `chat.send` 起的，旧版
    没有任何 monitor 在看它，终稿就悄悄丢了（2026-12-28 19:20–19:28 实测）。

    巡检用 `sessions.list` 一次拿全量 hasActiveRun/activeRunIds，不逐会话
    打 history；只认最近 max_age 内有活动的线程，避免把 Control UI 的旧
    会话也顺带接管。发现后在账本先标 running 再起 monitor，同一轮只会被
    接管一次；回执 tag 加 run 派生后缀，避免撞上该 mid 上一轮的 `-done`
    幂等键。
    """
    rows, err = session_rows()
    if rows is None:
        return 0
    active = {r.get("key"): r for r in rows
              if r.get("key") and r.get("hasActiveRun")}
    if not active:
        return 0
    now = time.time()
    adopted = 0
    for conv_id, row in threads_snapshot().items():
        for n, t in sorted(row.items()):
            if t.get("state") == "running":
                continue
            skey = t.get("key") or thread_key(conv_id, n)
            r = active.get(skey)
            if not r:
                # 老线程 key 是短名（dthread-xxx），sessions.list 给的是
                # agent:main:dthread-xxx；按后缀兜底匹配
                for k, v in active.items():
                    if k.endswith(":" + skey) or skey.endswith(":" + k):
                        r = v
                        break
            if not r:
                continue
            touch = max(t.get("last_ok") or 0, t.get("last_push") or 0,
                        t.get("started") or 0, t.get("created") or 0)
            if touch and now - touch > max_age:
                continue
            # activeRunIds 缺失（字段被省略）说明网关只知道「有活动」，拿不到
            # 具体是哪个 run；空数组按协议就是空闲。两种情况都不能瞎接管：
            # 没有确切 runId 就挂 monitor，等于拿上一轮的 mid 乱汇报
            # （2026-12-28 21:01 实测：线程 4 已收尾，巡检误接管后发假警报）。
            runs = r.get("activeRunIds")
            if not isinstance(runs, list) or not runs:
                # 2026-12-30 13:51 实测：sessions.list 给了 hasActiveRun=true
                # 但没带 activeRunIds，这类会话跑着却永远接管不到（monitor
                # 提前退出后那一轮就再没人收）。用 chat.history 里最新的
                # runId 兜底，但必须 st.active 为真才认。
                st2, _e2 = session_state(skey)
                if not st2 or not st2.get("active"):
                    continue
                got, got_ts = "", 0
                for tx in reversed(st2.get("texts") or []):
                    if tx.get("run"):
                        got, got_ts = tx["run"], tx.get("ts") or 0
                        break
                if not got:
                    continue
                # 最新正文还是上一轮已经交付过的那条（ts 早于 last_ok）：说明
                # 只是收尾抖动，不是新一轮。2026-12-30 16:39 实测：线程 6 的
                # 终稿 16:39:31 刚发完，巡检 8s 后又接管同一 run，6s 后多发了
                # 一条「跑完了（6s），但没拿到正文输出」。
                if (got == (t.get("run") or "")
                        and got_ts <= int((t.get("last_ok") or 0) * 1000)):
                    continue
                runs = [got]
            rid = runs[0]
            started = now
            # 起点取上次收尾时刻：本轮已产出的文本（比如接管时 run 已经
            # 出过终稿但还没落 active）也要能被 mine 看到；run_id 负责筛选。
            base_ts = int(max(t.get("last_ok") or 0,
                              t.get("last_push") or 0) * 1000) + 1
            mid = t.get("last_mid") or ("thread-%d" % n)
            sfx = "-c" + (rid[:8] if rid else str(int(now))[-6:])
            thread_put(conv_id, n, state="running", started=started,
                       base_ts=base_ts, deliver=True, last_mid=mid, run=rid)
            log("thread adopt n=%d run=%s" % (n, rid[:12]))
            threading.Thread(
                target=monitor_thread,
                args=(conv_id, n, groups, skey, base_ts, started, mid),
                kwargs={"run_id": rid, "tag_sfx": sfx},
                daemon=True).start()
            adopted += 1
    return adopted


def _paras(text):
    """把一段正文按「一行一段」重排。

    钉钉把 `--content` 当 Markdown 渲染，单个换行会被压成空格：模型回的多行
    正文（列表、分行结论）发出去就糊成一整段。这里在行间补空行，并吃掉多余
    空行，既保住分行又不会空得太散。

    ``` 围起来的代码块原样保留：往里插空行会把缩进和行号弄乱。
    """
    text = (text or "").strip()
    if not text:
        return ""
    out, pos = [], 0
    for m in _FENCE_RE.finditer(text):
        out.append(_paras_plain(text[pos:m.start()]))
        out.append(m.group(0).strip("\n"))
        pos = m.end()
    out.append(_paras_plain(text[pos:]))
    return "\n\n".join(p for p in out if p)


_FENCE_RE = re.compile(r"```.*?```", re.S)


def _paras_plain(text):
    lines = [ln.rstrip() for ln in (text or "").strip().split("\n")]
    return "\n\n".join(ln for ln in lines if ln)


def status_text(conv_id):
    """本地拼一句本会话的线程现状，不问模型。"""
    threads = conv_threads(conv_id)
    if not threads:
        return "这个会话里还没有线程。发 `aa <任务>` 建一个。"
    now = time.time()
    blocks = ["**线程现状**：共 %d 条。" % len(threads)]
    for n in sorted(threads):
        t = threads[n]
        if t.get("state") == "running":
            blocks.append("**线程会话%d** · 在跑 · 已 %s · 累计 push %d 条"
                          % (n, human_dur(now - (t.get("started") or now)),
                             t.get("pushes") or 0))
        else:
            blocks.append("**线程会话%d** · 空闲 · 上次跑完 %s"
                          % (n, _hhmm(t.get("last_ok") or t.get("created") or now)))
    # 钉钉把 `--content` 当 Markdown 渲染，单个换行会被压成空格；
    # 分块之间必须空一行，否则整份概览糊成一段。
    return "\n\n".join(blocks)


def thread_status_text(conv_id, n):
    """`aaN` 不带正文：本地拼一份线程概览，**不调模型**。

    只读 gateway 的 chat.history（会话状态），不发起任何 run，所以毫秒级返回、
    不打断任务、也不烧 token。跑着就报进度，空闲就报上次结果。
    """
    t, created = thread_ensure(conv_id, n)
    if created:
        return ("线程会话%d 之前没有，我已经按这个号建好了（现在是空的）。"
                "发 `aa%d <正文>` 就开跑。" % (n, n))
    st, err = session_state(t["key"])
    if err:
        return "线程会话%d 查不到状态（%s）。" % (n, err[:120])

    st = st or {}
    # tools 现在是 {"name","run"} 的对象（带 run 才能分清是哪一轮调的）
    tools = [t.get("name") or "?" if isinstance(t, dict) else str(t)
             for t in (st.get("tools") or [])]
    blocks = []
    if st.get("active"):
        elapsed = time.time() - (t.get("started") or time.time())
        blocks.append("**线程会话%d** · 在跑 · 已 %s" % (n, human_dur(elapsed)))
        if t.get("q_forwarded"):
            blocks.append("**在等你回答**：问题已转发，回 `aa%d <选项或文字>` 就继续。" % n)
        if tools:
            counts = {}
            for name in tools:
                counts[name] = counts.get(name, 0) + 1
            top = "、".join("%s×%d" % (k, v) if v > 1 else k
                            for k, v in sorted(counts.items(),
                                               key=lambda kv: -kv[1])[:5])
            blocks.append("工具调用 %d 次：%s" % (len(tools), top))
        else:
            blocks.append("还没开始调工具（在读上下文或思考）。")
    else:
        blocks.append("**线程会话%d** · 空闲" % n)
        blocks.append("上次结束 %s · 累计 push %d 条"
                      % (_hhmm(t.get("last_ok") or t.get("started") or time.time()),
                         t.get("pushes") or 0))
        if tools:
            blocks.append("上一轮工具调用 %d 次。" % len(tools))

    # 最近一段输出：优先取本轮最新的助手正文，没有再退回整会话最后一条。
    tail = ""
    texts = st.get("texts") or []
    if texts:
        tail = (texts[-1] or {}).get("text") or ""
    if not tail:
        tail = st.get("last") or ""
    if tail:
        cut = tail[:400]
        blocks.append("**最近一段输出**\n\n" + _paras(cut)
                      + ("…" if len(tail) > 400 else ""))

    if st.get("active"):
        blocks.append("这条概览没打断任务，它还在跑。要补话发 `aa%d <正文>`。" % n)
    else:
        blocks.append("要接着用发 `aa%d <正文>`（会接上这个线程的历史）。" % n)
    # 同 status_text：块之间空一行，钉钉才按段渲染。
    return "\n\n".join(blocks)


def _last_output_for(rec):
    """取一个线程最近一次助手正文：先本轮 texts，再退整会话 last。失败返回空。"""
    skey = rec.get("key")
    if not skey:
        return ""
    st, err = session_state(skey)
    if err or not st:
        return ""
    texts = st.get("texts") or []
    if texts:
        tail = (texts[-1] or {}).get("text") or ""
        if tail:
            return tail
    return st.get("last") or ""


def _ts_sec(ts):
    """时间戳统一成秒：texts 里的 ts 是毫秒，threads.json 里的是秒。"""
    v = float(ts or 0)
    return v / 1000.0 if v > 1e11 else v


def _preview_line(text, limit=46):
    """把一段助手正文压成一行摘要：首行有内容的文本，去 Markdown 记号，超长截断。"""
    for raw in (text or "").split("\n"):
        ln = raw.strip()
        if not ln or ln.startswith("```") or ln.startswith("|"):
            continue
        ln = re.sub(r"^[#>*\-+\s]+", "", ln)
        ln = ln.replace("**", "").replace("`", "").replace("__", "")
        ln = re.sub(r"\[图片消息\]\([^)]*\)", "", ln)
        ln = re.sub(r"\[(文件|语音|视频)消息\]\([^)]*\)", "", ln)
        ln = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", ln)
        ln = re.sub(r"\s+", " ", ln).strip()
        if ln:
            return ln if len(ln) <= limit else ln[:limit - 1] + "…"
    return ""


def _rel(sec):
    """粗粒度相对时长：45s / 12m / 3h20m。概览里不需要秒级精度。"""
    sec = int(max(0, sec))
    if sec < 60:
        return "%ds" % sec
    if sec < 3600:
        return "%dm" % (sec // 60)
    return "%dh%dm" % (sec // 3600, (sec % 3600) // 60)


def aa_overview_text(conv_id, with_keys=False):
    """裸 `aa`：本会话线程一览，一条线程一行。

    格式（2026-10-27 按用户给的参考样式定稿）：
        - 🟢 aqaq 运行中 1m · an这个任务，目前有什么问题
        - ⚪ apap 已完成 · review diff a/.local/bin/dg_
        - 🔴 anan 失败 · 将 pre-delivery/repo-init 这个 skil…

    - 状态 emoji：🟢 运行中 / ⚪ 已完成 / 🔴 失败（超时、没起来都算失败）。
    - 每行 `- 状态 编号 文案 · 最近一句`；最近一句取本轮正文首行、46 字内。
    - 不加标题和尾注：参考样式就是纯列表，多一行都是噪声。
    - 只对**在跑**的线程查 gateway；空闲线程读 threads.json 的 preview 缓存，
      所以线程再多也是毫秒级、零 gateway 调用。
    - 行间用空行：钉钉纯文本会把单换行压成空格（实测），空行才会真的另起一段。
      SELFASK_AA_STYLE 可切：para（默认）/ list（单换行，压不压行看客户端）/
      compact（全并一行用 ｜ 分隔）。
    """
    threads = conv_threads(conv_id)
    if not threads:
        return "还没有线程。`aa <正文>` 建一条。"
    now = time.time()
    running = [n for n in sorted(threads) if threads[n].get("state") == "running"]
    # 一条纯文本消息就是一整块面板，一条线程一行；不要标题行（用户 2026-10-27 要求去掉）。
    # 不能用 ``` 围栏（钉钉不认），行之间靠空行分行。
    lines = []
    for n in sorted(threads):
        t = threads[n]
        if n in running:
            emoji = "🟢"
            label = "运行中 %s" % _rel(now - (t.get("started") or now))
            prev = _preview_line(t.get("last_msg") or "")
        else:
            last_ok = t.get("last_ok") or 0
            status = t.get("status") or ""
            if status in ("timeout", "stale", "failed"):
                emoji, label = "🔴", "失败"
            elif status == "reset":
                emoji, label = "⚪", "已重置"
            elif status == "fork":
                emoji, label = "⚪", "已 fork"
            else:
                emoji, label = "⚪", "已完成"
            if last_ok:
                label = (label + " " if label else "") + "%s 前" % _rel(now - last_ok)
            elif status not in ("timeout", "stale", "failed", "reset"):
                emoji, label = "⚪", "未开始"
            # 只显示「你发的任务」，不回退到 AI 回复：两者混排会让人以为是自己的话
            prev = _preview_line(t.get("last_msg") or "")
        # 行首不加任何符号：用户要求去掉圆点。注意**不能**用 `- `（钉钉会当
        # Markdown 列表、吃掉项间换行），行之间靠空行分行。
        line = "%s aa%d %s" % (emoji, n, label)
        line += (" · " + prev) if prev else " · （无记录）"
        if with_keys:
            key = t.get("key") or thread_key(conv_id, n)
            line += "\n   key: " + _short_skey(key)
        lines.append(line)
    style = (os.environ.get("SELFASK_AA_STYLE") or "fence").lower()
    if style == "compact":
        return " ｜ ".join(lines)
    if style == "para":
        return "\n\n".join(lines)
    if style == "list":
        return "\n".join(lines)
    # fence（默认）：``` 围栏 + 单换行。钉钉 text 模式不认围栏，但 markdown 模式
    # 会渲染成代码块（2026-10-27 用户确认「探针B」形态正确），send_reply 见到 ``` 开头
    # 就自动切 --markdown 发送。
    return "```plain text\n" + "\n".join(lines) + "\n```"

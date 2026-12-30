#!/usr/bin/env python3
"""Offline regression checks: routing, thin-entrypoint surface, threads.json semantics."""
import json
import os
import tempfile

import selfask
from selfask_config import SELF_NAME
from selfask_state import ThreadStore

# 1) 路由语义：斜杠只留 `aaN /xxx` 一个入口；裸 `/xxx` 与 `aa /xxx` 都忽略；
#    裸 `aa` 是线程一览（2026-10-24 起）。
cases = {
    "/status": (None, None, "not-aa"),
    "aa /status": (None, None, "slash-ignored"),
    "aa": ("overview", None, ""),
    "aa0": ("overview_keys", None, ""),
    "aa0 ": ("overview_keys", None, ""),
    "aa7 /new": ("push", 7, "/new"),
    "aa7 /fork dthread-abc": ("push", 7, "/fork dthread-abc"),
    "aa1": ("status", 1, ""),
    "aa1 follow up": ("push", 1, "follow up"),
    "aa 任务开始": ("new", None, "任务开始"),
    "aa0 x": (None, None, "aa-zero"),
    "aa1x": (None, None, "not-aa"),
}
# 剥 @ 前缀依赖本人姓名；没有配置身份时跳过这条（新克隆的仓库默认没有）
if SELF_NAME:
    cases["@%s aa2 /model" % SELF_NAME] = ("push", 2, "/model")

for raw, expected in cases.items():
    actual = selfask.parse_task(raw)
    assert actual == expected, (raw, actual, expected)

# 2) 兼容 import 面：老测试脚本依赖的名字必须在
for name in ("main", "parse_task", "parse_cmd", "strip_mention", "thread_get",
             "thread_put", "thread_alloc", "thread_ensure", "conv_threads",
             "session_send", "session_state", "session_abort", "handle_incoming",
             "send_reply", "push_thread", "slash_thread", "reset_thread",
             "monitor_thread", "latest_thread", "status_text",
             "thread_status_text", "is_slash", "save_threads", "load_threads",
             "resume_threads", "chunk_text", "fork_thread", "session_fork",
             "history_count"):
    assert hasattr(selfask, name), name

# 3) 纯 load 不得标记已合并；随后 save 不得丢磁盘上的 running 线程
with tempfile.TemporaryDirectory() as tmp:
    path = os.path.join(tmp, "threads.json")
    fixture = {"cid": {"1": {"n": 1, "key": "dthread-x", "state": "running",
                             "pushes": 2}}}
    with open(path, "w") as f:
        json.dump(fixture, f)

    store = ThreadStore(path)
    assert store.load()["cid"][1]["state"] == "running"
    assert store.loaded is False            # 纯读不置位
    store.save()                            # 首次写盘前必须并盘
    with open(path) as f:
        assert json.load(f)["cid"]["1"]["state"] == "running"

    reader = ThreadStore(path)
    assert reader.conversation("cid")[1]["state"] == "running"
    assert reader.loaded is True

    # alloc 取最小空号；ensure 尊重指定号
    assert reader.alloc("cid")["n"] == 2
    rec, created = reader.ensure("cid", 5)
    assert created and rec["n"] == 5
    assert reader.conversation("cid")[5]["key"].startswith("dthread-")

# 4) latest_thread：在跑的优先；没有在跑的按最近活动
with tempfile.TemporaryDirectory() as tmp:
    import selfask_state
    path = os.path.join(tmp, "threads.json")
    with open(path, "w") as f:
        json.dump({"c2": {
            "1": {"n": 1, "key": "k1", "state": "idle", "created": 100},
            "2": {"n": 2, "key": "k2", "state": "running", "created": 50,
                  "started": 900},
        }}, f)
    old_store = selfask_state._store
    try:
        selfask_state._store = ThreadStore(path)
        assert selfask.latest_thread("c2") == 2
        assert selfask.latest_thread("nope") is None
    finally:
        selfask_state._store = old_store

import selfask_threads as th

# 5) ask_user 转发：转发文案 + 原样透传答案（纯函数，不打网关）
Q = {"id": "q1", "expiresAtMs": int((__import__("time").time() + 600) * 1000),
     "questions": [{"questionId": "deploy", "header": "部署", "question": "发布到哪",
                    "options": [{"label": "Staging (Recommended)", "value": "staging"},
                                {"label": "Production"}]}]}
txt = th.question_prompt(3, Q)
assert "线程会话3" in txt and "**A.** Staging (Recommended)" in txt
assert "aa3" in txt and "\n\n" in txt
# 答案原样透传：不猜选项，A/B 与整句都照发，收不收由网关判
assert th._plain_answers(Q, "B") == {"deploy": ["B"]}
assert th._plain_answers(Q, "  Production，但先备份 ") == {"deploy": ["Production，但先备份"]}
Q2 = {"id": "q2", "expiresAtMs": 0, "questions": [
    {"questionId": "a", "header": "A", "question": "甲", "options": []},
    {"questionId": "b", "header": "B", "question": "乙", "options": []}]}
assert set(th._plain_answers(Q2, "都行").keys()) == {"a", "b"}
# 2026-12-18：不再往每条消息前面拼「[无人值守] …」提示词（用户要求去掉）
from selfask_config import LEGACY_NOTE_PREFIX
assert LEGACY_NOTE_PREFIX == "[无人值守]"
_src = open("src/selfask_threads.py", encoding="utf-8").read()
assert "UNATTENDED_NOTE" not in _src, "必须彻底停止注入无人值守前缀"
assert "session_send(skey, question" in _src
# 老会话里的前缀仍要剥干净（/his 与 /fork 回显一致）
assert th._strip_note("[无人值守] 提示段。\n\n正文第一行\n第二行") == "正文第一行\n第二行"
assert th._strip_note("普通正文") == "普通正文"

# 5.1) 短 key 只剥 `agent:<id>:`，不能把 `dashboard:<uuid>` 削成 uuid
#      （2026-11-05 bug：用户复制 aa0/UI 里的 uuid 去 /fork，网关解析成
#      `agent:main:<uuid>`，历史为空，误报「源会话没有历史消息」）
from selfask_util import short_skey
assert short_skey("agent:main:dthread-x") == "dthread-x"
assert short_skey("dthread-x") == "dthread-x"
assert short_skey("agent:main:dashboard:abc-123") == "dashboard:abc-123"
assert short_skey("agent:ops:tui-9") == "tui-9"

# 5.2) 抄漏末尾字符的 key 按唯一前缀补全（2026-12-28：`aa6 /fork
#      agent:main:dashboard:…dbab` 少了末位 `3`，旧实现直接报「源会话是空的」）；
#      多个候选不猜；列表里没有的 key 要标 unlisted，回执不能再说「已核对过」。
import selfask_runtime_openclaw as _oc
_saved_rows = _oc.session_rows
try:
    _rows = [
        {"key": "agent:main:dashboard:78da7367-86a7-447d-a38b-03cb444dbab3",
         "sessionId": "78da7367-86a7-447d-a38b-03cb444dbab3", "updatedAt": 2},
        {"key": "agent:main:dashboard:abc111", "sessionId": "abc111",
         "updatedAt": 1},
        {"key": "agent:main:dashboard:abc222", "sessionId": "abc222",
         "updatedAt": 3},
    ]
    _oc.session_rows = lambda *a, **k: (_rows, "")
    _k, _e, _n = _oc.resolve_skey(
        "agent:main:dashboard:78da7367-86a7-447d-a38b-03cb444dbab")
    assert (_k, _e, _n) == (
        "agent:main:dashboard:78da7367-86a7-447d-a38b-03cb444dbab3", "",
        "prefix"), (_k, _e, _n)
    _k, _e, _n = _oc.resolve_skey("agent:main:dashboard:78da7367-86a7-447d-a38b-03cb444dbab3")
    assert (_k, _e, _n) == (
        "agent:main:dashboard:78da7367-86a7-447d-a38b-03cb444dbab3", "", "")
    _k, _e, _n = _oc.resolve_skey("agent:main:dashboard:abc")
    assert _k is None and _n == "" and "多个会话" in _e, (_k, _e, _n)
    _k, _e, _n = _oc.resolve_skey("agent:main:nope-xyz")
    assert (_k, _e, _n) == ("agent:main:nope-xyz", "", "unlisted"), (_k, _e, _n)
finally:
    _oc.session_rows = _saved_rows

# 6) 编号必须按**整条活跃分支**的全量序号（2026-10-30 修的 bug）：
#    用户那 5 条其实是会话第 12–16 条，老代码按「最近窗口」重新从 1 数，
#    /rewind 之后窗口一滑，编号全变，看着像没生效。
_saved_put, _saved_show = th.his_put, th.HIS_SHOW
_pinned = []
try:
    th.his_put = lambda skey, items: _pinned.extend(items)
    th.HIS_SHOW = 8
    items = [{"id": "e%d" % i, "text": "第%d条" % i, "at": i * 1000}
             for i in range(1, 13)]
    numbered, total = th._number_items("dthread-x", items)
    assert total == 12
    assert [num for num, _ in numbered] == [5, 6, 7, 8, 9, 10, 11, 12], numbered
    assert numbered[-1][1]["text"] == "第12条"
    assert [it["n"] for it in _pinned] == [5, 6, 7, 8, 9, 10, 11, 12]
finally:
    th.his_put, th.HIS_SHOW = _saved_put, _saved_show

# 7) 带编号 /fork 选中的是最后一条（或者之后又来了新消息）：不再回提示，
#    选中的确实是最后一条就直接整段复制；有新消息就切在新消息之前
_orig = (th.thread_get, th.thread_put, th.session_state, th.his_get,
         th._collect_items, th.fork_thread, th.fork_at_message, th.t_reply,
         th._number_items)
calls = []
try:
    th.thread_get = lambda c, n: {"state": "idle"}
    th.thread_put = lambda *a, **k: None
    th._number_items = lambda sk, items: ([], 0)
    th.session_state = lambda k: ({}, None)
    th.his_get = lambda sk, idx: ({"n": 2, "id": "e2",
                                   "key": "agent:main:dthread-src"}
                                  if int(idx) == 2 else None)
    th._collect_items = lambda sk: ([{"id": "e1"}, {"id": "e2"}], True)
    th.fork_thread = lambda c, n, sk, arg, mid, groups: calls.append(("whole", arg))
    th.fork_at_message = lambda sk, mid_: ({"key": "k-new"}, None)
    th.t_reply = lambda *a, **k: calls.append(("reply",) + a[:4])
    th.fork_at_index_thread("c", 1, "agent:main:dthread-dst",
                            "dthread-src", 2, "m", {})
finally:
    (th.thread_get, th.thread_put, th.session_state, th.his_get,
     th._collect_items, th.fork_thread, th.fork_at_message, th.t_reply,
     th._number_items) = _orig
assert calls == [("whole", "agent:main:dthread-src")], calls

calls = []
try:
    th.thread_get = lambda c, n: {"state": "idle"}
    th.thread_put = lambda *a, **k: None
    th._number_items = lambda sk, items: ([], 0)
    th.session_state = lambda k: ({}, None)
    th.his_get = lambda sk, idx: ({"n": 2, "id": "e2",
                                   "key": "agent:main:dthread-src"}
                                  if int(idx) == 2 else None)
    th._collect_items = lambda sk: ([{"id": "e1"}, {"id": "e2"}, {"id": "e3"}], True)
    th.fork_thread = lambda *a, **k: calls.append(("whole",))
    th.fork_at_message = lambda sk, mid_: (calls.append(("at", mid_)) or
                                            ({"key": "k-new"}, None))
    th.t_reply = lambda *a, **k: calls.append(("reply",))
    th.fork_at_index_thread("c", 1, "agent:main:dthread-dst",
                            "dthread-src", 2, "m", {})
finally:
    (th.thread_get, th.thread_put, th.session_state, th.his_get,
     th._collect_items, th.fork_thread, th.fork_at_message, th.t_reply,
     th._number_items) = _orig
assert ("at", "e3") in calls and ("whole",) not in calls, calls

# 8) 运行时适配器：默认 openclaw、可解析别名、Hermes 预留明确报错、
#    门面按统一接口转发到选中的适配器（真实网关调用在下面用桩替换）。
import selfask_gateway as gw
import selfask_runtime as rt
import selfask_runtime_openclaw as oc

rt.reset_runtime_cache()
assert rt.available_runtimes() == ("openclaw", "hermes")
assert rt.resolve_runtime_name() == "openclaw"
assert rt.resolve_runtime_name(" open-claw ") == "openclaw"
assert rt.resolve_runtime_name("Hermes") == "hermes"
adapter = rt.get_runtime()
assert isinstance(adapter, oc.OpenClawRuntime)
assert rt.get_runtime() is adapter, "同一进程应复用已初始化的适配器"
for name in gw.INTERFACE:
    assert callable(getattr(adapter, name)), name
saved_history_raw = oc.history_raw
try:
    oc.history_raw = lambda skey, limit=60: [{"id": "probe"}]
    assert gw.history_raw("dthread-probe") == [{"id": "probe"}]
finally:
    oc.history_raw = saved_history_raw
try:
    rt.get_runtime("hermes")
    raise AssertionError("Hermes 适配器尚未实现，初始化应明确报错")
except rt.RuntimeAdapterError as e:
    assert "Hermes" in str(e)
try:
    rt.resolve_runtime_name("不存在")
    raise AssertionError("未知运行时必须报错")
except rt.RuntimeAdapterError as e:
    assert "openclaw" in str(e) and "hermes" in str(e)
rt.reset_runtime_cache()

# 9) 补拉批次必须按时间正序派发：钉钉 list-all 时间倒序，2026-12-24 修
#    同一会话连发两条时「后发的先投递」的 bug。
import selfask_app as _app
_saved_run, _saved_hi, _saved_oid = _app.run, _app.handle_incoming, _app.SELF_OID
_order = []
try:
    _app.SELF_OID = "me"
    _app.run = lambda *a, **k: (0, json.dumps({"result": {"conversationMessagesList": [
        {"conversationId": "cid1", "messages": [
            {"messageId": "m-new", "senderOpenDingTalkId": "me",
             "createTime": "2026-12-24 10:00:03", "text": "aa1 新"},
            {"messageId": "m-b", "senderOpenDingTalkId": "me",
             "createTime": "2026-12-24 10:00:02", "text": "aa1 中"},
            {"messageId": "m-old", "senderOpenDingTalkId": "me",
             "createTime": "2026-12-24 10:00:01", "text": "aa1 旧"},
        ]},
        {"conversationId": "cid2", "messages": [
            {"messageId": "m-c2", "senderOpenDingTalkId": "me",
             "createTime": "2026-12-24 10:00:00", "text": "aa2 更旧"},
        ]},
    ]}}), "")
    _app.handle_incoming = lambda store, groups, mid, conv, content, src: _order.append(mid)
    class _Store:
        set = set()
    assert _app._backfill_once(_Store(), {}, 120) == 4
finally:
    _app.run, _app.handle_incoming, _app.SELF_OID = _saved_run, _saved_hi, _saved_oid
assert _order == ["m-c2", "m-old", "m-b", "m-new"], _order

# 10) 2026-12-28 丢终稿的两处修复：
#     (a) session_state 带 activeRunIds，push 撞上「会话在跑但账本 idle」
#         （后台进程唤醒的续跑）时要补挂 monitor；
#     (b) adopt_active_runs 巡检把这一类活跃 run 也接管下来。
_saved_gw = oc.gw_call
try:
    oc.gw_call = lambda method, params: (
        0, json.dumps({"sessionInfo": {"key": "k", "hasActiveRun": True,
                                       "activeRunIds": ["run1"],
                                       "updatedAt": 123},
                       "messages": []}), "")
    _st, _err = oc.session_state("k")
    assert not _err and _st["active"] and _st["active_runs"] == ["run1"]
finally:
    oc.gw_call = _saved_gw

_orig_adopt = (th.session_rows, th.threads_snapshot, th.thread_put,
               th.thread_key, th.monitor_thread, th.session_state)
_ad_calls = []
try:
    th.session_rows = lambda *a, **k: ([
        {"key": "k-act", "hasActiveRun": True, "activeRunIds": ["r-9"]},
        # 真实 21:01：hasActiveRun=true 但 activeRunIds 缺失，不能瞎接管
        {"key": "k-noid", "hasActiveRun": True},
        {"key": "k-empty", "hasActiveRun": True, "activeRunIds": []},
        {"key": "k-idle", "hasActiveRun": False},
    ], "")
    th.threads_snapshot = lambda: {"c": {
        1: {"n": 1, "key": "k-act", "state": "idle",
            "last_ok": __import__("time").time(), "last_mid": "m1"},
        2: {"n": 2, "key": "k-run", "state": "running",
            "last_ok": __import__("time").time()},
        3: {"n": 3, "key": "k-old", "state": "idle",
            "last_ok": 1, "last_mid": "m3"},
        4: {"n": 4, "key": "k-noid", "state": "idle",
            "last_ok": __import__("time").time(), "last_mid": "m4"},
        5: {"n": 5, "key": "k-empty", "state": "idle",
            "last_ok": __import__("time").time(), "last_mid": "m5"},
    }}
    th.thread_key = lambda c, n: "k-%d" % n
    # activeRunIds 缺失时 adopt 会回查 history；这里给「已空闲」避免真打网关
    th.session_state = lambda k, since_ms=0: ({"active": False,
                                               "texts": []}, None)
    th.thread_put = lambda c, n, **f: _ad_calls.append(("put", n, f)) or f
    th.monitor_thread = lambda *a, **k: _ad_calls.append(("monitor", a, k))
    assert th.adopt_active_runs({}) == 1
finally:
    (th.session_rows, th.threads_snapshot, th.thread_put, th.thread_key,
     th.monitor_thread, th.session_state) = _orig_adopt
_ad_mon = [x for x in _ad_calls if x[0] == "monitor"]
assert len(_ad_mon) == 1 and _ad_mon[0][2].get("run_id") == "r-9", _ad_calls
assert _ad_mon[0][2].get("tag_sfx", "").startswith("-c"), _ad_calls
_ad_put = [x for x in _ad_calls if x[0] == "put"]
assert _ad_put and _ad_put[0][2].get("state") == "running", _ad_calls
assert not any(x[0] == "monitor" and x[1][1] in (4, 5) for x in _ad_calls), _ad_calls

_orig_push = (th.thread_ensure, th.session_state, th.question_pending,
              th.session_send, th.thread_put, th.t_reply, th.monitor_thread,
              th.log)
_p_calls = []
try:
    th.thread_ensure = lambda c, n: (
        {"n": n, "key": "k-x", "state": "idle", "pushes": 3}, False)
    th.session_state = lambda k: ({"active": True, "active_runs": ["r-2"]},
                                  None)
    th.question_pending = lambda k: None
    th.session_send = lambda sk, q, steer=False: ({"run": "x"}, None)
    th.thread_put = lambda c, n, **f: _p_calls.append(("put", n, f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _p_calls.append(
        ("reply", n, tag))
    th.monitor_thread = lambda *a, **k: _p_calls.append(("monitor", a, k))
    th.log = lambda *a, **k: None
    th.push_thread("c", 4, "hello", "m", {})
    __import__("time").sleep(0.2)
finally:
    (th.thread_ensure, th.session_state, th.question_pending, th.session_send,
     th.thread_put, th.t_reply, th.monitor_thread, th.log) = _orig_push
_p_mon = [x for x in _p_calls if x[0] == "monitor"]
assert len(_p_mon) == 1 and _p_mon[0][2].get("run_id") == "r-2", _p_calls
_p_put = [x for x in _p_calls if x[0] == "put"]
assert any(f.get("state") == "running" for _, _, f in _p_put), _p_calls

# 11) 2026-12-28：yield / 后台进程续跑会把活跃 run 换成新 id，monitor 要
#     跟着切，否则终稿被旧 run_id 过滤掉，只剩「跑完了但没拿到正文」。
_orig_mon = (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
             th.question_pending, th.session_state, th.thread_put, th.t_reply,
             th.log)
_seq = [
    {"active": True, "active_runs": ["run-new"],
     "texts": [{"ts": 2, "text": "续跑后的终稿", "run": "run-new"}]},
    {"active": False, "active_runs": [],
     "texts": [{"ts": 2, "text": "续跑后的终稿", "run": "run-new"}]},
]
_mon_calls = []
try:
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m"}
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: (_seq.pop(0) if _seq else
                                              {"active": False, "texts": []},
                                              None)
    th.thread_put = lambda c, n, **f: _mon_calls.append(("put", f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _mon_calls.append(
        ("reply", text, tag))
    th.log = lambda *a, **k: None
    assert th.monitor_thread("c", 4, {}, "k", 0, __import__("time").time(),
                             "m", run_id="run-old", tag_sfx="-x") == "done"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log) = _orig_mon
assert any(f.get("run") == "run-new" for _t, f in _mon_calls if _t == "put"), _mon_calls
_done = [x for x in _mon_calls if x[0] == "reply"]
assert _done and _done[-1][1] == "续跑后的终稿" and _done[-1][2] == "-done-x", _mon_calls

# 12) 2026-12-28 20:28：续跑换了 runId，但 activeRunIds 还挂着旧 id。
#     monitor 必须靠消息的 continuation 标记认出续跑，否则又是 no-text。
_seq = [
    {"active": True, "active_runs": ["dthr-old"],
     "texts": [{"ts": 2, "text": "旧 run 的中间话", "run": "dthr-old"},
               {"ts": 3, "text": "续跑的终稿", "run": "uuid-cont",
                "cont": True}]},
    {"active": False, "active_runs": [],
     "texts": [{"ts": 2, "text": "旧 run 的中间话", "run": "dthr-old"},
               {"ts": 3, "text": "续跑的终稿", "run": "uuid-cont",
                "cont": True}]},
]
_mon_calls = []
try:
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m"}
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: (_seq.pop(0) if _seq else
                                              {"active": False, "texts": []},
                                              None)
    th.thread_put = lambda c, n, **f: _mon_calls.append(("put", f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _mon_calls.append(
        ("reply", text, tag))
    th.log = lambda *a, **k: None
    assert th.monitor_thread("c", 4, {}, "k", 0, __import__("time").time(),
                             "m", run_id="dthr-old") == "done"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log) = _orig_mon
assert any(f.get("run") == "uuid-cont" for _t, f in _mon_calls if _t == "put"), _mon_calls
_done = [x for x in _mon_calls if x[0] == "reply"]
assert _done and _done[-1][1] == "续跑的终稿", _mon_calls

# 13) 2026-12-28 21:04：巡检误接管的续跑 3 分钟没动静，不能拿上一轮的 mid
#     发「3 分钟了还没进执行状态」假警报，应安静收摊。
_seq = []
_mon_calls = []
try:
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m-old"}
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: (
        {"active": False, "active_runs": [], "texts": []}, None)
    th.thread_put = lambda c, n, **f: _mon_calls.append(("put", f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _mon_calls.append(
        ("reply", text, tag))
    th.log = lambda *a, **k: None
    assert th.monitor_thread("c", 4, {}, "k", 0,
                             __import__("time").time() - 200, "m-old",
                             run_id="r-9", tag_sfx="-c123456") == "idle"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log) = _orig_mon
assert not [x for x in _mon_calls if x[0] == "reply"], _mon_calls

# 14) 2026-12-28 21:23：窗口里还留着上一轮的续跑正文（带 cont、ts 更早），
#     不能把 run 切回去来回抖；只能认比当前 run 更新的续跑。
_mon_calls = []
_seq = [
    {"active": True, "active_runs": ["dthr-cur"],
     "texts": [{"ts": 50, "text": "本轮终稿", "run": "dthr-cur"},
               {"ts": 10, "text": "上一轮的终稿", "run": "dthr-prev",
                "cont": True}]},
    {"active": False, "active_runs": [],
     "texts": [{"ts": 50, "text": "本轮终稿", "run": "dthr-cur"},
               {"ts": 10, "text": "上一轮的终稿", "run": "dthr-prev",
                "cont": True}]},
]
try:
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m"}
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: (_seq.pop(0) if _seq else
                                              {"active": False, "texts": []},
                                              None)
    th.thread_put = lambda c, n, **f: _mon_calls.append(("put", f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _mon_calls.append(
        ("reply", text, tag))
    th.log = lambda *a, **k: None
    assert th.monitor_thread("c", 4, {}, "k", 0, __import__("time").time(),
                             "m", run_id="dthr-cur") == "done"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log) = _orig_mon
_done = [x for x in _mon_calls if x[0] == "reply"]
assert _done and _done[-1][1] == "本轮终稿", _mon_calls

# 15) 2026-12-28：线程表里的短 key（dthread-xxx）要能匹配 question.list
#     返回的完整 key（agent:main:dthread-xxx），否则 aa2 卡在提问上转发不出去。
_saved_gwq = oc.gw_call
try:
    oc.gw_call = lambda m, p, **k: (0, json.dumps({"questions": [{
        "id": "ask_1", "sessionKey": "agent:main:dthread-x",
        "status": "pending", "expiresAtMs": 9999999999999}]}), "")
    _q = oc.question_pending("dthread-x")
    assert _q and _q.get("id") == "ask_1", _q
    assert oc.question_pending("agent:main:dthread-x") == _q
    assert oc.question_pending("dthread-other") is None
finally:
    oc.gw_call = _saved_gwq

# 16) 2026-12-28 23:27：对外展示的绝对时间统一为「月-日 时:分」，
#     例如 /his 清单里的「（12-28 16:05）」。
import time as _time
from selfask_util import _hhmm
assert _hhmm(_time.mktime((2026, 12, 28, 16, 5, 0, 0, 0, -1))) == "12-28 16:05"

# 18) 2026-12-29 19:08（aa4 没回）：sessions_yield 后空档里 hasActiveRun 短暂
#     false，monitor 把「带 toolCall 的中途话」当终稿提前收尾；之后 10 次
#     续跑（含 19:29 真终稿）没人盯。修复后：中途话不算终稿，且 pending_cont
#     （最后一步是 sessions_yield、其后无纯文本）时不能 done，要继续等续跑。
_orig_mon = (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
             th.question_pending, th.session_state, th.thread_put, th.t_reply,
             th.log)
_seq = [
    {"active": False, "active_runs": [],
     "texts": [{"ts": 1, "text": "中途话：先建库并初始化 auth。",
                "run": "dthr-a", "final": False}],
     "pending_cont": True},
    {"active": True, "active_runs": ["uuid-b"],
     "texts": [{"ts": 1, "text": "中途话：先建库并初始化 auth。",
                "run": "dthr-a", "final": False},
               {"ts": 2, "text": "续跑后的中途话", "run": "uuid-b",
                "cont": True, "final": True}],
     "pending_cont": True},
    {"active": False, "active_runs": [],
     "texts": [{"ts": 1, "text": "中途话：先建库并初始化 auth。",
                "run": "dthr-a", "final": False},
               {"ts": 2, "text": "续跑后的中途话", "run": "uuid-b",
                "cont": True, "final": False},
               {"ts": 3, "text": "真终稿：部分可行，有硬限制。",
                "run": "uuid-b", "cont": True, "final": True}],
     "pending_cont": False},
]
_mon_calls = []
try:
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m"}
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: (_seq.pop(0) if _seq else
                                              {"active": False, "texts": []},
                                              None)
    th.thread_put = lambda c, n, **f: _mon_calls.append(("put", f)) or f
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _mon_calls.append(
        ("reply", text, tag))
    th.log = lambda *a, **k: None
    assert th.monitor_thread("c", 4, {}, "k", 0, __import__("time").time(),
                             "m", run_id="dthr-a") == "done"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log) = _orig_mon
_done = [x for x in _mon_calls if x[0] == "reply"]
assert len(_done) == 1 and _done[0][1] == "真终稿：部分可行，有硬限制。", _mon_calls
assert any(f.get("run") == "uuid-b" for _t, f in _mon_calls if _t == "put"), _mon_calls

# 17) 2026-12-29 20:02：同一轮连续两次 ask_user，mid 不变。问题转发 tag 必须
#     带问题 id 尾段，否则第二个问题撞 -question 幂等键被钉钉吞掉。
_t1 = th._question_tag({"id": "ask_aaaaaaaaaaaa1111"}, "-x")
_t2 = th._question_tag({"id": "ask_bbbbbbbbbbbb2222"}, "-x")
assert _t1 != _t2 and "1111" in _t1 and "2222" in _t2, (_t1, _t2)

# 19) 2026-12-29：每 5 分钟一次的进度回执，同一轮里 tag 必须各不相同，
#     否则会撞 mid+tag 的幂等键，钉钉只收第一条。
_a = th._progress_tag(305, "-crun")
_b = th._progress_tag(605, "-crun")
assert _a != _b and _a == "-progress-1-crun" and _b == "-progress-2-crun", (_a, _b)

print("PASS: routing, import surface, threads.json merge-on-first-write, "
      "latest_thread, question-forward + plain answers, absolute numbering, "
      "runtime adapter selection")

# 20) 2026-12-29 20:12（aa4 又报「没拿到正文输出」）：技能回执这类运行时注入
#     是 role=assistant 但没有 runId，且只有文本。它把 pending_cont 清成 False，
#     monitor 就立刻以 -done-empty 收尾（真终稿 20:24 才出来，没人转了）。
#     session_state 必须跳过无 runId 的助手消息（会话里有过带 runId 的才行）。
_saved_gw = oc.gw_call
try:
    oc.gw_call = lambda method, params: (0, json.dumps({
        "sessionInfo": {"key": "k", "hasActiveRun": False,
                        "activeRunIds": [], "updatedAt": 200},
        "messages": [
            {"role": "assistant", "timestamp": 100,
             "__openclaw": {"runId": "r-1"},
             "content": [{"type": "text", "text": "先看 OB 资源。"},
                         {"type": "toolCall", "name": "sessions_yield"}]},
            {"role": "assistant", "timestamp": 150,
             "content": [{"type": "text",
                          "text": "Learned: updated foo"}]},
            {"role": "assistant", "timestamp": 200,
             "content": "Learned: updated bar"},
        ]}), "")
    _st, _err = oc.session_state("k")
    assert not _err, _err
    assert _st["pending_cont"] is True, _st
    assert all(t["text"].find("Learned") < 0 for t in _st["texts"]), _st
    assert _st["last"] == "先看 OB 资源。", _st
    # 老历史（一条 runId 都没有）仍要能用
    oc.gw_call = lambda method, params: (0, json.dumps({
        "sessionInfo": {"key": "k", "hasActiveRun": False,
                        "activeRunIds": [], "updatedAt": 300},
        "messages": [{"role": "assistant", "timestamp": 250,
                      "content": "老格式的终稿"}]}), "")
    _st, _err = oc.session_state("k")
    assert _err is None and _st["last"] == "老格式的终稿", _st
finally:
    oc.gw_call = _saved_gw

# 21) 2026-12-30 12:44（aa4 又丢终稿）：push 撞上 sessions_yield 的空档（sessionInfo
#     短暂 hasActiveRun=false）又起了一只 monitor，两只互抢 runId、各发一条
#     -done-empty。修复：monitor_thread 同线程互斥；push_thread 见已有 monitor
#     在盯就按「忙」处理，不另开一轮。
_orig_mon = (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
             th.thread_ensure, th.thread_put, th.question_pending,
             th.session_state, th.session_send, th.t_reply, th.log)
_calls = []
try:
    th.log = lambda *a, **k: None
    # 21a：同名线程已注册 monitor 时，再起直接跳过
    th._MONITORS.add(("c", 4))
    assert th.monitor_thread("c", 4, {}, "k", 0, 0, "m") == "dup"
    th._MONITORS.discard(("c", 4))
    # 21b：push 撞空档但 monitor 还在 → 按忙处理，不 spawn 新 monitor
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m",
                                  "key": "k"}
    th.thread_ensure = lambda c, n: ({"key": "k", "state": "running"}, False)
    th.thread_put = lambda c, n, **f: (_calls.append(("put", f)), f)[1]
    th.question_pending = lambda k: None
    th.session_state = lambda k, since_ms=0: ({"active": False,
                                               "last_ts": 5}, None)
    th.session_send = lambda skey, q, steer=False: ({"run": "r"}, None)
    th.t_reply = lambda n, conv, mid, text, groups, tag="": _calls.append(
        ("reply", tag))
    _real_mon = th.monitor_thread
    th.monitor_thread = lambda *a, **k: _calls.append(("spawn", a))
    th._MONITORS.add(("c", 4))
    th.push_thread("c", 4, "补一句", "m2", {})
    assert not [x for x in _calls if x[0] == "spawn"], _calls
    assert [x[1] for x in _calls if x[0] == "reply"] == ["-push"], _calls
finally:
    th._MONITORS.discard(("c", 4))
    th.monitor_thread = _real_mon
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get, th.thread_ensure,
     th.thread_put, th.question_pending, th.session_state, th.session_send,
     th.t_reply, th.log) = _orig_mon

# 22) 2026-12-30 13:36：yield 后等续跑原来是 900s 上限，后台建库跑了 17 分钟
#     （13:21→13:38）就被判「跑完了但没拿到正文」。现在用 WAIT_CONT_MAX（2400s）。
#     用假时钟跑：过 900s 仍在等（不 done），过了 3000s 才有终稿。
import selfask_config as _cfg
assert _cfg.WAIT_CONT_MAX >= 1800, _cfg.WAIT_CONT_MAX
_orig_mon = (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
             th.question_pending, th.session_state, th.thread_put, th.t_reply,
             th.log, th.time)
_t = {"t": 1000000.0}
class _FT:
    @staticmethod
    def time():
        return _t["t"]
    @staticmethod
    def sleep(s):
        _t["t"] += 300
    strftime = __import__("time").strftime
    localtime = __import__("time").localtime
_done_at = {}
try:
    th.time = _FT
    th.POLL_INTERVAL = 0
    th.check_live_health = lambda: None
    th.thread_get = lambda c, n: {"state": "running", "last_mid": "m"}
    th.question_pending = lambda k: None
    th.thread_put = lambda c, n, **f: f
    th.log = lambda *a, **k: None

    def _st(k, since_ms=0):
        base = [{"ts": 10, "text": "中途话", "run": "r-a", "final": False}]
        if _t["t"] - 1000000.0 < 2300:
            return {"active": False, "active_runs": [], "texts": base,
                    "pending_cont": True}, None
        return {"active": False, "active_runs": [],
                "texts": base + [{"ts": 11, "text": "迟到的终稿", "run": "r-a",
                                  "cont": True, "final": True}],
                "pending_cont": False}, None

    def _reply(n, conv, mid, text, groups, tag=""):
        _done_at["tag"] = tag
        _done_at["t"] = _t["t"] - 1000000.0

    th.session_state = _st
    th.t_reply = _reply
    assert th.monitor_thread("c", 4, {}, "k", 0, _t["t"], "m",
                             run_id="r-a") == "done"
finally:
    (th.POLL_INTERVAL, th.check_live_health, th.thread_get,
     th.question_pending, th.session_state, th.thread_put, th.t_reply,
     th.log, th.time) = _orig_mon
assert _done_at.get("tag") == "-done", _done_at
assert _done_at.get("t", 0) >= 900, _done_at

# 23) 2026-12-30 16:39：线程 6 的终稿刚发完，巡检又用 history 兜底接管同一个
#     run（activeRunIds 缺失 + hasActiveRun 抖动），6s 后多发一条 done-empty。
#     activeRunIds 缺失时的兜底必须要求「最新正文比上次交付更新」。
_orig_adopt = (th.session_rows, th.threads_snapshot, th.thread_put,
               th.thread_key, th.monitor_thread, th.session_state, th.log)
_ad2 = []
try:
    th.log = lambda *a, **k: None
    th.session_rows = lambda *a, **k: ([
        {"key": "k6", "hasActiveRun": True},   # activeRunIds 缺失
    ], "")
    now = __import__("time").time()
    th.threads_snapshot = lambda: {"c": {6: {
        "n": 6, "key": "k6", "state": "idle", "status": "done",
        "run": "r-old", "last_ok": now - 10, "last_mid": "m6"}}}
    th.thread_key = lambda c, n: "k6"
    th.thread_put = lambda c, n, **f: _ad2.append(("put", f)) or f
    th.monitor_thread = lambda *a, **k: _ad2.append(("monitor", a, k))
    # 最新正文就是已经交付过的 r-old，且 ts 早于 last_ok → 不接管
    th.session_state = lambda k, since_ms=0: ({
        "active": True,
        "texts": [{"ts": int((now - 10) * 1000) - 5000, "text": "终稿",
                   "run": "r-old"}]}, None)
    assert th.adopt_active_runs({}) == 0, _ad2
    assert not [x for x in _ad2 if x[0] == "monitor"], _ad2
    # 真续跑（新 run、正文更新）→ 要接管
    th.session_state = lambda k, since_ms=0: ({
        "active": True,
        "texts": [{"ts": int((now - 10) * 1000) + 5000, "text": "新续跑",
                   "run": "r-new"}]}, None)
    assert th.adopt_active_runs({}) == 1, _ad2
finally:
    (th.session_rows, th.threads_snapshot, th.thread_put, th.thread_key,
     th.monitor_thread, th.session_state, th.log) = _orig_adopt

# 24) 2026-12-30 16:43：用户要求「WS 连着对话，回复了立马转发，别靠轮询」。
#     monitor 现在订阅 sessions.messages.subscribe，chat(final)/session.message
#     事件一到就唤醒；_wait_tick 立刻返回，不用干等 POLL_INTERVAL。
th._DIRTY.clear()
th._on_gateway_event({"event": "chat",
                      "data": {"state": "delta", "sessionKey": "k-wake"}})
assert "k-wake" not in th._DIRTY, th._DIRTY
th._on_gateway_event({"event": "session.message",
                      "data": {"sessionKey": "k-wake"}})
assert "k-wake" in th._DIRTY, th._DIRTY
_orig_poll = th.POLL_INTERVAL
try:
    th.POLL_INTERVAL = 5
    _t0 = __import__("time").time()
    th._wait_tick("k-wake")
    assert __import__("time").time() - _t0 < 1.0, "wake should be immediate"
    assert "k-wake" not in th._DIRTY, th._DIRTY
    th._on_gateway_event({"event": "chat",
                          "data": {"state": "final", "sessionKey": "k-wake"}})
    assert "k-wake" in th._DIRTY, th._DIRTY
    th._DIRTY.discard("k-wake")
finally:
    th.POLL_INTERVAL = _orig_poll

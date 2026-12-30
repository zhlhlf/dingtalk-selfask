#!/usr/bin/env python3
"""OpenClaw 运行时适配器：RPC 调用、会话读写、abort/reset、历史与问题接口。

只跟 OpenClaw 网关打交道；不认识钉钉，也不管理线程表。其他运行时（如 Hermes）
实现同一组函数即可，由 ``selfask_runtime`` 按 SELFASK_RUNTIME 选择。
"""
import base64
import glob
import hashlib
import json
import os
import socket
import struct
import threading
import time

from selfask_config import (OPENCLAW_BIN, SPILL_DIR, ARG_SAFE_BYTES, ENV)
from selfask_util import log, run


## —— 常驻 Gateway WebSocket 客户端（纯标准库，无第三方依赖）——
# 取代「每次 RPC 起一遍 openclaw CLI」：CLI 单次 1.4s，常驻 WS 单次 1-5ms。
# 握手 HTTP Upgrade -> connect.challenge -> connect（token 认证）-> req/res 文本帧。


def _load_gateway():
    state = os.environ.get("OPENCLAW_STATE_DIR") or os.path.expanduser("~/.openclaw")
    cfg = {}
    try:
        with open(os.path.join(state, "openclaw.json"), "r") as f:
            cfg = json.load(f)
    except Exception:
        pass
    gw = cfg.get("gateway") or {}
    port = int(os.environ.get("OPENCLAW_GATEWAY_PORT") or gw.get("port") or 18789)
    auth = gw.get("auth") or {}
    mode = auth.get("mode")
    token = os.environ.get("OPENCLAW_GATEWAY_TOKEN") or ""
    if not token:
        if mode == "password":
            token = auth.get("password") or ""
        else:
            token = auth.get("token") or auth.get("password") or ""
    return port, token


class _Conn:
    """一条 WS 连接上的帧收发（仅支持文本帧、ping/pong、close）。"""

    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()
        self.write_lock = threading.Lock()

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("gateway closed connection")
            self.buf.extend(chunk)
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def send_text(self, text):
        payload = text.encode("utf-8")
        n = len(payload)
        head = bytearray([0x81])
        if n < 126:
            head.append(0x80 | n)
        elif n < 65536:
            head.append(0x80 | 126)
            head.extend(struct.pack(">H", n))
        else:
            head.append(0x80 | 127)
            head.extend(struct.pack(">Q", n))
        mask = os.urandom(4)
        head.extend(mask)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        with self.write_lock:
            self.sock.sendall(bytes(head) + masked)

    def _send_pong(self, payload):
        head = bytearray([0x8A])
        n = len(payload)
        head.append(0x80 | n)
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        with self.write_lock:
            try:
                self.sock.sendall(bytes(head) + mask + masked)
            except OSError:
                pass

    def recv_message(self):
        frags = []
        started = False
        while True:
            b1, b2 = self._read_exact(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack(">H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._read_exact(8))[0]
            mask = self._read_exact(4) if masked else b""
            payload = self._read_exact(length) if length else b""
            if masked:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if opcode == 0x8:  # close
                raise EOFError("gateway sent close")
            if opcode == 0x9:  # ping
                self._send_pong(payload)
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode in (0x1, 0x2):
                frags = [payload]
                started = True
            elif opcode == 0x0 and started:
                frags.append(payload)
            else:
                continue
            if fin:
                raw = b"".join(frags)
                return raw.decode("utf-8", "replace")


def _ws_upgrade(host, port, timeout=10):
    sock = socket.create_connection((host, port), timeout=timeout)
    sock.settimeout(timeout)
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        "GET / HTTP/1.1\r\n"
        "Host: %s:%d\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        "Sec-WebSocket-Key: %s\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n" % (host, port, key)
    )
    sock.sendall(req.encode())
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise EOFError("upgrade closed")
        buf.extend(chunk)
    idx = buf.find(b"\r\n\r\n")
    head = bytes(buf[:idx]).decode("latin-1")
    rest = bytes(buf[idx + 4:])
    if " 101 " not in head.splitlines()[0] + " " and "101" not in head.splitlines()[0]:
        sock.close()
        raise RuntimeError("websocket upgrade rejected: %s" % head.splitlines()[0])
    conn = _Conn(sock)
    conn.buf.extend(rest)
    return conn


def _connect_frame(token):
    params = {
        "minProtocol": 4,
        "maxProtocol": 4,
        "client": {"id": "cli", "version": "1.0.0",
                   "platform": "linux", "mode": "cli"},
        "role": "operator",
        "scopes": ["operator.read", "operator.write", "operator.admin"],
        "caps": [], "commands": [], "permissions": {},
        "locale": "zh-CN", "userAgent": "selfask-ws/1.0.0",
    }
    if token:
        params["auth"] = {"token": token}
    return json.dumps({"type": "req", "id": "connect-1",
                       "method": "connect", "params": params},
                      ensure_ascii=False)


class GatewayWS:
    def __init__(self):
        self._conn = None
        self._conn_lock = threading.Lock()
        self._pending = {}
        self._pending_lock = threading.Lock()
        self._seq = 0
        self._reader = None
        self._generation = 0
        # 事件回调：网关推来的 `type=event` 帧不再丢掉（sessions.messages.subscribe
        # 之后 chat / session.message 是实时推的，线程一轮跑完能立刻转发，不用等轮询）。
        self._listeners = []
        self._listeners_lock = threading.Lock()
        # 已订阅的会话（sessions.messages.subscribe）：重连后要重新订阅，
        # 否则断线一次就只剩 3s 轮询兜底了。
        self._subs = set()
        self._subs_lock = threading.Lock()

    def add_listener(self, fn):
        with self._listeners_lock:
            if fn not in self._listeners:
                self._listeners.append(fn)

    def _fail_pending(self, msg):
        with self._pending_lock:
            items = list(self._pending.items())
            self._pending.clear()
        for _rid, (ev, box) in items:
            box["res"] = {"ok": False,
                          "error": {"code": "UNAVAILABLE", "message": msg}}
            ev.set()

    def _resubscribe_all(self):
        with self._subs_lock:
            keys = list(self._subs)
        for k in keys:
            try:
                self.call("sessions.messages.subscribe", {"key": k},
                          timeout=15)
            except Exception:
                pass

    def subscribe(self, key):
        with self._subs_lock:
            self._subs.add(key)
        return self.call("sessions.messages.subscribe", {"key": key},
                         timeout=15)

    def _drop_conn(self, conn):
        try:
            conn.sock.close()
        except OSError:
            pass
        if self._conn is conn:
            self._conn = None

    def _reader_loop(self, conn):
        try:
            while True:
                line = conn.recv_message()
                if not line:
                    continue
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                if d.get("type") == "event":
                    with self._listeners_lock:
                        fns = list(self._listeners)
                    for fn in fns:
                        try:
                            fn(d)
                        except Exception:
                            pass
                    continue
                if d.get("type") != "res":
                    continue
                rid = d.get("id")
                with self._pending_lock:
                    item = self._pending.pop(rid, None)
                if item:
                    ev, box = item
                    box["res"] = d
                    ev.set()
        except Exception as e:
            self._fail_pending("gateway ws closed: %s" % e)
        finally:
            self._drop_conn(conn)

    def _ensure(self):
        with self._conn_lock:
            if self._conn is not None:
                return self._conn
            port, token = _load_gateway()
            conn = _ws_upgrade("127.0.0.1", port, timeout=10)
            # 等 connect.challenge（老网关可能不发，最多等 3s）
            deadline = time.time() + 3
            while time.time() < deadline:
                try:
                    conn.sock.settimeout(max(0.1, deadline - time.time()))
                    line = conn.recv_message()
                except (socket.timeout, TimeoutError):
                    break
                except Exception:
                    self._drop_conn(conn)
                    raise
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                if d.get("type") == "event" and d.get("event") == "connect.challenge":
                    break
            conn.sock.settimeout(10)
            conn.send_text(_connect_frame(token))
            while True:
                line = conn.recv_message()
                try:
                    d = json.loads(line)
                except Exception:
                    continue
                if d.get("type") == "res" and d.get("id") == "connect-1":
                    if not d.get("ok"):
                        err = d.get("error") or {}
                        self._drop_conn(conn)
                        raise RuntimeError("gateway connect rejected: %s"
                                           % (err.get("message") or err))
                    break
            conn.sock.settimeout(None)
            self._conn = conn
            self._generation += 1
            self._reader = threading.Thread(target=self._reader_loop,
                                            args=(conn,), daemon=True)
            self._reader.start()
            if self._subs:
                threading.Thread(target=self._resubscribe_all,
                                 daemon=True).start()
            return conn

    def call(self, method, params, timeout=45):
        """返回 (rc, out, err)；连接失败返回 None（调用方退回 CLI）。"""
        try:
            conn = self._ensure()
        except Exception:
            return None
        ev = threading.Event()
        box = {}
        with self._pending_lock:
            self._seq += 1
            rid = "s%d" % self._seq
            self._pending[rid] = (ev, box)
        try:
            conn.send_text(json.dumps({"type": "req", "id": rid,
                                       "method": method,
                                       "params": params or {}},
                                      ensure_ascii=False))
        except Exception:
            with self._pending_lock:
                self._pending.pop(rid, None)
            self._drop_conn(conn)
            return None
        if not ev.wait(timeout):
            with self._pending_lock:
                self._pending.pop(rid, None)
            return None
        res = box.get("res") or {"ok": False,
                                 "error": {"message": "no response"}}
        if res.get("ok"):
            return 0, json.dumps(res.get("payload"), ensure_ascii=False), ""
        err = res.get("error") or {}
        msg = str(err.get("message") or "")
        if "ws closed" in msg or msg == "no response":
            return None
        return 1, json.dumps({"error": err}, ensure_ascii=False), ""


GATEWAY = GatewayWS()


def add_event_listener(fn):
    """注册网关事件回调（fn 收到整个 event 帧 dict）。"""
    GATEWAY.add_listener(fn)


def subscribe_session(skey):
    """订阅一个会话的实时消息事件（chat / session.message 由网关推送）。"""
    return GATEWAY.subscribe(skey)


def gw_call(method, params, timeout=45):
    """调一次 Gateway RPC。返回 (rc, stdout, stderr)。

    优先走本文件内的常驻 WebSocket（GATEWAY，单次 1-5ms）；连不上或桥
    异常时退回 `openclaw gateway call` CLI（每次起 Node 约 1.4s）。
    """
    res = GATEWAY.call(method, params, timeout=timeout)
    if res is not None:
        return res
    return run([OPENCLAW_BIN, "gateway", "call", method,
                "--params", json.dumps(params, ensure_ascii=False),
                "--json", "--timeout", str(int(timeout * 1000))],
               timeout=timeout + 30)


def _ok_blob(out):
    return '"ok": true' in (out or "").lower().replace('"ok":true', '"ok": true')


_CERT_WARN = "Warning: Ignoring extra certs"


def _clean_err(text):
    """去掉 libcurl 的证书告警，只留下能指向真实故障的行。

    网关重启/证书目录轮换时，stderr 第一行固定是
    `Warning: Ignoring extra certs from ... load failed: ...`。以前直接截
    err[-200:]，这行会把真正的 `gateway unreachable` 顶掉，看起来像证书问题。
    """
    lines = [ln for ln in (text or "").splitlines()
             if not ln.strip().startswith(_CERT_WARN)]
    return "\n".join(lines).strip()


def gw_health(timeout=15):
    """探一次网关健康（`gateway call health`），给周期自检用。

    返回 (ok, reason)。reason 已清掉证书告警噪声。
    """
    rc, out, err = gw_call("health", {}, timeout=timeout)
    if rc == 0 and _ok_blob(out):
        return True, ""
    detail = _clean_err(err) or _clean_err(out) or ("rc=%s" % rc)
    return False, detail[-300:]


_EGRESS_GLOB = "/root/.openclaw/secret-egress-proxy/gateway-*/trust-bundle.pem"
_CA_KEYS = ("CURL_CA_BUNDLE", "SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS",
            "REQUESTS_CA_BUNDLE", "GIT_SSL_CAINFO")


def refresh_egress_env():
    """把子进程环境里的 CA 路径指向当前最新的一份 trust bundle。

    网关重启会重建 secret-egress-proxy/gateway-XXXX，常驻进程启动时的那份会被
    删掉。这里重新 glob 最新目录；返回是否真的改过（日志用）。
    只改 ENV（子进程环境），不动 os.environ，避免影响进程自身。
    """
    try:
        cands = glob.glob(_EGRESS_GLOB)
        if not cands:
            return False
        newest = max(cands, key=os.path.getmtime)
    except OSError:
        return False
    changed = False
    for key in _CA_KEYS:
        if ENV.get(key) != newest:
            ENV[key] = newest
            changed = True
    if changed:
        log("gateway: refreshed CA bundle -> %s" % newest)
    return changed


def _msg_text(m):
    """取一条消息的正文（content 可能是 block 列表，也可能是字符串）。"""
    cont = m.get("content")
    if isinstance(cont, list):
        return "\n".join(b.get("text") or "" for b in cont
                         if isinstance(b, dict) and b.get("type") == "text").strip()
    return (cont or "").strip() if isinstance(cont, str) else ""


def session_state(skey, since_ms=0):
    """读一个线程会话的现状：是否在跑 + 上次助手正文 + 最后消息时间。

    chat.send 起的 run 不进 `openclaw tasks`，所以状态只能从会话上读：
    `sessionInfo.hasActiveRun` 是权威的「有没有在跑」。

    额外返回本轮以来的全部助手正文（texts）与工具调用名（tools），
    这两个是「中途回答」和「进度汇报」的依据，不然只能在收尾时看到终稿。
    """
    rc, out, err = gw_call("chat.history", {"sessionKey": skey, "limit": 40})
    if rc != 0:
        return None, ((_clean_err(err) or _clean_err(out)) or "rc=%s" % rc)[-200:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "history json fail %r" % e
    si = d.get("sessionInfo") or {}
    last, last_ts = "", 0
    texts, tools = [], []
    last_yield_ts, last_final_ts = 0, 0
    msgs = d.get("messages") or []
    # 运行时注入的提示（如「💾 Learned: updated …」技能回执）也是 role=assistant，
    # 但没有 runId、不属于任何一轮。2026-12-29 20:12 实测：这条注入被当成纯文本
    # 终稿，把 pending_cont 清掉，monitor 立刻报「没拿到正文输出」收尾，20:24 的
    # 真终稿就没人转了。会话里只要出现过带 runId 的消息，就跳过无 runId 的。
    has_run = any(((m.get("__openclaw") or {}).get("runId"))
                  for m in msgs if (m.get("role") or "") == "assistant")
    for m in msgs:
        ts = int(m.get("timestamp") or 0)
        if ts > last_ts:
            last_ts = ts
        if (m.get("role") or "") != "assistant":
            continue
        # 每条助手消息都带起它的 runId。只用时间戳划「本轮」会把同会话里
        # 别的 run（比如斜杠命令）的输出算进来，实测 /status 的回显被上一轮
        # 任务的 monitor 当成终稿又发了一遍。
        meta = m.get("__openclaw") or {}
        run = meta.get("runId") or ""
        if has_run and not run:
            continue
        # 续跑（sessions_yield / 后台进程退出唤醒）会换一个新 runId，但这条
        # 消息带 continuation 标记。monitor 靠它认出新旧同属一轮（2026-12-28
        # 20:28 实测：活跃 run 账本没换，终稿被旧 runId 滤掉）。
        cont = bool(meta.get("continuation"))
        cont = m.get("content")
        # 终稿 = 只有文本、没带 toolCall 的助手消息；带 toolCall 的只是中途话。
        # 2026-12-29 19:08 实测：sessions_yield 后空档里 hasActiveRun 短暂为
        # false，monitor 把中途话当终稿提前收尾，后面 10 次续跑（含真终稿）
        # 全丢了。所以这里要能区分「中途话」和「终稿」。
        had_call, has_yield = False, False
        if isinstance(cont, list):
            txt = "\n".join(b.get("text") or "" for b in cont
                            if isinstance(b, dict) and b.get("type") == "text").strip()
            for b in cont:
                if isinstance(b, dict) and b.get("type") == "toolCall":
                    had_call = True
                    name = str(b.get("name") or b.get("toolName") or "?")
                    if name == "sessions_yield":
                        has_yield = True
                    if ts >= since_ms:
                        tools.append({"name": name, "run": run})
        else:
            txt = (cont or "").strip()
        if has_yield:
            last_yield_ts = ts
        if txt and not had_call:
            last_final_ts = ts
        if ts < since_ms:
            continue
        if txt and txt != "NO_REPLY":
            texts.append({"ts": ts, "text": txt, "run": run, "cont": cont,
                          "final": bool(not had_call)})
            last = txt
    return {"active": bool(si.get("hasActiveRun")),
            # 当前活跃 run 的 id 列表：push 撞上「没 monitor 的活跃会话」时
            # 要用它锁定这一轮是谁的输出（2026-12-28 丢回复修复）。
            "active_runs": list(si.get("activeRunIds") or []),
            "exists": bool(si.get("key")),
            "last": last, "last_ts": last_ts,
            "texts": texts[-8:], "tools": tools[-40:],
            # 最后一步是 sessions_yield、且其后还没有纯文本终稿：这轮在等
            # 后台进程退出唤醒续跑，不能当成跑完了。
            "pending_cont": bool(last_yield_ts > last_final_ts),
            "updated": int(si.get("updatedAt") or 0)}, None


def _spill(message):
    """超长正文写到磁盘，返回替换用的短消息。写不进去就返回 None。"""
    try:
        os.makedirs(SPILL_DIR, exist_ok=True)
        name = "task-%d-%s.txt" % (int(time.time()),
                                   hashlib.sha1(message.encode()).hexdigest()[:8])
        path = os.path.join(SPILL_DIR, name)
        with open(path, "w") as f:
            f.write(message)
        return ("正文太长（%d 字节），命令行参数装不下，已原样落盘到：\n%s\n"
                "请直接读这个文件，把它当成本次任务的正文来处理。"
                % (len(message.encode("utf-8")), path))
    except OSError as e:
        log("spill fail %r" % e)
        return None


def session_send(skey, message, steer=False, idem=None):
    """往线程会话投一条消息。

    steer=True 用 queueMode=steer：agent 正在跑时，这条会在下一次模型调用前
    注入当前 run（未开始的工具调用会被跳过并给合成结果），这正是「下一轮工具
    调用时一起带上」。会话空闲时 steer 退化成开新轮。
    """
    if len(message.encode("utf-8")) > ARG_SAFE_BYTES:
        short = _spill(message)
        if not short:
            return None, "正文过长且落盘失败（单条上限 %d 字节）" % ARG_SAFE_BYTES
        log("send spill %d bytes -> file" % len(message.encode("utf-8")))
        message = short
    params = {"sessionKey": skey, "message": message,
              "idempotencyKey": idem or ("dthr-" + hashlib.sha1(
                  (skey + "|" + message + "|" + str(time.time())).encode()
              ).hexdigest()[:24])}
    if steer:
        params["queueMode"] = "steer"
    rc, out, err = gw_call("chat.send", params, timeout=30)
    # 线程会话被归档（Control UI 手动归档或清理策略）后，chat.send 会直接
    # 报 `Session "..." is archived. Restore it before starting new work.`。
    # 恢复后重试一次，用户不用自己回 Control UI 点「恢复」。
    if rc != 0 and _archived_hit((out or "") + (err or "")):
        rok, rerr = session_restore(skey)
        if rok:
            log("send key=%s retry after restore" % skey[-12:])
            rc, out, err = gw_call("chat.send", params, timeout=30)
        else:
            return None, ("会话已归档，恢复失败：%s" % rerr)[-300:]
    if rc != 0:
        # 网关的业务错误在 stdout 的 JSON 里；stderr 往往只有 Node 的
        # NODE_EXTRA_CA_CERTS 警告。优先把 stdout 的 error.message 报出来。
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        return None, (detail or err or "")[-300:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "chat.send json fail %r" % e
    if d.get("ok") is False or d.get("error"):
        return None, json.dumps(d.get("error"), ensure_ascii=False)[:300]
    return {"run": d.get("runId") or "", "status": d.get("status") or ""}, None


def stop_run(skey, clear_queued=True):
    """停掉一个正在跑的 run，返回 (ok, method, detail)。

    method：
      "none"  —— 查下来没有活跃 run，什么都没做
      "abort" —— `sessions.abort` 真停下了，**上下文保留**
      "reset" —— 被拒（非 owner），兜底 `sessions.reset` 停下，**上下文清空**

    为什么本地调 `sessions.abort` 能成、把 `/stop` 交给网关的斜杠层却不行：
    网关的 `/stop` 用的是「发起 chat.send 那条连接」当 owner，而本守护每次
    都是新的 `gateway call` 短连接，owner 对不上 → 恒定 unauthorized
    （2026-10-29 用户 19:27 实测就是这个）。而 CLI 在 loopback + 本机 token
    下对 abort 类方法会请求 `operator.admin` 作用域，admin 直接跳过 owner
    校验（`canRequesterAbortChatRun` 里 `if (requester.isAdmin) return true`）
    ——所以同一台机器上直接发 RPC 反而停得下来。

    `clearQueued` 与网关 `/stop` 的行为对齐：key-only 的中断会连带丢掉这个
    会话排队的补话，否则刚停下又会被队列里的一条重新拉起。
    """
    st, err = session_state(skey)
    if st is not None and not st.get("active"):
        return True, "none", ""
    params = {"key": skey}
    if clear_queued:
        params["clearQueued"] = True
    rc, out, err2 = gw_call("sessions.abort", params, timeout=45)
    blob = (out or "") + (err2 or "")
    if rc == 0 and _ok_blob(out):
        log("abort key=%s via sessions.abort" % skey[-12:])
        return True, "abort", ""
    if "unauthorized" not in blob.lower():
        log("abort key=%s rc=%s %s" % (skey[-12:], rc, blob[-160:]))
        return False, "abort", (err2 or out or "")[:200]
    log("abort key=%s 授权被拒（非 owner），改用 reset 停 run" % skey[-12:])
    rc2, out2, err3 = gw_call("sessions.reset", {"key": skey}, timeout=60)
    ok = rc2 == 0 and _ok_blob(out2)
    if not ok and _archived_hit((out2 or "") + (err3 or "")):
        if session_restore(skey)[0]:
            rc2, out2, err3 = gw_call("sessions.reset", {"key": skey}, timeout=60)
            ok = rc2 == 0 and _ok_blob(out2)
    log("abort key=%s reset rc=%s ok=%s" % (skey[-12:], rc2, ok))
    if not ok:
        return False, "reset", (err3 or out2 or "")[:200]
    return True, "reset", ""


def session_abort(skey):
    """中断一个正在跑的 run，返回 True/False（真停下来了没有）。

    监控线程超时中断用；细节（真中断 / 走了重置）交给 `stop_run`。
    """
    ok, _method, _detail = stop_run(skey)
    return ok


def session_reset(skey):
    """直接走 sessions.reset（reset 家族命令用，返回 (ok, err)。

    已归档的会话会被网关直接拒绝（`Session "..." is archived. Restore it
    before starting new work.`），重置前先恢复一次再重试。
    """
    rc, out, err = gw_call("sessions.reset", {"key": skey}, timeout=60)
    ok = rc == 0 and _ok_blob(out)
    if not ok:
        if _archived_hit((out or "") + (err or "")):
            rok, rerr = session_restore(skey)
            if not rok:
                return False, ("会话已归档，恢复失败：%s" % rerr)[:300]
            rc, out, err = gw_call("sessions.reset", {"key": skey}, timeout=60)
            ok = rc == 0 and _ok_blob(out)
            if ok:
                log("session reset key=%s after restore" % skey[-12:])
                return True, ""
        return False, (err or out or "")[:300]
    return True, ""


_ARCHIVED_MARK = "is archived"


def _archived_hit(text):
    return _ARCHIVED_MARK in (text or "").lower()


def session_restore(skey):
    """把一个已归档的会话恢复出来，返回 (ok, err)。

    归档是网关的正常状态（Control UI 手动归档、清理策略都会做）。归档后
    不仅 `sessions.reset` 被拒，`chat.send` 也直接报 `Session "..." is
    archived. Restore it before starting new work.`。

    恢复走 `sessions.patch { archived: false }`，必须带 describe 拿到的当前
    `sessionId` 作为 `expectedSessionId`（网关用它防并发覆盖）。
    """
    sid = ""
    rc, out, err = gw_call("sessions.describe", {"key": skey}, timeout=30)
    if rc == 0:
        try:
            d = json.loads(out)
            s = d.get("session") or {}
            sid = s.get("sessionId") or ""
            if not s.get("archived"):
                return True, ""
        except Exception:
            pass
    params = {"key": skey, "archived": False}
    if sid:
        params["expectedSessionId"] = sid
    rc, out, err = gw_call("sessions.patch", params, timeout=30)
    if rc == 0:
        try:
            d = json.loads(out)
            if d.get("ok") is False or d.get("error"):
                raise ValueError((d.get("error") or {}).get("message") or "patch failed")
            log("session restore key=%s" % skey[-12:])
            return True, ""
        except Exception as e:
            return False, ("恢复归档会话失败：%s" % e)[:300]
    detail = (out or "").strip()
    try:
        d = json.loads(detail)
        msg = ((d.get("error") or {}).get("message") or "").strip()
        if msg:
            detail = msg
    except Exception:
        pass
    return False, (detail or err or "")[-300:]


def _agent_of(skey):
    """从 `agent:<id>:...` 里取 agentId；取不到就返回空串。"""
    parts = (skey or "").split(":")
    if len(parts) >= 3 and parts[0] == "agent" and parts[1]:
        return parts[1]
    return ""


def session_recreate(skey):
    """把线程会话整个换成一个全新的（`aaN /new` 用）。

    用户口径（2026-11-07）：「原来的会话没有了就直接新建一个，不管旧的」。
    旧会话可能已归档、丢失或带一堆历史，`sessions.reset` 在归档态还会被拒。
    这里先 `sessions.delete`（网关会把旧 transcript 压成归档文件），再用**同一个
    key** `sessions.create`，线程绑定因此不变，push/monitor 不用改指向。

    返回 (ok, err)。
    """
    rc, out, err = gw_call("sessions.delete", {"key": skey}, timeout=60)
    if rc != 0:
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        log("session delete key=%s rc=%s %s" % (skey[-12:], rc, (detail or err)[-160:]))
        return False, ("删除旧会话失败：%s" % ((detail or err or "")[-300:]))
    return session_create(skey)


def session_create(skey):
    """用指定 key 新建一个空会话，返回 (ok, err)。"""
    params = {"key": skey}
    aid = _agent_of(skey)
    if aid:
        params["agentId"] = aid
    rc, out, err = gw_call("sessions.create", params, timeout=60)
    if rc != 0:
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        return False, ("新建会话失败：%s" % ((detail or err or "")[-300:]))
    try:
        d = json.loads(out)
    except Exception as e:
        return False, "sessions.create json fail %r" % e
    if d.get("ok") is False or d.get("error"):
        return False, json.dumps(d.get("error"), ensure_ascii=False)[:300]
    log("session create key=%s sid=%s" % (skey[-12:], d.get("sessionId") or ""))
    return True, ""


def session_new(skey):
    """`aaN /new` 的唯一入口：会话存在就清空上下文，不存在就直接新建。

    用户口径（2026-11-07）：优先「清空」，别动不动删会话；只有 reset 走不通
    （归档恢复失败、会话损坏等）才退回「删旧 + 同 key 新建」。
    返回 (ok, err, how)，how 为 `reset` / `created` / `recreated`。
    """
    exists = False
    rc, out, err = gw_call("sessions.describe", {"key": skey}, timeout=30)
    if rc == 0:
        try:
            exists = bool((json.loads(out) or {}).get("session"))
        except Exception:
            pass
    if not exists:
        ok, cerr = session_create(skey)
        return (ok, cerr, "created" if ok else "")
    ok, rerr = session_reset(skey)   # 内部已处理归档：先恢复再 reset
    if ok:
        return True, "", "reset"
    log("session new key=%s reset failed, recreate: %s" % (skey[-12:], rerr[-160:]))
    ok2, cerr = session_recreate(skey)
    if ok2:
        return True, "", "recreated"
    return False, (rerr or cerr)[-300:], ""


def fork_at_message(source_skey, entry_id):
    """从一条**用户消息**处切出「这条之前」的前缀，建成一个新会话。

    走 `sessions.fork { sessionKey, entryId }`。网关要求 entryId 是活跃分支上
    的 user 消息，否则回 missing-entry / off-active-path / not-user-message。
    新会话 key 由网关生成（不能指定），所以调用方要把线程改指到它。
    返回里的 `editorText` 是被切掉那条消息的原文，回给用户改完再发。
    """
    rc, out, err = gw_call("sessions.fork",
                           {"sessionKey": source_skey, "entryId": entry_id},
                           timeout=90)
    if rc != 0:
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        return None, (detail or err or "")[-300:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "sessions.fork json fail %r" % e
    if d.get("ok") is False or d.get("error"):
        return None, json.dumps(d.get("error"), ensure_ascii=False)[:300]
    key = (d.get("sessionKey") or "").strip()
    if not key:
        return None, "sessions.fork 没返回 sessionKey"
    return {"key": key, "text": d.get("editorText") or ""}, None


def rewind_at_message(skey, entry_id):
    """把会话回退到某条**用户消息之前**（`sessions.rewind`）。

    与 fork 的区别：fork 生成本地新会话（线程要改 key），rewind 就在原会话上
    把活跃分支剪回去（key 不变），所以不用改线程指向。

    返回 (info, err)，info = {"key", "text"}，text 是被撤掉那条的原文
    （网关的 editorText，回给用户改完再发）。错误状态与 fork 同一套：
    missing-entry / off-active-path / not-user-message / unsupported-storage，
    另外会话有活跃 run 时网关直接拒（Rewind is unavailable while the agent
    is working），所以调用方要先判忙。
    """
    rc, out, err = gw_call("sessions.rewind",
                           {"sessionKey": skey, "entryId": entry_id},
                           timeout=90)
    if rc != 0:
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        return None, (detail or err or "")[-300:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "sessions.rewind json fail %r" % e
    if d.get("ok") is False or d.get("error"):
        return None, json.dumps(d.get("error"), ensure_ascii=False)[:300]
    return {"key": skey, "text": d.get("editorText") or ""}, None


def session_fork(parent_skey, child_skey, fork_from="last-completed"):
    """把 parent 的上下文复制进 child_skey 这个新会话，返回 (info, err)。

    走 `sessions.create { parentSessionKey, fork: true, key }`：
    - `key` 显式指定，线程 N 的会话 key 保持不变，push/monitor 不用改指向；
    - `forkFrom: "last-completed"` 只复制到最后一条完整的助手消息，源会话
      正在跑时也能 fork，且不会把半截输出带进去；
    - 源会话只读不写，fork 不动它。
    注意：如果 child_skey 已经有历史，网关会把它的旧 transcript 换掉
    （response 里带 previousSessionId）。调用方必须先确认目标是空线程。
    """
    params = {"parentSessionKey": parent_skey, "fork": True, "key": child_skey}
    if fork_from:
        params["forkFrom"] = fork_from
    rc, out, err = gw_call("sessions.create", params, timeout=90)
    if rc != 0:
        detail = (out or "").strip()
        try:
            d = json.loads(detail)
            msg = ((d.get("error") or {}).get("message") or "").strip()
            if msg:
                detail = msg
        except Exception:
            pass
        return None, (detail or err or "")[-300:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "sessions.create json fail %r" % e
    if d.get("ok") is False or d.get("error"):
        return None, json.dumps(d.get("error"), ensure_ascii=False)[:300]
    entry = d.get("entry") or {}
    return {"key": d.get("key") or entry.get("key") or child_skey,
            "sessionId": d.get("sessionId") or entry.get("sessionId") or "",
            "forked": bool(entry.get("forkedFromParent"))}, None


def history_count(skey, limit=200):
    """数一个会话有多少条**对话**消息，返回 (count, err)。查失败时 count 为 None。

    只用来判「目标线程是不是空的」和「源会话是不是真的有东西」，
    不参与正文判定；limit 只是上限，超过也按 limit 算。
    **system 消息不算**：`sessions.reset` 之后 `chat.history` 会留下一条
    role=system 的 "Reset" 记录，按总条数算会把刚 `/new` 过的空线程误判成
    「已经有上下文」，2026-10-29 实测就是这条卡住了 `/fork`。
    """
    rc, out, err = gw_call("chat.history", {"sessionKey": skey, "limit": limit})
    if rc != 0:
        return None, ((_clean_err(err) or _clean_err(out)) or "rc=%s" % rc)[-200:]
    try:
        d = json.loads(out)
    except Exception as e:
        return None, "history json fail %r" % e
    messages = [m for m in (d.get("messages") or [])
                if (m.get("role") or "") != "system"]
    return len(messages), ""


def session_rows(limit=200, max_pages=5):
    """列出网关上的会话（key/sessionId/updatedAt），返回 (rows, err)。

    只给 key 归一用；拿不到列表时返回 (None, err)，调用方按字面 key 继续。
    """
    rows, offset = [], 0
    for _ in range(max_pages):
        rc, out, err = gw_call("sessions.list",
                               {"limit": limit, "offset": offset}, timeout=30)
        if rc != 0:
            return None, ((_clean_err(err) or _clean_err(out)) or "rc=%s" % rc)[-200:]
        try:
            d = json.loads(out)
        except Exception as e:
            return None, "sessions.list json fail %r" % e
        batch = d.get("sessions") or []
        rows.extend(batch)
        if not d.get("hasMore") or not batch:
            break
        offset = d.get("nextOffset") or (offset + len(batch))
    return rows, ""


def resolve_skey(source):
    """把用户抄来的会话标识归一成网关认得的完整 key，返回 (key, err, note)。

    2026-11-05 修：旧版把用户输入直接当 key 用，用户从 Control UI / `aa0`
    抄到 `fe85a6cb-…`（其实是 `agent:main:dashboard:fe85a6cb-…` 的尾段），
    网关按默认 agent 前缀解析成 `agent:main:fe85a6cb-…`，历史是空的，
    `/fork` 于是报「源会话没有历史消息」，可会话明明有 72k tokens。

    接受：完整 key、去掉 `agent:<id>:` 的 key（`dthread-x` / `dashboard:x` /
    `tui-x`）、以及 Control UI 显示的 sessionId（uuid）。找不到返回 (None, err)；
    列表本身拿不到时按字面 key 返回，交给 `history_count` 再判。

    note："" 正常；"prefix" 表示给的 key 少了末尾字符，按唯一前缀补全
    （2026-12-28 实测：`aa6 /fork agent:main:dashboard:…dbab` 末尾少了个
    `3`，旧实现把它当完整 key 去查，报「源会话在网关里是空的」）；
    "unlisted" 表示 key 不在会话列表里，按字面返回给调用方判空。
    """
    raw = (source or "").strip().strip("`'\"")
    if not raw:
        return None, "key 是空的", ""
    rows, lerr = session_rows()
    if rows is None:
        return ("agent:main:" + raw if not raw.startswith("agent:") else raw), "", ""
    keys = [r.get("key") for r in rows if r.get("key")]
    if raw.startswith("agent:"):
        cands = [raw]
    else:
        cands = ["agent:main:" + raw,
                 "agent:main:dashboard:" + raw,
                 "agent:main:tui-" + raw]
    for c in cands:
        if c in keys:
            return c, "", ""
    # 按后缀匹配：`dashboard:<uuid>`、`<uuid>`、或跨 agent 的 `tui-x`
    hits = [k for k in keys if k.endswith(":" + raw)]
    if hits:
        if len(hits) > 1:
            by = {r.get("key"): (r.get("updatedAt") or 0) for r in rows}
            hits.sort(key=lambda k: by.get(k) or 0, reverse=True)
        return hits[0], "", ""
    sid = [r.get("key") for r in rows
           if (r.get("sessionId") or "") == raw and r.get("key")]
    if sid:
        return sid[0], "", ""
    # 前缀补全：唯一命中才认；多个候选就报错让人写完整，不猜。
    near = []
    if len(raw) >= 8:
        for k in keys:
            tail = k.rsplit(":", 1)[-1]
            if (k.startswith(raw)
                    or k.startswith("agent:main:" + raw)
                    or k.endswith(":" + raw)
                    or tail.startswith(raw)):
                if k not in near:
                    near.append(k)
    if len(near) == 1:
        return near[0], "", "prefix"
    if len(near) > 1:
        shown = "、".join("`%s`" % k for k in near[:3])
        more = " 等 %d 个" % len(near) if len(near) > 3 else ""
        return None, "key 太短，前缀匹配到多个会话：%s%s，请写完整 key" % (
            shown, more), ""
    if raw.startswith("agent:"):
        return raw, "", "unlisted"   # 完整 key 但列表里没有（如已归档）：按字面试
    return None, (lerr or "会话列表里没有 `%s`" % raw), ""


def question_pending(skey):
    """该会话挂着的待答问题，没有就返回 None。

    `ask_user` 的问题只渲染在会话自己的通道上。dthread 会话是用 `chat.send`
    起的，没有通道，问题就落进虚空、等 900s 超时 → `no_answer`。唯一能拿到
    它的地方是 `question.list`：记录里带 sessionKey/runId/expiresAtMs。
    已过期但还没被回收的记录要滤掉，否则会对着空气转发。
    """
    rc, out, err = gw_call("question.list", {}, timeout=20)
    if rc != 0:
        return None
    try:
        d = json.loads(out)
    except Exception:
        return None
    now_ms = int(time.time() * 1000)
    def _same_key(a, b):
        # 线程表里老 key 只有 `dthread-xxx`（没有 `agent:main:` 前缀），
        # 而 question.list 给的是完整 key；只比等值会永远匹配不上
        # （2026-12-28 21:51 实测：aa2 卡在 ask_user，问题转发不出去）。
        a = (a or "").strip()
        b = (b or "").strip()
        return bool(a and b) and (a == b or a.endswith(":" + b)
                                  or b.endswith(":" + a))

    for q in (d.get("questions") or []):
        if not _same_key(q.get("sessionKey"), skey):
            continue
        if q.get("status") != "pending":
            continue
        if int(q.get("expiresAtMs") or 0) <= now_ms:
            continue
        return q
    return None


def question_resolve(qid, answers, by="dingtalk-selfask"):
    """替人提交答案。answers 形如 {questionId: ["值"]}，返回 (ok, err)。

    走 `question.resolve`，不是往会话里再发一条消息——ask_user 是阻塞的工具
    调用，只有 resolve 能让它带着答案返回，后续工具调用才会继续。
    """
    params = {"id": qid, "answers": {"answers": answers}, "resolvedBy": by}
    rc, out, err = gw_call("question.resolve", params, timeout=30)
    if rc == 0 and '"status": "answered"' in (out or ""):
        return True, ""
    detail = (err or out or "").strip()
    try:
        d = json.loads(out or "")
        msg = ((d.get("error") or {}).get("message") or "").strip()
        if msg:
            detail = msg
    except Exception:
        pass
    return False, detail[-300:]


def _msg_id(m):
    """一条消息的稳定标识，用来区分「这条是新的」。"""
    ow = m.get("__openclaw") or {}
    return ow.get("id") or ("ts:%s" % m.get("timestamp"))


def history_raw(skey, limit=60):
    rc, out, _ = gw_call("chat.history", {"sessionKey": skey, "limit": limit})
    if rc != 0:
        return []
    try:
        return json.loads(out).get("messages") or []
    except Exception:
        return []


def history_all(skey, limit=1000, max_pages=8):
    """读整个**活跃分支**的历史，按时间正序返回 (messages, complete)。

    为什么不能只用一次 `chat.history`：不带 offset 它只给**最新**一段，且按
    字节截断（实测 limit=1000 只回 199 条），所以「全量编号」必须靠 offset
    翻页。实测语义：offset=0 是最新一页（页内正序、最后一页内含最新消息），
    `nextOffset` 往更早走，`hasMore=false` 才到底——所以拼的时候要**反序**。

    complete=False 表示翻到页数上限（或中途某页读失败）还没读完，调用方
    必须退化成窗口编号，不能拿半截列表当全量（否则编号又会漂）。
    第一页就失败才返回 ([], False)——那时连最近的消息都没有，只能当读不到。
    """
    pages = []
    offset = 0

    def _join():
        out = []
        for page in reversed(pages):
            out.extend(page)
        return out

    for _ in range(max_pages):
        rc, out, _err = gw_call("chat.history",
                                {"sessionKey": skey, "limit": limit, "offset": offset},
                                timeout=60)
        d = None
        if rc == 0:
            try:
                d = json.loads(out)
            except Exception:
                d = None
        if d is None:
            # 中途某页失败：已翻到的部分仍然可用（编号会漂，所以标成不完整）
            return _join(), False
        msgs = d.get("messages") or []
        pages.append(msgs)
        nxt = d.get("nextOffset")
        if not d.get("hasMore") or not nxt or not msgs or int(nxt) <= offset:
            return _join(), True
        offset = int(nxt)
    return _join(), False


def await_reply(skey, seen_ids, timeout=45):
    """等一个斜杠命令的回复。

    两条判定，缺一不可：

    1. **用消息 id 集合做基线**，不用时间戳。`since_ms` 取的是上一条消息的 ts，
       判定又是 `>=`，那条旧回复会被当成新回复返回——实测 `aa1 /stop` 把上一轮
       `/unknown-cmd-xyz` 的回答原样发了出来。
    2. **只认 runId 为空的助手消息**。斜杠命令不走 agent run，所以它的回复不带
       runId；任务的回复一定带。这样即使有任务正在跑，也不会把任务终稿误当命令
       回显。
    """
    end = time.time() + timeout
    while time.time() < end:
        time.sleep(1.5)
        for m in reversed(history_raw(skey)):
            if (m.get("role") or "") != "assistant":
                continue
            if _msg_id(m) in seen_ids:
                continue
            if (m.get("__openclaw") or {}).get("runId"):
                continue          # 这是某个任务 run 的输出，不是命令回显
            return _msg_text(m)
    return ""


class OpenClawRuntime:
    """OpenClaw 运行时适配器：把本模块的函数暴露为统一接口。

    门面 ``selfask_gateway`` 通过 getattr 转发；模块级函数保持原签名，
    因此旧调用点和测试的 monkeypatch 都能继续工作。
    """
    name = "openclaw"

    def __getattr__(self, item):
        fn = globals().get(item)
        if callable(fn):
            return fn
        raise AttributeError("OpenClawRuntime has no attribute %r" % item)

#!/usr/bin/env python3
"""纯 Python 的常驻 Gateway WebSocket 客户端（标准库实现，无第三方依赖）。

取代「每次 RPC 起一遍 openclaw CLI」：CLI 单次 1.4s，常驻 WS 单次 1-5ms。
协议见 docs/gateway/protocol：握手 HTTP Upgrade -> 服务端发 connect.challenge
-> 客户端发 connect（token 认证）-> 之后 {type:"req",id,method,params} /
{type:"res",id,ok,payload|error} 帧。只用文本帧，不协商 permessage-deflate。
"""
import base64
import json
import os
import socket
import struct
import threading
import time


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

    def _fail_pending(self, msg):
        with self._pending_lock:
            items = list(self._pending.items())
            self._pending.clear()
        for _rid, (ev, box) in items:
            box["res"] = {"ok": False,
                          "error": {"code": "UNAVAILABLE", "message": msg}}
            ev.set()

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

// 持久 WebSocket 桥：stdin 每行一条 {id, method, params}，stdout 每行回
// {id, ok, payload|error}。给 selfask 复用一条到本机 Gateway 的 WS 连接，
// 省掉每次 RPC 都起一遍 openclaw CLI（实测 1.4s/次）的开销。
//
// 认证：读 ~/.openclaw/openclaw.json 的 gateway.port / gateway.auth；
// 连接后先等 connect.challenge，再发 connect（token 模式带 auth.token）。
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const stateDir = process.env.OPENCLAW_STATE_DIR || path.join(os.homedir(), '.openclaw');
const cfgPath = path.join(stateDir, 'openclaw.json');
let cfg = {};
try { cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8')); } catch {}
const gw = cfg.gateway || {};
const port = Number(process.env.OPENCLAW_GATEWAY_PORT || gw.port || 18789);
const token = process.env.OPENCLAW_GATEWAY_TOKEN || (gw.auth && gw.auth.token) || '';
const url = `ws://127.0.0.1:${port}`;

let ws = null;
let ready = false;
const queue = [];
const inflight = new Map();
let connectTimer = null;
let seq = 0;

function emit(o) {
  try { process.stdout.write(JSON.stringify(o) + '\n'); } catch {}
}

function failAll(message) {
  for (const [id, entry] of inflight) {
    clearTimeout(entry.timer);
    emit({ id, ok: false, error: { code: 'UNAVAILABLE', message } });
  }
  inflight.clear();
}

function connect() {
  if (ws && (ws.readyState === 0 || ws.readyState === 1)) return;
  ready = false;
  ws = new WebSocket(url);
  ws.addEventListener('open', () => {
    // 等 connect.challenge；超时兜底直接发 connect
    connectTimer = setTimeout(() => sendConnect(), 2000);
  });
  ws.addEventListener('message', (ev) => {
    let m;
    try { m = JSON.parse(String(ev.data)); } catch { return; }
    if (m.type === 'event') {
      if (m.event === 'connect.challenge') {
        clearTimeout(connectTimer);
        sendConnect(m.payload && m.payload.nonce ? m.payload : null);
      }
      return;
    }
    if (m.type !== 'res') return;
    if (m.id === 'connect-1') {
      if (m.ok) {
        ready = true;
        while (queue.length) {
          const frame = queue.shift();
          try { ws.send(JSON.stringify(frame)); } catch { queue.unshift(frame); break; }
        }
      } else {
        failAll('gateway rejected connect');
        emit({ id: '__connect__', ok: false, error: m.error });
      }
      return;
    }
    const entry = inflight.get(m.id);
    if (entry) {
      clearTimeout(entry.timer);
      inflight.delete(m.id);
    }
    emit({ id: m.id, ok: m.ok, payload: m.payload, error: m.error });
  });
  ws.addEventListener('close', () => {
    ready = false;
    clearTimeout(connectTimer);
    failAll('gateway connection closed');
    // 稍后自动重连；新请求会先在 queue 里等
    setTimeout(() => { if (queue.length || inflight.size) connect(); }, 1000);
  });
  ws.addEventListener('error', () => {});
}

function sendConnect(challenge) {
  const params = {
    minProtocol: 4,
    maxProtocol: 4,
    client: { id: 'cli', version: '1.0.0', platform: 'linux', mode: 'cli' },
    role: 'operator',
    scopes: ['operator.read', 'operator.write', 'operator.admin'],
    caps: [],
    commands: [],
    permissions: {},
    locale: 'zh-CN',
    userAgent: 'selfask-ws/1.0.0',
  };
  if (token) params.auth = { token };
  try { ws.send(JSON.stringify({ type: 'req', id: 'connect-1', method: 'connect', params })); } catch {}
}

connect();

let buf = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  buf += chunk;
  let i;
  while ((i = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, i);
    buf = buf.slice(i + 1);
    if (!line.trim()) continue;
    let req;
    try { req = JSON.parse(line); } catch { continue; }
    const id = req.id != null ? String(req.id) : String(++seq);
    const frame = { type: 'req', id, method: req.method, params: req.params || {} };
    const ms = Number(req.timeoutMs) > 0 ? Number(req.timeoutMs) : 60000;
    const timer = setTimeout(() => {
      inflight.delete(id);
      emit({ id, ok: false, error: { code: 'TIMEOUT', message: 'rpc timeout' } });
    }, ms);
    inflight.set(id, { timer });
    if (ready && ws && ws.readyState === 1) {
      try { ws.send(JSON.stringify(frame)); } catch { queue.push(frame); }
    } else {
      queue.push(frame);
      if (!ws || ws.readyState > 1) connect();
    }
  }
});
process.stdout.on('error', () => {});
setInterval(() => {}, 1 << 30);
process.stdin.on('end', () => process.exit(0));

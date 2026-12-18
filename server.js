const express = require('express');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

// Thông tin bí mật: biến môi trường, hoặc file secrets.js (không đưa lên GitHub)
let SECRETS = {};
try { SECRETS = require('./secrets'); } catch (e) {
  console.warn('[CONFIG] Khong thay secrets.js, chi dung bien moi truong');
}

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ================= R10: TÀI KHOẢN, PHIÊN ĐĂNG NHẬP =================
// Lấy từ secrets.js (chạy trên máy), hoặc từ biến môi trường (chạy trên Render, Railway...)
const USERS = SECRETS.USERS || {};
if (!SECRETS.USERS) {
  if (process.env.ADMIN_PASS) {
    USERS[process.env.ADMIN_USER || 'admin'] = { password: process.env.ADMIN_PASS, role: 'admin', name: 'Quản trị viên (Full quyền)' };
  }
  if (process.env.VIEWER_PASS) {
    USERS[process.env.VIEWER_USER || 'viewer'] = { password: process.env.VIEWER_PASS, role: 'viewer', name: 'Người giám sát (Chỉ xem)' };
  }
}
if (Object.keys(USERS).length === 0) {
  console.warn('[CONFIG] Chua co tai khoan web nao! Tao secrets.js hoac dat bien moi truong ADMIN_PASS, VIEWER_PASS');
}
const sessions = new Map();                 // token -> { username, role, name, exp }
const SESSION_MS = 12 * 60 * 60 * 1000;     // phiên sống 12 giờ

function getSession(token) {
  const s = token && sessions.get(token);
  if (!s) return null;
  if (Date.now() > s.exp) { sessions.delete(token); return null; }
  return s;
}

function samePassword(a, b) {
  const x = Buffer.from(String(a)), y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}

app.post('/api/login', (req, res) => {
  const { username, password } = req.body || {};
  const user = USERS[username];
  if (!user || !samePassword(user.password, password)) {
    return res.status(401).json({ ok: false, message: 'Sai tài khoản hoặc mật khẩu!' });
  }
  const token = crypto.randomBytes(24).toString('hex');
  sessions.set(token, { username, role: user.role, name: user.name, exp: Date.now() + SESSION_MS });
  res.json({ ok: true, token, username, role: user.role, name: user.name });
});

app.post('/api/logout', (req, res) => {
  sessions.delete((req.headers.authorization || '').replace('Bearer ', ''));
  res.json({ ok: true });
});

// Middleware: API nào cần đăng nhập thì gắn requireAuth
function requireAuth(req, res, next) {
  const s = getSession((req.headers.authorization || '').replace('Bearer ', ''));
  if (!s) return res.status(401).json({ ok: false, message: 'Chưa đăng nhập hoặc phiên đã hết hạn' });
  req.user = s;
  next();
}

// ================= R5: DATABASE SQLITE =================
const db = new sqlite3.Database(path.join(__dirname, 'doors_env_r1_r10.db'));
db.serialize(() => {
  db.run(`CREATE TABLE IF NOT EXISTS door_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id TEXT,
    timestamp DATETIME DEFAULT (datetime('now', '+7 hours')),
    door INTEGER,
    action TEXT,
    mode TEXT,
    distance INTEGER,
    temp REAL,
    light INTEGER,
    duration_sec REAL
  )`);

  db.run(`CREATE TABLE IF NOT EXISTS door_config (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    mode TEXT DEFAULT 'AUTO',
    startHour INTEGER DEFAULT 6,
    endHour INTEGER DEFAULT 23,
    holdTime INTEGER DEFAULT 5,
    speed INTEGER DEFAULT 5,
    dist INTEGER DEFAULT 40
  )`);
  db.run(`INSERT OR IGNORE INTO door_config (id) VALUES (1)`);

  // Đọc lại cấu hình đã lưu khi server khởi động
  db.get(`SELECT * FROM door_config WHERE id = 1`, (err, row) => {
    if (err || !row) return;
    latestState.mode = row.mode;
    latestState.config = { startHour: row.startHour, endHour: row.endHour, holdTime: row.holdTime, speed: row.speed, dist: row.dist };
    if (mqttClient.connected) publishConfig();
  });
});

// ================= R10: KẾT NỐI EMQX CLOUD (TLS + TÀI KHOẢN) =================
const MQTT_BROKER = process.env.MQTT_BROKER || SECRETS.MQTT_BROKER || 'mqtts://s9fa0f53.ala.asia-southeast1.emqxsl.com:8883';
const MQTT_USER   = process.env.MQTT_USER   || SECRETS.MQTT_USER;
const MQTT_PASS   = process.env.MQTT_PASS   || SECRETS.MQTT_PASS;

// Có file CA (tải ở trang EMQX) thì kiểm chứng chỉ broker; chưa có thì chỉ mã hoá
const CA_FILE = path.join(__dirname, 'emqxsl-ca.crt');
const tlsOpts = fs.existsSync(CA_FILE)
  ? { ca: fs.readFileSync(CA_FILE), rejectUnauthorized: true }
  : { rejectUnauthorized: false };
if (!fs.existsSync(CA_FILE)) console.warn('[MQTT] Chua co emqxsl-ca.crt: TLS khong kiem chung chi');

const mqttClient = mqtt.connect(MQTT_BROKER, {
  username: MQTT_USER,
  password: MQTT_PASS,
  clientId: 'smartdoor_server_' + crypto.randomBytes(3).toString('hex'),
  reconnectPeriod: 3000,
  ...tlsOpts
});

const T = {
  telemetry:  'smartdoor/telemetry',
  status:     'smartdoor/status',
  wifiResult: 'smartdoor/wifi_result',
  control:    'smartdoor/control',
  config:     'smartdoor/config',
  wifi:       'smartdoor/wifi'
};

let deviceOnline = false;
let lastSeenMs = 0;
let lastEnvLogMs = 0;
let hasDoorState = false;                   // đã biết trạng thái cửa lần trước chưa
let doorOpenStartMs = { 1: 0, 2: 0 };
let pendingLed = null;                      // lệnh LED đang chờ thiết bị xác nhận (R4)

let latestState = {
  device_id: 'DOOR_SYSTEM_01',
  mode: 'AUTO',
  door1: 0,
  door2: 0,
  led: 0,
  distance: 0,
  temp: 0,
  light: 0,
  err: 0,
  ssid: '---',
  config: { startHour: 6, endHour: 23, holdTime: 5, speed: 5, dist: 40 }
};

function setOnline(online) {
  if (deviceOnline === online) return;
  deviceOnline = online;
  io.emit('device_status', { online });
}

// Cấu hình đầy đủ, retained: ESP32 khởi động lại là nhận lại ngay
function publishConfig() {
  const msg = { auto: latestState.mode === 'AUTO', ...latestState.config };
  mqttClient.publish(T.config, JSON.stringify(msg), { retain: true, qos: 1 });
}

mqttClient.on('connect', () => {
  console.log('[MQTT] Server da ket noi thanh cong toi EMQX Cloud!');
  mqttClient.subscribe([T.telemetry, T.status, T.wifiResult]);
  publishConfig();
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Loi ket noi:', err.message);
});

function insertLog(doorNum, action, state, durSec) {
  db.run(
    `INSERT INTO door_logs (device_id, door, action, mode, distance, temp, light, duration_sec) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    [state.device_id, doorNum, action, state.mode, state.distance, state.temp, state.light, durSec],
    () => io.emit('new_log')
  );
}

// Cửa coi là "mở" khi không ở trạng thái 0 (đóng): gồm đang mở, đã mở, đang đóng
function recordDoorChange(doorNum, isOpen, state) {
  const now = Date.now();
  if (isOpen) {
    doorOpenStartMs[doorNum] = now;
    insertLog(doorNum, 'OPENED', state, 0);
  } else {
    const durSec = doorOpenStartMs[doorNum] > 0
      ? Number(((now - doorOpenStartMs[doorNum]) / 1000).toFixed(1))
      : 0;
    doorOpenStartMs[doorNum] = 0;
    insertLog(doorNum, 'CLOSED', state, durSec);
  }
}

mqttClient.on('message', (topic, message) => {
  const raw = message.toString();

  // R3: Last Will của ESP32 báo online/offline ngay khi mất kết nối
  if (topic === T.status) {
    setOnline(raw === 'online');
    if (raw === 'online') lastSeenMs = Date.now();
    return;
  }

  let data;
  try { data = JSON.parse(raw); } catch (e) { return; }

  if (topic === T.telemetry) {
    const prevOpen1 = latestState.door1 !== 0;
    const prevOpen2 = latestState.door2 !== 0;

    latestState = {
      ...latestState,
      device_id: data.device_id || latestState.device_id,
      mode: data.mode || latestState.mode,
      door1: Number(data.door1) || 0,
      door2: Number(data.door2) || 0,
      led: data.led ? 1 : 0,
      distance: Number(data.distance) || 0,
      temp: Number(data.temp) || 0,
      light: Number(data.humi ?? data.light) || 0,   // cột light trong DB là độ ẩm
      err: Number(data.err) || 0,
      i2c: data.i2c !== false,
      autoActive: data.autoActive,
      ssid: data.ssid || latestState.ssid,
      config: { ...latestState.config, ...(data.config || {}) }
    };

    // Ghi log mở/đóng. Bỏ qua gói đầu tiên sau khi server khởi động vì chưa biết trạng thái trước.
    if (hasDoorState) {
      if (prevOpen1 !== (latestState.door1 !== 0)) recordDoorChange(1, latestState.door1 !== 0, latestState);
      if (prevOpen2 !== (latestState.door2 !== 0)) recordDoorChange(2, latestState.door2 !== 0, latestState);
    }
    hasDoorState = true;

    // Ghi log nhiệt độ, độ ẩm mỗi 30 giây; bỏ qua khi DHT11 đang lỗi (bit 0)
    if (Date.now() - lastEnvLogMs >= 30000 && !(latestState.err & 1)) {
      lastEnvLogMs = Date.now();
      insertLog(0, 'ENV_LOG', latestState, 0);
    }

    // R4: chỉ xác nhận LED khi trạng thái THẬT từ thiết bị khớp lệnh
    if (pendingLed && latestState.led === pendingLed.led) {
      io.emit('led_ack', { reqId: pendingLed.reqId, led: latestState.led });
      pendingLed = null;
    }

    lastSeenMs = Date.now();
    setOnline(true);
    io.emit('telemetry', latestState);
  } else if (topic === T.wifiResult) {
    // R7: kết quả đổi WiFi do chính ESP32 báo về
    io.emit('wifi_res', {
      ok: !!data.ok,
      msg: data.ok
        ? `✅ ESP32 đã chuyển sang Wi-Fi "${data.ssid}".`
        : `❌ ESP32 không vào được "${data.ssid}", đã quay về mạng cũ.`
    });
  }
});

// Dự phòng cho Last Will: quá 8 giây không có telemetry thì coi là offline
setInterval(() => {
  if (deviceOnline && Date.now() - lastSeenMs > 8000) setOnline(false);
}, 3000);

// ================= R6: THỐNG KÊ =================
app.get('/api/stats', requireAuth, (req, res) => {
  const { from, to } = req.query;
  let logWhere = `WHERE 1=1`;
  const params = [];
  if (from) { logWhere += ` AND timestamp >= ?`; params.push(from.replace('T', ' ')); }
  if (to)   { logWhere += ` AND timestamp <= ?`; params.push(to.replace('T', ' ') + ':59'); }

  const summarySql = `
    SELECT
      COUNT(CASE WHEN action = 'CLOSED' THEN 1 END) as totalTrips,
      ROUND(COALESCE(MIN(CASE WHEN action = 'CLOSED' AND duration_sec > 0 THEN duration_sec END), 0), 1) as minDur,
      ROUND(COALESCE(MAX(CASE WHEN action = 'CLOSED' THEN duration_sec END), 0), 1) as maxDur,
      ROUND(COALESCE(AVG(CASE WHEN action = 'CLOSED' AND duration_sec > 0 THEN duration_sec END), 0), 1) as avgDur,
      ROUND(COALESCE(MIN(temp), 0), 1) as minTemp,
      ROUND(COALESCE(MAX(temp), 0), 1) as maxTemp,
      ROUND(COALESCE(AVG(temp), 0), 1) as avgTemp,
      ROUND(COALESCE(MIN(light), 0), 0) as minLight,
      ROUND(COALESCE(MAX(light), 0), 0) as maxLight,
      ROUND(COALESCE(AVG(light), 0), 0) as avgLight
    FROM door_logs ${logWhere}
  `;

  db.get(summarySql, params, (err, summary) => {
    if (err) return res.status(500).json({ error: err.message });
    db.all(`SELECT * FROM door_logs ${logWhere} ORDER BY id DESC LIMIT 30`, params, (err2, logs) => {
      if (err2) return res.status(500).json({ error: err2.message });
      res.json({ summary, logs });
    });
  });
});

// ================= SOCKET.IO: CHỈ NGƯỜI ĐÃ ĐĂNG NHẬP MỚI KẾT NỐI =================
io.use((socket, next) => {
  const s = getSession(socket.handshake.auth && socket.handshake.auth.token);
  if (!s) return next(new Error('unauthorized'));
  socket.data.user = s;
  next();
});

const clampInt = (v, lo, hi, def) => {
  const n = parseInt(v, 10);
  return Number.isNaN(n) ? def : Math.min(hi, Math.max(lo, n));
};

io.on('connection', (socket) => {
  socket.emit('telemetry', latestState);
  socket.emit('device_status', { online: deviceOnline });

  socket.on('cmd', ({ payload } = {}) => {
    // Quyền lấy từ phiên đăng nhập trên server, không tin dữ liệu trình duyệt gửi
    if (!payload || socket.data.user.role !== 'admin') {
      socket.emit('cmd_error', { msg: 'Tài khoản không có quyền điều khiển.' });
      return;
    }

    if (payload.mode === 'AUTO' || payload.mode === 'MANUAL') {
      latestState.mode = payload.mode;
      db.run(`UPDATE door_config SET mode=? WHERE id=1`, [payload.mode]);
      publishConfig();
      io.emit('telemetry', latestState);
    }

    const ctrl = {};
    if (payload.door1 !== undefined) ctrl.door1 = Boolean(payload.door1);
    if (payload.door2 !== undefined) ctrl.door2 = Boolean(payload.door2);
    if (payload.led   !== undefined) ctrl.led   = Boolean(payload.led);

    if (Object.keys(ctrl).length > 0) {
      mqttClient.publish(T.control, JSON.stringify(ctrl));
      if (payload.led !== undefined && payload.reqId) {
        pendingLed = { reqId: String(payload.reqId), led: payload.led ? 1 : 0 };
      }
    }

    if (payload.startHour !== undefined) {
      const c = latestState.config;
      latestState.config = {
        startHour: clampInt(payload.startHour, 0, 23, c.startHour),
        endHour:   clampInt(payload.endHour, 0, 24, c.endHour),
        holdTime:  clampInt(payload.holdTime, 1, 60, c.holdTime),
        speed:     clampInt(payload.speed, 1, 10, c.speed),
        dist:      clampInt(payload.dist, 5, 200, c.dist)
      };
      const n = latestState.config;
      db.run(
        `UPDATE door_config SET startHour=?, endHour=?, holdTime=?, speed=?, dist=? WHERE id=1`,
        [n.startHour, n.endHour, n.holdTime, n.speed, n.dist]
      );
      publishConfig();
    }

    if (payload.newSsid) {
      // Không retained vì có mật khẩu. Kết quả thật sẽ về qua smartdoor/wifi_result.
      mqttClient.publish(T.wifi, JSON.stringify({ ssid: String(payload.newSsid), pass: String(payload.newPass || '') }));
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`[SERVER] Dang chay tai cong ${PORT}`));

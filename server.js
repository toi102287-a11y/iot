const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// R10: Tài khoản & Phân quyền
const USERS = {
  admin:  { password: '123456', role: 'admin',  name: 'Quản trị viên (Full quyền)' },
  viewer: { password: '123456', role: 'viewer', name: 'Người giám sát (Chỉ xem)' }
};

app.post('/api/login', (req, res) => {
  const { username, password } = req.body;
  const user = USERS[username];
  if (!user || user.password !== password) {
    return res.status(401).json({ ok: false, message: 'Sai tài khoản hoặc mật khẩu!' });
  }
  res.json({ ok: true, username, role: user.role, name: user.name });
});

// R5: Database SQLite lưu lịch sử đóng/mở & cấu hình
const db = new sqlite3.Database('./doors_env_r1_r10.db');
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
});

// R10: Kết nối EMQX Cloud Broker (Khớp 100% với ESP32)
const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtts://s9fa0f53.ala.asia-southeast1.emqxsl.com:8883';
const MQTT_USER   = process.env.MQTT_USER   || 'door_admin';
const MQTT_PASS   = process.env.MQTT_PASS   || 'Door@123456';

const mqttClient = mqtt.connect(MQTT_BROKER, {
  username: MQTT_USER,
  password: MQTT_PASS,
  rejectUnauthorized: false,
  reconnectPeriod: 3000
});

let deviceOnline = false;
let lastSeenMs = 0;
let doorOpenStartMs = { 1: 0, 2: 0 };

let latestState = {
  device_id: 'DOOR_SYSTEM_01',
  mode: 'AUTO',
  door1: 0, // 0: ĐANG ĐÓNG, 2: ĐANG MỞ
  door2: 0,
  led: 0,
  distance: 0,
  temp: 0,
  light: 0,
  ssid: '---',
  config: { startHour: 6, endHour: 23, holdTime: 5, speed: 5, dist: 40 }
};

mqttClient.on('connect', () => {
  console.log('[MQTT] Server da ket noi thanh cong toi EMQX Cloud!');
  mqttClient.subscribe([
    'smartdoor/telemetry',
    'iot_kma/doors/telemetry',
    'iot_kma/doors/status',
    'iot_kma/doors/event',
    'iot_kma/doors/led_ack',
    'iot_kma/doors/wifi_res'
  ]);
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Loi ket noi:', err.message);
});

// Tự động ghi log OPENED / CLOSED vào SQLite khi trạng thái cửa thay đổi
function recordDoorChange(doorNum, isOpen, state) {
  const now = Date.now();
  if (isOpen) {
    doorOpenStartMs[doorNum] = now;
    db.run(
      `INSERT INTO door_logs (device_id, door, action, mode, distance, temp, light, duration_sec) VALUES (?, ?, 'OPENED', ?, ?, ?, ?, 0)`,
      [state.device_id, doorNum, state.mode, state.distance, state.temp, state.light],
      () => io.emit('new_log')
    );
  } else {
    const durSec = doorOpenStartMs[doorNum] > 0
      ? Number(((now - doorOpenStartMs[doorNum]) / 1000).toFixed(1))
      : 0;
    doorOpenStartMs[doorNum] = 0;
    db.run(
      `INSERT INTO door_logs (device_id, door, action, mode, distance, temp, light, duration_sec) VALUES (?, ?, 'CLOSED', ?, ?, ?, ?, ?)`,
      [state.device_id, doorNum, state.mode, state.distance, state.temp, state.light, durSec],
      () => io.emit('new_log')
    );
  }
}

mqttClient.on('message', (topic, message) => {
  const raw = message.toString();

  if (topic === 'iot_kma/doors/status') {
    deviceOnline = (raw === 'online');
    io.emit('device_status', { online: deviceOnline });
    return;
  }

  try {
    const data = JSON.parse(raw);

    if (topic === 'smartdoor/telemetry' || topic === 'iot_kma/doors/telemetry') {
      const prevDoor1 = (latestState.door1 === 2);
      const prevDoor2 = (latestState.door2 === 2);

      // Quy đổi trạng thái cửa từ ESP32 (boolean hoặc 0..3) sang chuẩn 0 (ĐÓNG) / 2 (MỞ)
      const nextDoor1Val = (typeof data.door1 === 'boolean')
        ? (data.door1 ? 2 : 0)
        : (data.door1 === 1 ? 2 : (data.door1 || 0));

      const nextDoor2Val = (typeof data.door2 === 'boolean')
        ? (data.door2 ? 2 : 0)
        : (data.door2 === 1 ? 2 : (data.door2 || 0));

      // Quy đổi giá trị ánh sáng analog 0-4095 sang % (0-100%)
      let lightPercent = data.light ?? 0;
      if (lightPercent > 100) {
        lightPercent = Math.round((lightPercent / 4095) * 100);
      }

      latestState = {
        ...latestState,
        ...data,
        device_id: data.device_id || latestState.device_id,
        mode: data.mode || latestState.mode,
        door1: nextDoor1Val,
        door2: nextDoor2Val,
        led: data.led ? 1 : 0,
        light: lightPercent,
        config: {
          ...latestState.config,
          ...(data.config || {})
        }
      };

      const nextDoor1 = (nextDoor1Val === 2);
      const nextDoor2 = (nextDoor2Val === 2);

      if (deviceOnline) {
        if (prevDoor1 !== nextDoor1) recordDoorChange(1, nextDoor1, latestState);
        if (prevDoor2 !== nextDoor2) recordDoorChange(2, nextDoor2, latestState);
      }

      deviceOnline = true;
      lastSeenMs = Date.now();
      io.emit('telemetry', latestState);
      io.emit('device_status', { online: true });
    } else if (topic === 'iot_kma/doors/event') {
      db.run(
        `INSERT INTO door_logs (device_id, door, action, mode, distance, temp, light, duration_sec) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
        [data.device_id, data.door, data.action, data.mode, data.distance, data.temp, data.light, data.duration_sec],
        () => io.emit('new_log')
      );
    } else if (topic === 'iot_kma/doors/led_ack') {
      io.emit('led_ack', data);
    } else if (topic === 'iot_kma/doors/wifi_res') {
      io.emit('wifi_res', data);
    }
  } catch (e) {}
});

// Tự động chuyển Offline nếu mất gói tin quá 8 giây
setInterval(() => {
  if (deviceOnline && Date.now() - lastSeenMs > 8000) {
    deviceOnline = false;
    io.emit('device_status', { online: false });
  }
}, 3000);

// R6: API Thống kê Min / Max / Avg & Lịch sử
app.get('/api/stats', (req, res) => {
  const { from, to } = req.query;
  let logWhere = `WHERE 1=1`;
  const params = [];
  if (from) { logWhere += ` AND timestamp >= ?`; params.push(from.replace('T', ' ')); }
  if (to)   { logWhere += ` AND timestamp <= ?`; params.push(to.replace('T', ' ')); }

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

// Giao tiếp Socket.IO với trình duyệt
io.on('connection', (socket) => {
  socket.emit('telemetry', latestState);
  socket.emit('device_status', { online: deviceOnline });

  socket.on('cmd', ({ role, payload }) => {
    if (role !== 'admin') return;

    // 1. Chuyển chế độ AUTO / MANUAL
    if (payload.mode !== undefined) {
      latestState.mode = payload.mode;
      io.emit('telemetry', latestState);
      mqttClient.publish('smartdoor/config', JSON.stringify({ auto: payload.mode === 'AUTO' }));
    }

    // 2. Điều khiển Cửa 1, Cửa 2, LED
    const ctrl = {};
    if (payload.door1 !== undefined) ctrl.door1 = Boolean(payload.door1);
    if (payload.door2 !== undefined) ctrl.door2 = Boolean(payload.door2);
    if (payload.led   !== undefined) ctrl.led   = Boolean(payload.led);

    if (Object.keys(ctrl).length > 0) {
      mqttClient.publish('smartdoor/control', JSON.stringify(ctrl));

      // Phản hồi ACK kèm reqId cho giao diện LED
      if (payload.led !== undefined && payload.reqId) {
        setTimeout(() => {
          io.emit('led_ack', { reqId: payload.reqId, led: payload.led ? 1 : 0 });
        }, 300);
      }
    }

    // 3. Lưu cấu hình Auto
    if (payload.startHour !== undefined) {
      db.run(
        `UPDATE door_config SET startHour=?, endHour=?, holdTime=?, speed=?, dist=? WHERE id=1`,
        [payload.startHour, payload.endHour, payload.holdTime, payload.speed, payload.dist]
      );
      mqttClient.publish('smartdoor/config', JSON.stringify(payload));
    }

    // 4. Đổi Wi-Fi từ xa (R7)
    if (payload.newSsid) {
      mqttClient.publish('smartdoor/wifi', JSON.stringify({ ssid: payload.newSsid, pass: payload.newPass || '' }));
      setTimeout(() => {
        io.emit('wifi_res', { ok: true, msg: `Đã gửi lệnh đổi sang Wi-Fi "${payload.newSsid}" xuống ESP32.` });
      }, 400);
    }

    mqttClient.publish('iot_kma/doors/cmd', JSON.stringify(payload));
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`[SERVER] Dang chay tai cong ${PORT}`));

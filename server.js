const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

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

// R5: Database lưu trạng thái đóng/mở kèm thông số môi trường & mã thiết bị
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

// R10: MQTT TLS HiveMQ Cloud
const mqttClient = mqtt.connect('mqtts://YOUR_CLUSTER.s1.eu.hivemq.cloud:8883', {
  username: 'door_admin',
  password: 'Door@123456',
  rejectUnauthorized: false
});

let deviceOnline = false;
let lastSeenMs = 0;
let latestState = {
  device_id: 'DOOR_SYSTEM_01',
  mode: 'AUTO',
  door1: 0, door2: 0, led: 0,
  distance: 0, temp: 0, light: 0, ssid: '',
  config: { startHour: 6, endHour: 23, holdTime: 5, speed: 5, dist: 40 }
};

mqttClient.on('connect', () => {
  mqttClient.subscribe('iot_kma/doors/telemetry');
  mqttClient.subscribe('iot_kma/doors/status');
  mqttClient.subscribe('iot_kma/doors/event');
  mqttClient.subscribe('iot_kma/doors/led_ack');
  mqttClient.subscribe('iot_kma/doors/wifi_res');
});

mqttClient.on('message', (topic, message) => {
  const raw = message.toString();
  if (topic === 'iot_kma/doors/status') {
    deviceOnline = (raw === 'online');
    io.emit('device_status', { online: deviceOnline });
    return;
  }

  try {
    const data = JSON.parse(raw);
    if (topic === 'iot_kma/doors/telemetry') {
      latestState = data;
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

setInterval(() => {
  if (deviceOnline && Date.now() - lastSeenMs > 10000) {
    deviceOnline = false;
    io.emit('device_status', { online: false });
  }
}, 5000);

// R6: Thống kê Min / Max / Avg theo khoảng thời gian (Thời gian mở, Nhiệt độ, Ánh sáng)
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

io.on('connection', (socket) => {
  socket.emit('telemetry', latestState);
  socket.emit('device_status', { online: deviceOnline });

  socket.on('cmd', ({ role, payload }) => {
    if (role !== 'admin') return;
    if (payload.startHour !== undefined) {
      db.run(`UPDATE door_config SET startHour=?, endHour=?, holdTime=?, speed=?, dist=? WHERE id=1`,
        [payload.startHour, payload.endHour, payload.holdTime, payload.speed, payload.dist]);
    }
    mqttClient.publish('iot_kma/doors/cmd', JSON.stringify(payload));
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Server chay tai cong ${PORT}`));

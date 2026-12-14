const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const cors = require('cors');
const sqlite3 = require('sqlite3').verbose();

const app = express();
app.use(cors());
app.use(express.static('public'));

const server = http.createServer(app);
const io = new Server(server, { cors: { origin: "*" } });

// 1. Khởi tạo Database SQLite lưu lịch sử cảm biến
const db = new sqlite3.Database('./iot_data.db');
db.run(`CREATE TABLE IF NOT EXISTS sensor_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  temp REAL,
  light INTEGER,
  created_at DATETIME DEFAULT (datetime('now', '+7 hours'))
)`);

// Bộ nhớ tạm trạng thái hiện tại
let currentState = {
  temp: 0.0,
  light: 0,
  switch1: "OFF",
  switch2: "OFF"
};

// 2. Kết nối MQTT Broker
const mqttClient = mqtt.connect('mqtt://broker.hivemq.com');

mqttClient.on('connect', () => {
  console.log('Da ket noi HiveMQ Broker');
  mqttClient.subscribe('iot_kma/nhom1/#');
});

mqttClient.on('message', (topic, message) => {
  const payload = message.toString();

  if (topic.endsWith('/temp')) {
    currentState.temp = parseFloat(payload);
  }
  if (topic.endsWith('/light')) {
    currentState.light = parseInt(payload);
    // Lưu bản ghi mới vào Database mỗi khi nhận đủ dữ liệu cảm biến
    db.run(
      `INSERT INTO sensor_logs (temp, light) VALUES (?, ?)`,
      [currentState.temp, currentState.light]
    );
  }
  if (topic.endsWith('/switch1/state')) {
    currentState.switch1 = payload;
  }
  if (topic.endsWith('/switch2/state')) {
    currentState.switch2 = payload;
  }

  io.emit('sensor_data', currentState);
});

// 3. API lấy dữ liệu Báo cáo thống kê (Trung bình, Min, Max và 20 bản ghi gần nhất)
app.get('/api/report', (req, res) => {
  const statsQuery = `
    SELECT 
      COUNT(*) as total,
      ROUND(AVG(temp), 1) as avgTemp,
      MAX(temp) as maxTemp,
      MIN(temp) as minTemp,
      ROUND(AVG(light), 0) as avgLight
    FROM sensor_logs
  `;

  db.get(statsQuery, [], (err, summary) => {
    if (err) return res.status(500).json({ error: err.message });

    db.all(`SELECT * FROM sensor_logs ORDER BY id DESC LIMIT 20`, [], (err2, logs) => {
      if (err2) return res.status(500).json({ error: err2.message });
      res.json({ summary, logs });
    });
  });
});

// 4. Giao tiếp WebSocket với trình duyệt
io.on('connection', (socket) => {
  socket.emit('sensor_data', currentState);

  socket.on('control_device', ({ device, state }) => {
    currentState[device] = state;
    mqttClient.publish(`iot_kma/nhom1/${device}/set`, state);
    io.emit('sensor_data', currentState);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server dang chay tai cong ${PORT}`);
});

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ================= CẤU HÌNH EMQX CLOUD (KHỚP VỚI ESP32) =================
const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtts://s9fa0f53.ala.asia-southeast1.emqxsl.com:8883';
const MQTT_USER   = process.env.MQTT_USER   || 'door_admin';
const MQTT_PASS   = process.env.MQTT_PASS   || 'Door@123456';

const TOPIC_TELEMETRY = 'smartdoor/telemetry';
const TOPIC_CONTROL   = 'smartdoor/control';
const TOPIC_CONFIG    = 'smartdoor/config';

// Lưu trạng thái mới nhất của thiết bị để gửi ngay cho Web khi vừa mở trang
let latestState = {
  online: false,
  lastSeen: 0,
  door1: false,
  door2: false,
  led: false,
  distance: 0,
  temp: 0,
  light: 0,
  ssid: '',
  config: {
    startHour: 6,
    endHour: 23,
    holdTime: 5,
    speed: 5,
    dist: 40
  }
};

// ================= KẾT NỐI MQTT TLS TỚI EMQX CLOUD =================
const mqttClient = mqtt.connect(MQTT_BROKER, {
  username: MQTT_USER,
  password: MQTT_PASS,
  rejectUnauthorized: false,
  reconnectPeriod: 3000
});

mqttClient.on('connect', () => {
  console.log('[MQTT] Server da ket noi thanh cong toi EMQX Cloud!');
  mqttClient.subscribe([TOPIC_TELEMETRY], (err) => {
    if (!err) console.log(`[MQTT] Dang lang nghe topic: ${TOPIC_TELEMETRY}`);
  });
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Loi ket noi:', err.message);
});

// Nhận dữ liệu từ ESP32 gửi lên
mqttClient.on('message', (topic, message) => {
  if (topic === TOPIC_TELEMETRY) {
    try {
      const data = JSON.parse(message.toString());
      latestState = {
        ...latestState,
        ...data,
        online: true,
        lastSeen: Date.now()
      };
      // Đẩy dữ liệu realtime xuống tất cả trình duyệt đang mở Web
      io.emit('telemetry', latestState);
      io.emit('status', { online: true });
    } catch (e) {
      console.error('[JSON] Loi phan tich du lieu tu ESP32:', e.message);
    }
  }
});

// Tự động đánh dấu Offline nếu quá 6 giây không nhận được tin từ ESP32
setInterval(() => {
  if (latestState.online && Date.now() - latestState.lastSeen > 6000) {
    latestState.online = false;
    io.emit('telemetry', latestState);
    io.emit('status', { online: false });
  }
}, 2000);

// ================= GIAO TIẾP REALTIME VỚI TRÌNH DUYỆT (SOCKET.IO) =================
io.on('connection', (socket) => {
  console.log('[WEB] Nguoi dung da mo dashboard:', socket.id);
  // Gửi ngay trạng thái hiện tại để Web chuyển Online lập tức mà không cần đợi
  socket.emit('telemetry', latestState);
  socket.emit('status', { online: latestState.online });

  // Nhận lệnh điều khiển Cửa 1, Cửa 2, LED từ Web gửi xuống ESP32
  socket.on('control', (payload) => {
    console.log('[WEB -> ESP32] Control:', payload);
    mqttClient.publish(TOPIC_CONTROL, JSON.stringify(payload));
  });

  // Nhận lệnh cài đặt cấu hình Auto từ Web gửi xuống ESP32
  socket.on('config', (payload) => {
    console.log('[WEB -> ESP32] Config:', payload);
    mqttClient.publish(TOPIC_CONFIG, JSON.stringify(payload));
  });
});

// API REST dự phòng (nếu Web dùng fetch/axios thay vì Socket.IO)
app.get('/api/status', (req, res) => res.json(latestState));

app.post('/api/control', (req, res) => {
  mqttClient.publish(TOPIC_CONTROL, JSON.stringify(req.body));
  res.json({ ok: true });
});

app.post('/api/config', (req, res) => {
  mqttClient.publish(TOPIC_CONFIG, JSON.stringify(req.body));
  res.json({ ok: true });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`[SERVER] Dang chay tai cong ${PORT}`);
});

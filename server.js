const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const mqtt = require('mqtt');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static('public')); // Phục vụ luôn file giao diện Web nếu chạy chung 1 server

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" } // Cho phép Frontend host ở GitHub Pages/Vercel kết nối vào
});

// Bộ Topic phải khớp 100% với code ESP32
const TOPICS = {
  TEMP: 'iot_kma/nhom1/temp',
  LIGHT: 'iot_kma/nhom1/light',
  SW1_SET: 'iot_kma/nhom1/switch1/set',
  SW2_SET: 'iot_kma/nhom1/switch2/set',
  SW1_STATE: 'iot_kma/nhom1/switch1/state',
  SW2_STATE: 'iot_kma/nhom1/switch2/state',
};

// Lưu trạng thái hiện tại trên Server
let systemState = { temp: 0, light: 0, sw1: 0, sw2: 0 };

// 1. Kết nối tới MQTT Broker (HiveMQ)
const mqttClient = mqtt.connect('mqtt://broker.hivemq.com:1883');

mqttClient.on('connect', () => {
  console.log('Đã kết nối tới MQTT Broker HiveMQ!');
  mqttClient.subscribe([TOPICS.TEMP, TOPICS.LIGHT, TOPICS.SW1_STATE, TOPICS.SW2_STATE]);
});

// Nhận dữ liệu từ ESP32 qua MQTT -> Đẩy thẳng xuống Web qua WebSocket
mqttClient.on('message', (topic, message) => {
  const val = message.toString();
  if (topic === TOPICS.TEMP) systemState.temp = parseFloat(val);
  if (topic === TOPICS.LIGHT) systemState.light = parseInt(val);
  if (topic === TOPICS.SW1_STATE) systemState.sw1 = parseInt(val);
  if (topic === TOPICS.SW2_STATE) systemState.sw2 = parseInt(val);

  io.emit('sensor_update', systemState); // Phát dữ liệu real-time tới mọi trình duyệt đang mở
});

// 2. Kết nối WebSocket với Client (Frontend Web App)
io.on('connection', (socket) => {
  console.log('Một trình duyệt Web vừa kết nối:', socket.id);
  socket.emit('sensor_update', systemState); // Gửi ngay dữ liệu hiện tại khi mới mở web

  // Nhận lệnh bấm nút từ Web -> Publish qua MQTT xuống ESP32
  socket.on('toggle_switch', ({ device, state }) => {
    if (device === 1) {
      systemState.sw1 = state;
      mqttClient.publish(TOPICS.SW1_SET, String(state));
    } else if (device === 2) {
      systemState.sw2 = state;
      mqttClient.publish(TOPICS.SW2_SET, String(state));
    }
    io.emit('sensor_update', systemState);
  });
});

// 3. Route HTTP REST API dự phòng (đúng như sơ đồ Backend Route)
app.get('/api/status', (req, res) => {
  res.json(systemState);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Backend Server đang chạy tại http://localhost:${PORT}`);
});
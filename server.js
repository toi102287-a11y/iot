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

// ================= CẤU HÌNH EMQX CLOUD (KHỚP 100% VỚI ESP32) =================
const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtts://s9fa0f53.ala.asia-southeast1.emqxsl.com:8883';
const MQTT_USER   = process.env.MQTT_USER   || 'door_admin';
const MQTT_PASS   = process.env.MQTT_PASS   || 'Door@123456';

const TOPIC_TELEMETRY = 'smartdoor/telemetry';
const TOPIC_CONTROL   = 'smartdoor/control';
const TOPIC_CONFIG    = 'smartdoor/config';

let latestState = {
  online: false,
  lastSeen: 0,
  door1: false,
  door2: false,
  led: false,
  distance: 0,
  temp: 0,
  light: 0,
  ssid: '---',
  config: {
    auto: true,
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
  mqttClient.subscribe(TOPIC_TELEMETRY, (err) => {
    if (!err) console.log(`[MQTT] Dang lang nghe: ${TOPIC_TELEMETRY}`);
  });
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Loi ket noi:', err.message);
});

mqttClient.on('message', (topic, message) => {
  if (topic === TOPIC_TELEMETRY) {
    try {
      const data = JSON.parse(message.toString());
      latestState = {
        ...latestState,
        ...data,
        config: {
          ...latestState.config,
          ...(data.config || {})
        },
        online: true,
        lastSeen: Date.now()
      };
      io.emit('telemetry', latestState);
    } catch (e) {
      console.error('[JSON] Loi du lieu:', e.message);
    }
  }
});

// Kiểm tra trạng thái Online (mất tín hiệu > 6 giây -> Offline)
setInterval(() => {
  if (latestState.online && Date.now() - latestState.lastSeen > 6000) {
    latestState.online = false;
    io.emit('telemetry', latestState);
  }
}, 2000);

// ================= SOCKET.IO GIAO TIẾP VỚI TRÌNH DUYỆT =================
io.on('connection', (socket) => {
  console.log('[WEB] Client ket noi:', socket.id);
  socket.emit('telemetry', latestState);

  // Điều khiển Cửa 1, Cửa 2, LED
  socket.on('control', (payload) => {
    console.log('[CONTROL]', payload);
    latestState = { ...latestState, ...payload };
    io.emit('telemetry', latestState);
    mqttClient.publish(TOPIC_CONTROL, JSON.stringify(payload));
  });

  // Cập nhật cấu hình chế độ Auto
  socket.on('config', (payload) => {
    console.log('[CONFIG]', payload);
    latestState.config = { ...latestState.config, ...payload };
    io.emit('telemetry', latestState);
    mqttClient.publish(TOPIC_CONFIG, JSON.stringify(payload));
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`[SERVER] Dang chay tai cong ${PORT}`);
});

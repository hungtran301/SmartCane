/**
 * server.js
 * Express + Socket.IO + MQTT bridge
 *
 * - load .env
 * - serves ./public
 * - endpoints: /trigger-gps, /trigger-image (publish "get data" to ToanVo/Button)
 * - forwards MQTT messages to clients via Socket.IO as { topic, payload }
 * - if message arrives on ToanVo/ImageSend (raw base64), server wraps it into
 *   {"url":"data:<mime>;base64,<base64>"} and emits it as topic ToanVo/Data
 * - optionally saves received images to disk (if SAVE_IMAGES=true) under public/uploads
 * - supports simple simulation when SIMULATE=true (reads IMAGE_PATH and publishes)
 */

require('dotenv').config();

const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const mqtt = require('mqtt');
const { Server } = require('socket.io');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '3000', 10);
const MQTT_URL = process.env.MQTT_URL || 'mqtt://localhost:1883';
const SIMULATE = (process.env.SIMULATE || 'false').toLowerCase() === 'true';
const IMAGE_PATH = process.env.IMAGE_PATH || path.join(__dirname, 'test.jpg');
const DEVICE_ID = process.env.DEVICE_ID || 'ToanVo';
const SAVE_IMAGES = (process.env.SAVE_IMAGES || 'false').toLowerCase() === 'true';
const UPLOADS_DIR = path.join(__dirname, 'public', 'uploads');

const TOPIC_PREFIX = DEVICE_ID; // e.g. ToanVo
const TOPIC_GPS = `${TOPIC_PREFIX}/GPS`;
const TOPIC_DATA = `${TOPIC_PREFIX}/Data`;
const TOPIC_COMMAND = `${TOPIC_PREFIX}/Command`;
const TOPIC_STATUS = `${TOPIC_PREFIX}/Status`;
const TOPIC_IMAGE_SEND = `${TOPIC_PREFIX}/ImageSend`;
const TOPIC_BUTTON = `${TOPIC_PREFIX}/Button`; // Pi listens for "get data"

if (SAVE_IMAGES) {
  try {
    fs.mkdirSync(UPLOADS_DIR, { recursive: true });
    console.log('[SERVER] ensured uploads dir exists:', UPLOADS_DIR);
  } catch (err) {
    console.warn('[SERVER] could not create uploads dir', err);
  }
}

const app = express();
app.use(express.json({ limit: '10mb' }));
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const mqttOptions = { reconnectPeriod: 2000 };
const mqttClient = mqtt.connect(MQTT_URL, mqttOptions);

mqttClient.on('connect', () => {
  console.log(`[MQTT] connected to ${MQTT_URL}`);
  const topics = [TOPIC_GPS, TOPIC_DATA, TOPIC_IMAGE_SEND, TOPIC_COMMAND, TOPIC_STATUS, TOPIC_BUTTON];
  mqttClient.subscribe(topics, { qos: 0 }, (err, granted) => {
    if (err) {
      console.error('[MQTT] subscribe error', err);
    } else {
      console.log('[MQTT] subscribed to', granted.map(g => g.topic).join(', '));
    }
  });
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] error', err);
});

function detectImageMimeFromBase64(b64) {
  if (!b64 || typeof b64 !== 'string') return 'application/octet-stream';
  const t = b64.trim();
  if (t.startsWith('/9j/')) return 'image/jpeg';
  if (t.startsWith('iVBOR')) return 'image/png';
  if (t.startsWith('R0lG')) return 'image/gif';
  return 'image/jpeg';
}

function saveBase64ImageToDisk(base64Payload, mime) {
  try {
    if (!SAVE_IMAGES) return null;
    const extMap = { 'image/jpeg': 'jpg', 'image/png': 'png', 'image/gif': 'gif' };
    const ext = extMap[mime] || 'bin';
    const filename = `${Date.now()}-${crypto.randomBytes(4).toString('hex')}.${ext}`;
    const filepath = path.join(UPLOADS_DIR, filename);
    fs.writeFileSync(filepath, Buffer.from(base64Payload, 'base64'));
    return `/uploads/${filename}`;
  } catch (err) {
    console.error('[SERVER] saveBase64ImageToDisk error', err);
    return null;
  }
}

// =============== MQTT MESSAGE HANDLER ===============
mqttClient.on('message', (topic, messageBuffer) => {
  const payload = messageBuffer ? messageBuffer.toString() : '';

  // Special case: ImageSend
  if (topic === TOPIC_IMAGE_SEND) {
    try {
      const mime = detectImageMimeFromBase64(payload);
      let emitPayloadObj = { url: `data:${mime};base64,${payload}` };

      if (SAVE_IMAGES) {
        const savedPath = saveBase64ImageToDisk(payload, mime);
        if (savedPath) emitPayloadObj = { url: savedPath, saved: true };
      }

      const wrapped = JSON.stringify(emitPayloadObj);
      io.emit('mqtt', { topic: TOPIC_DATA, payload: wrapped });
      console.log('[SERVER] Wrapped ImageSend -> Data and emitted to clients');
    } catch (err) {
      console.error('[SERVER] error wrapping image payload', err);
    }
    return; // IMPORTANT: stop here, don't emit raw ImageSend
  }

  // Normal: emit raw for all other topics
  io.emit('mqtt', { topic, payload });

  if (topic === TOPIC_BUTTON) {
    console.log('[MQTT] BUTTON message:', payload.substring(0, 200));
  }
  if (topic === TOPIC_COMMAND && SIMULATE) {
    handleCommand(payload);
  }
});

// =============== HTTP ENDPOINTS ===============
app.get('/trigger-gps', (req, res) => {
  mqttClient.publish(TOPIC_COMMAND, 'get_gps', { qos: 0 }, (err) => {
    if (err) {
      console.error('[MQTT TX] publish get_gps error', err);
      return res.status(500).json({ status: 'error' });
    }
    console.log('[MQTT TX] Published get_gps to', TOPIC_COMMAND);
    return res.json({ status: 'ok' });
  });
});

app.get('/trigger-image', (req, res) => {
  mqttClient.publish(TOPIC_BUTTON, 'get data', { qos: 0 }, (err) => {
    if (err) {
      console.error('[MQTT TX] publish "get data" error', err);
      return res.status(500).json({ status: 'error' });
    }
    console.log('[MQTT TX] Published "get data" to', TOPIC_BUTTON);
    return res.json({ status: 'ok' });
  });
});

// =============== SOCKET.IO ===============
io.on('connection', (socket) => {
  console.log('[IO] client connected', socket.id);
  socket.on('disconnect', () => console.log('[IO] client disconnected', socket.id));
});

// =============== SIMULATOR (optional) ===============
function publishGpsSim() {
  const sample = {
    latitude: (10.762622 + (Math.random() - 0.5) * 0.01).toFixed(6),
    longitude: (106.660172 + (Math.random() - 0.5) * 0.01).toFixed(6),
    utc_time: new Date().toISOString()
  };
  mqttClient.publish(TOPIC_GPS, JSON.stringify(sample), { qos: 0 });
  console.log('[SIM] published GPS', sample);
}

function publishImageSim() {
  if (!fs.existsSync(IMAGE_PATH)) {
    console.warn(`[SIM] IMAGE_PATH ${IMAGE_PATH} not found`);
    return;
  }
  const buf = fs.readFileSync(IMAGE_PATH);
  mqttClient.publish(TOPIC_IMAGE_SEND, buf.toString('base64'), { qos: 0 });
  console.log('[SIM] published IMAGE to', TOPIC_IMAGE_SEND);
}

function handleCommand(cmd) {
  const c = (cmd || '').trim();
  console.log('[SIM] handleCommand', c);
  if (c === 'get_gps') setTimeout(publishGpsSim, 500);
  else if (c === 'get_image') setTimeout(publishImageSim, 800);
}

if (SIMULATE) {
  console.log('[SIM] Simulator enabled');
  setInterval(publishGpsSim, 10_000);
}

// =============== START SERVER ===============
function startServer(port) {
  const s = server.listen(port, () => {
    console.log(`[HTTP] Server listening on http://localhost:${port}`);
  });
  s.on('error', (err) => {
    if (err.code === 'EADDRINUSE') {
      console.warn(`[HTTP] Port ${port} in use, trying ${port + 1}`);
      startServer(port + 1);
    } else {
      console.error('[HTTP] server error', err);
      process.exit(1);
    }
  });
}
startServer(PORT);

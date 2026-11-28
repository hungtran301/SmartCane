/**
 * simulator.js
 * Standalone MQTT simulator for ToanVo topics.
 *
 * Loads .env if present for config.
 *
 * Usage:
 *   node simulator.js
 * or with env override:
 *   MQTT_URL='mqtt://3.25.112.140:1883' DEVICE_ID='device01' GPS_INTERVAL_SEC=30 IMAGE_PATH='./sample.png' node simulator.js
 */

require('dotenv').config();

const mqtt = require('mqtt');
const fs = require('fs');
const path = require('path');

const MQTT_URL = process.env.MQTT_URL || 'mqtt://3.25.112.140:1883';
const DEVICE_ID = process.env.DEVICE_ID || 'sim-device';
const GPS_INTERVAL_SEC = Number(process.env.GPS_INTERVAL_SEC || 0);
const IMAGE_PATH = process.env.IMAGE_PATH || null;

const TOPIC_GPS = 'ToanVo/GPS';
const TOPIC_DATA = 'ToanVo/Data';
const TOPIC_COMMAND = 'ToanVo/Command';
const TOPIC_STATUS = 'ToanVo/Status';

console.log('--- Standalone MQTT Device Simulator ---');
console.log('[CONFIG] Device ID:', DEVICE_ID);
console.log('[CONFIG] MQTT Broker:', MQTT_URL);

const FALLBACK_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR4nGNgYAAAAAMAASsJTYQAAAAASUVORK5CYII=';

let imageBase64 = FALLBACK_BASE64;
if (IMAGE_PATH) {
  try {
    const buf = fs.readFileSync(path.resolve(IMAGE_PATH));
    imageBase64 = buf.toString('base64');
    console.log('[SIM] Loaded image from', IMAGE_PATH);
  } catch (e) {
    console.warn('[SIM] Could not read IMAGE_PATH, using fallback');
  }
}

const client = mqtt.connect(MQTT_URL, {
  clientId: `simulator_${DEVICE_ID}_${Math.floor(Math.random() * 10000)}`,
  reconnectPeriod: 3000
});

client.on('connect', () => {
  console.log('[SIM] Connected to MQTT', MQTT_URL);
  client.subscribe(TOPIC_COMMAND, (err) => {
    if (err) console.error('[SIM] subscribe error', err);
    else console.log('[SIM] Subscribed to', TOPIC_COMMAND);
  });
  // publish initial status
  client.publish(TOPIC_STATUS, JSON.stringify({ device: DEVICE_ID, status: 'online', ts: new Date().toISOString() }));
});

client.on('message', (topic, message) => {
  const payload = message.toString();
  console.log(`[SIM RX] ${topic} -> ${payload}`);
  let cmd = payload;
  try {
    const parsed = JSON.parse(payload);
    if (parsed && parsed.action) cmd = parsed.action;
  } catch (e) {
    // not JSON
  }
  cmd = String(cmd).trim();
  if (cmd === 'get_gps') {
    setTimeout(publishGPS, 200 + Math.random() * 800);
  } else if (cmd === 'get_image') {
    setTimeout(publishImage, 300 + Math.random() * 900);
  }
});

client.on('reconnect', () => console.log('[SIM] Reconnecting...'));
client.on('error', (e) => console.error('[SIM] Error', e && e.message ? e.message : e));
client.on('close', () => console.log('[SIM] Connection closed'));

function makeGPS() {
  const baseLat = 10.762622;
  const baseLon = 106.660172;
  const lat = baseLat + (Math.random() - 0.5) * 0.01;
  const lon = baseLon + (Math.random() - 0.5) * 0.01;
  return {
    device: DEVICE_ID,
    loc: `${lat.toFixed(6)},${lon.toFixed(6)}`,
    city: 'Ho Chi Minh',
    country: 'VN',
    ip: `192.168.1.${Math.floor(Math.random() * 200) + 1}`,
    ts: new Date().toISOString()
  };
}

function publishGPS() {
  const g = makeGPS();
  client.publish(TOPIC_GPS, JSON.stringify(g), (err) => {
    if (err) console.error('[SIM] publish gps err', err);
    else console.log('[SIM] Published GPS', g.loc);
  });
}

function publishImage() {
  const obj = {
    device: DEVICE_ID,
    filename: `img_${Date.now()}.png`,
    ts: new Date().toISOString(),
    url: `data:image/png;base64,${imageBase64}`
  };
  client.publish(TOPIC_DATA, JSON.stringify(obj), (err) => {
    if (err) console.error('[SIM] publish image err', err);
    else console.log('[SIM] Published image', obj.filename);
  });
}

// optional periodic GPS publishing
if (GPS_INTERVAL_SEC > 0) {
  setInterval(() => {
    publishGPS();
  }, GPS_INTERVAL_SEC * 1000);
  console.log('[SIM] Periodic GPS every', GPS_INTERVAL_SEC, 'sec');
}

// graceful shutdown
process.on('SIGINT', () => {
  console.log('[SIM] SIGINT, shutting down');
  client.publish(TOPIC_STATUS, JSON.stringify({ device: DEVICE_ID, status: 'offline', ts: new Date().toISOString() }), {}, () => {
    client.end(true, () => process.exit(0));
  });
});

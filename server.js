const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);

// पिंग इंटरवल कम रखा है ताकि कनेक्शन कभी न सोए और तुरंत रीकनेक्ट हो
const io = new Server(server, {
  cors: { origin: '*' },
  pingInterval: 10000,
  pingTimeout: 5000,
  maxHttpBufferSize: 15e6
});

app.use(express.json({ limit: '15mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// बिना किसी पिन या कोड के डिफ़ॉल्ट चैनल
const DEFAULT_DEVICE_ID = 'default-phone-a';

// सर्वर को जिंदा रखने के लिए हेल्थ-चेक रूट (UptimeRobot आदि के लिए)
app.get('/ping', (req, res) => res.status(200).send('ALIVE'));

// ऑनलाइन डिवाइसों की लिस्ट रखने के लिए
const onlineDevices = new Map();

function resolveChannel(deviceId) {
  return deviceId || DEFAULT_DEVICE_ID;
}

io.on('connection', (socket) => {
  console.log('कनेक्ट हुआ:', socket.id);

  // बिना कोड/पिन के डिफ़ॉल्ट रूम में जुड़ने का सीधा इवेंट
  socket.on('join-room', (roomName) => {
    const channelId = resolveChannel(roomName);
    socket.deviceId = channelId;
    socket.join(channelId);
    socket.emit('host-status', { online: onlineDevices.has(channelId), deviceId: channelId });
  });

  // डिवाइस या कंट्रोलर का स्थायी (Persistent) रजिस्ट्रेशन (डिफ़ॉल्ट आईडी के साथ)
  socket.on('register-device', ({ deviceId, role } = {}) => {
    const channelId = resolveChannel(deviceId);
    socket.deviceId = channelId;
    socket.role = role || 'controller';
    socket.join(channelId);

    if (socket.role === 'host') {
      onlineDevices.set(channelId, socket.id);
      io.to(channelId).emit('host-status', { online: true, deviceId: channelId });
      socket.to(channelId).emit('start-stream', { deviceId: channelId });
      console.log(`Host डिवाइस ऑनलाइन (डिफ़ॉल्ट): ${channelId}`);
    } else if (socket.role === 'controller') {
      const isHostOnline = onlineDevices.has(channelId);
      socket.emit('host-status', { online: isHostOnline, deviceId: channelId });
      if (isHostOnline) {
        socket.to(channelId).emit('start-stream', { deviceId: channelId });
      }
    }
  });

  // WebRTC सिग्नलिंग (Offer, Answer, ICE)
  socket.on('offer', (data = {}) => {
    const channelId = resolveChannel(data.deviceId || socket.deviceId);
    socket.to(channelId).emit('offer', { ...data, deviceId: channelId });
  });

  socket.on('answer', (data = {}) => {
    const channelId = resolveChannel(data.deviceId || socket.deviceId);
    socket.to(channelId).emit('answer', { ...data, deviceId: channelId });
  });

  socket.on('ice-candidate', (data = {}) => {
    const channelId = resolveChannel(data.deviceId || socket.deviceId);
    socket.to(channelId).emit('ice-candidate', { ...data, deviceId: channelId });
  });

  // कंट्रोलर द्वारा वीडियो रिक्वेस्ट (बिना पिन के सीधा ट्रिगर)
  socket.on('request-stream', (data = {}) => {
    const channelId = resolveChannel(data.deviceId || socket.deviceId);
    socket.to(channelId).emit('start-stream', { deviceId: channelId });
  });

  // डैशबोर्ड से भेजी गई कमांड (ऐप खोलना, सेटिंग्स/ऐप्स/स्टोरेज/लोकेशन/स्वाइप आदि)
  socket.on('send_command', (payload = {}, ackCb) => {
    const channelId = resolveChannel(payload.deviceId || socket.deviceId);
    const cmd = {
      cmdId: payload.cmdId || `cmd_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
      action: payload.action || payload.type,
      ...payload,
      deviceId: channelId,
      timestamp: Date.now()
    };

    io.to(channelId).emit('phone-command', cmd);
    io.to(channelId).emit('device_status', {
      cmdId: cmd.cmdId,
      action: cmd.action,
      state: 'sent',
      message: 'Command have a send',
      timestamp: Date.now()
    });

    if (typeof ackCb === 'function') {
      ackCb({ ok: true, cmdId: cmd.cmdId });
    }
  });

  // फ़ोन A से आने वाला स्टेटस / ऐप्स / सेटिंग्स / स्टोरेज डेटा
  socket.on('device_status', (statusPayload = {}) => {
    const channelId = resolveChannel(statusPayload.deviceId || socket.deviceId);
    io.to(channelId).emit('device_status', statusPayload);
  });

  socket.on('disconnect', () => {
    if (socket.role === 'host') {
      const channelId = resolveChannel(socket.deviceId);
      if (onlineDevices.get(channelId) === socket.id) {
        onlineDevices.delete(channelId);
        io.to(channelId).emit('host-status', { online: false, deviceId: channelId });
        console.log(`Host ऑफलाइन हुआ: ${channelId}`);
      }
    }
  });
});

const PORT = process.env.PORT || 5000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`Always-On अल्ट्रा-फास्ट सर्वर पोर्ट ${PORT} पर चालू है... (Default Channel: ${DEFAULT_DEVICE_ID})`);
});
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: '*' },
  pingInterval: 10000,
  pingTimeout: 5000,
  maxHttpBufferSize: 15e6
});

app.use(express.json({ limit: '15mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const DEFAULT_DEVICE_ID = 'default-phone-a';
const onlineDevices = new Map();

function resolveChannel(deviceId) {
  return String(deviceId || DEFAULT_DEVICE_ID).trim() || DEFAULT_DEVICE_ID;
}

app.get('/ping', (req, res) => res.status(200).send('ALIVE'));

io.on('connection', (socket) => {
  console.log('कनेक्ट हुआ:', socket.id);

  socket.on('join-room', (roomName) => {
    const channelId = resolveChannel(roomName);
    socket.deviceId = channelId;
    socket.join(channelId);

    const hostOnline = onlineDevices.has(channelId);
    console.log(`[ROOM] join-room | socket=${socket.id} | room=${channelId} | hostOnline=${hostOnline}`);
    socket.emit('host-status', { online: hostOnline, deviceId: channelId });
  });

  socket.on('register-device', ({ deviceId, role } = {}) => {
    const channelId = resolveChannel(deviceId);
    socket.deviceId = channelId;
    socket.role = role || 'controller';
    socket.join(channelId);

    console.log(`[REG] socket=${socket.id} | role=${socket.role} | room=${channelId}`);

    if (socket.role === 'host') {
      onlineDevices.set(channelId, socket.id);
      io.to(channelId).emit('host-status', { online: true, deviceId: channelId });
      socket.to(channelId).emit('start-stream', { deviceId: channelId, lens: 'back', audioOnly: false });
      console.log(`Host डिवाइस ऑनलाइन: ${channelId}`);
    } else {
      const isHostOnline = onlineDevices.has(channelId);
      socket.emit('host-status', { online: isHostOnline, deviceId: channelId });
      if (isHostOnline) {
        socket.to(channelId).emit('start-stream', { deviceId: channelId, lens: 'back', audioOnly: false });
      }
    }
  });

  function relaySignal(eventName, data = {}) {
    const channelId = resolveChannel(data.deviceId || data.room || socket.deviceId);
    const channel = data.channel === 'screen' ? 'screen' : 'camera';
    const signal = data.signal || data.offer || data.answer || data.candidate || data;

    const roomSize = io.sockets.adapter.rooms.get(channelId)?.size || 0;
    console.log(
      `[SIG] ${eventName} | from=${socket.id} | role=${socket.role || 'unknown'} | room=${channelId} | peers=${roomSize} | ch=${channel}`
    );

    socket.to(channelId).emit(eventName, {
      ...data,
      deviceId: channelId,
      room: channelId,
      channel,
      signal
    });
  }

  socket.on('offer', (data = {}) => relaySignal('offer', data));
  socket.on('answer', (data = {}) => relaySignal('answer', data));
  socket.on('ice-candidate', (data = {}) => relaySignal('ice-candidate', data));

  socket.on('request-stream', (data = {}) => {
    const channelId = resolveChannel(data.deviceId || socket.deviceId);
    const lens = data.lens === 'front' ? 'front' : 'back';
    const audioOnly = Boolean(data.audioOnly);

    console.log(`[STREAM] request-stream | from=${socket.id} | room=${channelId} | lens=${lens} | audioOnly=${audioOnly}`);

    socket.to(channelId).emit('start-stream', {
      deviceId: channelId,
      lens,
      audioOnly
    });
  });

  socket.on('send_command', (payload = {}, ackCb) => {
    const channelId = resolveChannel(payload.deviceId || socket.deviceId);
    const action = payload.action || payload.type || 'unknown';
    const cmd = {
      cmdId: payload.cmdId || `cmd_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`,
      ...payload,
      action,
      deviceId: channelId,
      timestamp: Date.now()
    };

    console.log(`[CMD] ${action} | from=${socket.id} | room=${channelId} | cmdId=${cmd.cmdId}`);

    io.to(channelId).emit('phone-command', cmd);
    io.to(channelId).emit('device_status', {
      cmdId: cmd.cmdId,
      action: cmd.action,
      deviceId: channelId,
      state: 'sent',
      message: 'Command have a send',
      timestamp: Date.now()
    });

    if (typeof ackCb === 'function') ackCb({ ok: true, cmdId: cmd.cmdId });
  });

  socket.on('device_status', (statusPayload = {}) => {
    const channelId = resolveChannel(statusPayload.deviceId || socket.deviceId);
    io.to(channelId).emit('device_status', {
      ...statusPayload,
      deviceId: channelId
    });
  });

  socket.on('disconnect', () => {
    console.log('डिस्कनेक्ट हुआ:', socket.id, '| role:', socket.role || 'unknown');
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
  console.log(`Server running on ${PORT} (Default: ${DEFAULT_DEVICE_ID})`);
});

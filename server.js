const express = require('express');
const http = require('http');
const path = require('path');
const cors = require('cors');
const { Server } = require('socket.io');

const app = express();
app.use(cors());
app.use(express.json({ limit: '50mb' }));
app.use(express.static(path.join(__dirname, 'public')));

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  },
  maxHttpBufferSize: 50 * 1024 * 1024,
  pingTimeout: 25000,
  pingInterval: 10000
});

// Track connected host phones per room/deviceId
const roomHosts = new Map();

function getHostStatusPayload(roomId) {
  const hostSet = roomHosts.get(roomId);
  return {
    deviceId: roomId,
    room: roomId,
    online: Boolean(hostSet && hostSet.size > 0),
    hostCount: hostSet ? hostSet.size : 0,
    timestamp: Date.now()
  };
}

function broadcastHostStatus(roomId) {
  io.to(roomId).emit('host-status', getHostStatusPayload(roomId));
}

// Keep-alive & health routes (Matches RemoteForegroundService.kt /ping)
app.get('/ping', (req, res) => {
  res.status(200).json({
    ok: true,
    status: 'alive',
    uptimeSec: Math.round(process.uptime()),
    timestamp: Date.now()
  });
});

app.get('/health', (req, res) => {
  res.status(200).json({
    ok: true,
    activeRooms: roomHosts.size,
    timestamp: Date.now()
  });
});

io.on('connection', (socket) => {
  socket.data.rooms = new Set();
  socket.data.role = 'unknown';

  socket.on('join-room', (roomId) => {
    const cleanRoom = String(roomId || 'default-phone-a').trim();
    socket.join(cleanRoom);
    socket.data.rooms.add(cleanRoom);
    socket.emit('host-status', getHostStatusPayload(cleanRoom));
    broadcastHostStatus(cleanRoom);
  });

  socket.on('register-device', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    const role = String(payload.role || 'controller').trim().toLowerCase();

    socket.join(cleanRoom);
    socket.data.rooms.add(cleanRoom);
    socket.data.role = role;
    socket.data.deviceId = cleanRoom;

    if (role === 'host') {
      if (!roomHosts.has(cleanRoom)) {
        roomHosts.set(cleanRoom, new Set());
      }
      roomHosts.get(cleanRoom).add(socket.id);
      console.log(`[HOST ONLINE] room=${cleanRoom} socket=${socket.id}`);
    } else {
      console.log(`[CONTROLLER JOINED] room=${cleanRoom} socket=${socket.id}`);
    }

    socket.emit('host-status', getHostStatusPayload(cleanRoom));
    broadcastHostStatus(cleanRoom);
  });

  // Dashboard -> Phone commands (matches HTML sendCommand -> socket.emit('send_command'))
  function relayPhoneCommand(payload = {}) {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('phone-command', payload);
  }

  socket.on('send_command', relayPhoneCommand);
  socket.on('command', relayPhoneCommand);

  // Phone -> Dashboard responses, diagnostics, screen_state, snapshots, location
  socket.on('device_status', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('device_status', payload);
  });

  // WebRTC Signaling Relay (Camera & Screen channels)
  socket.on('offer', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('offer', payload);
  });

  socket.on('answer', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('answer', payload);
  });

  socket.on('ice-candidate', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('ice-candidate', payload);
  });

  socket.on('start-stream', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('start-stream', payload);
  });

  socket.on('stop-stream', (payload = {}) => {
    const cleanRoom = String(payload.room || payload.deviceId || 'default-phone-a').trim();
    socket.to(cleanRoom).emit('stop-stream', payload);
  });

  socket.on('disconnect', (reason) => {
    if (socket.data.role === 'host') {
      for (const roomId of socket.data.rooms) {
        const hostSet = roomHosts.get(roomId);
        if (hostSet) {
          hostSet.delete(socket.id);
          if (hostSet.size === 0) {
            roomHosts.delete(roomId);
          }
          broadcastHostStatus(roomId);
        }
      }
      console.log(`[HOST OFFLINE] socket=${socket.id} reason=${reason}`);
    }
  });
});

// Safe SPA fallback for Express 4 & 5
app.use((req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});

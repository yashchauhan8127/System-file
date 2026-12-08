'use strict';

const express    = require('express');
const cors       = require('cors');
const http       = require('http');
const path       = require('path');
const fs         = require('fs');
const { Server } = require('socket.io');
const { Pool }   = require('pg');
const WebSocket  = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const app    = express();
const server = http.createServer(app);
const io     = new Server(server, { cors: { origin: '*' } });

app.use(cors());
app.use(express.json({ limit: '10mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ========================================
// WEBRTC SCREEN SHARE SIGNALING (/ws)
// ========================================

const screenSessions = new Map();

const wss = new WebSocket.Server({
    noServer: true,
    maxPayload: 64 * 1024
});

function wsSend(client, message) {
    if (client && client.readyState === WebSocket.OPEN) {
        client.send(JSON.stringify(message));
    }
}

server.on('upgrade', (request, socket, head) => {
    let pathname;

    try {
        pathname = new URL(
            request.url,
            `http://${request.headers.host || 'localhost'}`
        ).pathname;
    } catch {
        socket.destroy();
        return;
    }

    if (pathname !== '/ws') return;

    wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit('connection', ws, request);
    });
});

wss.on('connection', (ws) => {

    let role = null;
    let sessionCode = null;

    ws.on('message', (raw) => {

        let msg;

        try {
            msg = JSON.parse(raw.toString());
        } catch {
            wsSend(ws, {
                type: 'error',
                message: 'Invalid JSON'
            });
            return;
        }

        if (!role && msg.type === 'register-device') {

            const code = String(msg.sessionCode || '');

            if (!/^[A-HJ-NP-Z2-9]{10}$/.test(code)) {
                wsSend(ws, {
                    type: 'error',
                    message: 'Invalid session code'
                });
                return;
            }

            let room = screenSessions.get(code);

            if (!room) {
                room = {
                    device: null,
                    viewer: null,
                    deviceId: String(msg.deviceId || 'default')
                };

                screenSessions.set(code, room);
            }

            if (
                room.device &&
                room.device.readyState === WebSocket.OPEN
            ) {
                wsSend(ws, {
                    type: 'error',
                    message: 'Device already connected'
                });
                return;
            }

            role = 'device';
            sessionCode = code;

            room.device = ws;
            room.deviceId = String(msg.deviceId || 'default');

            wsSend(ws, {
                type: 'registered',
                deviceId: room.deviceId
            });

            if (
                room.viewer &&
                room.viewer.readyState === WebSocket.OPEN
            ) {
                wsSend(ws, {
                    type: 'viewer-joined'
                });
            }

            return;
        }

        if (!role && msg.type === 'join-viewer') {

            const code = String(msg.sessionCode || '');

            if (!/^[A-HJ-NP-Z2-9]{10}$/.test(code)) {
                wsSend(ws, {
                    type: 'error',
                    message: 'Invalid session code'
                });
                return;
            }

            const room = screenSessions.get(code);

            if (
                !room ||
                !room.device ||
                room.device.readyState !== WebSocket.OPEN
            ) {
                wsSend(ws, {
                    type: 'error',
                    message: 'Device not connected'
                });
                return;
            }

            if (
                room.viewer &&
                room.viewer.readyState === WebSocket.OPEN
            ) {
                wsSend(ws, {
                    type: 'error',
                    message: 'Viewer already connected'
                });
                return;
            }

            role = 'viewer';
            sessionCode = code;
            room.viewer = ws;

            wsSend(ws, {
                type: 'joined',
                deviceId: room.deviceId
            });

            wsSend(room.device, {
                type: 'viewer-joined'
            });

            return;
        }

        if (!role || !sessionCode) return;

        const room = screenSessions.get(sessionCode);

        if (!room) return;

        if (role === 'device') {

            if (
                ['offer', 'ice-candidate', 'status'].includes(msg.type)
            ) {
                wsSend(room.viewer, msg);
            }

            return;
        }

        if (role === 'viewer') {

            if (
                ['answer', 'ice-candidate', 'stop-share'].includes(msg.type)
            ) {
                wsSend(room.device, msg);
            }
        }
    });

    ws.on('close', () => {

        if (!sessionCode) return;

        const room = screenSessions.get(sessionCode);

        if (!room) return;

        if (role === 'device' && room.device === ws) {

            room.device = null;

            wsSend(room.viewer, {
                type: 'device-left'
            });

        } else if (role === 'viewer' && room.viewer === ws) {

            room.viewer = null;

            wsSend(room.device, {
                type: 'viewer-left'
            });
        }

        if (!room.device && !room.viewer) {
            screenSessions.delete(sessionCode);
        }
    });

    ws.on('error', (error) => {
        console.error('Screen signaling error:', error.message);
    });
});

// ========================================
// DATABASE & EXISTING ROUTES
// ========================================

const memoryHistory         = [];
const monitorMemory         = {};
const pendingCommandsMemory = {};
const MAX_MEMORY_POINTS     = 2000;
const MAX_HISTORY_LIMIT     = 5000;

let pool    = null;
let dbReady = false;

if (process.env.DATABASE_URL) {
    pool = new Pool({
        connectionString: process.env.DATABASE_URL,
        ssl: { rejectUnauthorized: false },
        max: 5,
        idleTimeoutMillis:       30000,
        connectionTimeoutMillis: 10000
    });
    pool.on('error', err => console.error('PG pool error:', err.message));
} else {
    console.warn('DATABASE_URL not set - using memory.');
}

async function ensureDatabase() {
    if (dbReady) return true;
    if (!pool)   return false;
    try {
        await pool.query(`
            CREATE TABLE IF NOT EXISTS location_points (
                id          BIGSERIAL PRIMARY KEY,
                latitude    DOUBLE PRECISION NOT NULL,
                longitude   DOUBLE PRECISION NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                accuracy    DOUBLE PRECISION,
                speed       DOUBLE PRECISION,
                bearing     DOUBLE PRECISION,
                device_id   VARCHAR(100) NOT NULL DEFAULT 'default',
                payload     JSONB NOT NULL DEFAULT '{}'
            );
            CREATE INDEX IF NOT EXISTS loc_time_idx ON location_points (recorded_at DESC);

            CREATE TABLE IF NOT EXISTS monitor_snapshots (
                id          BIGSERIAL PRIMARY KEY,
                data_type   VARCHAR(20) NOT NULL,
                data        JSONB NOT NULL,
                device_id   VARCHAR(100) NOT NULL DEFAULT 'default',
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS mon_type_idx ON monitor_snapshots (data_type, recorded_at DESC);

            CREATE TABLE IF NOT EXISTS device_commands (
                id          BIGSERIAL PRIMARY KEY,
                command_id  VARCHAR(60) UNIQUE NOT NULL,
                device_id   VARCHAR(100) NOT NULL DEFAULT 'default',
                action      VARCHAR(50) NOT NULL,
                params      JSONB NOT NULL DEFAULT '{}',
                status      VARCHAR(20) NOT NULL DEFAULT 'pending',
                result      JSONB,
                created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                expires_at  TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '30 minutes')
            );
            CREATE INDEX IF NOT EXISTS cmd_device_idx ON device_commands (device_id, status, expires_at);
        `);
        await pool.query(`
            ALTER TABLE device_commands
                ADD COLUMN IF NOT EXISTS expires_at
                TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '30 minutes');
        `);
        dbReady = true;
        console.log('PostgreSQL ready.');
        return true;
    } catch (err) {
        console.error('DB init error:', err.message);
        return false;
    }
}

io.on('connection',    socket => console.log('Dashboard connected:',    socket.id));
io.on('connection',    socket => socket.on('disconnect', () => console.log('Dashboard disconnected:', socket.id)));
ensureDatabase().catch(err => console.error('DB startup error:', err.message));

function validCoord(v, min, max) {
    if (v === null || v === undefined || v === '') return false;
    const n = Number(v);
    return Number.isFinite(n) && n >= min && n <= max;
}
function finiteOpt(v) {
    if (v === null || v === undefined || v === '') return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
}
function parseTs(v) {
    if (!v) return new Date();
    if (typeof v === 'number' || /^\d+$/.test(String(v))) {
        let n = Number(v);
        if (n > 0 && n < 1e11) n *= 1000;
        const d = new Date(n);
        if (!isNaN(d.getTime())) return d;
    }
    const d = new Date(v);
    return isNaN(d.getTime()) ? new Date() : d;
}
function normalizeLoc(body) {
    return {
        ...body,
        latitude:  Number(body.latitude),
        longitude: Number(body.longitude),
        timestamp: parseTs(body.timestamp).getTime(),
        accuracy:  finiteOpt(body.accuracy),
        speed:     finiteOpt(body.speed),
        bearing:   finiteOpt(body.bearing),
        deviceId:  body.deviceId || 'default'
    };
}
function rowToPoint(row) {
    const p = row.payload || {};
    return {
        ...p,
        id:        row.id,
        latitude:  Number(row.latitude),
        longitude: Number(row.longitude),
        timestamp: row.recorded_at ? new Date(row.recorded_at).getTime() : Number(p.timestamp) || Date.now(),
        accuracy:  row.accuracy != null ? Number(row.accuracy) : finiteOpt(p.accuracy),
        speed:     row.speed    != null ? Number(row.speed)    : finiteOpt(p.speed),
        bearing:   row.bearing  != null ? Number(row.bearing)  : finiteOpt(p.bearing),
        deviceId:  row.device_id || p.deviceId || 'default'
    };
}
async function saveLocation(data) {
    if (!pool) {
        memoryHistory.push(data);
        if (memoryHistory.length > MAX_MEMORY_POINTS)
            memoryHistory.splice(0, memoryHistory.length - MAX_MEMORY_POINTS);
        return data;
    }
    const ready = await ensureDatabase();
    if (!ready) throw new Error('DB unavailable');
    const result = await pool.query(
        `INSERT INTO location_points (latitude,longitude,recorded_at,accuracy,speed,bearing,device_id,payload)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb)
         RETURNING id,latitude,longitude,recorded_at,accuracy,speed,bearing,device_id,payload`,
        [data.latitude, data.longitude, new Date(data.timestamp),
         data.accuracy, data.speed, data.bearing, data.deviceId, JSON.stringify(data)]
    );
    return rowToPoint(result.rows[0]);
}
function parseDateParam(v, endOfDay = false) {
    if (!v) return null;
    if (/^\d{4}-\d{2}-\d{2}$/.test(v)) {
        const d = new Date(v + (endOfDay ? 'T23:59:59.999' : 'T00:00:00.000'));
        return isNaN(d.getTime()) ? null : d;
    }
    const d = new Date(v);
    return isNaN(d.getTime()) ? null : d;
}
async function getHistory({ from, to, limit, deviceId }) {
    const safeLimit = Math.min(MAX_HISTORY_LIMIT, Math.max(1, Number(limit) || 1000));
    if (!pool) {
        let rows = memoryHistory.slice();
        const fromDate = parseDateParam(from), toDate = parseDateParam(to, true);
        if (fromDate) rows = rows.filter(p => Number(p.timestamp) >= fromDate.getTime());
        if (toDate)   rows = rows.filter(p => Number(p.timestamp) <= toDate.getTime());
        if (deviceId) rows = rows.filter(p => p.deviceId === deviceId);
        return rows.slice(-safeLimit);
    }
    const ready = await ensureDatabase();
    if (!ready) throw new Error('DB unavailable');
    const result = await pool.query(
        `SELECT id,latitude,longitude,recorded_at,accuracy,speed,bearing,device_id,payload
         FROM location_points
         WHERE ($1::timestamptz IS NULL OR recorded_at >= $1)
           AND ($2::timestamptz IS NULL OR recorded_at <= $2)
           AND ($3::text        IS NULL OR device_id   = $3)
         ORDER BY recorded_at DESC LIMIT $4`,
        [parseDateParam(from), parseDateParam(to, true), deviceId || null, safeLimit]
    );
    return result.rows.reverse().map(rowToPoint);
}
function simplify(points, max) {
    max = max || 100;
    if (points.length <= max) return points;
    const step = (points.length - 1) / (max - 1);
    return Array.from({ length: max }, (_, i) => points[Math.round(i * step)]);
}

app.post('/location', async (req, res) => {
    try {
        const body = req.body || {};
        if (!validCoord(body.latitude,-90,90) || !validCoord(body.longitude,-180,180))
            return res.status(400).json({ message: 'Invalid coordinates.' });
        const saved = await saveLocation(normalizeLoc(body));
        console.log('Location:', saved.latitude, saved.longitude, '| device:', saved.deviceId);
        io.emit('locationUpdate', saved);
        return res.status(200).json({ message: 'Location received.', point: saved });
    } catch (err) {
        console.error('Location error:', err.message);
        return res.status(503).json({ message: 'Could not save location.' });
    }
});

app.post('/monitor', async (req, res) => {
    try {
        const { type, data, timestamp, deviceId = 'default' } = req.body || {};
        if (!type || !Array.isArray(data))
            return res.status(400).json({ message: 'type and data[] required.' });
        if (!monitorMemory[deviceId]) monitorMemory[deviceId] = { calls:[], sms:[], contacts:[] };
        if (['calls','sms','contacts'].includes(type)) monitorMemory[deviceId][type] = data;
        if (pool) {
            try {
                const ready = await ensureDatabase();
                if (ready) await pool.query(
                    `INSERT INTO monitor_snapshots (data_type,data,device_id) VALUES ($1,$2::jsonb,$3)`,
                    [type, JSON.stringify(data), deviceId]
                );
            } catch (e) { console.error('Monitor persist error:', e.message); }
        }
        console.log('Monitor:', type, '(' + data.length + ') from', deviceId);
        io.emit('monitorUpdate', { type, data, deviceId, timestamp: timestamp || Date.now() });
        return res.status(200).json({ message: 'Monitor data received.' });
    } catch (err) {
        return res.status(500).json({ message: 'Monitor error.' });
    }
});

app.get('/monitor-data', async (req, res) => {
    try {
        const deviceId = req.query.deviceId || 'default';
        if (pool) {
            const ready = await ensureDatabase();
            if (ready) {
                const result = await pool.query(
                    `SELECT DISTINCT ON (data_type) data_type, data FROM monitor_snapshots
                     WHERE device_id=$1 ORDER BY data_type, recorded_at DESC`, [deviceId]
                );
                const out = { calls:[], sms:[], contacts:[] };
                result.rows.forEach(r => { out[r.data_type] = r.data; });
                return res.json(out);
            }
        }
        return res.json(monitorMemory[deviceId] || { calls:[], sms:[], contacts:[] });
    } catch (err) {
        return res.status(500).json({ message: 'Could not load monitor data.' });
    }
});

const ALLOWED_ACTIONS = ['screenshot','camera_snapshot','start_audio','stop_audio','vibrate','get_status'];

app.post('/command', async (req, res) => {
    try {
        const { action, params = {}, deviceId = 'default' } = req.body || {};
        if (!action) return res.status(400).json({ message: 'action required.' });
        if (!ALLOWED_ACTIONS.includes(action)) return res.status(400).json({ message: 'Unknown action.' });
        const commandId = Date.now() + '_' + Math.random().toString(36).slice(2,7);
        const command = { id:commandId, action, params, deviceId, createdAt:new Date().toISOString() };
        let savedToDB = false;
        if (pool) {
            try {
                const ready = await ensureDatabase();
                if (ready) {
                    await pool.query(
                        `INSERT INTO device_commands (command_id,device_id,action,params,expires_at)
                         VALUES ($1,$2,$3,$4::jsonb, NOW() + INTERVAL '30 minutes')`,
                        [commandId, deviceId, action, JSON.stringify(params)]
                    );
                    savedToDB = true;
                }
            } catch (e) { console.error('Command DB error:', e.message); }
        }
        if (!savedToDB) {
            if (!pendingCommandsMemory[deviceId]) pendingCommandsMemory[deviceId] = [];
            pendingCommandsMemory[deviceId].push(command);
            if (pendingCommandsMemory[deviceId].length > 50) pendingCommandsMemory[deviceId].shift();
        }
        io.emit('newCommand', command);
        console.log('Command:', action, '->', deviceId);
        return res.status(200).json({ message: 'Command queued.', command });
    } catch (err) {
        return res.status(500).json({ message: 'Command error.' });
    }
});

app.get('/commands', async (req, res) => {
    try {
        const deviceId = req.query.deviceId || 'default';
        if (pool) {
            const ready = await ensureDatabase();
            if (ready) {
                const result = await pool.query(
                    `UPDATE device_commands SET status='dispatched'
                     WHERE device_id=$1 AND status='pending' AND expires_at > NOW()
                     RETURNING command_id, action, params, created_at`,
                    [deviceId]
                );
                console.log('Poll', deviceId + ':', result.rows.length, 'commands');
                return res.json(result.rows.map(r => ({
                    id:r.command_id, action:r.action, params:r.params, createdAt:r.created_at
                })));
            }
        }
        const commands = (pendingCommandsMemory[deviceId] || []).slice();
        pendingCommandsMemory[deviceId] = [];
        return res.json(commands);
    } catch (err) {
        return res.status(500).json({ message: 'Commands error.' });
    }
});

app.post('/command-result', async (req, res) => {
    try {
        const { commandId, result, data, deviceId = 'default' } = req.body || {};
        console.log('Result:', commandId, '=', result, 'from', deviceId);
        if (pool && commandId) {
            try {
                const ready = await ensureDatabase();
                if (ready) await pool.query(
                    `UPDATE device_commands SET status='completed', result=$2::jsonb WHERE command_id=$1`,
                    [commandId, JSON.stringify({ result, data })]
                );
            } catch (e) { console.error('Result save error:', e.message); }
        }
        io.emit('commandResult', { commandId, result, data, deviceId, receivedAt:Date.now() });
        return res.status(200).json({ message: 'Result received.' });
    } catch (err) {
        return res.status(500).json({ message: 'Result error.' });
    }
});

app.get('/latest', async (req, res) => {
    try {
        const h = await getHistory({ limit:1, from:null, to:null, deviceId:req.query.deviceId });
        return res.json(h[h.length-1] || null);
    } catch (err) { return res.status(503).json({ message: 'Could not load latest.' }); }
});

app.get('/history', async (req, res) => {
    try {
        const h = await getHistory({ from:req.query.from, to:req.query.to, limit:req.query.limit, deviceId:req.query.deviceId });
        return res.json(h);
    } catch (err) { return res.status(503).json({ message: 'Could not load history.' }); }
});

app.get('/matched-history', async (req, res) => {
    try {
        const history = await getHistory({ from:req.query.from, to:req.query.to, limit:req.query.limit||1000, deviceId:req.query.deviceId });
        const points = history
            .filter(p => Number.isFinite(Number(p.latitude)) && Number.isFinite(Number(p.longitude)))
            .map(p => ({ latitude:Number(p.latitude), longitude:Number(p.longitude), timestamp:Number(p.timestamp) }));
        if (points.length < 2) return res.json({ matched:false, reason:'Need at least 2 points.', points, distanceMeters:0 });
        const sel    = simplify(points, 100);
        const coords = sel.map(p => p.longitude + ',' + p.latitude).join(';');
        const ts     = sel.map(p => Math.floor(p.timestamp/1000)).join(';');
        const url    = 'https://router.project-osrm.org/match/v1/driving/' + coords + '?overview=full&geometries=geojson&steps=false&timestamps=' + ts;
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), 12000);
        let r;
        try { r = await fetch(url, { signal:ctrl.signal }); } finally { clearTimeout(t); }
        if (!r.ok) return res.status(502).json({ matched:false, reason:'OSRM HTTP '+r.status, points:sel, distanceMeters:0 });
        const result = await r.json();
        if (result.code !== 'Ok' || !result.matchings || !result.matchings.length)
            return res.json({ matched:false, reason:'No road match.', points:sel, distanceMeters:0 });
        const geometry = result.matchings.filter(m => Array.isArray(m.geometry && m.geometry.coordinates)).reduce((acc,m) => acc.concat(m.geometry.coordinates), []);
        return res.json({ matched:true, geometry, points:sel,
            distanceMeters:  result.matchings.reduce((s,m)=>s+Number(m.distance||0),0),
            durationSeconds: result.matchings.reduce((s,m)=>s+Number(m.duration||0),0) });
    } catch (err) { return res.status(502).json({ matched:false, reason:'Road matching unavailable.' }); }
});

app.get('/health', async (req, res) => {
    let database = 'not-configured';
    if (pool) database = await ensureDatabase() ? 'connected' : 'unavailable';
    return res.json({ status:'ok', database, storage:pool?'postgresql':'memory', uptimeSeconds:Math.round(process.uptime()), time:new Date().toISOString() });
});

// Dashboard served from dashboard.html file (and /viewer route for screen share viewer)
app.get('/dashboard', (req, res) => {
    const dashPath = path.join(__dirname, 'dashboard.html');
    res.sendFile(dashPath);
});
app.get('/viewer', (req, res) => {
    const publicViewer = path.join(__dirname, 'public', 'viewer.html');
    if (fs.existsSync(publicViewer)) {
        return res.sendFile(publicViewer);
    }
    return res.sendFile(path.join(__dirname, 'dashboard.html'));
});
app.get('/', (req, res) => { res.redirect('/dashboard'); });

app.use((err, req, res, next) => {
    console.error('Unhandled error:', err.message);
    if (res.headersSent) return next(err);
    res.status(500).json({ message: 'Internal server error.' });
});

server.listen(PORT, '0.0.0.0', () => { console.log('Server running on port ' + PORT); });

async function shutdown() {
    server.close(async () => { try { if (pool) await pool.end(); } catch(e) {} process.exit(0); });
    setTimeout(() => process.exit(1), 10000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT',  shutdown);

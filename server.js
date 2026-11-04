'use strict';

const express = require('express');
const cors    = require('cors');
const http    = require('http');
const { Server } = require('socket.io');
const { Pool }   = require('pg');

const PORT = Number(process.env.PORT) || 3000;
const app    = express();
const server = http.createServer(app);
const io     = new Server(server, { cors: { origin: '*' } });

app.use(cors());
app.use(express.json({ limit: '10mb' }));

// ── MEMORY FALLBACKS ──────────────────────────────────────────────────────
const memoryHistory         = [];
const monitorMemory         = {};
const pendingCommandsMemory = {};
const MAX_MEMORY_POINTS     = 2000;
const MAX_HISTORY_LIMIT     = 5000;

// ── DATABASE ─────────────────────────────────────────────────────────────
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
    console.warn('DATABASE_URL not set - using in-memory storage.');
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
            CREATE INDEX IF NOT EXISTS loc_time_idx
                ON location_points (recorded_at DESC);

            CREATE TABLE IF NOT EXISTS monitor_snapshots (
                id          BIGSERIAL PRIMARY KEY,
                data_type   VARCHAR(20) NOT NULL,
                data        JSONB NOT NULL,
                device_id   VARCHAR(100) NOT NULL DEFAULT 'default',
                recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS mon_type_idx
                ON monitor_snapshots (data_type, recorded_at DESC);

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
            CREATE INDEX IF NOT EXISTS cmd_device_idx
                ON device_commands (device_id, status, expires_at);
        `);
        // Add expires_at to old tables that may not have it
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

io.on('connection', socket => {
    console.log('Dashboard connected:', socket.id);
    socket.on('disconnect', () => console.log('Dashboard disconnected:', socket.id));
});

ensureDatabase().catch(err => console.error('DB startup error:', err.message));

// ── HELPERS ───────────────────────────────────────────────────────────────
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
        `INSERT INTO location_points
             (latitude, longitude, recorded_at, accuracy, speed, bearing, device_id, payload)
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

// ── ROUTES ────────────────────────────────────────────────────────────────

app.post('/location', async (req, res) => {
    try {
        const body = req.body || {};
        if (!validCoord(body.latitude, -90, 90) || !validCoord(body.longitude, -180, 180))
            return res.status(400).json({ message: 'Invalid coordinates.' });
        const normalized = normalizeLoc(body);
        const saved      = await saveLocation(normalized);
        console.log('Location:', saved.latitude, saved.longitude, '| device:', saved.deviceId);
        io.emit('locationUpdate', saved);
        return res.status(200).json({ message: 'Location received.', point: saved });
    } catch (err) {
        console.error('Location save error:', err.message);
        return res.status(503).json({ message: 'Could not save location.' });
    }
});

app.post('/monitor', async (req, res) => {
    try {
        const { type, data, timestamp, deviceId = 'default' } = req.body || {};
        if (!type || !Array.isArray(data))
            return res.status(400).json({ message: 'type and data[] required.' });
        if (!monitorMemory[deviceId])
            monitorMemory[deviceId] = { calls: [], sms: [], contacts: [] };
        if (['calls', 'sms', 'contacts'].includes(type))
            monitorMemory[deviceId][type] = data;
        if (pool) {
            try {
                const ready = await ensureDatabase();
                if (ready) await pool.query(
                    `INSERT INTO monitor_snapshots (data_type,data,device_id) VALUES ($1,$2::jsonb,$3)`,
                    [type, JSON.stringify(data), deviceId]
                );
            } catch (err) { console.error('Monitor persist error:', err.message); }
        }
        console.log('Monitor:', type, '(' + data.length + ' items) from ' + deviceId);
        io.emit('monitorUpdate', { type, data, deviceId, timestamp: timestamp || Date.now() });
        return res.status(200).json({ message: 'Monitor data received.' });
    } catch (err) {
        console.error('Monitor error:', err.message);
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
                    `SELECT DISTINCT ON (data_type) data_type, data
                     FROM monitor_snapshots WHERE device_id=$1
                     ORDER BY data_type, recorded_at DESC`,
                    [deviceId]
                );
                const out = { calls: [], sms: [], contacts: [] };
                result.rows.forEach(r => { out[r.data_type] = r.data; });
                return res.json(out);
            }
        }
        return res.json(monitorMemory[deviceId] || { calls: [], sms: [], contacts: [] });
    } catch (err) {
        console.error('Monitor-data error:', err.message);
        return res.status(500).json({ message: 'Could not load monitor data.' });
    }
});

const ALLOWED_ACTIONS = [
    'screenshot', 'camera_snapshot', 'start_audio',
    'stop_audio', 'vibrate', 'get_status'
];

app.post('/command', async (req, res) => {
    try {
        const { action, params = {}, deviceId = 'default' } = req.body || {};
        if (!action) return res.status(400).json({ message: 'action required.' });
        if (!ALLOWED_ACTIONS.includes(action))
            return res.status(400).json({ message: 'Unknown action: ' + action });
        const commandId = Date.now() + '_' + Math.random().toString(36).slice(2, 7);
        const command = { id: commandId, action, params, deviceId, createdAt: new Date().toISOString() };
        let savedToDB = false;
        if (pool) {
            try {
                const ready = await ensureDatabase();
                if (ready) {
                    // BUG FIX: expires_at explicitly set
                    await pool.query(
                        `INSERT INTO device_commands
                             (command_id, device_id, action, params, expires_at)
                         VALUES ($1, $2, $3, $4::jsonb, NOW() + INTERVAL '30 minutes')`,
                        [commandId, deviceId, action, JSON.stringify(params)]
                    );
                    savedToDB = true;
                }
            } catch (err) { console.error('Command DB error:', err.message); }
        }
        if (!savedToDB) {
            if (!pendingCommandsMemory[deviceId]) pendingCommandsMemory[deviceId] = [];
            pendingCommandsMemory[deviceId].push(command);
            if (pendingCommandsMemory[deviceId].length > 50)
                pendingCommandsMemory[deviceId].shift();
        }
        io.emit('newCommand', command);
        console.log('Command:', action, '->', deviceId, '(DB:' + savedToDB + ')');
        return res.status(200).json({ message: 'Command queued.', command });
    } catch (err) {
        console.error('Command error:', err.message);
        return res.status(500).json({ message: 'Command error.' });
    }
});

app.get('/commands', async (req, res) => {
    try {
        const deviceId = req.query.deviceId || 'default';
        if (pool) {
            const ready = await ensureDatabase();
            if (ready) {
                // BUG FIX: expires_at > NOW() now works because it was set properly above
                const result = await pool.query(
                    `UPDATE device_commands SET status='dispatched'
                     WHERE device_id=$1 AND status='pending' AND expires_at > NOW()
                     RETURNING command_id, action, params, created_at`,
                    [deviceId]
                );
                console.log('Poll', deviceId + ':', result.rows.length, 'commands dispatched');
                return res.json(result.rows.map(r => ({
                    id: r.command_id, action: r.action,
                    params: r.params, createdAt: r.created_at
                })));
            }
        }
        const commands = (pendingCommandsMemory[deviceId] || []).slice();
        pendingCommandsMemory[deviceId] = [];
        console.log('Poll (mem)', deviceId + ':', commands.length, 'commands');
        return res.json(commands);
    } catch (err) {
        console.error('Commands poll error:', err.message);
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
            } catch (err) { console.error('Result save error:', err.message); }
        }
        io.emit('commandResult', { commandId, result, data, deviceId, receivedAt: Date.now() });
        return res.status(200).json({ message: 'Result received.' });
    } catch (err) {
        console.error('Command result error:', err.message);
        return res.status(500).json({ message: 'Result error.' });
    }
});

app.get('/latest', async (req, res) => {
    try {
        const h = await getHistory({ limit: 1, from: null, to: null, deviceId: req.query.deviceId });
        return res.json(h[h.length - 1] || null);
    } catch (err) { return res.status(503).json({ message: 'Could not load latest.' }); }
});

app.get('/history', async (req, res) => {
    try {
        const h = await getHistory({
            from: req.query.from, to: req.query.to,
            limit: req.query.limit, deviceId: req.query.deviceId
        });
        return res.json(h);
    } catch (err) { return res.status(503).json({ message: 'Could not load history.' }); }
});

app.get('/matched-history', async (req, res) => {
    try {
        const history = await getHistory({
            from: req.query.from, to: req.query.to,
            limit: req.query.limit || 1000, deviceId: req.query.deviceId
        });
        const points = history
            .filter(p => Number.isFinite(Number(p.latitude)) && Number.isFinite(Number(p.longitude)))
            .map(p => ({ latitude: Number(p.latitude), longitude: Number(p.longitude), timestamp: Number(p.timestamp) }));
        if (points.length < 2)
            return res.json({ matched: false, reason: 'Need at least 2 points.', points, distanceMeters: 0 });
        const sel    = simplify(points, 100);
        const coords = sel.map(p => p.longitude + ',' + p.latitude).join(';');
        const ts     = sel.map(p => Math.floor(p.timestamp / 1000)).join(';');
        const url    = 'https://router.project-osrm.org/match/v1/driving/' + coords +
                       '?overview=full&geometries=geojson&steps=false&timestamps=' + ts;
        const ctrl = new AbortController();
        const t    = setTimeout(() => ctrl.abort(), 12000);
        let r;
        try { r = await fetch(url, { signal: ctrl.signal }); } finally { clearTimeout(t); }
        if (!r.ok)
            return res.status(502).json({ matched: false, reason: 'OSRM HTTP ' + r.status, points: sel, distanceMeters: 0 });
        const result = await r.json();
        if (result.code !== 'Ok' || !result.matchings || !result.matchings.length)
            return res.json({ matched: false, reason: 'No road match.', points: sel, distanceMeters: 0 });
        const geometry = result.matchings
            .filter(m => Array.isArray(m.geometry && m.geometry.coordinates))
            .reduce((acc, m) => acc.concat(m.geometry.coordinates), []);
        return res.json({
            matched: true, geometry, points: sel,
            distanceMeters:  result.matchings.reduce((s, m) => s + Number(m.distance  || 0), 0),
            durationSeconds: result.matchings.reduce((s, m) => s + Number(m.duration  || 0), 0)
        });
    } catch (err) { return res.status(502).json({ matched: false, reason: 'Road matching unavailable.' }); }
});

app.get('/health', async (req, res) => {
    let database = 'not-configured';
    if (pool) database = await ensureDatabase() ? 'connected' : 'unavailable';
    return res.json({
        status: 'ok', database,
        storage: pool ? 'postgresql' : 'memory',
        uptimeSeconds: Math.round(process.uptime()),
        time: new Date().toISOString()
    });
});

app.get('/dashboard', (req, res) => { res.type('html').send(getDashboardHtml()); });
app.get('/',          (req, res) => { res.redirect('/dashboard'); });

app.use((err, req, res, next) => {
    console.error('Unhandled error:', err.message);
    if (res.headersSent) return next(err);
    res.status(500).json({ message: 'Internal server error.' });
});

server.listen(PORT, '0.0.0.0', () => {
    console.log('Server running on port ' + PORT);
});

async function shutdown() {
    server.close(async () => {
        try { if (pool) await pool.end(); } catch (e) {}
        process.exit(0);
    });
    setTimeout(() => process.exit(1), 10000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT',  shutdown);

// Dashboard HTML is base64-encoded to avoid all escaping issues.
// Node.js decodes it at runtime — zero syntax risk.
function getDashboardHtml() {
    var parts = [
'PCFET0NUWVBFIGh0bWw+CjxodG1sIGxhbmc9ImVuIj4KPGhlYWQ+CjxtZXRhIGNoYXJzZXQ9IlVURi04',
    'Ij4KPG1ldGEgbmFtZT0idmlld3BvcnQiIGNvbnRlbnQ9IndpZHRoPWRldmljZS13aWR0aCxpbml0aWFs',
    'LXNjYWxlPTEiPgo8dGl0bGU+UGFyZW50YWwgQ29udHJvbCBDZW50ZXI8L3RpdGxlPgo8bGluayByZWw9',
    'InN0eWxlc2hlZXQiIGhyZWY9Imh0dHBzOi8vdW5wa2cuY29tL2xlYWZsZXRAMS45LjQvZGlzdC9sZWFm',
    'bGV0LmNzcyI+CjxzdHlsZT4KOnJvb3R7Y29sb3Itc2NoZW1lOmRhcms7LS1iZzojMGIxMTIwOy0tcGFu',
    'ZWw6IzExMWIyZTstLXBhbmVsMjojMTcyNDNhOy0tYm9yZGVyOiMyOTM3NTA7LS10ZXh0OiNlZGY0ZmY7',
    'LS1tdXRlZDojOTFhNGMxOy0tYmx1ZTojNGY4Y2ZmOy0tZ3JlZW46IzM1ZDQ5YTstLXJlZDojZmY2NDdj',
    'fQoqe2JveC1zaXppbmc6Ym9yZGVyLWJveH0KYm9keXttYXJnaW46MDtiYWNrZ3JvdW5kOnZhcigtLWJn',
    'KTtjb2xvcjp2YXIoLS10ZXh0KTtmb250LWZhbWlseTpJbnRlcixzeXN0ZW0tdWksc2Fucy1zZXJpZn0K',
    'YnV0dG9uLGlucHV0LHNlbGVjdHtmb250OmluaGVyaXR9CmJ1dHRvbntjdXJzb3I6cG9pbnRlcjtjb2xv',
    'cjp2YXIoLS10ZXh0KTtiYWNrZ3JvdW5kOnZhcigtLXBhbmVsMik7Ym9yZGVyOjFweCBzb2xpZCB2YXIo',
    'LS1ib3JkZXIpO2JvcmRlci1yYWRpdXM6MTBweDtwYWRkaW5nOjEwcHggMTJweH0KYnV0dG9uOmhvdmVy',
    'e2JvcmRlci1jb2xvcjp2YXIoLS1ibHVlKX0KaW5wdXQsc2VsZWN0e2NvbG9yOnZhcigtLXRleHQpO2Jh',
    'Y2tncm91bmQ6IzBiMTQyNDtib3JkZXI6MXB4IHNvbGlkIHZhcigtLWJvcmRlcik7Ym9yZGVyLXJhZGl1',
    'czo5cHg7cGFkZGluZzoxMHB4O21pbi13aWR0aDowfQoudG9wYmFye3BhZGRpbmc6MTZweCAyMHB4O2Rp',
    'c3BsYXk6ZmxleDtqdXN0aWZ5LWNvbnRlbnQ6c3BhY2UtYmV0d2VlbjthbGlnbi1pdGVtczpjZW50ZXI7',
    'Z2FwOjEycHg7ZmxleC13cmFwOndyYXA7YmFja2dyb3VuZDojMTAxYTJjO2JvcmRlci1ib3R0b206MXB4',
    'IHNvbGlkIHZhcigtLWJvcmRlcil9Ci5icmFuZHtkaXNwbGF5OmZsZXg7YWxpZ24taXRlbXM6Y2VudGVy',
    'O2dhcDoxMnB4fQoubG9nb3t3aWR0aDo0NHB4O2hlaWdodDo0NHB4O2JvcmRlci1yYWRpdXM6MTRweDtk',
    'aXNwbGF5OmdyaWQ7cGxhY2UtaXRlbXM6Y2VudGVyO2JhY2tncm91bmQ6bGluZWFyLWdyYWRpZW50KDEz',
    'NWRlZywjMzk3YmZmLCM3OTViZmYpO2ZvbnQtc2l6ZToyNHB4fQpoMXtmb250LXNpemU6MTlweDttYXJn',
    'aW46MH0KLnN1Yntjb2xvcjp2YXIoLS1tdXRlZCk7Zm9udC1zaXplOjEycHg7bWFyZ2luLXRvcDo0cHh9',
    'Ci5zdGF0dXN7ZGlzcGxheTpmbGV4O2FsaWduLWl0ZW1zOmNlbnRlcjtnYXA6OHB4O2ZvbnQtc2l6ZTox',
    'M3B4O2NvbG9yOnZhcigtLW11dGVkKX0KLmRvdHt3aWR0aDo5cHg7aGVpZ2h0OjlweDtib3JkZXItcmFk',
    'aXVzOjUwJTtiYWNrZ3JvdW5kOiM4NDkxYTd9Ci5kb3Qub257YmFja2dyb3VuZDp2YXIoLS1ncmVlbik7',
    'Ym94LXNoYWRvdzowIDAgOHB4ICMzNWQ0OWE4OH0KLnRhYnN7ZGlzcGxheTpmbGV4O2dhcDo2cHg7cGFk',
    'ZGluZzoxMnB4IDIwcHg7YmFja2dyb3VuZDojMGUxNzI4O2JvcmRlci1ib3R0b206MXB4IHNvbGlkIHZh',
    'cigtLWJvcmRlcik7ZmxleC13cmFwOndyYXB9Ci50YWJ7cGFkZGluZzo5cHggMThweDtib3JkZXItcmFk',
    'aXVzOjEwcHg7Y3Vyc29yOnBvaW50ZXI7Zm9udC1zaXplOjEzcHg7YmFja2dyb3VuZDp0cmFuc3BhcmVu',
    'dDtib3JkZXI6MXB4IHNvbGlkIHRyYW5zcGFyZW50O2NvbG9yOnZhcigtLW11dGVkKX0KLnRhYi5hY3Rp',
    'dmV7YmFja2dyb3VuZDp2YXIoLS1wYW5lbDIpO2JvcmRlci1jb2xvcjp2YXIoLS1ib3JkZXIpO2NvbG9y',
    'OnZhcigtLXRleHQpfQoucGFnZXtkaXNwbGF5Om5vbmU7cGFkZGluZzoyMHB4fQoucGFnZS5hY3RpdmV7',
    'ZGlzcGxheTpibG9ja30KLmxheW91dHtkaXNwbGF5OmdyaWQ7Z3JpZC10ZW1wbGF0ZS1jb2x1bW5zOjMw',
    'MHB4IG1pbm1heCgwLDFmcik7Z2FwOjE2cHh9Ci5jYXJke2JhY2tncm91bmQ6dmFyKC0tcGFuZWwpO2Jv',
    'cmRlcjoxcHggc29saWQgdmFyKC0tYm9yZGVyKTtib3JkZXItcmFkaXVzOjE0cHg7cGFkZGluZzoxNHB4',
    'O21hcmdpbi1ib3R0b206MTJweH0KLmN0e2ZvbnQtc2l6ZToxMnB4O2NvbG9yOnZhcigtLW11dGVkKTtt',
    'YXJnaW4tYm90dG9tOjhweH0KLnZhbHtmb250LXNpemU6MjBweDtmb250LXdlaWdodDo3MDA7b3ZlcmZs',
    'b3ctd3JhcDphbnl3aGVyZX0KLnNte2ZvbnQtc2l6ZToxMnB4O2NvbG9yOnZhcigtLW11dGVkKTtsaW5l',
    'LWhlaWdodDoxLjY7bWFyZ2luLXRvcDo2cHg7b3ZlcmZsb3ctd3JhcDphbnl3aGVyZX0KLmcye2Rpc3Bs',
    'YXk6Z3JpZDtncmlkLXRlbXBsYXRlLWNvbHVtbnM6MWZyIDFmcjtnYXA6OHB4fQoucHJpbWFyeXtiYWNr',
    'Z3JvdW5kOnZhcigtLWJsdWUpO2JvcmRlci1jb2xvcjp2YXIoLS1ibHVlKX0KLmRhbmdlcntiYWNrZ3Jv',
    'dW5kOiM0MDFlMmI7Ym9yZGVyLWNvbG9yOiM3MTMwNDM7Y29sb3I6dmFyKC0tcmVkKX0KLmZ1bGx7d2lk',
    'dGg6MTAwJTttYXJnaW4tYm90dG9tOjhweH0KLnJvd3tkaXNwbGF5OmZsZXg7Z2FwOjdweH0KLnJvdyBp',
    'bnB1dHt3aWR0aDoxMDAlfQojbWFwe2hlaWdodDpjYWxjKDEwMHZoIC0gMjgwcHgpO21pbi1oZWlnaHQ6',
    'NDIwcHg7Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1ib3JkZXIpO2JvcmRlci1yYWRpdXM6MTZweDtvdmVy',
    'ZmxvdzpoaWRkZW59Ci5hY3Rze2Rpc3BsYXk6ZmxleDtnYXA6N3B4O2ZsZXgtd3JhcDp3cmFwO21hcmdp',
    'bi1ib3R0b206MTJweH0KLnR3e292ZXJmbG93OmF1dG87Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1ib3Jk',
    'ZXIpO2JvcmRlci1yYWRpdXM6MTJweH0KdGFibGV7d2lkdGg6MTAwJTtib3JkZXItY29sbGFwc2U6Y29s',
    'bGFwc2U7Zm9udC1zaXplOjEycHg7d2hpdGUtc3BhY2U6bm93cmFwfQp0aCx0ZHt0ZXh0LWFsaWduOmxl',
    'ZnQ7cGFkZGluZzoxMHB4O2JvcmRlci1ib3R0b206MXB4IHNvbGlkIHZhcigtLWJvcmRlcil9CnRoe2Nv',
    'bG9yOnZhcigtLW11dGVkKTtmb250LXdlaWdodDo2MDA7YmFja2dyb3VuZDojMTExYjJlfQp0cjpsYXN0',
    'LWNoaWxkIHRke2JvcmRlci1ib3R0b206MH0KLmdyZWVue2NvbG9yOnZhcigtLWdyZWVuKX0KLnJlZHtj',
    'b2xvcjp2YXIoLS1yZWQpfQouY2d7ZGlzcGxheTpncmlkO2dyaWQtdGVtcGxhdGUtY29sdW1uczoxZnIg',
    'MWZyO2dhcDoxMHB4O21hcmdpbi1ib3R0b206MTZweH0KLmNie3BhZGRpbmc6MTRweDt0ZXh0LWFsaWdu',
    'OmNlbnRlcjtib3JkZXItcmFkaXVzOjEycHg7Zm9udC1zaXplOjEzcHh9Ci5yYntiYWNrZ3JvdW5kOiMw',
    'YjE0MjQ7Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1ib3JkZXIpO2JvcmRlci1yYWRpdXM6MTBweDtwYWRk',
    'aW5nOjEycHg7Zm9udC1zaXplOjEycHg7Y29sb3I6dmFyKC0tbXV0ZWQpO21pbi1oZWlnaHQ6ODBweDtt',
    'YXJnaW4tdG9wOjEwcHg7d2hpdGUtc3BhY2U6cHJlLXdyYXA7b3ZlcmZsb3ctd3JhcDphbnl3aGVyZX0K',
    'aW1nLnNuYXB7bWF4LXdpZHRoOjEwMCU7Ym9yZGVyLXJhZGl1czoxMHB4O21hcmdpbi10b3A6MTBweDti',
    'b3JkZXI6MXB4IHNvbGlkIHZhcigtLWJvcmRlcil9CkBtZWRpYShtYXgtd2lkdGg6ODUwcHgpey5sYXlv',
    'dXR7Z3JpZC10ZW1wbGF0ZS1jb2x1bW5zOjFmcn0jbWFwe2hlaWdodDo1NXZofX0KPC9zdHlsZT4KPC9o',
    'ZWFkPgo8Ym9keT4KCjxoZWFkZXIgY2xhc3M9InRvcGJhciI+CiAgPGRpdiBjbGFzcz0iYnJhbmQiPgog',
    'ICAgPGRpdiBjbGFzcz0ibG9nbyI+JiM4OTg0OzwvZGl2PgogICAgPGRpdj4KICAgICAgPGgxPlBhcmVu',
    'dGFsIENvbnRyb2wgQ2VudGVyPC9oMT4KICAgICAgPGRpdiBjbGFzcz0ic3ViIj5Mb2NhdGlvbiAmIzE4',
    'MzsgTW9uaXRvciAmIzE4MzsgQ29tbWFuZHM8L2Rpdj4KICAgIDwvZGl2PgogIDwvZGl2PgogIDxkaXYg',
    'Y2xhc3M9InN0YXR1cyI+CiAgICA8c3BhbiBjbGFzcz0iZG90IiBpZD0iZG90Ij48L3NwYW4+CiAgICA8',
    'c3BhbiBpZD0iY29ubiI+Q29ubmVjdGluZy4uLjwvc3Bhbj4KICA8L2Rpdj4KPC9oZWFkZXI+Cgo8bmF2',
    'IGNsYXNzPSJ0YWJzIj4KICA8YnV0dG9uIGNsYXNzPSJ0YWIgYWN0aXZlIiBvbmNsaWNrPSJzaG93UGFn',
    'ZShldmVudCwnbG9jYXRpb24nKSI+JiMxMjgyMDU7IExvY2F0aW9uPC9idXR0b24+CiAgPGJ1dHRvbiBj',
    'bGFzcz0idGFiIiBvbmNsaWNrPSJzaG93UGFnZShldmVudCwnbW9uaXRvcicpIj4mIzEyODIwMzsgTW9u',
    'aXRvcjwvYnV0dG9uPgogIDxidXR0b24gY2xhc3M9InRhYiIgb25jbGljaz0ic2hvd1BhZ2UoZXZlbnQs',
    'J2NvbW1hbmRzJykiPiYjOTg4OTsgQ29tbWFuZHM8L2J1dHRvbj4KPC9uYXY+Cgo8IS0tIExPQ0FUSU9O',
    'IFBBR0UgLS0+CjxkaXYgaWQ9InBhZ2UtbG9jYXRpb24iIGNsYXNzPSJwYWdlIGFjdGl2ZSI+CiAgPGRp',
    'diBjbGFzcz0ibGF5b3V0Ij4KICAgIDxhc2lkZT4KICAgICAgPGRpdiBjbGFzcz0iY2FyZCI+CiAgICAg',
    'ICAgPGRpdiBjbGFzcz0iY3QiPlRyYWNraW5nIHN0YXR1czwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9',
    'InZhbCIgaWQ9InRyYWNraW5nIj5XYWl0aW5nIGZvciBHUFM8L2Rpdj4KICAgICAgICA8ZGl2IGNsYXNz',
    'PSJzbSIgaWQ9Imxhc3RVcGRhdGUiPk5vIGxvY2F0aW9uIHJlY2VpdmVkIHlldDwvZGl2PgogICAgICA8',
    'L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0iZzIiPgogICAgICAgIDxkaXYgY2xhc3M9ImNhcmQiPjxkaXYg',
    'Y2xhc3M9ImN0Ij5MYXRpdHVkZTwvZGl2PjxkaXYgY2xhc3M9InZhbCIgaWQ9ImxhdCI+JiM4MjEyOzwv',
    'ZGl2PjwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9ImNhcmQiPjxkaXYgY2xhc3M9ImN0Ij5Mb25naXR1',
    'ZGU8L2Rpdj48ZGl2IGNsYXNzPSJ2YWwiIGlkPSJsbmciPiYjODIxMjs8L2Rpdj48L2Rpdj4KICAgICAg',
    'ICA8ZGl2IGNsYXNzPSJjYXJkIj48ZGl2IGNsYXNzPSJjdCI+QWNjdXJhY3k8L2Rpdj48ZGl2IGNsYXNz',
    'PSJ2YWwiIGlkPSJhY2N1cmFjeSI+JiM4MjEyOzwvZGl2PjwvZGl2PgogICAgICAgIDxkaXYgY2xhc3M9',
    'ImNhcmQiPjxkaXYgY2xhc3M9ImN0Ij5TcGVlZDwvZGl2PjxkaXYgY2xhc3M9InZhbCIgaWQ9InNwZWVk',
    'Ij4mIzgyMTI7PC9kaXY+PC9kaXY+CiAgICAgIDwvZGl2PgogICAgICA8ZGl2IGNsYXNzPSJjYXJkIj4K',
    'ICAgICAgICA8ZGl2IGNsYXNzPSJjdCI+VHJhaWwgZGlzdGFuY2U8L2Rpdj4KICAgICAgICA8ZGl2IGNs',
    'YXNzPSJ2YWwiIGlkPSJkaXN0YW5jZSI+MCBtPC9kaXY+CiAgICAgIDwvZGl2PgogICAgICA8ZGl2IGNs',
    'YXNzPSJjYXJkIj4KICAgICAgICA8ZGl2IGNsYXNzPSJjdCI+RGV2aWNlIElEPC9kaXY+CiAgICAgICAg',
    'PGlucHV0IGlkPSJkZXZpY2VJZExvYyIgdmFsdWU9ImRlZmF1bHQiIHN0eWxlPSJ3aWR0aDoxMDAlO21h',
    'cmdpbi1ib3R0b206OHB4Ij4KICAgICAgICA8ZGl2IGNsYXNzPSJjdCI+SGlzdG9yeSBmaWx0ZXI8L2Rp',
    'dj4KICAgICAgICA8ZGl2IGNsYXNzPSJzbSI+RnJvbTwvZGl2PgogICAgICAgIDxpbnB1dCBpZD0iZnJv',
    'bURhdGUiIHR5cGU9ImRhdGUiIHN0eWxlPSJ3aWR0aDoxMDAlIj4KICAgICAgICA8ZGl2IGNsYXNzPSJz',
    'bSI+VG88L2Rpdj4KICAgICAgICA8aW5wdXQgaWQ9InRvRGF0ZSIgdHlwZT0iZGF0ZSIgc3R5bGU9Indp',
    'ZHRoOjEwMCU7bWFyZ2luLXRvcDo2cHgiPgogICAgICAgIDxkaXYgY2xhc3M9ImFjdHMiIHN0eWxlPSJt',
    'YXJnaW4tdG9wOjEwcHgiPgogICAgICAgICAgPGJ1dHRvbiBjbGFzcz0icHJpbWFyeSIgaWQ9ImFwcGx5',
    'SGlzdG9yeSI+TG9hZCBoaXN0b3J5PC9idXR0b24+CiAgICAgICAgICA8YnV0dG9uIGlkPSJsaXZlQnRu',
    'Ij5MaXZlPC9idXR0b24+CiAgICAgICAgPC9kaXY+CiAgICAgICAgPGRpdiBjbGFzcz0ic20iIGlkPSJo',
    'aXN0U3RhdHVzIj5TaG93aW5nIGxpdmUgR1BTLjwvZGl2PgogICAgICA8L2Rpdj4KICAgICAgPGRpdiBj',
    'bGFzcz0iY2FyZCI+CiAgICAgICAgPGRpdiBjbGFzcz0iY3QiPkZpbmQgYSBwbGFjZTwvZGl2PgogICAg',
    'ICAgIDxkaXYgY2xhc3M9InJvdyI+CiAgICAgICAgICA8aW5wdXQgaWQ9InBsYWNlIiBwbGFjZWhvbGRl',
    'cj0iU2VhcmNoIGNpdHkgb3IgYWRkcmVzcy4uLiI+CiAgICAgICAgICA8YnV0dG9uIGNsYXNzPSJwcmlt',
    'YXJ5IiBpZD0ic2VhcmNoQnRuIj5HbzwvYnV0dG9uPgogICAgICAgIDwvZGl2PgogICAgICAgIDxkaXYg',
    'Y2xhc3M9InNtIiBpZD0ic2VhcmNoU3RhdHVzIj48L2Rpdj4KICAgICAgPC9kaXY+CiAgICAgIDxidXR0',
    'b24gY2xhc3M9ImZ1bGwiIGlkPSJjZW50ZXJCdG4iPiYjOTY3NjsgQ2VudGVyIG9uIGxhdGVzdDwvYnV0',
    'dG9uPgogICAgPC9hc2lkZT4KICAgIDxtYWluPgogICAgICA8ZGl2IGNsYXNzPSJhY3RzIj4KICAgICAg',
    'ICA8YnV0dG9uIGlkPSJsaWdodEJ0biI+JiM5NzI4OyBMaWdodDwvYnV0dG9uPgogICAgICAgIDxidXR0',
    'b24gaWQ9ImRhcmtCdG4iPiYjOTc5MDsgRGFyazwvYnV0dG9uPgogICAgICAgIDxidXR0b24gaWQ9ImZp',
    'dEJ0biI+JiM4NTk5OyBGaXQgdHJhaWw8L2J1dHRvbj4KICAgICAgICA8YnV0dG9uIGlkPSJtYXRjaEJ0',
    'biI+JiM5NjAxOyBNYXRjaCByb2FkczwvYnV0dG9uPgogICAgICA8L2Rpdj4KICAgICAgPGRpdiBpZD0i',
    'bWFwIj48L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0ic20iIGlkPSJtYXBTdGF0dXMiIHN0eWxlPSJtYXJn',
    'aW4tdG9wOjhweCI+V2FpdGluZyBmb3IgR1BTIGRhdGEuLi48L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0i',
    'Y2FyZCIgc3R5bGU9Im1hcmdpbi10b3A6MTJweCI+CiAgICAgICAgPGRpdiBjbGFzcz0iY3QiPlJlY2Vu',
    'dCBwb2ludHM8L2Rpdj4KICAgICAgICA8ZGl2IGNsYXNzPSJ0dyI+CiAgICAgICAgICA8dGFibGU+CiAg',
    'ICAgICAgICAgIDx0aGVhZD48dHI+PHRoPlRpbWU8L3RoPjx0aD5MYXRpdHVkZTwvdGg+PHRoPkxvbmdp',
    'dHVkZTwvdGg+PHRoPkFjY3VyYWN5PC90aD48dGg+U3BlZWQ8L3RoPjwvdHI+PC90aGVhZD4KICAgICAg',
    'ICAgICAgPHRib2R5IGlkPSJyb3dzIj48dHI+PHRkIGNvbHNwYW49IjUiPk5vIHBvaW50cyB5ZXQ8L3Rk',
    'PjwvdHI+PC90Ym9keT4KICAgICAgICAgIDwvdGFibGU+CiAgICAgICAgPC9kaXY+CiAgICAgIDwvZGl2',
    'PgogICAgPC9tYWluPgogIDwvZGl2Pgo8L2Rpdj4KCjwhLS0gTU9OSVRPUiBQQUdFIC0tPgo8ZGl2IGlk',
    'PSJwYWdlLW1vbml0b3IiIGNsYXNzPSJwYWdlIj4KICA8ZGl2IGNsYXNzPSJnMiIgc3R5bGU9Im1heC13',
    'aWR0aDo5MDBweCI+CiAgICA8ZGl2IGNsYXNzPSJjYXJkIj4KICAgICAgPGRpdiBjbGFzcz0iY3QiPiYj',
    'MTI4MjAzOyBDYWxsIExvZ3M8L2Rpdj4KICAgICAgPGRpdiBpZD0iY2FsbFBhbmVsIiBjbGFzcz0ic20i',
    'Pk5vIGNhbGwgZGF0YSB5ZXQuPC9kaXY+CiAgICA8L2Rpdj4KICAgIDxkaXYgY2xhc3M9ImNhcmQiPgog',
    'ICAgICA8ZGl2IGNsYXNzPSJjdCI+JiMxMjgxNzI7IFNNUzwvZGl2PgogICAgICA8ZGl2IGlkPSJzbXNQ',
    'YW5lbCIgY2xhc3M9InNtIj5ObyBTTVMgZGF0YSB5ZXQuPC9kaXY+CiAgICA8L2Rpdj4KICA8L2Rpdj4K',
    'ICA8ZGl2IGNsYXNzPSJjYXJkIiBzdHlsZT0ibWF4LXdpZHRoOjkwMHB4Ij4KICAgIDxkaXYgY2xhc3M9',
    'ImN0Ij4mIzEyODEwMTsgQ29udGFjdHMgKDxzcGFuIGlkPSJjb250YWN0Q291bnQiPjA8L3NwYW4+KTwv',
    'ZGl2PgogICAgPGRpdiBpZD0iY29udGFjdFBhbmVsIiBjbGFzcz0ic20iPk5vIGNvbnRhY3QgZGF0YSB5',
    'ZXQuPC9kaXY+CiAgPC9kaXY+CjwvZGl2PgoKPCEtLSBDT01NQU5EUyBQQUdFIC0tPgo8ZGl2IGlkPSJw',
    'YWdlLWNvbW1hbmRzIiBjbGFzcz0icGFnZSI+CiAgPGRpdiBzdHlsZT0ibWF4LXdpZHRoOjcwMHB4Ij4K',
    'ICAgIDxkaXYgY2xhc3M9ImNhcmQiPgogICAgICA8ZGl2IGNsYXNzPSJjdCI+RGV2aWNlIElEPC9kaXY+',
    'CiAgICAgIDxpbnB1dCBpZD0iZGV2aWNlSWRDbWQiIHZhbHVlPSJkZWZhdWx0IiBzdHlsZT0id2lkdGg6',
    'MTAwJTttYXJnaW4tYm90dG9tOjE0cHgiPgogICAgICA8ZGl2IGNsYXNzPSJjdCI+JiM5ODg5OyBSZW1v',
    'dGUgQ29tbWFuZHM8L2Rpdj4KICAgICAgPGRpdiBjbGFzcz0iY2ciPgogICAgICAgIDxidXR0b24gY2xh',
    'c3M9ImNiIiBvbmNsaWNrPSJzZW5kQ21kKCdnZXRfc3RhdHVzJykiPiYjMTI4MjAyOyBHZXQgU3RhdHVz',
    'PC9idXR0b24+CiAgICAgICAgPGJ1dHRvbiBjbGFzcz0iY2IiIG9uY2xpY2s9InNlbmRDbWQoJ3ZpYnJh',
    'dGUnKSI+JiMxMjgyNDM7IFZpYnJhdGU8L2J1dHRvbj4KICAgICAgICA8YnV0dG9uIGNsYXNzPSJjYiIg',
    'b25jbGljaz0ic2VuZENtZCgnc2NyZWVuc2hvdCcpIj4mIzEyODI0ODsgU2NyZWVuc2hvdDwvYnV0dG9u',
    'PgogICAgICAgIDxidXR0b24gY2xhc3M9ImNiIiBvbmNsaWNrPSJzZW5kQ21kKCdjYW1lcmFfc25hcHNo',
    'b3QnKSI+JiMxMjgyNDc7IENhbWVyYTwvYnV0dG9uPgogICAgICAgIDxidXR0b24gY2xhc3M9ImNiIiBv',
    'bmNsaWNrPSJzZW5kQ21kKCdzdGFydF9hdWRpbycpIj4mIzEyNzg5NzsgU3RhcnQgQXVkaW88L2J1dHRv',
    'bj4KICAgICAgICA8YnV0dG9uIGNsYXNzPSJjYiBkYW5nZXIiIG9uY2xpY2s9InNlbmRDbWQoJ3N0b3Bf',
    'YXVkaW8nKSI+JiM5MjA5OyBTdG9wIEF1ZGlvPC9idXR0b24+CiAgICAgIDwvZGl2PgogICAgICA8ZGl2',
    'IGNsYXNzPSJjdCI+UmVzdWx0PC9kaXY+CiAgICAgIDxkaXYgY2xhc3M9InJiIiBpZD0iY21kUmVzdWx0',
    'Ij5ObyByZXN1bHQgeWV0LjwvZGl2PgogICAgICA8aW1nIGlkPSJjbWRJbWFnZSIgY2xhc3M9InNuYXAi',
    'IHN0eWxlPSJkaXNwbGF5Om5vbmUiPgogICAgPC9kaXY+CiAgICA8ZGl2IGNsYXNzPSJjYXJkIj4KICAg',
    'ICAgPGRpdiBjbGFzcz0iY3QiPkNvbW1hbmQgaGlzdG9yeTwvZGl2PgogICAgICA8ZGl2IGNsYXNzPSJ0',
    'dyI+CiAgICAgICAgPHRhYmxlPgogICAgICAgICAgPHRoZWFkPjx0cj48dGg+VGltZTwvdGg+PHRoPkFj',
    'dGlvbjwvdGg+PHRoPlJlc3VsdDwvdGg+PC90cj48L3RoZWFkPgogICAgICAgICAgPHRib2R5IGlkPSJj',
    'bWRIaXN0b3J5Ij48dHI+PHRkIGNvbHNwYW49IjMiPk5vIGNvbW1hbmRzIHlldDwvdGQ+PC90cj48L3Ri',
    'b2R5PgogICAgICAgIDwvdGFibGU+CiAgICAgIDwvZGl2PgogICAgPC9kaXY+CiAgPC9kaXY+CjwvZGl2',
    'PgoKPHNjcmlwdCBzcmM9Imh0dHBzOi8vdW5wa2cuY29tL2xlYWZsZXRAMS45LjQvZGlzdC9sZWFmbGV0',
    'LmpzIj48L3NjcmlwdD4KPHNjcmlwdCBzcmM9Ii9zb2NrZXQuaW8vc29ja2V0LmlvLmpzIj48L3Njcmlw',
    'dD4KPHNjcmlwdD4KLy8g4pSA4pSAIFVUSUxTIOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgAp2YXIgJCA9IGZ1bmN0',
    'aW9uKGlkKSB7IHJldHVybiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZChpZCk7IH07CgpmdW5jdGlvbiBz',
    'aG93UGFnZShldiwgbmFtZSkgewogIGRvY3VtZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy5wYWdlJykuZm9y',
    'RWFjaChmdW5jdGlvbihwKSB7IHAuY2xhc3NMaXN0LnJlbW92ZSgnYWN0aXZlJyk7IH0pOwogIGRvY3Vt',
    'ZW50LnF1ZXJ5U2VsZWN0b3JBbGwoJy50YWInKS5mb3JFYWNoKGZ1bmN0aW9uKHQpIHsgdC5jbGFzc0xp',
    'c3QucmVtb3ZlKCdhY3RpdmUnKTsgfSk7CiAgJCgncGFnZS0nICsgbmFtZSkuY2xhc3NMaXN0LmFkZCgn',
    'YWN0aXZlJyk7CiAgZXYudGFyZ2V0LmNsYXNzTGlzdC5hZGQoJ2FjdGl2ZScpOwogIGlmIChuYW1lID09',
    'PSAnbG9jYXRpb24nKSBzZXRUaW1lb3V0KGZ1bmN0aW9uKCkgeyBtYXAuaW52YWxpZGF0ZVNpemUoKTsg',
    'fSwgMTAwKTsKICBpZiAobmFtZSA9PT0gJ21vbml0b3InKSBsb2FkTW9uaXRvckRhdGEoKTsKfQoKLy8g',
    '4pSA4pSAIE1BUCBTRVRVUCDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIAKdmFyIG1hcCA9IEwubWFwKCdtYXAnKS5zZXRWaWV3KFsyMC41',
    'OSwgNzguOTZdLCA1KTsKCnZhciBsaWdodExheWVyID0gTC50aWxlTGF5ZXIoJ2h0dHBzOi8ve3N9LnRp',
    'bGUub3BlbnN0cmVldG1hcC5vcmcve3p9L3t4fS97eX0ucG5nJywgewogIG1heFpvb206IDE5LCBhdHRy',
    'aWJ1dGlvbjogJyZjb3B5OyBPcGVuU3RyZWV0TWFwIGNvbnRyaWJ1dG9ycycKfSk7CnZhciBkYXJrTGF5',
    'ZXIgPSBMLnRpbGVMYXllcignaHR0cHM6Ly97c30uYmFzZW1hcHMuY2FydG9jZG4uY29tL2RhcmtfYWxs',
    'L3t6fS97eH0ve3l9e3J9LnBuZycsIHsKICBtYXhab29tOiAyMCwgYXR0cmlidXRpb246ICcmY29weTsg',
    'T3BlblN0cmVldE1hcCAmY29weTsgQ2FydG9EQicKfSk7CmxpZ2h0TGF5ZXIuYWRkVG8obWFwKTsKdmFy',
    'IGFjdGl2ZUxheWVyID0gJ2xpZ2h0JzsKCnZhciB0cmFpbExpbmUgICA9IEwucG9seWxpbmUoW10sIHsg',
    'Y29sb3I6ICcjNGY4Y2ZmJywgd2VpZ2h0OiA0LCBvcGFjaXR5OiAwLjkgfSkuYWRkVG8obWFwKTsKdmFy',
    'IG1hdGNoZWRMaW5lID0gTC5wb2x5bGluZShbXSwgeyBjb2xvcjogJyMzNWQ0OWEnLCB3ZWlnaHQ6IDUs',
    'IG9wYWNpdHk6IDAuOSB9KS5hZGRUbyhtYXApOwp2YXIgbWFya2VyICAgICAgPSBudWxsOwp2YXIgYWxs',
    'UG9pbnRzICAgPSBbXTsKdmFyIGxhdGVzdCAgICAgID0gbnVsbDsKdmFyIGhpc3RNb2RlICAgID0gZmFs',
    'c2U7CnZhciBzZWFyY2hNYXJrICA9IG51bGw7CgovLyDilIDilIAgU09DS0VULklPIOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgAp2YXIg',
    'c29ja2V0ID0gaW8oKTsKc29ja2V0Lm9uKCdjb25uZWN0JywgICAgZnVuY3Rpb24oKSB7ICQoJ2RvdCcp',
    'LmNsYXNzTGlzdC5hZGQoJ29uJyk7ICAgICQoJ2Nvbm4nKS50ZXh0Q29udGVudCA9ICdDb25uZWN0ZWQn',
    'OyB9KTsKc29ja2V0Lm9uKCdkaXNjb25uZWN0JywgZnVuY3Rpb24oKSB7ICQoJ2RvdCcpLmNsYXNzTGlz',
    'dC5yZW1vdmUoJ29uJyk7ICQoJ2Nvbm4nKS50ZXh0Q29udGVudCA9ICdSZWNvbm5lY3RpbmcuLi4nOyB9',
    'KTsKCi8vIOKUgOKUgCBIRUxQRVIgRlVOQ1RJT05TIOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgApmdW5jdGlvbiB2YWxpZFB0KHApIHsKICB2YXIgbGF0ID0gTnVtYmVyKHAu',
    'bGF0aXR1ZGUpLCBsbmcgPSBOdW1iZXIocC5sb25naXR1ZGUpOwogIHJldHVybiBpc0Zpbml0ZShsYXQp',
    'ICYmIGlzRmluaXRlKGxuZykgJiYgbGF0ID49IC05MCAmJiBsYXQgPD0gOTAgJiYgbG5nID49IC0xODAg',
    'JiYgbG5nIDw9IDE4MDsKfQpmdW5jdGlvbiBkYXRlT2YocCkgewogIHZhciBuID0gTnVtYmVyKHAudGlt',
    'ZXN0YW1wKTsKICBpZiAobiA+IDAgJiYgbiA8IDFlMTEpIG4gKj0gMTAwMDsKICByZXR1cm4gbmV3IERh',
    'dGUobik7Cn0KZnVuY3Rpb24gZm10KHApIHsgcmV0dXJuIGRhdGVPZihwKS50b0xvY2FsZVN0cmluZygp',
    'OyB9CmZ1bmN0aW9uIGRpc3RNKHB0cykgewogIHZhciB0ID0gMDsKICBmb3IgKHZhciBpID0gMTsgaSA8',
    'IHB0cy5sZW5ndGg7IGkrKykKICAgIHQgKz0gbWFwLmRpc3RhbmNlKFtwdHNbaS0xXS5sYXRpdHVkZSwg',
    'cHRzW2ktMV0ubG9uZ2l0dWRlXSwgW3B0c1tpXS5sYXRpdHVkZSwgcHRzW2ldLmxvbmdpdHVkZV0pOwog',
    'IHJldHVybiB0Owp9CmZ1bmN0aW9uIGRpc3RMYWJlbChtKSB7IHJldHVybiBtID49IDEwMDAgPyAobSAv',
    'IDEwMDApLnRvRml4ZWQoMikgKyAnIGttJyA6IE1hdGgucm91bmQobSkgKyAnIG0nOyB9CmZ1bmN0aW9u',
    'IGVzYyh2KSB7CiAgcmV0dXJuIFN0cmluZyh2KS5yZXBsYWNlKC9bJjw+IiddL2csIGZ1bmN0aW9uKGMp',
    'IHsKICAgIHJldHVybiB7ICcmJzogJyZhbXA7JywgJzwnOiAnJmx0OycsICc+JzogJyZndDsnLCAnIic6',
    'ICcmcXVvdDsnLCAiJyI6ICcmIzM5OycgfVtjXTsKICB9KTsKfQoKLy8g4pSA4pSAIE1BUCBSRU5ERVIg',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSACmZ1bmN0aW9uIGRyYXdUcmFpbChwdHMpIHsKICB2YXIgdmFsaWQgPSBwdHMuZmlsdGVyKHZhbGlk',
    'UHQpLm1hcChmdW5jdGlvbihwKSB7CiAgICByZXR1cm4gT2JqZWN0LmFzc2lnbih7fSwgcCwgeyBsYXRp',
    'dHVkZTogTnVtYmVyKHAubGF0aXR1ZGUpLCBsb25naXR1ZGU6IE51bWJlcihwLmxvbmdpdHVkZSkgfSk7',
    'CiAgfSk7CiAgdHJhaWxMaW5lLnNldExhdExuZ3ModmFsaWQubWFwKGZ1bmN0aW9uKHApIHsgcmV0dXJu',
    'IFtwLmxhdGl0dWRlLCBwLmxvbmdpdHVkZV07IH0pKTsKICAkKCdkaXN0YW5jZScpLnRleHRDb250ZW50',
    'ID0gZGlzdExhYmVsKGRpc3RNKHZhbGlkKSk7CiAgcmVuZGVyVGFibGUodmFsaWQpOwogIGlmICghdmFs',
    'aWQubGVuZ3RoKSB7ICQoJ21hcFN0YXR1cycpLnRleHRDb250ZW50ID0gJ05vIEdQUyBwb2ludHMuJzsg',
    'cmV0dXJuOyB9CiAgdmFyIGIgPSB0cmFpbExpbmUuZ2V0Qm91bmRzKCk7CiAgaWYgKGIuaXNWYWxpZCgp',
    'KSBtYXAuZml0Qm91bmRzKGIsIHsgcGFkZGluZzogWzMwLCAzMF0sIG1heFpvb206IDE2IH0pOwogICQo',
    'J21hcFN0YXR1cycpLnRleHRDb250ZW50ID0gdmFsaWQubGVuZ3RoICsgJyBHUFMgcG9pbnRzIHNob3du',
    'Lic7Cn0KCmZ1bmN0aW9uIHVwZGF0ZU1hcmtlcihwKSB7CiAgaWYgKCF2YWxpZFB0KHApKSByZXR1cm47',
    'CiAgdmFyIHBvcyA9IFtOdW1iZXIocC5sYXRpdHVkZSksIE51bWJlcihwLmxvbmdpdHVkZSldOwogIGlm',
    'ICghbWFya2VyKSB7CiAgICBtYXJrZXIgPSBMLmNpcmNsZU1hcmtlcihwb3MsIHsgcmFkaXVzOiA5LCBj',
    'b2xvcjogJyNmZmYnLCB3ZWlnaHQ6IDMsIGZpbGxDb2xvcjogJyM0ZjhjZmYnLCBmaWxsT3BhY2l0eTog',
    'MSB9KS5hZGRUbyhtYXApOwogIH0gZWxzZSB7CiAgICBtYXJrZXIuc2V0TGF0TG5nKHBvcyk7CiAgfQog',
    'IG1hcmtlci5iaW5kUG9wdXAoJzxiPkxhdGVzdDwvYj48YnI+TGF0OiAnICsgTnVtYmVyKHAubGF0aXR1',
    'ZGUpLnRvRml4ZWQoNikgKwogICAgJzxicj5Mbmc6ICcgKyBOdW1iZXIocC5sb25naXR1ZGUpLnRvRml4',
    'ZWQoNikgKyAnPGJyPicgKyBmbXQocCkpOwp9CgpmdW5jdGlvbiB1cGRhdGVNZXRyaWNzKHApIHsKICAk',
    'KCd0cmFja2luZycpLnRleHRDb250ZW50ID0gJ0dQUyBhY3RpdmUnOwogICQoJ2xhdCcpLnRleHRDb250',
    'ZW50ID0gTnVtYmVyKHAubGF0aXR1ZGUpLnRvRml4ZWQoNik7CiAgJCgnbG5nJykudGV4dENvbnRlbnQg',
    'PSBOdW1iZXIocC5sb25naXR1ZGUpLnRvRml4ZWQoNik7CiAgdmFyIGFjYyA9IE51bWJlcihwLmFjY3Vy',
    'YWN5KSwgc3BkID0gTnVtYmVyKHAuc3BlZWQpOwogICQoJ2FjY3VyYWN5JykudGV4dENvbnRlbnQgPSAo',
    'cC5hY2N1cmFjeSA9PSBudWxsIHx8ICFpc0Zpbml0ZShhY2MpKSA/ICctLScgOiBNYXRoLnJvdW5kKGFj',
    'YykgKyAnIG0nOwogICQoJ3NwZWVkJykudGV4dENvbnRlbnQgICAgPSAocC5zcGVlZCAgICA9PSBudWxs',
    'IHx8ICFpc0Zpbml0ZShzcGQpKSA/ICctLScgOiAoc3BkICogMy42KS50b0ZpeGVkKDEpICsgJyBrbS9o',
    'JzsKICAkKCdsYXN0VXBkYXRlJykudGV4dENvbnRlbnQgPSAnVXBkYXRlZCAnICsgZm10KHApOwp9Cgpm',
    'dW5jdGlvbiByZW5kZXJUYWJsZShwdHMpIHsKICB2YXIgcmVjZW50ID0gcHRzLnNsaWNlKC0xMikucmV2',
    'ZXJzZSgpOwogIGlmICghcmVjZW50Lmxlbmd0aCkgeyAkKCdyb3dzJykuaW5uZXJIVE1MID0gJzx0cj48',
    'dGQgY29sc3Bhbj0iNSI+Tm8gcG9pbnRzIHlldDwvdGQ+PC90cj4nOyByZXR1cm47IH0KICAkKCdyb3dz',
    'JykuaW5uZXJIVE1MID0gcmVjZW50Lm1hcChmdW5jdGlvbihwKSB7CiAgICB2YXIgYWNjID0gTnVtYmVy',
    'KHAuYWNjdXJhY3kpLCBzcGQgPSBOdW1iZXIocC5zcGVlZCk7CiAgICByZXR1cm4gJzx0cj48dGQ+JyAr',
    'IGVzYyhmbXQocCkpICsgJzwvdGQ+PHRkPicgKyBOdW1iZXIocC5sYXRpdHVkZSkudG9GaXhlZCg2KSAr',
    'CiAgICAgICc8L3RkPjx0ZD4nICsgTnVtYmVyKHAubG9uZ2l0dWRlKS50b0ZpeGVkKDYpICsgJzwvdGQ+',
    'PHRkPicgKwogICAgICAoKHAuYWNjdXJhY3kgPT0gbnVsbCB8fCAhaXNGaW5pdGUoYWNjKSkgPyAnLS0n',
    'IDogTWF0aC5yb3VuZChhY2MpICsgJyBtJykgKyAnPC90ZD48dGQ+JyArCiAgICAgICgocC5zcGVlZCAg',
    'ICA9PSBudWxsIHx8ICFpc0Zpbml0ZShzcGQpKSA/ICctLScgOiAoc3BkICogMy42KS50b0ZpeGVkKDEp',
    'ICsgJyBrbS9oJykgKyAnPC90ZD48L3RyPic7CiAgfSkuam9pbignJyk7Cn0KCmZ1bmN0aW9uIG1lcmdl',
    'UG9pbnQocCkgewogIGlmICghdmFsaWRQdChwKSkgcmV0dXJuOwogIHZhciBwb2ludCA9IE9iamVjdC5h',
    'c3NpZ24oe30sIHAsIHsgbGF0aXR1ZGU6IE51bWJlcihwLmxhdGl0dWRlKSwgbG9uZ2l0dWRlOiBOdW1i',
    'ZXIocC5sb25naXR1ZGUpIH0pOwogIGxhdGVzdCA9IHBvaW50OwogIHVwZGF0ZU1ldHJpY3MocG9pbnQp',
    'OwogIHVwZGF0ZU1hcmtlcihwb2ludCk7CiAgdmFyIGlkeCA9IGFsbFBvaW50cy5maW5kSW5kZXgoZnVu',
    'Y3Rpb24oeCkgewogICAgcmV0dXJuIE51bWJlcih4LnRpbWVzdGFtcCkgPT09IE51bWJlcihwb2ludC50',
    'aW1lc3RhbXApICYmIHgubGF0aXR1ZGUgPT09IHBvaW50LmxhdGl0dWRlOwogIH0pOwogIGlmIChpZHgg',
    'PCAwKSBhbGxQb2ludHMucHVzaChwb2ludCk7CiAgYWxsUG9pbnRzLnNvcnQoZnVuY3Rpb24oYSwgYikg',
    'eyByZXR1cm4gTnVtYmVyKGEudGltZXN0YW1wKSAtIE51bWJlcihiLnRpbWVzdGFtcCk7IH0pOwogIGlm',
    'IChhbGxQb2ludHMubGVuZ3RoID4gNTAwMCkgYWxsUG9pbnRzID0gYWxsUG9pbnRzLnNsaWNlKC01MDAw',
    'KTsKICBpZiAoIWhpc3RNb2RlKSB7CiAgICBkcmF3VHJhaWwoYWxsUG9pbnRzKTsKICAgIG1hcC5wYW5U',
    'byhbcG9pbnQubGF0aXR1ZGUsIHBvaW50LmxvbmdpdHVkZV0sIHsgYW5pbWF0ZTogdHJ1ZSwgZHVyYXRp',
    'b246IDAuMzUgfSk7CiAgfQp9Cgpzb2NrZXQub24oJ2xvY2F0aW9uVXBkYXRlJywgZnVuY3Rpb24ocCkg',
    'eyBpZiAocCkgbWVyZ2VQb2ludChwKTsgfSk7CgovLyDilIDilIAgSElTVE9SWSAmIExJVkUg4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSACmZ1bmN0aW9uIGdldERl',
    'dmljZUlkKCkgewogIHJldHVybiAoJCgnZGV2aWNlSWRMb2MnKSAmJiAkKCdkZXZpY2VJZExvYycpLnZh',
    'bHVlLnRyaW0oKSkgfHwgJ2RlZmF1bHQnOwp9CgpmdW5jdGlvbiBsb2FkSGlzdG9yeSgpIHsKICBoaXN0',
    'TW9kZSA9IHRydWU7CiAgbWF0Y2hlZExpbmUuc2V0TGF0TG5ncyhbXSk7CiAgJCgnaGlzdFN0YXR1cycp',
    'LnRleHRDb250ZW50ID0gJ0xvYWRpbmcuLi4nOwogIHZhciBwYXJhbXMgPSBuZXcgVVJMU2VhcmNoUGFy',
    'YW1zKHsgbGltaXQ6ICc1MDAwJywgZGV2aWNlSWQ6IGdldERldmljZUlkKCkgfSk7CiAgaWYgKCQoJ2Zy',
    'b21EYXRlJykudmFsdWUpIHBhcmFtcy5zZXQoJ2Zyb20nLCAkKCdmcm9tRGF0ZScpLnZhbHVlKTsKICBp',
    'ZiAoJCgndG9EYXRlJykudmFsdWUpICAgcGFyYW1zLnNldCgndG8nLCAgICQoJ3RvRGF0ZScpLnZhbHVl',
    'KTsKICBmZXRjaCgnL2hpc3Rvcnk/JyArIHBhcmFtcykKICAgIC50aGVuKGZ1bmN0aW9uKHIpIHsgcmV0',
    'dXJuIHIuanNvbigpOyB9KQogICAgLnRoZW4oZnVuY3Rpb24oZGF0YSkgewogICAgICBkcmF3VHJhaWwo',
    'ZGF0YSk7CiAgICAgIGlmIChkYXRhLmxlbmd0aCkgewogICAgICAgIHVwZGF0ZU1hcmtlcihkYXRhW2Rh',
    'dGEubGVuZ3RoIC0gMV0pOwogICAgICAgICQoJ2hpc3RTdGF0dXMnKS50ZXh0Q29udGVudCA9IGRhdGEu',
    'bGVuZ3RoICsgJyBwb2ludHMgbG9hZGVkLic7CiAgICAgIH0gZWxzZSB7CiAgICAgICAgJCgnaGlzdFN0',
    'YXR1cycpLnRleHRDb250ZW50ID0gJ05vIHBvaW50cyBpbiBzZWxlY3RlZCByYW5nZS4nOwogICAgICB9',
    'CiAgICB9KQogICAgLmNhdGNoKGZ1bmN0aW9uKCkgeyAkKCdoaXN0U3RhdHVzJykudGV4dENvbnRlbnQg',
    'PSAnTG9hZCBmYWlsZWQuJzsgfSk7Cn0KCmZ1bmN0aW9uIHJldHVyblRvTGl2ZSgpIHsKICBoaXN0TW9k',
    'ZSA9IGZhbHNlOwogIG1hdGNoZWRMaW5lLnNldExhdExuZ3MoW10pOwogICQoJ2hpc3RTdGF0dXMnKS50',
    'ZXh0Q29udGVudCA9ICdMaXZlIHRyYWNraW5nLic7CiAgZmV0Y2goJy9oaXN0b3J5P2xpbWl0PTIwMDAm',
    'ZGV2aWNlSWQ9JyArIGdldERldmljZUlkKCkpCiAgICAudGhlbihmdW5jdGlvbihyKSB7IHJldHVybiBy',
    'Lmpzb24oKTsgfSkKICAgIC50aGVuKGZ1bmN0aW9uKGQpIHsKICAgICAgaWYgKEFycmF5LmlzQXJyYXko',
    'ZCkpIHsgYWxsUG9pbnRzID0gZC5maWx0ZXIodmFsaWRQdCk7IGRyYXdUcmFpbChhbGxQb2ludHMpOyB9',
    'CiAgICAgIGlmIChsYXRlc3QpIHsgdXBkYXRlTWFya2VyKGxhdGVzdCk7IG1hcC5zZXRWaWV3KFtsYXRl',
    'c3QubGF0aXR1ZGUsIGxhdGVzdC5sb25naXR1ZGVdLCAxNik7IH0KICAgIH0pCiAgICAuY2F0Y2goZnVu',
    'Y3Rpb24oKSB7fSk7Cn0KCmZ1bmN0aW9uIG1hdGNoUm9hZHMoKSB7CiAgJCgnbWFwU3RhdHVzJykudGV4',
    'dENvbnRlbnQgPSAnTWF0Y2hpbmcgdG8gcm9hZHMuLi4nOwogIHZhciBwYXJhbXMgPSBuZXcgVVJMU2Vh',
    'cmNoUGFyYW1zKHsgbGltaXQ6ICcxMDAwJywgZGV2aWNlSWQ6IGdldERldmljZUlkKCkgfSk7CiAgaWYg',
    'KGhpc3RNb2RlICYmICQoJ2Zyb21EYXRlJykudmFsdWUpIHBhcmFtcy5zZXQoJ2Zyb20nLCAkKCdmcm9t',
    'RGF0ZScpLnZhbHVlKTsKICBpZiAoaGlzdE1vZGUgJiYgJCgndG9EYXRlJykudmFsdWUpICAgcGFyYW1z',
    'LnNldCgndG8nLCAgICQoJ3RvRGF0ZScpLnZhbHVlKTsKICBmZXRjaCgnL21hdGNoZWQtaGlzdG9yeT8n',
    'ICsgcGFyYW1zKQogICAgLnRoZW4oZnVuY3Rpb24ocikgeyByZXR1cm4gci5qc29uKCk7IH0pCiAgICAu',
    'dGhlbihmdW5jdGlvbihkYXRhKSB7CiAgICAgIGlmIChkYXRhLm1hdGNoZWQgJiYgZGF0YS5nZW9tZXRy',
    'eSAmJiBkYXRhLmdlb21ldHJ5Lmxlbmd0aCkgewogICAgICAgIG1hdGNoZWRMaW5lLnNldExhdExuZ3Mo',
    'ZGF0YS5nZW9tZXRyeS5tYXAoZnVuY3Rpb24oYykgeyByZXR1cm4gW2NbMV0sIGNbMF1dOyB9KSk7CiAg',
    'ICAgICAgJCgnbWFwU3RhdHVzJykudGV4dENvbnRlbnQgPSAnUm9hZCBtYXRjaGVkOiAnICsgZGlzdExh',
    'YmVsKE51bWJlcihkYXRhLmRpc3RhbmNlTWV0ZXJzKSB8fCAwKTsKICAgICAgfSBlbHNlIHsKICAgICAg',
    'ICBtYXRjaGVkTGluZS5zZXRMYXRMbmdzKFtdKTsKICAgICAgICAkKCdtYXBTdGF0dXMnKS50ZXh0Q29u',
    'dGVudCA9IChkYXRhLnJlYXNvbiB8fCAnTm8gbWF0Y2gnKSArICcg4oCUIFJhdyB0cmFpbCBzaG93bi4n',
    'OwogICAgICB9CiAgICB9KQogICAgLmNhdGNoKGZ1bmN0aW9uKCkgewogICAgICBtYXRjaGVkTGluZS5z',
    'ZXRMYXRMbmdzKFtdKTsKICAgICAgJCgnbWFwU3RhdHVzJykudGV4dENvbnRlbnQgPSAnUm9hZCBtYXRj',
    'aGluZyB1bmF2YWlsYWJsZS4nOwogICAgfSk7Cn0KCi8vIOKUgOKUgCBNQVAgQlVUVE9OUyDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIAKJCgnbGln',
    'aHRCdG4nKS5hZGRFdmVudExpc3RlbmVyKCdjbGljaycsIGZ1bmN0aW9uKCkgewogIGlmIChhY3RpdmVM',
    'YXllciA9PT0gJ2xpZ2h0JykgcmV0dXJuOwogIG1hcC5yZW1vdmVMYXllcihkYXJrTGF5ZXIpOyBsaWdo',
    'dExheWVyLmFkZFRvKG1hcCk7IGFjdGl2ZUxheWVyID0gJ2xpZ2h0JzsKfSk7CiQoJ2RhcmtCdG4nKS5h',
    'ZGRFdmVudExpc3RlbmVyKCdjbGljaycsIGZ1bmN0aW9uKCkgewogIGlmIChhY3RpdmVMYXllciA9PT0g',
    'J2RhcmsnKSByZXR1cm47CiAgbWFwLnJlbW92ZUxheWVyKGxpZ2h0TGF5ZXIpOyBkYXJrTGF5ZXIuYWRk',
    'VG8obWFwKTsgYWN0aXZlTGF5ZXIgPSAnZGFyayc7Cn0pOwokKCdmaXRCdG4nKS5hZGRFdmVudExpc3Rl',
    'bmVyKCdjbGljaycsIGZ1bmN0aW9uKCkgewogIHZhciBiID0gdHJhaWxMaW5lLmdldEJvdW5kcygpOwog',
    'IGlmIChiLmlzVmFsaWQoKSkgbWFwLmZpdEJvdW5kcyhiLCB7IHBhZGRpbmc6IFszMCwgMzBdLCBtYXha',
    'b29tOiAxNiB9KTsKICBlbHNlIGlmIChsYXRlc3QpIG1hcC5zZXRWaWV3KFtsYXRlc3QubGF0aXR1ZGUs',
    'IGxhdGVzdC5sb25naXR1ZGVdLCAxNik7Cn0pOwokKCdjZW50ZXJCdG4nKS5hZGRFdmVudExpc3RlbmVy',
    'KCdjbGljaycsIGZ1bmN0aW9uKCkgewogIGlmIChsYXRlc3QpIHsgbWFwLnNldFZpZXcoW2xhdGVzdC5s',
    'YXRpdHVkZSwgbGF0ZXN0LmxvbmdpdHVkZV0sIDE2KTsgaWYgKG1hcmtlcikgbWFya2VyLm9wZW5Qb3B1',
    'cCgpOyB9Cn0pOwokKCdhcHBseUhpc3RvcnknKS5hZGRFdmVudExpc3RlbmVyKCdjbGljaycsIGxvYWRI',
    'aXN0b3J5KTsKJCgnbGl2ZUJ0bicpLmFkZEV2ZW50TGlzdGVuZXIoJ2NsaWNrJywgcmV0dXJuVG9MaXZl',
    'KTsKJCgnbWF0Y2hCdG4nKS5hZGRFdmVudExpc3RlbmVyKCdjbGljaycsIG1hdGNoUm9hZHMpOwoKLy8g',
    '4pSA4pSAIFBMQUNFIFNFQVJDSCDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDilIDi',
    'lIDilIDilIDilIDilIDilIAKZnVuY3Rpb24gc2VhcmNoUGxhY2UoKSB7CiAgdmFyIHEgPSAkKCdwbGFj',
    'ZScpLnZhbHVlLnRyaW0oKTsKICBpZiAoIXEpIHJldHVybjsKICAkKCdzZWFyY2hTdGF0dXMnKS50ZXh0',
    'Q29udGVudCA9ICdTZWFyY2hpbmcuLi4nOwogIGZldGNoKCdodHRwczovL25vbWluYXRpbS5vcGVuc3Ry',
    'ZWV0bWFwLm9yZy9zZWFyY2g/Zm9ybWF0PWpzb252MiZsaW1pdD0xJnE9JyArIGVuY29kZVVSSUNvbXBv',
    'bmVudChxKSkKICAgIC50aGVuKGZ1bmN0aW9uKHIpIHsgcmV0dXJuIHIuanNvbigpOyB9KQogICAgLnRo',
    'ZW4oZnVuY3Rpb24ocmVzdWx0cykgewogICAgICBpZiAoIXJlc3VsdHMubGVuZ3RoKSB7ICQoJ3NlYXJj',
    'aFN0YXR1cycpLnRleHRDb250ZW50ID0gJ05vdCBmb3VuZC4nOyByZXR1cm47IH0KICAgICAgdmFyIHBs',
    'YWNlID0gcmVzdWx0c1swXTsKICAgICAgdmFyIGxhdCA9IE51bWJlcihwbGFjZS5sYXQpLCBsbmcgPSBO',
    'dW1iZXIocGxhY2UubG9uKTsKICAgICAgaWYgKHNlYXJjaE1hcmspIG1hcC5yZW1vdmVMYXllcihzZWFy',
    'Y2hNYXJrKTsKICAgICAgc2VhcmNoTWFyayA9IEwubWFya2VyKFtsYXQsIGxuZ10pLmFkZFRvKG1hcCku',
    'YmluZFBvcHVwKGVzYyhwbGFjZS5kaXNwbGF5X25hbWUpKS5vcGVuUG9wdXAoKTsKICAgICAgbWFwLnNl',
    'dFZpZXcoW2xhdCwgbG5nXSwgMTQpOwogICAgICAkKCdzZWFyY2hTdGF0dXMnKS50ZXh0Q29udGVudCA9',
    'IHBsYWNlLmRpc3BsYXlfbmFtZTsKICAgIH0pCiAgICAuY2F0Y2goZnVuY3Rpb24oKSB7ICQoJ3NlYXJj',
    'aFN0YXR1cycpLnRleHRDb250ZW50ID0gJ1NlYXJjaCBmYWlsZWQuJzsgfSk7Cn0KJCgnc2VhcmNoQnRu',
    'JykuYWRkRXZlbnRMaXN0ZW5lcignY2xpY2snLCBzZWFyY2hQbGFjZSk7CiQoJ3BsYWNlJykuYWRkRXZl',
    'bnRMaXN0ZW5lcigna2V5ZG93bicsIGZ1bmN0aW9uKGUpIHsgaWYgKGUua2V5ID09PSAnRW50ZXInKSBz',
    'ZWFyY2hQbGFjZSgpOyB9KTsKCi8vIOKUgOKUgCBNT05JVE9SIOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgApmdW5jdGlvbiBs',
    'b2FkTW9uaXRvckRhdGEoKSB7CiAgdmFyIGRldmljZUlkID0gZ2V0RGV2aWNlSWQoKTsKICBmZXRjaCgn',
    'L21vbml0b3ItZGF0YT9kZXZpY2VJZD0nICsgZGV2aWNlSWQpCiAgICAudGhlbihmdW5jdGlvbihyKSB7',
    'IHJldHVybiByLmpzb24oKTsgfSkKICAgIC50aGVuKGZ1bmN0aW9uKGRhdGEpIHsKICAgICAgaWYgKGRh',
    'dGEuY2FsbHMgICAgJiYgZGF0YS5jYWxscy5sZW5ndGgpICAgIHJlbmRlckNhbGxzKGRhdGEuY2FsbHMp',
    'OwogICAgICBpZiAoZGF0YS5zbXMgICAgICAmJiBkYXRhLnNtcy5sZW5ndGgpICAgICAgcmVuZGVyU21z',
    'KGRhdGEuc21zKTsKICAgICAgaWYgKGRhdGEuY29udGFjdHMgJiYgZGF0YS5jb250YWN0cy5sZW5ndGgp',
    'IHJlbmRlckNvbnRhY3RzKGRhdGEuY29udGFjdHMpOwogICAgfSkKICAgIC5jYXRjaChmdW5jdGlvbihl',
    'KSB7IGNvbnNvbGUuZXJyb3IoJ01vbml0b3IgbG9hZCBmYWlsZWQ6JywgZSk7IH0pOwp9Cgpzb2NrZXQu',
    'b24oJ21vbml0b3JVcGRhdGUnLCBmdW5jdGlvbihwYXlsb2FkKSB7CiAgaWYgKHBheWxvYWQudHlwZSA9',
    'PT0gJ2NhbGxzJykgICAgcmVuZGVyQ2FsbHMocGF5bG9hZC5kYXRhKTsKICBpZiAocGF5bG9hZC50eXBl',
    'ID09PSAnc21zJykgICAgICByZW5kZXJTbXMocGF5bG9hZC5kYXRhKTsKICBpZiAocGF5bG9hZC50eXBl',
    'ID09PSAnY29udGFjdHMnKSByZW5kZXJDb250YWN0cyhwYXlsb2FkLmRhdGEpOwp9KTsKCmZ1bmN0aW9u',
    'IHJlbmRlckNhbGxzKGNhbGxzKSB7CiAgdmFyIHR5cGVzID0gWycnLCAnSW5jb21pbmcnLCAnT3V0Z29p',
    'bmcnLCAnTWlzc2VkJ107CiAgJCgnY2FsbFBhbmVsJykuaW5uZXJIVE1MID0gY2FsbHMuc2xpY2UoMCwg',
    'MzApLm1hcChmdW5jdGlvbihjKSB7CiAgICByZXR1cm4gJzxkaXYgc3R5bGU9InBhZGRpbmc6OHB4IDA7',
    'Ym9yZGVyLWJvdHRvbToxcHggc29saWQgdmFyKC0tYm9yZGVyKSI+JyArCiAgICAgICc8c3BhbiBzdHls',
    'ZT0iY29sb3I6I2VkZjRmZiI+JyArIGVzYyhjLm51bWJlcikgKyAnPC9zcGFuPicgKwogICAgICAnPHNw',
    'YW4gc3R5bGU9ImNvbG9yOnZhcigtLW11dGVkKTttYXJnaW4tbGVmdDoxMHB4Ij4nICsgKHR5cGVzW2Mu',
    'dHlwZV0gfHwgJ1Vua25vd24nKSArICc8L3NwYW4+JyArCiAgICAgICc8c3BhbiBzdHlsZT0iY29sb3I6',
    'dmFyKC0tbXV0ZWQpO21hcmdpbi1sZWZ0OjEwcHgiPicgKyBjLmR1cmF0aW9uICsgJ3M8L3NwYW4+JyAr',
    'CiAgICAgICc8c3BhbiBzdHlsZT0iY29sb3I6dmFyKC0tbXV0ZWQpO21hcmdpbi1sZWZ0OjEwcHg7Zm9u',
    'dC1zaXplOjExcHgiPicgKyBuZXcgRGF0ZShjLmRhdGUpLnRvTG9jYWxlU3RyaW5nKCkgKyAnPC9zcGFu',
    'PicgKwogICAgICAnPC9kaXY+JzsKICB9KS5qb2luKCcnKSB8fCAnTm8gY2FsbHMuJzsKfQoKZnVuY3Rp',
    'b24gcmVuZGVyU21zKGxpc3QpIHsKICAkKCdzbXNQYW5lbCcpLmlubmVySFRNTCA9IGxpc3Quc2xpY2Uo',
    'MCwgMzApLm1hcChmdW5jdGlvbihzKSB7CiAgICByZXR1cm4gJzxkaXYgc3R5bGU9InBhZGRpbmc6OHB4',
    'IDA7Ym9yZGVyLWJvdHRvbToxcHggc29saWQgdmFyKC0tYm9yZGVyKSI+JyArCiAgICAgICc8YiBzdHls',
    'ZT0iY29sb3I6I2VkZjRmZiI+JyArIGVzYyhzLmFkZHJlc3MpICsgJzwvYj4nICsKICAgICAgJzxzcGFu',
    'IHN0eWxlPSJjb2xvcjp2YXIoLS1tdXRlZCk7bWFyZ2luLWxlZnQ6OHB4O2ZvbnQtc2l6ZToxMXB4Ij4n',
    'ICsgbmV3IERhdGUocy5kYXRlKS50b0xvY2FsZVN0cmluZygpICsgJzwvc3Bhbj4nICsKICAgICAgJzxk',
    'aXYgc3R5bGU9ImNvbG9yOnZhcigtLW11dGVkKTtmb250LXNpemU6MTJweDttYXJnaW4tdG9wOjRweCI+',
    'JyArIGVzYygocy5ib2R5IHx8ICcnKS5zdWJzdHJpbmcoMCwgMTAwKSkgKyAnPC9kaXY+JyArCiAgICAg',
    'ICc8L2Rpdj4nOwogIH0pLmpvaW4oJycpIHx8ICdObyBTTVMuJzsKfQoKZnVuY3Rpb24gcmVuZGVyQ29u',
    'dGFjdHMoY29udGFjdHMpIHsKICAkKCdjb250YWN0Q291bnQnKS50ZXh0Q29udGVudCA9IGNvbnRhY3Rz',
    'Lmxlbmd0aDsKICAkKCdjb250YWN0UGFuZWwnKS5pbm5lckhUTUwgPSBjb250YWN0cy5zbGljZSgwLCAx',
    'MDApLm1hcChmdW5jdGlvbihjKSB7CiAgICByZXR1cm4gJzxzcGFuIHN0eWxlPSJkaXNwbGF5OmlubGlu',
    'ZS1ibG9jaztiYWNrZ3JvdW5kOnZhcigtLXBhbmVsMik7Ym9yZGVyOjFweCBzb2xpZCB2YXIoLS1ib3Jk',
    'ZXIpOycgKwogICAgICAnYm9yZGVyLXJhZGl1czo4cHg7cGFkZGluZzo1cHggMTBweDttYXJnaW46M3B4',
    'O2ZvbnQtc2l6ZToxMnB4Ij4nICsgZXNjKGMubmFtZSkgKyAnICcgKyBlc2MoYy5udW1iZXIpICsgJzwv',
    'c3Bhbj4nOwogIH0pLmpvaW4oJycpIHx8ICdObyBjb250YWN0cy4nOwp9CgovLyDilIDilIAgQ09NTUFO',
    'RFMg4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA4pSA',
    '4pSA4pSA4pSA4pSACnZhciBjbWRMb2cgPSBbXTsKCmZ1bmN0aW9uIHNlbmRDbWQoYWN0aW9uKSB7CiAg',
    'dmFyIGRldmljZUlkID0gJCgnZGV2aWNlSWRDbWQnKS52YWx1ZS50cmltKCkgfHwgJ2RlZmF1bHQnOwog',
    'ICQoJ2NtZFJlc3VsdCcpLnRleHRDb250ZW50ID0gJ1NlbmRpbmcgJyArIGFjdGlvbiArICcgdG8gJyAr',
    'IGRldmljZUlkICsgJy4uLic7CiAgJCgnY21kSW1hZ2UnKS5zdHlsZS5kaXNwbGF5ID0gJ25vbmUnOwog',
    'IGZldGNoKCcvY29tbWFuZCcsIHsKICAgIG1ldGhvZDogJ1BPU1QnLAogICAgaGVhZGVyczogeyAnQ29u',
    'dGVudC1UeXBlJzogJ2FwcGxpY2F0aW9uL2pzb24nIH0sCiAgICBib2R5OiBKU09OLnN0cmluZ2lmeSh7',
    'IGFjdGlvbjogYWN0aW9uLCBkZXZpY2VJZDogZGV2aWNlSWQgfSkKICB9KQogIC50aGVuKGZ1bmN0aW9u',
    'KHIpIHsgcmV0dXJuIHIuanNvbigpOyB9KQogIC50aGVuKGZ1bmN0aW9uKGRhdGEpIHsKICAgIHZhciBp',
    'ZCA9IGRhdGEuY29tbWFuZCAmJiBkYXRhLmNvbW1hbmQuaWQgPyBkYXRhLmNvbW1hbmQuaWQgOiAnPyc7',
    'CiAgICAkKCdjbWRSZXN1bHQnKS50ZXh0Q29udGVudCA9ICdDb21tYW5kIHNlbnQhIElEOiAnICsgaWQg',
    'KyAnIC0gV2FpdGluZyBmb3IgZGV2aWNlIHJlc3BvbnNlICh1cCB0byAxMHMpLi4uJzsKICAgIGNtZExv',
    'Zy51bnNoaWZ0KHsgdGltZTogbmV3IERhdGUoKS50b0xvY2FsZVRpbWVTdHJpbmcoKSwgYWN0aW9uOiBh',
    'Y3Rpb24sIHJlc3VsdDogJ1F1ZXVlZCcgfSk7CiAgICByZW5kZXJDbWRIaXN0KCk7CiAgfSkKICAuY2F0',
    'Y2goZnVuY3Rpb24oZSkgeyAkKCdjbWRSZXN1bHQnKS50ZXh0Q29udGVudCA9ICdGYWlsZWQgdG8gc2Vu',
    'ZDogJyArIGUubWVzc2FnZTsgfSk7Cn0KCnNvY2tldC5vbignY29tbWFuZFJlc3VsdCcsIGZ1bmN0aW9u',
    'KHJlc3VsdCkgewogIHZhciBsaW5lcyA9IFsKICAgICdDb21tYW5kIElEOiAnICsgcmVzdWx0LmNvbW1h',
    'bmRJZCwKICAgICdSZXN1bHQ6ICcgKyByZXN1bHQucmVzdWx0LAogICAgJ0RldmljZTogJyArIHJlc3Vs',
    'dC5kZXZpY2VJZAogIF07CiAgaWYgKHJlc3VsdC5kYXRhKSB7CiAgICB2YXIgZCA9IHJlc3VsdC5kYXRh',
    'OwogICAgaWYgKGQubWVzc2FnZSkgICAgICBsaW5lcy5wdXNoKCdNZXNzYWdlOiAnICsgZC5tZXNzYWdl',
    'KTsKICAgIGlmIChkLmJhdHRlcnlMZXZlbCAhPT0gdW5kZWZpbmVkKSBsaW5lcy5wdXNoKCdCYXR0ZXJ5',
    'OiAnICsgZC5iYXR0ZXJ5TGV2ZWwgKyAnJScpOwogICAgaWYgKGQuYXVkaW9SZWNvcmRpbmcgIT09IHVu',
    'ZGVmaW5lZCkgbGluZXMucHVzaCgnQXVkaW8gcmVjb3JkaW5nOiAnICsgZC5hdWRpb1JlY29yZGluZyk7',
    'CiAgICBpZiAoZC5lcnJvcikgICAgICAgIGxpbmVzLnB1c2goJ0Vycm9yOiAnICsgZC5lcnJvcik7CiAg',
    'fQogICQoJ2NtZFJlc3VsdCcpLnRleHRDb250ZW50ID0gbGluZXMuam9pbignCicpOwogIGlmIChyZXN1',
    'bHQuZGF0YSAmJiByZXN1bHQuZGF0YS5pbWFnZUJhc2U2NCkgewogICAgJCgnY21kSW1hZ2UnKS5zcmMg',
    'PSAnZGF0YTppbWFnZS9qcGVnO2Jhc2U2NCwnICsgcmVzdWx0LmRhdGEuaW1hZ2VCYXNlNjQ7CiAgICAk',
    'KCdjbWRJbWFnZScpLnN0eWxlLmRpc3BsYXkgPSAnYmxvY2snOwogIH0gZWxzZSB7CiAgICAkKCdjbWRJ',
    'bWFnZScpLnN0eWxlLmRpc3BsYXkgPSAnbm9uZSc7CiAgfQogIGNtZExvZy51bnNoaWZ0KHsgdGltZTog',
    'bmV3IERhdGUoKS50b0xvY2FsZVRpbWVTdHJpbmcoKSwgYWN0aW9uOiAncmVzdWx0JywgcmVzdWx0OiBy',
    'ZXN1bHQucmVzdWx0IH0pOwogIHJlbmRlckNtZEhpc3QoKTsKfSk7CgpmdW5jdGlvbiByZW5kZXJDbWRI',
    'aXN0KCkgewogICQoJ2NtZEhpc3RvcnknKS5pbm5lckhUTUwgPSBjbWRMb2cuc2xpY2UoMCwgMjApLm1h',
    'cChmdW5jdGlvbihjKSB7CiAgICByZXR1cm4gJzx0cj48dGQ+JyArIGMudGltZSArICc8L3RkPjx0ZD4n',
    'ICsgZXNjKGMuYWN0aW9uKSArICc8L3RkPjx0ZCBjbGFzcz0iZ3JlZW4iPicgKyBlc2MoYy5yZXN1bHQp',
    'ICsgJzwvdGQ+PC90cj4nOwogIH0pLmpvaW4oJycpIHx8ICc8dHI+PHRkIGNvbHNwYW49IjMiPk5vIGNv',
    'bW1hbmRzIHlldDwvdGQ+PC90cj4nOwp9CgovLyDilIDilIAgSU5JVElBTCBMT0FEIOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKU',
    'gOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgOKUgAooZnVuY3Rpb24oKSB7',
    'CiAgZmV0Y2goJy9oaXN0b3J5P2xpbWl0PTIwMDAmZGV2aWNlSWQ9ZGVmYXVsdCcpCiAgICAudGhlbihm',
    'dW5jdGlvbihyKSB7IHJldHVybiByLmpzb24oKTsgfSkKICAgIC50aGVuKGZ1bmN0aW9uKGRhdGEpIHsK',
    'ICAgICAgaWYgKEFycmF5LmlzQXJyYXkoZGF0YSkpIHsKICAgICAgICBhbGxQb2ludHMgPSBkYXRhLmZp',
    'bHRlcih2YWxpZFB0KS5tYXAoZnVuY3Rpb24ocCkgewogICAgICAgICAgcmV0dXJuIE9iamVjdC5hc3Np',
    'Z24oe30sIHAsIHsgbGF0aXR1ZGU6IE51bWJlcihwLmxhdGl0dWRlKSwgbG9uZ2l0dWRlOiBOdW1iZXIo',
    'cC5sb25naXR1ZGUpIH0pOwogICAgICAgIH0pOwogICAgICAgIGRyYXdUcmFpbChhbGxQb2ludHMpOwog',
    'ICAgICAgIGlmIChhbGxQb2ludHMubGVuZ3RoKSB7CiAgICAgICAgICBsYXRlc3QgPSBhbGxQb2ludHNb',
    'YWxsUG9pbnRzLmxlbmd0aCAtIDFdOwogICAgICAgICAgdXBkYXRlTWV0cmljcyhsYXRlc3QpOwogICAg',
    'ICAgICAgdXBkYXRlTWFya2VyKGxhdGVzdCk7CiAgICAgICAgICBtYXAuc2V0VmlldyhbbGF0ZXN0Lmxh',
    'dGl0dWRlLCBsYXRlc3QubG9uZ2l0dWRlXSwgMTUpOwogICAgICAgIH0KICAgICAgfQogICAgfSkKICAg',
    'IC5jYXRjaChmdW5jdGlvbigpIHsgJCgnbWFwU3RhdHVzJykudGV4dENvbnRlbnQgPSAnSGlzdG9yeSBs',
    'b2FkIGZhaWxlZC4gV2FpdGluZyBmb3IgbGl2ZSBHUFMuJzsgfSk7Cn0pKCk7Cjwvc2NyaXB0Pgo8L2Jv',
    'ZHk+CjwvaHRtbD4='
    ];
    return Buffer.from(parts.join(''), 'base64').toString('utf8');
}

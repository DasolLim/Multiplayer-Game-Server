// gateway.js — TCP<->WebSocket relay + per-client control sockets
// One shared TCP "subscriber" socket receives snapshots and fans out to browsers.
// Each WebSocket client gets its own TCP control socket for JOIN/INPUT/LEAVE.

const fs = require('fs');
const path = require('path');
const net = require('net');
const http = require('http');
const express = require('express');
const WebSocket = require('ws');
const crypto = require('crypto');

// ------------------------- Config -------------------------
const REGION_HOST = process.env.REGION_HOST || '127.0.0.1';
const REGION_PORT = Number(process.env.REGION_PORT || 9001);
const HTTP_PORT = Number(process.env.HTTP_PORT || 8081);

if (!Number.isFinite(REGION_PORT) || !Number.isFinite(HTTP_PORT)) {
    console.error('[gateway] Invalid env ports. REGION_PORT/HTTP_PORT must be numbers.');
    process.exit(1);
}

// ------------------ Shared subscriber socket ------------------
let subSock = null;
let subBuf = '';                // accumulate TCP chunks
let inFrame = false;
let frame = null;

// Robust line reader (handles \n or \r\n)
function readLinesFromBuffer() {
    const out = [];
    while (true) {
        const i = subBuf.indexOf('\n');
        if (i === -1) break;
        let line = subBuf.slice(0, i);
        if (line.endsWith('\r')) line = line.slice(0, -1);
        out.push(line);
        subBuf = subBuf.slice(i + 1);
    }
    return out;
}

function parseSnapshotHeader(line) {
    // "SNAPSHOT <tick> <num>"
    const m = /^SNAPSHOT\s+(\d+)/.exec(line);
    return { type: 'snapshot', tick: m ? Number(m[1]) : 0, players: [] };
}

function parsePlayerLine(line) {
    // "P <id> <x> <y>"
    const m = /^P\s+(\S+)\s+(-?\d+(?:\.\d+)?)\s+(-?\d+(?:\.\d+)?)/.exec(line);
    return m ? { id: m[1], x: Number(m[2]), y: Number(m[3]) } : null;
}

let reconnectAttempts = 0;
function connectSubscriber() {
    const backoffMs = Math.min(1000 + reconnectAttempts * 250, 5000);

    subSock = net.createConnection({ host: REGION_HOST, port: REGION_PORT }, () => {
        reconnectAttempts = 0;
        console.log(`[gateway] connected to region ${REGION_HOST}:${REGION_PORT}`);
        subSock.setKeepAlive(true, 5000);
        subSock.write('JOIN viewer\n'); // passive viewer
    });

    subSock.on('error', (err) => {
        console.error('[gateway] tcp error:', err.message);
    });

    subSock.on('close', () => {
        console.log(`[gateway] tcp closed, reconnecting in ${backoffMs}ms...`);
        subSock = null;
        setTimeout(connectSubscriber, backoffMs);
        reconnectAttempts++;
    });

    subSock.on('data', (chunk) => {
        subBuf += chunk.toString('utf8');

        // 🔍 DEBUG: log raw TCP from server
        // chunk.toString('utf8').split(/\r?\n/).forEach(line => {
        //     if (line.trim()) console.log(`[TCP->gateway:sub] ${line}`);
        // });

        const lines = readLinesFromBuffer();
        for (const line of lines) {
            if (!line) continue;

            if (line.startsWith('SNAPSHOT')) {
                frame = parseSnapshotHeader(line);
                inFrame = true;
                continue;
            }
            if (line === 'END') {
                if (inFrame && frame) {
                    const payload = JSON.stringify(frame);
                    for (const ws of wss.clients) {
                        if (ws.readyState === WebSocket.OPEN) ws.send(payload);
                    }
                }
                inFrame = false;
                frame = null;
                continue;
            }
            if (inFrame && line.startsWith('P ')) {
                const p = parsePlayerLine(line);
                if (p && frame) frame.players.push(p);
            }
        }
    });

}
connectSubscriber();

// ------------------ Per-WS control sockets ------------------
function newPlayerId() {
    return 'web-' + crypto.randomBytes(3).toString('hex');
}

function makeControlSocket(playerId) {
    // console.log(`[ctrl ${playerId}] Connecting to ${REGION_HOST}:${REGION_PORT}`);

    const sock = net.createConnection({ host: REGION_HOST, port: REGION_PORT }, () => {
        sock.setKeepAlive(true, 5000);
        // console.log(`[ctrl ${playerId}] Connected`);
        safeWrite(`JOIN ${playerId}\n`);
    });

    // --- log any incoming TCP data ---
    sock.on('data', (chunk) => {
        chunk.toString('utf8').split(/\r?\n/).forEach(line => {
            if (line.trim()) {
                // console.log(`[TCP->gateway:ctrl ${playerId}] ${line}`);
            }
        });
    });

    // --- write queue to avoid EPIPE ---
    const q = [];
    let draining = false;
    function flush() {
        if (draining) return;
        draining = true;
        while (q.length) {
            const msg = q[0];
            if (!sock.write(msg)) break;
            q.shift();
        }
        draining = false;
    }
    sock.on('drain', flush);

    function safeWrite(s) {
        if (!sock.destroyed) {
            // console.log(`[gateway->TCP ctrl ${playerId}] ${s.trim()}`);
            q.push(s);
            flush();
        }
    }

    sock.on('error', (e) => console.error(`[ctrl ${playerId}] ERROR:`, e.message));
    sock.on('close', () => console.log(`[ctrl ${playerId}] Disconnected`));

    return { sock, write: safeWrite };
}

// ------------------------- HTTP + WS -------------------------
const app = express();

// Never cache static files (so index.html updates are immediate)
app.use((req, res, next) => {
    res.set('Cache-Control', 'no-store, no-cache, must-revalidate, proxy-revalidate');
    res.set('Pragma', 'no-cache');
    res.set('Expires', '0');
    next();
});

// Diagnostics
const STATIC_DIR = path.join(__dirname, 'public');
console.log('[gateway] Serving static files from:', STATIC_DIR);

app.get('/_diag', (req, res) => {
    const idx = path.join(STATIC_DIR, 'index.html');
    res.json({
        httpPort: HTTP_PORT,
        regionPort: REGION_PORT,
        cwd: process.cwd(),
        __dirname,
        staticDir: STATIC_DIR,
        indexExists: fs.existsSync(idx),
        indexMtime: fs.existsSync(idx) ? fs.statSync(idx).mtime.toISOString() : null
    });
});
app.get('/config', (req, res) => res.json({ httpPort: HTTP_PORT, regionPort: REGION_PORT }));
app.get('/healthz', (req, res) => {
    const up = !!subSock && !subSock.destroyed;
    res.status(up ? 200 : 503).json({ ok: up });
});

// Static files
app.use(express.static(STATIC_DIR));

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// WS lifecycle
wss.on('connection', (ws) => {
    let playerId = newPlayerId();
    let ctrl = makeControlSocket(playerId);

    ws.send(JSON.stringify({ type: 'rename', playerId: 'player1' }));

    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data);
            if (msg.type === 'rename' && typeof msg.playerId === 'string') {
                const nextId = msg.playerId.trim();
                if (nextId && nextId !== playerId) {
                    // leave old
                    ctrl.write(`LEAVE ${playerId}\n`);
                    try { ctrl.sock.end(); } catch { }
                    // join new
                    playerId = nextId;
                    ctrl = makeControlSocket(playerId);
                    ws.send(JSON.stringify({ type: 'ack', op: 'rename', playerId }));
                }
            } else if (msg.type === 'input') {
                const dx = Number(msg.dx) || 0;
                const dy = Number(msg.dy) || 0;
                ctrl.write(`INPUT ${playerId} ${dx} ${dy}\n`);
            } else if (msg.type === 'leave') {
                ctrl.write(`LEAVE ${playerId}\n`);
            }
        } catch (e) {
            // ignore malformed
        }
    });

    ws.on('close', () => {
        try { ctrl.write(`LEAVE ${playerId}\n`); } catch { }
        try { ctrl.sock.end(); } catch { }
    });
});

server.listen(HTTP_PORT, () => {
    console.log(`[gateway] open http://localhost:${HTTP_PORT}  (viewing ${REGION_PORT})`);
});

// Graceful shutdown
process.on('SIGINT', () => {
    console.log('\n[gateway] shutting down…');
    try { if (subSock) subSock.end(); } catch { }
    server.close(() => process.exit(0));
});

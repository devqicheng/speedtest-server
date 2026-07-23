'use strict';

/**
 * speedtest business app.
 *
 * Endpoints:
 *   GET  /health           -> liveness probe (framework requires this)
 *   GET  /ping             -> latency probe: tiny JSON + server timestamp
 *   GET  /download?size=N  -> throughput (download): stream N bytes
 *   POST /upload           -> throughput (upload): receive body, report bytes/time
 *   GET  /stats            -> worker runtime metrics (memory/uptime)
 *   GET  /client-address   -> echo client address(es). IPv4-only => only v4; dual-stack => both.
 *
 * The server listens on "::" (dual-stack) so IPv4 and IPv6 can be tested
 * independently: client connects to 127.0.0.1 (IPv4) or ::1 (IPv6).
 * req.socket.remoteFamily reports which family was used.
 */
const express = require('express');
const path = require('path');
const app = express();
app.disable('x-powered-by');
// NOTE: no global body parser -> /upload reads the raw stream to measure throughput accurately.

// --- cors (demo: allow browser clients to call this benchmark service) -----
app.use((req, res, next) => {
  res.set('Access-Control-Allow-Origin', '*');
  res.set('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.set('Access-Control-Allow-Headers', 'Content-Type, X-Trace-Id, X-Tenant-Id, X-Client-Id');
  res.set('Access-Control-Max-Age', '600');
  if (req.method === 'OPTIONS') return res.status(204).end();
  next();
});
// --- static files (demo: serve a simple HTML client) -----------------------
app.use(express.static(path.join(__dirname, './public')));
// --- root file ---------------------------------------------------------
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, './public/index.html'));
});
// --- health ------------------------------------------------------------
app.get('/health', (req, res) => {
  res.json({ ok: true, pid: process.pid, worker: process.env.__WORKER_ID__ });
});

// --- latency -----------------------------------------------------------
app.get('/ping', (req, res) => {
  res.set('X-Worker', process.env.__WORKER_ID__ || '?');
  res.json({
    t: Date.now(),
    pid: process.pid,
    worker: process.env.__WORKER_ID__,
    family: req.socket.remoteFamily,
    ip: req.socket.remoteAddress,
  });
});

// --- client address detection -------------------------------------------
// Helper: normalize a candidate address to a standard format
function normalizeCandidate(candidate) {
  if (!candidate || typeof candidate.address !== 'string') return null;

  let address = candidate.address.trim();

  // Remove zone ID (e.g., %eth0 from fe80::1%eth0)
  address = address.replace(/%.*$/, '');

  // Validate IPv4
  const ipv4Match = address.match(/^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/);
  if (ipv4Match) {
    const octets = ipv4Match.slice(1).map(Number);
    if (octets.every(o => o >= 0 && o <= 255)) {
      return {
        address: address,
        family: 4,
        type: candidate.type || 'unknown'
      };
    }
  }

  // Validate IPv6 (simplified check - contains colon and not IPv4-mapped)
  if (address.includes(':') && !address.startsWith('::ffff:')) {
    return {
      address: address,
      family: 6,
      type: candidate.type || 'unknown'
    };
  }

  return null;
}

// Helper: classify addresses by family and return structured response
function classifyAddresses(candidates) {
  if (!Array.isArray(candidates)) {
    return {};
  }

  const result = {
    ipv4: [],
    ipv6: []
  };

  for (const candidate of candidates) {
    const normalized = normalizeCandidate(candidate);
    if (!normalized) continue;

    if (normalized.family === 4) {
      // Exclude loopback and link-local IPv4
      if (!normalized.address.startsWith('127.') &&
          !normalized.address.startsWith('169.254.') &&
          normalized.address !== '0.0.0.0') {
        result.ipv4.push(normalized);
      }
    } else if (normalized.family === 6) {
      // Exclude loopback and link-local IPv6
      if (!normalized.address.startsWith('::1') &&
          !normalized.address.startsWith('fe80:') &&
          normalized.address !== '::') {
        result.ipv6.push(normalized);
      }
    }
  }

  // Return only families that have addresses
  const finalResult = {};
  if (result.ipv4.length > 0) finalResult.ipv4 = result.ipv4;
  if (result.ipv6.length > 0) finalResult.ipv6 = result.ipv6;

  return finalResult;
}

app.get('/client-address', (req, res) => {
  // Get all network interfaces from the request socket
  const socket = req.socket;
  const candidates = [];

  // Add remote address (the address the client connected from)
  if (socket.remoteAddress) {
    candidates.push({
      address: socket.remoteAddress,
      type: 'remote'
    });
  }

  // Add local address (the address the server received the connection on)
  if (socket.localAddress) {
    candidates.push({
      address: socket.localAddress,
      type: 'local'
    });
  }

  // Try to get additional addresses from network interfaces if available
  try {
    const os = require('os');
    const interfaces = os.networkInterfaces();

    for (const [ifaceName, iface] of Object.entries(interfaces)) {
      if (!Array.isArray(iface)) continue;

      for (const addr of iface) {
        candidates.push({
          address: addr.address,
          type: 'interface',
          interface: ifaceName,
          internal: addr.internal
        });
      }
    }
  } catch (e) {
    // os module not available or error - continue with socket addresses only
  }

  const result = classifyAddresses(candidates);
  res.json(result);
});

// --- client address echo ----------------------------------------------
// Returns the client's address(es) the server can observe.
// Rule: IPv4-only client => return only IPv4; dual-stack client => return both.
//
// Candidate addresses are gathered from (in priority order):
//   1. explicit self-report via ?addr= (repeatable), e.g. ?addr=1.2.3.4&addr=2001:db8::1
//      (handy for dual-stack demos and for clients that know their own addresses)
//   2. the live socket (req.socket.remoteAddress / remoteFamily)
//   3. proxy headers: X-Forwarded-For, X-Real-IP, Forwarded
app.get('/client-address', (req, res) => {
  const candidates = [];

  const selfReported = req.query.addr;
  if (selfReported !== undefined) {
    candidates.push(...(Array.isArray(selfReported) ? selfReported : [selfReported]));
  } else {
    if (req.socket && req.socket.remoteAddress) candidates.push(req.socket.remoteAddress);
    const xff = req.headers['x-forwarded-for'];
    if (typeof xff === 'string') candidates.push(...xff.split(',').map((s) => s.trim()));
    const xrip = req.headers['x-real-ip'];
    if (typeof xrip === 'string') candidates.push(xrip.trim());
    const fwd = req.headers['forwarded'];
    if (typeof fwd === 'string') {
      for (const part of fwd.split(';')) {
        const m = /for=([^;,\s]+)/i.exec(part);
        if (m) candidates.push(m[1].trim());
      }
    }
  }

  const { ipv4, ipv6 } = classifyAddresses(candidates);

  // Apply the rule: only return what the client actually has.
  let payload;
  if (ipv4.length && !ipv6.length) {
    payload = { ipv4 };                       // IPv4-only => only v4
  } else if (ipv6.length && !ipv4.length) {
    payload = { ipv6 };                       // IPv6-only => only v6
  } else {
    payload = { ipv4, ipv6 };                 // dual-stack => all
  }
  res.json(payload);
});

// --- download throughput ----------------------------------------------
app.get('/download', (req, res) => {
  const size = parseBytes(req.query.size) || 10 * 1024 * 1024;   // default 10MB
  const chunkSize = 256 * 1024;                                  // 256KB chunks
  res.set('Content-Type', 'application/octet-stream');
  res.set('Content-Length', String(size));
  res.set('X-Worker', process.env.__WORKER_ID__ || '?');

  const chunk = Buffer.alloc(chunkSize, 0x41);                   // 'A'
  let sent = 0;
  const writeNext = () => {
    while (sent < size) {
      const remaining = size - sent;
      const buf = remaining < chunkSize ? chunk.subarray(0, remaining) : chunk;
      sent += buf.length;
      if (!res.write(buf)) { res.once('drain', writeNext); return; }   // apply backpressure
    }
    res.end();
  };
  writeNext();
});

// --- upload throughput ------------------------------------------------
app.post('/upload', (req, res) => {
  const start = Date.now();
  let bytes = 0;
  req.on('data', (c) => { bytes += c.length; });
  req.on('end', () => {
    const ms = (Date.now() - start) || 1;
    res.set('X-Worker', process.env.__WORKER_ID__ || '?');
    res.json({
      bytes,
      ms,
      throughputMbps: +(bytes * 8 / ms / 1000).toFixed(2),
      worker: process.env.__WORKER_ID__,
    });
  });
  req.on('error', () => { if (!res.headersSent) res.status(400).end(); });
});

// --- runtime metrics --------------------------------------------------
app.get('/stats', (req, res) => {
  const m = process.memoryUsage();
  res.json({
    pid: process.pid,
    worker: process.env.__WORKER_ID__,
    rss: m.rss,
    heapUsed: m.heapUsed,
    uptimeSec: +process.uptime().toFixed(1),
  });
});

function parseBytes(s) {
  if (!s) return 0;
  const n = parseInt(s, 10);
  if (!Number.isFinite(n) || n <= 0) return 0;
  return Math.min(n, 256 * 1024 * 1024);   // cap at 256MB
}

// Strip port / brackets / IPv4-mapped prefix so net.isIP() can classify cleanly.
function normalizeCandidate(raw) {
  if (!raw) return null;
  let s = String(raw).trim();
  if (!s) return null;
  if (s.startsWith('[')) {
    const m = /^\[(.+)\](?::\d+)?$/.exec(s);   // [2001:db8::1]:port
    return m ? m[1] : s.slice(1, -1);
  }
  if (s.includes(':') && s.split(':').length >= 3) return s;   // bare IPv6
  const m = /^(.+):\d+$/.exec(s);                              // IPv4:port
  return m ? m[1] : s;
}

// Classify a list of candidate strings into deduped IPv4 / IPv6 arrays.
function classifyAddresses(list) {
  const net = require('net');
  const ipv4 = [];
  const ipv6 = [];
  for (const raw of list) {
    let addr = normalizeCandidate(raw);
    if (!addr) continue;
    const mapped = /^::ffff:(\d{1,3}(?:\.\d{1,3}){3})$/i.exec(addr);   // ::ffff:1.2.3.4 => IPv4
    if (mapped) addr = mapped[1];
    const kind = net.isIP(addr);
    if (kind === 4 && !ipv4.includes(addr)) ipv4.push(addr);
    else if (kind === 6 && !ipv6.includes(addr)) ipv6.push(addr);
  }
  return { ipv4, ipv6 };
}

module.exports = app;

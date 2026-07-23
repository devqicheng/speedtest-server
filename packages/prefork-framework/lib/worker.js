'use strict';

/**
 * Worker = the "worker bee". It loads the business app and serves traffic.
 *
 *  - Loads opts.appPath (an Express-style request handler) WITHOUT calling listen.
 *  - Wraps every request in the framework's ALS context middleware (traceId etc.).
 *  - Runs lifecycle hooks: onWorkerStart / onWorkerStop / onRequestContext.
 *  - Counts requests; after maxRequests it asks the master to recycle it but
 *    KEEPS SERVING until the master has a replacement ready (zero-downtime).
 *  - Heartbeats the master; if the master disappears it enters orphan mode
 *    (stop accepting, drain in-flight, exit) and lets the supervisor/lock bring up a new master.
 *
 * Drain is driven by an in-flight request counter (not server.close() callback,
 * which can be delayed by cluster's shared handle) for prompt, reliable shutdown.
 */
const http = require('http');
const { MSG } = require('./ipc');
const logger = require('./logger');

function start(opts) {
  const workerId = parseInt(process.env.__WORKER_ID__ || '0', 10);
  logger.init({ serviceName: opts.serviceName, level: opts.logLevel, role: 'worker', workerId, log: opts.logger });
  const log = logger.getLogger({ component: 'worker' });

  let app;
  try {
    app = require(opts.appPath);
  } catch (e) {
    log.error({ err: e, appPath: opts.appPath }, 'failed to load business app');
    process.exit(1);
  }

  const ctxStore = {};                  // shared context for hooks (e.g. db pool)
  const contextMw = logger.contextMiddleware(opts.hooks && opts.hooks.onRequestContext);

  let requestCount = 0;
  let inFlight = 0;
  let shuttingDown = false;
  let recycleRequested = false;

  // jitter on maxRequests so workers don't all recycle at the same instant
  const effectiveMax = opts.maxRequests > 0
    ? Math.max(1, Math.round(opts.maxRequests * (0.85 + Math.random() * 0.3)))
    : 0;

  const server = http.createServer((req, res) => {
    requestCount++;
    inFlight++;
    contextMw(req, res, () => dispatch(req, res));
    res.on('finish', () => {
      inFlight--;
      reportStats();
    });
  });

  function dispatch(req, res) {
    try {
      if (typeof app === 'function') app(req, res);
      else if (app && typeof app.handle === 'function') app.handle(req, res);
      else { res.statusCode = 500; res.end('app export is not a request handler'); }
    } catch (e) {
      if (req.logger) req.logger.error({ err: e }, 'unhandled dispatch error');
      if (!res.headersSent) { res.statusCode = 500; res.end('Internal Server Error'); }
    }
  }

  function reportStats() {
    if (effectiveMax > 0 && requestCount >= effectiveMax && !recycleRequested) {
      // Ask the master to recycle us, but KEEP SERVING until the master has a
      // replacement ready and sends SHUTDOWN / disconnects us (zero-downtime).
      recycleRequested = true;
      log.info({ requests: requestCount, max: effectiveMax }, 'max-requests reached, requesting recycle');
      process.send && process.send({ type: MSG.RECYCLE });
    } else if (requestCount % 50 === 0) {
      process.send && process.send({ type: MSG.STATS, requests: requestCount, mem: process.memoryUsage().rss });
    }
  }

  // --- heartbeat + master liveness ------------------------------------
  let lastMasterBeat = Date.now();
  const beat = setInterval(() => {
    if (shuttingDown) return;
    process.send && process.send({ type: MSG.HEARTBEAT, requests: requestCount, mem: process.memoryUsage().rss });
    if (Date.now() - lastMasterBeat > opts.heartbeatTimeoutMs) gracefulShutdown('orphan');
  }, opts.heartbeatIntervalMs);
  beat.unref && beat.unref();

  process.on('message', (msg) => {
    if (!msg || !msg.type) return;
    if (msg.type === MSG.HEARTBEAT) lastMasterBeat = Date.now();
    else if (msg.type === MSG.SHUTDOWN) gracefulShutdown('shutdown');
  });
  // cluster disconnects the IPC channel when the master removes us from the
  // scheduling pool; treat it as a drain trigger too (robust if SHUTDOWN missed).
  process.on('disconnect', () => gracefulShutdown('disconnect'));

  async function gracefulShutdown(reason) {
    if (shuttingDown) return;
    shuttingDown = true;
    clearInterval(beat);
    if (reason === 'orphan') {
      log.error({ staleMs: Date.now() - lastMasterBeat }, 'master heartbeat lost -> orphan mode (drain & exit)');
    } else {
      log.info({ reason, requests: requestCount, inFlight }, 'worker graceful shutdown (draining)');
    }
    try { server.close(); } catch (e) {}        // stop accepting new connections
    try { await (opts.hooks && opts.hooks.onWorkerStop && opts.hooks.onWorkerStop(ctxStore)); }
    catch (e) { log.error({ err: e }, 'onWorkerStop hook error'); }
    await waitForDrain(opts.heartbeatTimeoutMs); // wait for in-flight to finish
    log.info({ inFlight }, 'worker exiting');
    process.exit(0);
  }

  function waitForDrain(timeoutMs) {
    return new Promise((resolve) => {
      if (inFlight <= 0) return resolve();
      const iv = setInterval(() => { if (inFlight <= 0) { clearInterval(iv); resolve(); } }, 25);
      setTimeout(() => { clearInterval(iv); resolve(); }, timeoutMs).unref();
    });
  }

  // --- boot -----------------------------------------------------------
  server.on('error', (e) => { log.error({ err: e }, 'server error'); process.exit(1); });
  server.listen(opts.port, opts.host, async () => {
    const addr = server.address();
    log.info({ address: addr && addr.address, port: addr && addr.port }, 'worker listening');
    try { await (opts.hooks && opts.hooks.onWorkerStart && opts.hooks.onWorkerStart(ctxStore)); }
    catch (e) { log.error({ err: e }, 'onWorkerStart hook error'); }
    process.send && process.send({ type: MSG.READY });
  });

  process.on('SIGTERM', () => gracefulShutdown('signal'));
  process.on('SIGINT', () => gracefulShutdown('signal'));
}

module.exports = { start };

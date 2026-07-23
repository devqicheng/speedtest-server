'use strict';

/**
 * Structured logging = the framework's "nervous system".
 *
 * L1 pipe:   pino writes JSON to stdout (default, cloud-native) OR to per-process
 *            log files under a configurable directory (LOG_DIR / startService logger.dir),
 *            with daily rotation and optional stdout tee.
 * L2 context: AsyncLocalStorage carries traceId/requestId/tenantId across async
 *             boundaries so business logs inherit framework context implicitly.
 * L3 API:     getBusinessLogger() / req.logger / logger.child() — stable business contract.
 *
 * Config precedence: startService({ logger }) overrides LOG_* env (global defaults).
 * Framework auto-emits lifecycle + request lifecycle logs; business emits event logs.
 */
const pino = require('pino');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { AsyncLocalStorage } = require('async_hooks');

const als = new AsyncLocalStorage();

let rootLogger = pino({ level: process.env.LOG_LEVEL || 'info' });
let destStreams = [];          // SonicBoom streams, flushed synchronously on exit
let logConfig = null;          // resolved config (introspection / tests)

/**
 * Resolve the log config. Business overrides (`log`, passed via startService)
 * win over the LOG_* env vars, which act as global defaults.
 *
 * Env vars (global behavior):
 *   LOG_LEVEL    pino level (default 'info')
 *   LOG_DIR      directory for log files; empty => stdout only (cloud-native)
 *   LOG_FILE     base filename (default ${service}-${role}[-${workerId}])
 *   LOG_ROTATE   'daily' | 'off'  (default 'daily' when LOG_DIR is set)
 *   LOG_CONSOLE  '1' to also echo to stdout when LOG_DIR is set (default off)
 *   LOG_REDACT   comma-separated field paths to redact (default req.headers.authorization)
 */
function buildLogConfig({ serviceName, role, workerId, level, log = {} }) {
  const env = process.env;
  const dir = log.dir != null ? log.dir : (env.LOG_DIR || '');
  const hasDir = !!dir;
  const rotate = String(log.rotate != null ? log.rotate : (env.LOG_ROTATE || (hasDir ? 'daily' : 'off'))).toLowerCase();
  const echoConsole = log.console != null ? log.console : (hasDir ? bool(env.LOG_CONSOLE, false) : true);
  const redact = log.redact != null
    ? log.redact
    : (env.LOG_REDACT ? String(env.LOG_REDACT).split(',').map((s) => s.trim()).filter(Boolean) : ['req.headers.authorization']);
  const lvl = log.level != null ? log.level : (level || env.LOG_LEVEL || 'info');
  const baseName = log.file || env.LOG_FILE || defaultFileName(serviceName, role, workerId);
  const dateTag = rotate === 'daily' ? `-${todayUTC()}` : '';
  const filePath = hasDir ? path.join(dir, `${baseName}${dateTag}.log`) : '';
  return { level: lvl, dir, rotate, console: echoConsole, redact, filePath, serviceName, role, workerId };
}

function bool(v, d) {
  if (v == null || v === '') return d;
  return /^(1|true|yes|on)$/i.test(String(v));
}

function defaultFileName(serviceName, role, workerId) {
  return `${serviceName}-${role}${workerId != null ? `-${workerId}` : ''}`;
}

function todayUTC() {
  return new Date().toISOString().slice(0, 10);
}

function init({ serviceName, role, workerId, level, log } = {}) {
  const cfg = buildLogConfig({ serviceName, role, workerId, level, log });
  logConfig = cfg;

  const base = { service: serviceName, role };
  if (workerId !== undefined) base.workerId = workerId;
  const pinoOpts = {
    level: cfg.level,
    base: { ...base, pid: process.pid },
    timestamp: pino.stdTimeFunctions.isoTime,
    redact: cfg.redact && cfg.redact.length ? { paths: cfg.redact, censor: '[redacted]' } : undefined,
  };

  destStreams = [];

  if (!cfg.dir) {
    // stdout only (default, cloud-native)
    const stdout = pino.destination(1);
    rootLogger = pino(pinoOpts, stdout);
    destStreams = [stdout];
  } else {
    // per-process file => no cross-process write interleaving
    fs.mkdirSync(cfg.dir, { recursive: true });
    const fileStream = pino.destination({ dest: cfg.filePath, mkdir: true, sync: false });
    if (cfg.console) {
      const stdout = pino.destination(1);
      rootLogger = pino(pinoOpts, pino.multistream([
        { stream: fileStream, level: cfg.level },
        { stream: stdout, level: cfg.level },
      ]));
      destStreams = [fileStream, stdout];
    } else {
      rootLogger = pino(pinoOpts, fileStream);
      destStreams = [fileStream];
    }
  }

  // guarantee buffered logs reach the destination before an abrupt process.exit()
  process.on('exit', flushSync);
}

/** Flush all underlying destinations synchronously. */
function flushSync() {
  for (const s of destStreams) {
    try { if (typeof s.flushSync === 'function') s.flushSync(); } catch (_) { /* ignore */ }
  }
}

function getLogConfig() {
  return logConfig;
}

function getStore() {
  return als.getStore();
}

/**
 * Internal logger factory. Used by the framework itself (master/worker/middleware)
 * to obtain a child logger bound to the current ALS context.
 * NOT part of the public package API — business code must use getBusinessLogger().
 */
function getLogger(bindings = {}) {
  const ctx = als.getStore() || {};
  return rootLogger.child({ ...ctx, ...bindings });
}

/**
 * Business-facing logger. Always tags `module: 'business'` so framework-internal
 * logs (master/worker) stay distinguishable from business event logs, and the raw
 * logger factory stays hidden from business code.
 * Automatically merges ALS context (traceId / requestId / tenantId).
 */
function getBusinessLogger(bindings = {}) {
  return getLogger({ module: 'business', ...bindings });
}

/**
 * Express-style middleware: creates a per-request ALS context, attaches
 * req.logger, and logs request.start / request.end (with duration).
 * `getRequestContext` is the business `onRequestContext` hook (sync or async).
 */
function contextMiddleware(getRequestContext) {
  return (req, res, next) => {
    buildContext(req, getRequestContext)
      .then((ctx) => {
        als.run(ctx, () => {
          req.logger = getLogger();
          req.logger.debug({ method: req.method, url: req.url }, 'request.start');
          res.on('finish', () => {
            req.logger.info(
              { status: res.statusCode, durationMs: Date.now() - ctx.startTime },
              'request.end'
            );
          });
          next();
        });
      })
      .catch((err) => {
        // hook failed: still serve the request, log and continue
        als.run({ traceId: req.headers['x-trace-id'] || crypto.randomUUID(), startTime: Date.now() }, () => {
          getLogger().error({ err }, 'onRequestContext hook error');
          req.logger = getLogger();
          next();
        });
      });
  };
}

function buildContext(req, getRequestContext) {
  const ctx = {
    traceId: req.headers['x-trace-id'] || crypto.randomUUID(),
    requestId: crypto.randomUUID(),
    tenantId: req.headers['x-tenant-id'] || undefined,
    remoteFamily: req.socket && req.socket.remoteFamily,
    remoteAddress: req.socket && req.socket.remoteAddress,
    startTime: Date.now(),
  };
  if (typeof getRequestContext !== 'function') return Promise.resolve(ctx);
  try {
    return Promise.resolve(getRequestContext(req)).then((extra) => {
      if (extra && typeof extra === 'object') Object.assign(ctx, extra);
      return ctx;
    });
  } catch (e) {
    return Promise.resolve(ctx);
  }
}

module.exports = { init, getLogger, getBusinessLogger, getStore, contextMiddleware, flushSync, getLogConfig, als };

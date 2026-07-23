'use strict';

/**
 * Pre-fork framework entry point.
 *
 * One startService() call boots ONE master + N workers for a SINGLE business app.
 * To run multiple businesses, run multiple instances on different ports.
 *
 * Design contract:
 *  - Master only manages processes (watchdog / recycling / reload / handover / lock).
 *  - Worker only runs business logic (loads appPath, listens, runs hooks).
 *  - Business code is unaware of the framework internals.
 */

const cluster = require('cluster');
const os = require('os');
const path = require('path');
const master = require('./lib/master');
const worker = require('./lib/worker');
const logger = require('./lib/logger');

const DEFAULTS = {
  appPath: '',
  serviceName: 'service',
  port: 8000,
  host: '::',                       // dual-stack IPv4 + IPv6
  workers: 0,                       // 0 => os.cpus().length
  maxRequests: 1000,                // worker recycle threshold (0 = disable)
  masterTtlMs: 0,                   // master handover threshold (0 = disable)
  heartbeatIntervalMs: 5000,
  heartbeatTimeoutMs: 15000,
  logLevel: 'info',
  logger: {},                        // business-specific log config (overrides LOG_* env)
  lockPath: '',
  reloadTriggerPath: '',
  hooks: {},
};

function startService(options) {
  const opts = { ...DEFAULTS, ...(options || {}) };
  if (!opts.appPath) throw new Error('startService: appPath is required');
  if (!opts.serviceName) throw new Error('startService: serviceName is required');
  if (!opts.workers) opts.workers = os.cpus().length;
  if (!opts.lockPath) opts.lockPath = path.join(os.tmpdir(), `${opts.serviceName}.master.lock`);
  if (!opts.reloadTriggerPath) opts.reloadTriggerPath = path.join(process.cwd(), `${opts.serviceName}.reload`);

  if (cluster.isPrimary) {
    master.start(opts);
  } else {
    worker.start(opts);
  }
}

module.exports = {
  startService,
  // Business-facing logger. The raw getLogger() is intentionally NOT exported —
  // business code must go through getBusinessLogger() so logs are always tagged
  // `module: 'business'` and framework internals (master/worker) stay distinct.
  getBusinessLogger: logger.getBusinessLogger,
  getStore: logger.getStore,
};

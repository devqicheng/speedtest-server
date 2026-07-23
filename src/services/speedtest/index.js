'use strict';

/**
 * speedtest service entry point.
 * Wires the business app to the pre-fork framework and registers lifecycle hooks.
 */
require('dotenv').config();
const { startService } = require('prefork-framework');

startService({
  appPath: require.resolve('./app'),
  serviceName: 'speedtest',
  port: Number(process.env.PORT) || 8000,
  host: process.env.HOST || '::',                       // dual-stack IPv4+IPv6
  workers: Number(process.env.WORKERS) || 0,            // 0 => CPU count
  maxRequests: Number(process.env.MAX_REQUESTS) || 1000,
  masterTtlMs: Number(process.env.MASTER_TTL_MS) || 0,  // disabled for demo
  logLevel: process.env.LOG_LEVEL || 'info',
  // business-specific log config (overrides LOG_* env globals):
  //   write JSON logs to ./logs/speedtest, daily-rotated, per master/worker file,
  //   also tee to stdout, and redact sensitive headers.
  logger: {
    dir: './logs/speedtest',
    rotate: 'daily',
    console: false,
    redact: ['req.headers.authorization', 'req.headers.cookie'],
  },
  hooks: {
    onWorkerStart: async (ctx) => {
      // init shared resources (db pool, etc.) here if needed
      ctx.bootedAt = Date.now();
    },
    onWorkerStop: async (ctx) => {
      // release resources here if needed
    },
    onRequestContext: (req) => ({
      client: req.headers['x-client-id'] || undefined,
    }),
  },
});

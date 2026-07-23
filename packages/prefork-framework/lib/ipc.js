'use strict';

/**
 * IPC message types shared between master and worker.
 * Kept as plain strings so they survive the structured-clone IPC boundary.
 */
module.exports = {
  MSG: {
    READY: 'ready',         // worker -> master : worker booted & listening
    STATS: 'stats',         // worker -> master : request count + memory
    HEARTBEAT: 'heartbeat', // both ways        : liveness
    RECYCLE: 'recycle',     // worker -> master : hit max-requests, draining
    SHUTDOWN: 'shutdown',   // master -> worker : drain & exit (reload / shutdown)
  },
};

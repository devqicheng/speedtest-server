'use strict';

/**
 * Master = the "housekeeper". It never touches business logic.
 *
 * Responsibilities (mapped to the design doc):
 *  - Pre-fork N workers, all sharing one listen port.          (Pre-fork model)
 *  - Watchdog: auto-replace a crashed worker.                   (self-heal)
 *  - Max-request recycling: fork replacement, then drain old.   (anti memory-leak, zero-downtime)
 *  - Graceful reload: replace workers one-by-one, zero downtime (hot update)
 *  - Master handover: after TTL, drain -> spawn new master -> exit (recycle master)
 *  - Heartbeat: detect stuck workers (kill+restart) and let workers detect orphaning
 *  - Anti-split-brain: PID file lock refuses a second master
 *
 * Workers are keyed by pid (not logical id) so that during a fork-before-drain
 * swap the old and new worker can coexist briefly without losing the logical id.
 */
const cluster = require('cluster');
const fs = require('fs');
const { spawn } = require('child_process');
const { MSG } = require('./ipc');
const logger = require('./logger');
const { FileLock } = require('./lockfile');

function start(opts) {
  logger.init({ serviceName: opts.serviceName, level: opts.logLevel, role: 'master', log: opts.logger });
  const log = logger.getLogger({ component: 'master' });

  // --- anti-split-brain ------------------------------------------------
  const lock = new FileLock(opts.lockPath);
  if (!lock.acquire()) {
    log.error({ lockPath: opts.lockPath, holderPid: readPid(opts.lockPath) },
      'master lock held by another live process; refusing to start (anti-split-brain)');
    process.exit(1);
  }
  log.info({ lockPath: opts.lockPath }, 'master lock acquired');

  const workers = new Map();     // pid -> rec
  let shuttingDown = false;
  let handoverInProgress = false;
  let reloadInProgress = false;
  let pendingReload = new Set(); // logical ids still to reload
  const startTime = Date.now();

  function forkWorker(id) {
    const w = cluster.fork({ __WORKER_ID__: String(id) });
    const rec = {
      id, worker: w, pid: w.process.pid,
      requests: 0, lastHeartbeat: Date.now(),
      recycling: false, ready: false, plannedExit: false, onDrained: null,
    };
    workers.set(rec.pid, rec);
    w.on('message', (msg) => onWorkerMessage(rec, msg));
    w.on('exit', (code, signal) => onWorkerExit(rec, code, signal));
    log.info({ workerId: id, workerPid: rec.pid }, 'worker forked');
    return rec;
  }

  function onWorkerMessage(rec, msg) {
    if (!msg || !msg.type) return;
    switch (msg.type) {
      case MSG.READY:
        rec.ready = true;
        rec.lastHeartbeat = Date.now();
        log.info({ workerId: rec.id, workerPid: rec.pid }, 'worker ready');
        break;
      case MSG.STATS:
        rec.requests = msg.requests || rec.requests;
        rec.lastHeartbeat = Date.now();
        break;                       // recycle is driven by the worker's RECYCLE msg
      case MSG.HEARTBEAT:
        rec.requests = msg.requests || rec.requests;
        rec.lastHeartbeat = Date.now();
        break;
      case MSG.RECYCLE:
        recycle(rec);
        break;
    }
  }

  /**
   * Zero-downtime recycle: fork a replacement (same logical id), and only once
   * the replacement is READY do we SHUTDOWN the old worker. The old worker keeps
   * serving traffic until then. `onDrained` fires when the old worker has exited.
   */
  function recycle(rec, onDrained) {
    if (rec.recycling) { if (onDrained) onDrained(); return; }
    rec.recycling = true;
    rec.plannedExit = true;
    rec.onDrained = onDrained || null;
    log.info({ workerId: rec.id, workerPid: rec.pid, requests: rec.requests },
      'recycling worker: forking replacement');
    const newRec = forkWorker(rec.id);
    const onReady = (msg) => {
      if (msg && msg.type === MSG.READY) {
        newRec.worker.removeListener('message', onReady);
        log.info({ workerId: rec.id, oldPid: rec.pid, newPid: newRec.pid },
          'replacement ready, draining old worker');
        drainWorker(rec);
      }
    };
    newRec.worker.on('message', onReady);
  }

  function onWorkerExit(rec, code, signal) {
    workers.delete(rec.pid);
    if (shuttingDown) {
      log.info({ workerId: rec.id, workerPid: rec.pid, code, signal }, 'worker exited (shutdown)');
      if (workers.size === 0 && !handoverInProgress) finishShutdown();
      return;
    }
    if (rec.plannedExit) {
      log.info({ workerId: rec.id, workerPid: rec.pid, reason: 'recycled' }, 'worker exited (planned)');
      if (rec.onDrained) { const cb = rec.onDrained; rec.onDrained = null; cb(); }
      return;                        // replacement already up (or coming up)
    }
    // unplanned crash: only fork a replacement if no other live worker holds this id
    // (avoids over-forking if a crash happens during a recycle handoff)
    if (!hasLiveWorkerForId(rec.id)) {
      log.warn({ workerId: rec.id, workerPid: rec.pid, code, signal, reason: 'crashed' },
        'worker crashed, forking replacement');
      forkWorker(rec.id);
    } else {
      log.warn({ workerId: rec.id, workerPid: rec.pid, code, signal },
        'worker crashed but a live worker already holds this id; not forking');
    }
  }

  function hasLiveWorkerForId(id) {
    for (const r of workers.values()) if (r.id === id) return true;
    return false;
  }

  // --- watchdog: kill stuck workers ------------------------------------
  const watchdog = setInterval(() => {
    const now = Date.now();
    for (const rec of workers.values()) {
      if (now - rec.lastHeartbeat > opts.heartbeatTimeoutMs) {
        log.error({ workerId: rec.id, workerPid: rec.pid, staleMs: now - rec.lastHeartbeat },
          'worker heartbeat lost, force-killing');
        try { rec.worker.process.kill('SIGKILL'); } catch (e) { /* may already be dead */ }
      }
    }
  }, opts.heartbeatIntervalMs);
  watchdog.unref && watchdog.unref();

  // --- master -> worker heartbeat (lets workers detect orphaning) ------
  const beat = setInterval(() => {
    for (const rec of workers.values()) send(rec, { type: MSG.HEARTBEAT });
  }, opts.heartbeatIntervalMs);
  beat.unref && beat.unref();

  // --- graceful reload: replace workers one-by-one (reuses recycle) ----
  function gracefulReload() {
    if (reloadInProgress || shuttingDown) return;
    reloadInProgress = true;
    const ids = new Set();
    for (const rec of workers.values()) if (rec.ready && !rec.recycling) ids.add(rec.id);
    pendingReload = ids;
    log.info({ workerCount: ids.size }, 'graceful reload started');
    reloadStep();
  }
  function reloadStep() {
    if (pendingReload.size === 0) { reloadInProgress = false; log.info('graceful reload complete'); return; }
    const id = [...pendingReload][0];
    pendingReload.delete(id);
    const rec = [...workers.values()].find((r) => r.id === id && r.ready && !r.recycling);
    if (!rec) { reloadStep(); return; }
    log.info({ workerId: id, workerPid: rec.pid }, 'reload: replacing worker');
    recycle(rec, () => reloadStep());   // advance once the old worker has drained
  }

  // --- graceful shutdown (SIGTERM / SIGINT) ----------------------------
  function gracefulShutdown() {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info({ workerCount: workers.size }, 'master shutting down');
    stopTimers();
    for (const rec of workers.values()) {
      rec.plannedExit = true;
      drainWorker(rec);
    }
    setTimeout(() => {
      for (const rec of workers.values()) { try { rec.worker.process.kill('SIGKILL'); } catch (e) {} }
      finishShutdown();
    }, 10000).unref();
  }
  function finishShutdown() {
    if (workers.size === 0) {
      lock.release();
      log.info('master exited');
      process.exit(0);
    }
  }

  // --- master handover (TTL reached) -----------------------------------
  // Drains all workers, then spawns a detached new master and exits.
  // The new master re-acquires the lock and rebinds the port. Brief downtime
  // (~1-2s) is expected; zero-downtime would require SO_REUSEPORT / fd passing.
  function handover() {
    if (shuttingDown) return;
    shuttingDown = true;
    handoverInProgress = true;
    log.info({ uptimeMs: Date.now() - startTime, rss: process.memoryUsage().rss },
      'master TTL reached, initiating handover');
    stopTimers();
    for (const rec of workers.values()) {
      rec.plannedExit = true;
      drainWorker(rec);
    }
    const wait = setInterval(() => {
      if (workers.size === 0) {
        clearInterval(wait);
        const child = spawn(process.argv[0], process.argv.slice(1), {
          detached: true, stdio: 'inherit', env: { ...process.env },
        });
        child.unref();
        log.info({ childPid: child.pid }, 'new master spawned; releasing lock and exiting');
        lock.release();
        process.exit(0);
      }
    }, 500);
    wait.unref && wait.unref();
    setTimeout(() => {
      for (const rec of workers.values()) { try { rec.worker.process.kill('SIGKILL'); } catch (e) {} }
    }, 10000).unref();
  }

  function stopTimers() {
    clearInterval(watchdog); clearInterval(beat); clearInterval(ttlCheck); stopReloadWatch();
  }

  // --- master TTL check ------------------------------------------------
  const ttlCheck = setInterval(() => {
    if (opts.masterTtlMs <= 0 || shuttingDown) return;
    if (Date.now() - startTime >= opts.masterTtlMs) handover();
  }, 60000);
  ttlCheck.unref && ttlCheck.unref();

  // --- reload trigger (cross-platform: poll a trigger file) + SIGHUP ---
  let reloadWatcher = null;
  function startReloadWatch() {
    if (!opts.reloadTriggerPath) return;
    try { if (!fs.existsSync(opts.reloadTriggerPath)) fs.writeFileSync(opts.reloadTriggerPath, ''); } catch (e) {}
    let lastMtime = mtimeOf(opts.reloadTriggerPath);
    reloadWatcher = setInterval(() => {
      const m = mtimeOf(opts.reloadTriggerPath);
      if (m && m !== lastMtime) { lastMtime = m; gracefulReload(); }
    }, 1000);
    reloadWatcher.unref && reloadWatcher.unref();
  }
  function stopReloadWatch() { if (reloadWatcher) { clearInterval(reloadWatcher); reloadWatcher = null; } }
  startReloadWatch();
  if (process.platform !== 'win32') {
    process.on('SIGHUP', () => { log.info('SIGHUP received'); gracefulReload(); });
  }

  process.on('SIGTERM', gracefulShutdown);
  process.on('SIGINT', gracefulShutdown);

  // --- boot ------------------------------------------------------------
  for (let i = 0; i < opts.workers; i++) forkWorker(i);
  log.info({ workers: opts.workers, port: opts.port, host: opts.host }, 'master booted');

  function send(rec, msg) {
    try { rec.worker.send(msg); } catch (e) { /* worker may be gone */ }
  }
  // Ask the worker to drain gracefully. The worker's SHUTDOWN handler stops
  // accepting new connections (server.close), runs onWorkerStop, waits for
  // in-flight requests to finish, then exits. We avoid worker.disconnect()
  // here because on Windows it disrupts the shared listen handle; server.close()
  // in the worker is sufficient and does not reset handshaking connections.
  function drainWorker(rec) {
    send(rec, { type: MSG.SHUTDOWN });
  }
}

function readPid(p) { try { return parseInt(fs.readFileSync(p, 'utf8'), 10); } catch (e) { return null; } }
function mtimeOf(p) { try { return fs.statSync(p).mtimeMs; } catch (e) { return 0; } }

module.exports = { start };

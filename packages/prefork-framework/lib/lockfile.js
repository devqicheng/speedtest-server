'use strict';

const fs = require('fs');

function isAlive(pid) {
  if (!pid || pid <= 0) return false;
  try { process.kill(pid, 0); return true; } catch (e) { return false; }
}

/**
 * Cross-platform single-instance lock for the master (anti-split-brain).
 *
 * On Linux the ideal primitive is flock() which the kernel auto-releases when
 * the holder dies. Node has no portable flock binding, so we use a PID file:
 * if the file exists but its PID is no longer alive, the lock is stale and we
 * reclaim it. This is safe on a single machine and works on Windows too.
 *
 * Known limitation: a tiny TOCTOU window exists when two masters start exactly
 * simultaneously. For the intended single-machine + supervisor deployment this
 * is acceptable; the supervisor's `killasgroup` is the ultimate backstop.
 */
class FileLock {
  constructor(lockPath) {
    this.path = lockPath;
    this.held = false;
  }

  acquire() {
    try {
      fs.writeFileSync(this.path, String(process.pid), { flag: 'wx' });
      this.held = true;
      return true;
    } catch (e) {
      if (e.code !== 'EEXIST') throw e;
      const pid = readPid(this.path);
      if (isAlive(pid)) return false;                 // genuinely held
      fs.writeFileSync(this.path, String(process.pid)); // reclaim stale lock
      this.held = true;
      return true;
    }
  }

  release() {
    if (!this.held) return;
    try {
      if (readPid(this.path) === process.pid) fs.unlinkSync(this.path);
    } catch (e) { /* best effort */ }
    this.held = false;
  }
}

function readPid(p) {
  try { return parseInt(fs.readFileSync(p, 'utf8'), 10); } catch (e) { return null; }
}

module.exports = { FileLock, isAlive };

const fs = require('fs');
const path = require('path');
const lockfile = require('proper-lockfile');

/**
 * Gets the store file path.
 * Can be overridden via QUEUECTL_DB_PATH environment variable for testing.
 * @returns {string}
 */
function getStorePath() {
  if (process.env.QUEUECTL_DB_PATH) {
    return process.env.QUEUECTL_DB_PATH;
  }
  return path.join(process.cwd(), '.queuectl', 'store.json');
}

/**
 * Initializes the JSON store file with default structure if it does not exist.
 * @param {string} [overridePath] 
 * @returns {string} Path to store file.
 */
function ensureStoreExists(overridePath) {
  const storePath = overridePath || getStorePath();
  const dir = path.dirname(storePath);

  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }

  if (!fs.existsSync(storePath)) {
    const initialData = {
      jobs: [],
      config: {
        'max-retries': '3',
        'backoff-base': '2'
      },
      workers: []
    };
    fs.writeFileSync(storePath, JSON.stringify(initialData, null, 2), 'utf8');
  }

  return storePath;
}

/**
 * Reads data from the store file.
 * @param {string} storePath 
 * @returns {{ jobs: Array<object>, config: Record<string, string>, workers: Array<object> }}
 */
function readStore(storePath = getStorePath()) {
  ensureStoreExists(storePath);
  try {
    const content = fs.readFileSync(storePath, 'utf8');
    const parsed = JSON.parse(content);
    if (!parsed.workers) parsed.workers = [];
    return parsed;
  } catch (err) {
    // Return safe fallback if file read fails mid-write
    return { jobs: [], config: { 'max-retries': '3', 'backoff-base': '2' }, workers: [] };
  }
}

/**
 * Writes data to the store file safely.
 * @param {object} data 
 * @param {string} storePath 
 */
function writeStore(data, storePath = getStorePath()) {
  ensureStoreExists(storePath);
  const tempPath = `${storePath}.tmp.${Date.now()}.${Math.random().toString(36).substring(2, 8)}`;
  fs.writeFileSync(tempPath, JSON.stringify(data, null, 2), 'utf8');
  fs.renameSync(tempPath, storePath);
}

/**
 * Executes a function under an exclusive cross-process file lock.
 * ATOMICITY GUARANTEE:
 * proper-lockfile uses fs.mkdirSync(lockDir) under the hood.
 * The OS kernel guarantees mkdir is an atomic call across all running processes.
 * 
 * @template T
 * @param {function(data: {jobs: Array<object>, config: Record<string, string>}, save: function(updatedData: object): void): T} fn 
 * @param {string} [overridePath] 
 * @returns {T}
 */
function withLock(fn, overridePath) {
  const storePath = ensureStoreExists(overridePath);
  let release;

  // Custom synchronous lock acquire retry loop
  const maxAttempts = 30;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      release = lockfile.lockSync(storePath, { stale: 10000 });
      break; // Successfully acquired lock
    } catch (err) {
      if (attempt === maxAttempts) {
        throw new Error(`Failed to acquire lock on store file after ${maxAttempts} attempts: ${err.message}`);
      }
      // Brief synchronous wait before retry
      const waitTill = Date.now() + 20;
      while (Date.now() < waitTill) {}
    }
  }

  try {
    const data = readStore(storePath);
    const save = (updatedData) => {
      writeStore(updatedData, storePath);
    };

    const result = fn(data, save);
    return result;
  } finally {
    if (release) {
      try {
        release();
      } catch (err) {
        // Ignore lock release errors if lock was already freed or stale
      }
    }
  }
}

module.exports = {
  getStorePath,
  ensureStoreExists,
  readStore,
  writeStore,
  withLock,
};

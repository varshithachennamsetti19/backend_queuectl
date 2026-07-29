const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { getStorePath, ensureStoreExists, readStore, writeStore, withLock } = require('../src/db');

const TEST_STORE_PATH = path.join(process.cwd(), '.queuectl', 'test_store_db.json');

function cleanup() {
  if (fs.existsSync(TEST_STORE_PATH)) {
    try { fs.unlinkSync(TEST_STORE_PATH); } catch (e) {}
  }
}

test('db.js - initializes store file with default structure', () => {
  cleanup();
  ensureStoreExists(TEST_STORE_PATH);
  
  assert.strictEqual(fs.existsSync(TEST_STORE_PATH), true);
  const data = readStore(TEST_STORE_PATH);
  assert.deepStrictEqual(data.jobs, []);
  assert.strictEqual(data.config['max-retries'], '3');
  assert.strictEqual(data.config['backoff-base'], '2');
  cleanup();
});

test('db.js - withLock executes reads and writes under cross-process lock', () => {
  cleanup();
  ensureStoreExists(TEST_STORE_PATH);

  withLock((store, save) => {
    store.jobs.push({ id: 'test-job-1', command: 'echo 1' });
    save(store);
  }, TEST_STORE_PATH);

  const updated = readStore(TEST_STORE_PATH);
  assert.strictEqual(updated.jobs.length, 1);
  assert.strictEqual(updated.jobs[0].id, 'test-job-1');
  cleanup();
});

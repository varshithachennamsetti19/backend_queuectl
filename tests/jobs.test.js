const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { enqueueJob, getJobById, listJobs, getJobStatusSummary, listDlq, retryDlqJob } = require('../src/jobs');
const { setConfig } = require('../src/config');
const { withLock } = require('../src/db');

const TEST_STORE_PATH = path.join(process.cwd(), '.queuectl', 'test_store_jobs.json');

function cleanup() {
  if (fs.existsSync(TEST_STORE_PATH)) {
    try { fs.unlinkSync(TEST_STORE_PATH); } catch (e) {}
  }
}

test('jobs.js - enqueueJob creates job with correct schema and defaults', () => {
  cleanup();

  const job = enqueueJob('{"id":"custom-1","command":"echo hello"}', TEST_STORE_PATH);
  assert.strictEqual(job.id, 'custom-1');
  assert.strictEqual(job.command, 'echo hello');
  assert.strictEqual(job.state, 'pending');
  assert.strictEqual(job.attempts, 0);
  assert.strictEqual(job.max_retries, 3);
  assert.ok(job.created_at);
  assert.ok(job.updated_at);

  const autoJob = enqueueJob('{"command":"echo auto"}', TEST_STORE_PATH);
  assert.ok(autoJob.id);
  assert.notStrictEqual(autoJob.id, 'custom-1');
  cleanup();
});

test('jobs.js - listJobs filters by state and orders by created_at', () => {
  cleanup();

  enqueueJob('{"id":"j1","command":"echo 1"}', TEST_STORE_PATH);
  enqueueJob('{"id":"j2","command":"echo 2"}', TEST_STORE_PATH);

  const pending = listJobs('pending', TEST_STORE_PATH);
  assert.strictEqual(pending.length, 2);
  assert.strictEqual(pending[0].id, 'j1');
  assert.strictEqual(pending[1].id, 'j2');

  const completed = listJobs('completed', TEST_STORE_PATH);
  assert.strictEqual(completed.length, 0);
  cleanup();
});

test('jobs.js - getJobStatusSummary groups counts by state', () => {
  cleanup();

  enqueueJob('{"id":"j1","command":"echo 1"}', TEST_STORE_PATH);
  enqueueJob('{"id":"j2","command":"echo 2"}', TEST_STORE_PATH);

  const summary = getJobStatusSummary(TEST_STORE_PATH);
  assert.strictEqual(summary.pending, 2);
  assert.strictEqual(summary.completed, 0);
  cleanup();
});

test('jobs.js - retryDlqJob resets dead job to pending and attempts to 0', () => {
  cleanup();

  enqueueJob('{"id":"dead-job","command":"fail"}', TEST_STORE_PATH);

  // Manually move job to 'dead' state and set attempts to 3
  withLock((store, save) => {
    const j = store.jobs.find(x => x.id === 'dead-job');
    j.state = 'dead';
    j.attempts = 3;
    save(store);
  }, TEST_STORE_PATH);

  const deadJobs = listDlq(TEST_STORE_PATH);
  assert.strictEqual(deadJobs.length, 1);
  assert.strictEqual(deadJobs[0].id, 'dead-job');

  const retried = retryDlqJob('dead-job', TEST_STORE_PATH);
  assert.strictEqual(retried.state, 'pending');
  assert.strictEqual(retried.attempts, 0);

  const afterRetryDead = listDlq(TEST_STORE_PATH);
  assert.strictEqual(afterRetryDead.length, 0);
  cleanup();
});

test('config.js - config set max-retries snapshots onto new jobs while existing jobs keep initial snapshot', () => {
  cleanup();

  setConfig('max-retries', '3', TEST_STORE_PATH);
  const job1 = enqueueJob('{"id":"job-before-config","command":"echo 1"}', TEST_STORE_PATH);
  assert.strictEqual(job1.max_retries, 3);

  // Update global config max-retries to 5
  setConfig('max-retries', '5', TEST_STORE_PATH);

  const job2 = enqueueJob('{"id":"job-after-config","command":"echo 2"}', TEST_STORE_PATH);
  assert.strictEqual(job2.max_retries, 5);

  // Existing job remains unaffected with initial snapshot (3)
  const reFetchedJob1 = getJobById('job-before-config', TEST_STORE_PATH);
  assert.strictEqual(reFetchedJob1.max_retries, 3);

  cleanup();
});

const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { claimNextJob, executeJob, recoverStaleJobs } = require('../src/worker');
const { enqueueJob, getJobById } = require('../src/jobs');
const { setConfig } = require('../src/config');
const { withLock } = require('../src/db');

const TEST_STORE_PATH = path.join(process.cwd(), '.queuectl', 'test_store_worker.json');

function cleanup() {
  if (fs.existsSync(TEST_STORE_PATH)) {
    try { fs.unlinkSync(TEST_STORE_PATH); } catch (e) {}
  }
}

test('worker.js - claimNextJob atomically claims job and increments attempts', () => {
  cleanup();

  enqueueJob('{"id":"claim-1","command":"echo 1"}', TEST_STORE_PATH);
  
  const claimed = claimNextJob('worker-A', TEST_STORE_PATH);
  assert.ok(claimed);
  assert.strictEqual(claimed.id, 'claim-1');
  assert.strictEqual(claimed.state, 'processing');
  assert.strictEqual(claimed.attempts, 1);

  // Second claim should return null as queue is now empty
  const secondClaim = claimNextJob('worker-B', TEST_STORE_PATH);
  assert.strictEqual(secondClaim, null);

  cleanup();
});

test('worker.js - executeJob successful command marks job completed', (t, done) => {
  cleanup();

  enqueueJob('{"id":"exec-success","command":"echo ok"}', TEST_STORE_PATH);
  const claimed = claimNextJob('worker-1', TEST_STORE_PATH);

  executeJob(claimed, 'worker-1', TEST_STORE_PATH, (err, result) => {
    assert.strictEqual(err, null);
    assert.strictEqual(result.status, 'completed');

    const job = getJobById('exec-success', TEST_STORE_PATH);
    assert.strictEqual(job.state, 'completed');
    cleanup();
    done();
  });
});

test('worker.js - executeJob failing command applies exponential backoff', (t, done) => {
  cleanup();

  setConfig('backoff-base', '2', TEST_STORE_PATH);
  enqueueJob('{"id":"exec-fail","command":"node -e \\"process.exit(1)\\"","max_retries":3}', TEST_STORE_PATH);
  
  const claimed = claimNextJob('worker-1', TEST_STORE_PATH);
  assert.strictEqual(claimed.attempts, 1);

  executeJob(claimed, 'worker-1', TEST_STORE_PATH, (err, result) => {
    assert.ok(err);
    assert.strictEqual(result.status, 'failed');
    assert.ok(result.nextRunAt);

    const job = getJobById('exec-fail', TEST_STORE_PATH);
    assert.strictEqual(job.state, 'failed');
    assert.strictEqual(job.attempts, 1);
    cleanup();
    done();
  });
});

test('worker.js - executeJob exceeding max_retries moves job to dead state (DLQ)', (t, done) => {
  cleanup();

  enqueueJob('{"id":"exec-dlq","command":"node -e \\"process.exit(1)\\"","max_retries":1}', TEST_STORE_PATH);
  const claimed = claimNextJob('worker-1', TEST_STORE_PATH);
  assert.strictEqual(claimed.attempts, 1);

  executeJob(claimed, 'worker-1', TEST_STORE_PATH, (err, result) => {
    assert.ok(err);
    assert.strictEqual(result.status, 'dead');

    const job = getJobById('exec-dlq', TEST_STORE_PATH);
    assert.strictEqual(job.state, 'dead');
    cleanup();
    done();
  });
});

test('worker.js - recoverStaleJobs resets stuck processing jobs with old heartbeats to pending', () => {
  cleanup();

  enqueueJob('{"id":"stuck-job","command":"sleep 100"}', TEST_STORE_PATH);
  claimNextJob('worker-crashed', TEST_STORE_PATH);

  // Artificially age the heartbeat timestamp to 40 seconds ago
  withLock((store, save) => {
    const j = store.jobs.find(x => x.id === 'stuck-job');
    j.heartbeated_at = new Date(Date.now() - 40000).toISOString();
    save(store);
  }, TEST_STORE_PATH);

  recoverStaleJobs(TEST_STORE_PATH);

  const recovered = getJobById('stuck-job', TEST_STORE_PATH);
  assert.strictEqual(recovered.state, 'pending');

  cleanup();
});

test('worker.js - getWorkersDashboard returns active worker metrics and telemetry', () => {
  cleanup();

  const { getWorkersDashboard, claimNextJob, registerWorker, executeJob } = require('../src/worker');
  registerWorker('worker-dash-1', 1234, TEST_STORE_PATH);
  enqueueJob('{"id":"dash-job-1","command":"echo 1"}', TEST_STORE_PATH);
  const claimed = claimNextJob('worker-dash-1', TEST_STORE_PATH);

  executeJob(claimed, 'worker-dash-1', TEST_STORE_PATH, (err, res) => {
    assert.strictEqual(res.status, 'completed');
    const dashboard = getWorkersDashboard(TEST_STORE_PATH);
    assert.strictEqual(dashboard.length, 1);
    assert.strictEqual(dashboard[0]['Worker ID'], 'worker-dash-1');
    assert.strictEqual(dashboard[0]['Status'], 'IDLE');
    assert.strictEqual(dashboard[0]['Jobs Completed'], 1);
    cleanup();
  });
});

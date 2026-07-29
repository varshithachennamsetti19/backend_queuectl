const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const { 
  enqueueJob, 
  getJobById, 
  listJobs, 
  retryDlqJob, 
  editDlqJob, 
  cancelJob, 
  pauseJob, 
  resumeJob, 
  getJobHistory, 
  getJobTimeline, 
  getQueueMetrics 
} = require('../src/jobs');
const { 
  claimNextJob, 
  executeJob, 
  scaleWorkers, 
  getWorkerMetrics, 
  getWorkerHealth, 
  registerWorker 
} = require('../src/worker');

const TEST_STORE_PATH = path.join(process.cwd(), '.queuectl', 'test_store_features.json');

function cleanup() {
  if (fs.existsSync(TEST_STORE_PATH)) {
    try { fs.unlinkSync(TEST_STORE_PATH); } catch (e) {}
  }
  const lockDir = `${TEST_STORE_PATH}.lock`;
  if (fs.existsSync(lockDir)) {
    try { fs.rmdirSync(lockDir, { recursive: true }); } catch (e) {}
  }
}

test('Feature 11 - Priority Queue execution order (Critical > Normal > Low)', () => {
  cleanup();

  enqueueJob('{"id":"job-low","command":"echo low","priority":"low"}', TEST_STORE_PATH);
  enqueueJob('{"id":"job-crit","command":"echo crit","priority":"critical"}', TEST_STORE_PATH);
  enqueueJob('{"id":"job-norm","command":"echo norm","priority":"normal"}', TEST_STORE_PATH);

  const claimed1 = claimNextJob('worker-prio', TEST_STORE_PATH);
  assert.strictEqual(claimed1.id, 'job-crit');

  const claimed2 = claimNextJob('worker-prio', TEST_STORE_PATH);
  assert.strictEqual(claimed2.id, 'job-norm');

  const claimed3 = claimNextJob('worker-prio', TEST_STORE_PATH);
  assert.strictEqual(claimed3.id, 'job-low');

  cleanup();
});

test('Feature 4 - Live manual worker scaling updates target_workers config', () => {
  cleanup();

  const t1 = scaleWorkers('4', TEST_STORE_PATH);
  assert.strictEqual(t1, 4);

  const t2 = scaleWorkers('+2', TEST_STORE_PATH);
  assert.strictEqual(t2, 6);

  const t3 = scaleWorkers('-1', TEST_STORE_PATH);
  assert.strictEqual(t3, 5);

  cleanup();
});

test('Feature 8 - DLQ Edit allows updating command, priority, and retries on dead job', () => {
  cleanup();

  enqueueJob('{"id":"dead-1","command":"fail","max_retries":1}', TEST_STORE_PATH);
  const claimed = claimNextJob('w1', TEST_STORE_PATH);

  executeJob(claimed, 'w1', TEST_STORE_PATH, (err, res) => {
    assert.strictEqual(res.status, 'dead');

    const edited = editDlqJob('dead-1', { command: 'echo fixed', priority: 'high', retries: 3 }, TEST_STORE_PATH);
    assert.strictEqual(edited.command, 'echo fixed');
    assert.strictEqual(edited.priority_name, 'high');
    assert.strictEqual(edited.max_retries, 3);

    const retried = retryDlqJob('dead-1', TEST_STORE_PATH);
    assert.strictEqual(retried.state, 'pending');
    assert.strictEqual(retried.attempts, 0);

    cleanup();
  });
});

test('Feature 9 & 10 - Execution history and visual timeline tracking', () => {
  cleanup();

  const j = enqueueJob('{"id":"hist-job","command":"echo history"}', TEST_STORE_PATH);
  const history = getJobHistory('hist-job', TEST_STORE_PATH);
  assert.ok(history.length >= 1);
  assert.strictEqual(history[0].event, 'Created');

  const timeline = getJobTimeline('hist-job', TEST_STORE_PATH);
  assert.ok(timeline.length >= 1);
  assert.strictEqual(timeline[0].Step, 1);
  assert.strictEqual(timeline[0].Event, 'Created');

  cleanup();
});

test('Feature 12 & 13 - Job Cancellation, Pause, and Resume state transitions', () => {
  cleanup();

  enqueueJob('{"id":"pause-job","command":"echo pause"}', TEST_STORE_PATH);
  
  const paused = pauseJob('pause-job', TEST_STORE_PATH);
  assert.strictEqual(paused.state, 'paused');

  // Paused job cannot be claimed by worker
  const claimed = claimNextJob('w1', TEST_STORE_PATH);
  assert.strictEqual(claimed, null);

  const resumed = resumeJob('pause-job', TEST_STORE_PATH);
  assert.strictEqual(resumed.state, 'pending');

  const cancelled = cancelJob('pause-job', TEST_STORE_PATH);
  assert.strictEqual(cancelled.state, 'cancelled');

  cleanup();
});

test('Feature 5, 6 & 14 - Worker metrics, queue metrics, and worker health', () => {
  cleanup();

  registerWorker('w-health-1', 9999, TEST_STORE_PATH);
  enqueueJob('{"id":"metrics-job","command":"echo metrics"}', TEST_STORE_PATH);
  claimNextJob('w-health-1', TEST_STORE_PATH);

  const qMetrics = getQueueMetrics(TEST_STORE_PATH);
  assert.strictEqual(qMetrics['Pending Jobs'], 0);
  assert.strictEqual(qMetrics['Processing Jobs'], 1);

  const wMetrics = getWorkerMetrics(TEST_STORE_PATH);
  assert.strictEqual(wMetrics.length, 1);
  assert.strictEqual(wMetrics[0]['Worker ID'], 'w-health-1');

  const health = getWorkerHealth(TEST_STORE_PATH);
  assert.strictEqual(health.busy_workers, 1);
  assert.strictEqual(health.total_workers, 1);

  cleanup();
});

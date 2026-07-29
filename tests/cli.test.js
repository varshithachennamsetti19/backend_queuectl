const test = require('node:test');
const assert = require('node:assert');
const { execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const TEST_STORE_PATH = path.join(process.cwd(), '.queuectl', 'test_store_cli.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: TEST_STORE_PATH };

function cleanup() {
  if (fs.existsSync(TEST_STORE_PATH)) {
    try { fs.unlinkSync(TEST_STORE_PATH); } catch (e) {}
  }
}

function runCli(args) {
  return execSync(`node "${CLI_PATH}" ${args}`, { env: ENV, encoding: 'utf8' });
}

test('cli.js - enqueue, list --json, status, config set workflow', () => {
  cleanup();

  // 1. Enqueue job
  const enqueueOut = runCli(`enqueue "{\\"id\\":\\"cli-job-1\\",\\"command\\":\\"echo hello\\"}"`);
  assert.match(enqueueOut, /enqueued successfully/);

  // 2. List jobs with --json (MUST output ONLY valid JSON array)
  const listJsonOut = runCli('list --state pending --json');
  const parsedJobs = JSON.parse(listJsonOut.trim());
  assert.strictEqual(Array.isArray(parsedJobs), true);
  assert.strictEqual(parsedJobs.length, 1);
  assert.strictEqual(parsedJobs[0].id, 'cli-job-1');
  assert.strictEqual(parsedJobs[0].command, 'echo hello');
  assert.strictEqual(parsedJobs[0].state, 'pending');

  // 3. Status summary
  const statusOut = runCli('status');
  assert.match(statusOut, /Pending:\s+1/);

  // 4. Config set max-retries
  const configOut = runCli('config set max-retries 5');
  assert.match(configOut, /max-retries' set to '5'/);

  const statusOut2 = runCli('status');
  assert.match(statusOut2, /Max Retries:\s+5/);

  cleanup();
});

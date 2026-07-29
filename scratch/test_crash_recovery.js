const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'crash_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'crash_test.pid') };

function cleanup() {
  if (fs.existsSync(STORE_PATH)) try { fs.unlinkSync(STORE_PATH); } catch (e) {}
  if (fs.existsSync(ENV.QUEUECTL_PID_PATH)) try { fs.unlinkSync(ENV.QUEUECTL_PID_PATH); } catch (e) {}
}

function runCli(args) {
  return execSync(`node "${CLI_PATH}" ${args}`, { env: ENV, encoding: 'utf8' });
}

async function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function runTest() {
  cleanup();
  console.log(`[${new Date().toISOString()}] Step 1: Enqueueing job with 5s sleep command...`);
  runCli(`enqueue "{\\"id\\":\\"crash-job-1\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, 5000)\\\\\\"\\"}"`);

  console.log(`[${new Date().toISOString()}] Step 2: Starting Worker 1 in background...`);
  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: ['ignore', 'ignore', 'ignore']
  });

  const workerPid = workerProc.pid;
  await sleep(1500);

  const initialList = runCli('list --json');
  console.log(`[${new Date().toISOString()}] Worker 1 claimed job: ${initialList.trim()}`);

  console.log(`[${new Date().toISOString()}] Step 3: Executing SIGKILL (hard-kill) on Worker 1 PID ${workerPid}...`);
  if (process.platform === 'win32') {
    try { execSync(`taskkill /F /PID ${workerPid}`); } catch (e) {}
  } else {
    try { process.kill(workerPid, 'SIGKILL'); } catch (e) {}
  }

  console.log(`[${new Date().toISOString()}] Worker 1 process killed.`);

  console.log(`[${new Date().toISOString()}] Step 4: Monitoring stale state before cutoff threshold (15s)...`);
  for (let i = 1; i <= 5; i++) {
    await sleep(3000);
    const elapsed = i * 3;
    const listOut = runCli('list --json');
    const jobs = JSON.parse(listOut.trim());
    const job = jobs.find(j => j.id === 'crash-job-1');
    console.log(`[${new Date().toISOString()}] T+${elapsed}s after kill | State: ${job.state} | Attempts: ${job.attempts}`);
  }

  console.log(`[${new Date().toISOString()}] Step 5: Triggering explicit recoverStaleJobs check (T+16s > 15s cutoff)...`);
  const { recoverStaleJobs } = require('../src/worker');
  recoverStaleJobs(STORE_PATH);

  const recoveredList = runCli('list --json');
  console.log(`[${new Date().toISOString()}] Post-recovery job state: ${recoveredList.trim()}`);

  console.log(`[${new Date().toISOString()}] Step 6: Starting Worker 2 to execute recovered job...`);
  const worker2Proc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: ['ignore', 'ignore', 'ignore']
  });

  await sleep(6000);

  const finalList = runCli('list --json');
  console.log(`[${new Date().toISOString()}] Final job state: ${finalList.trim()}`);

  if (process.platform === 'win32') {
    try { execSync(`taskkill /F /PID ${worker2Proc.pid}`); } catch (e) {}
  } else {
    try { process.kill(worker2Proc.pid, 'SIGKILL'); } catch (e) {}
  }

  cleanup();
}

runTest().catch(console.error);

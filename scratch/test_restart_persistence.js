const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'persist_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'persist_test.pid') };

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
  console.log(`[${new Date().toISOString()}] Step 1: Enqueueing 5 jobs...`);
  for (let i = 1; i <= 5; i++) {
    runCli(`enqueue "{\\"id\\":\\"persist-${i}\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, ${i === 3 ? 15000 : 1000})\\\\\\"\\"}"`);
  }

  console.log(`[${new Date().toISOString()}] Step 2: Starting Worker Supervisor...`);
  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: ['ignore', 'ignore', 'ignore']
  });

  const workerPid = workerProc.pid;
  await sleep(3000); // Allow first 2 jobs to complete and job 3 to enter processing

  console.log(`[${new Date().toISOString()}] Step 3: Hard killing whole process tree (PID ${workerPid})...`);
  if (process.platform === 'win32') {
    try { execSync(`taskkill /F /T /PID ${workerPid}`); } catch (e) {}
  } else {
    try { process.kill(workerProc.pid, 'SIGKILL'); } catch (e) {}
  }

  console.log(`[${new Date().toISOString()}] Step 4: Restarting system from scratch (new worker)...`);
  const { recoverStaleJobs } = require('../src/worker');

  const jobsBeforeRecovery = JSON.parse(runCli('list --json').trim());
  console.log(`[${new Date().toISOString()}] Jobs count before recovery check: ${jobsBeforeRecovery.length}/5`);

  // Wait 15s for stale threshold and trigger recovery
  await sleep(15000);
  recoverStaleJobs(STORE_PATH);

  const jobsAfterRecovery = JSON.parse(runCli('list --json').trim());
  console.log(`[${new Date().toISOString()}] Jobs state after restart & recovery:`);
  console.table(jobsAfterRecovery.map(j => ({ id: j.id, state: j.state, attempts: j.attempts })));

  const stuckJobs = jobsAfterRecovery.filter(j => j.state === 'processing');
  console.log(`[${new Date().toISOString()}] Stuck processing jobs count: ${stuckJobs.length}`);

  if (jobsAfterRecovery.length === 5 && stuckJobs.length === 0) {
    console.log(`[${new Date().toISOString()}] SUCCESS: All 5 jobs persisted cleanly, 0 jobs lost, 0 stuck in processing.`);
  } else {
    console.error(`[${new Date().toISOString()}] FAILURE: Persistence or recovery check failed.`);
    process.exit(1);
  }

  cleanup();
}

runTest().catch(console.error);

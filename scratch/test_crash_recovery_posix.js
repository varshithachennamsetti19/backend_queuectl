const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'posix_crash_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'posix_crash.pid') };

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

async function runPosixTest() {
  cleanup();
  console.log(`[${new Date().toISOString()}] Step 1: Enqueueing job for POSIX SIGKILL test...`);
  runCli(`enqueue "{\\"id\\":\\"posix-sigkill-job\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, 15000)\\\\\\"\\"}"`);

  console.log(`[${new Date().toISOString()}] Step 2: Starting worker process...`);
  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: ['ignore', 'ignore', 'ignore']
  });

  const workerPid = workerProc.pid;
  await sleep(1500);

  const initialList = runCli('list --json');
  console.log(`[${new Date().toISOString()}] Worker claimed job: ${initialList.trim()}`);

  console.log(`[${new Date().toISOString()}] Step 3: Executing process.kill(PID ${workerPid}, 'SIGKILL')...`);
  const killTime = Date.now();

  try {
    process.kill(workerPid, 'SIGKILL');
  } catch (err) {
    console.log(`process.kill failed: ${err.message}, falling back to kill -9`);
    execSync(`kill -9 ${workerPid}`);
  }

  console.log(`[${new Date().toISOString()}] Process killed.`);

  const { recoverStaleJobs } = require('../src/worker');

  // Poll status
  let recovered = false;
  for (let i = 1; i <= 20; i++) {
    await sleep(1000);
    const elapsed = Math.round((Date.now() - killTime) / 1000);
    recoverStaleJobs(STORE_PATH);
    const listOut = JSON.parse(runCli('list --json').trim());
    const job = listOut.find(j => j.id === 'posix-sigkill-job');
    console.log(`[${new Date().toISOString()}] T+${elapsed}s after SIGKILL | State: ${job.state} | Attempts: ${job.attempts}`);
    if (job.state === 'pending') {
      recovered = true;
      console.log(`[${new Date().toISOString()}] SUCCESS: Job successfully recovered to 'pending' state at T+${elapsed}s!`);
      break;
    }
  }

  if (!recovered) {
    console.error(`FAILURE: Job failed to recover within 20 seconds.`);
    process.exit(1);
  }

  cleanup();
}

runPosixTest().catch(console.error);

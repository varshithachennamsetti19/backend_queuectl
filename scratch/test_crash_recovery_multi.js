const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');
const { recoverStaleJobs } = require('../src/worker');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'multi_crash_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'multi_crash.pid') };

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

async function runSingleIteration(runIndex) {
  cleanup();
  const jobId = `crash-multi-${runIndex}`;
  runCli(`enqueue "{\\"id\\":\\"${jobId}\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, 10000)\\\\\\"\\"}"`);

  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: ['ignore', 'ignore', 'ignore']
  });

  await sleep(1500); // Allow worker to claim job

  const initialList = JSON.parse(runCli('list --json').trim());
  const initialJob = initialList.find(j => j.id === jobId);
  const initialHeartbeat = new Date(initialJob.updated_at).getTime();

  const killTime = Date.now();
  if (process.platform === 'win32') {
    try { execSync(`taskkill /F /PID ${workerProc.pid}`); } catch (e) {}
  } else {
    try { process.kill(workerProc.pid, 'SIGKILL'); } catch (e) {}
  }

  // Poll until recovery occurs
  let recoveryTime = null;
  for (let s = 1; s <= 25; s++) {
    await sleep(1000);
    recoverStaleJobs(STORE_PATH);
    const jobs = JSON.parse(runCli('list --json').trim());
    const job = jobs.find(j => j.id === jobId);
    if (job && job.state === 'pending') {
      recoveryTime = Date.now();
      break;
    }
  }

  const durationSec = ((recoveryTime - killTime) / 1000).toFixed(3);
  const deltaFromHeartbeat = ((recoveryTime - initialHeartbeat) / 1000).toFixed(3);

  console.log(`Run #${runIndex} | Kill to Recovery Wall Clock: ${durationSec}s | Last Heartbeat to Recovery: ${deltaFromHeartbeat}s`);
  cleanup();
  return parseFloat(durationSec);
}

async function main() {
  console.log('--- CRASH RECOVERY MULTI-RUN TIMING BENCHMARK ---');
  const results = [];
  for (let i = 1; i <= 3; i++) {
    const timeSec = await runSingleIteration(i);
    results.push(timeSec);
    await sleep(1000);
  }
  const min = Math.min(...results).toFixed(3);
  const max = Math.max(...results).toFixed(3);
  const avg = (results.reduce((a, b) => a + b, 0) / results.length).toFixed(3);

  console.log(`\nRESULTS SUMMARY across 3 runs:`);
  console.log(`Range: ${min}s - ${max}s (Average: ${avg}s)`);
}

main().catch(console.error);

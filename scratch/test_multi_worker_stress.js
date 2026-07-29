const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'stress_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'stress_test.pid') };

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
  const TOTAL_JOBS = 25;
  console.log(`[${new Date().toISOString()}] Step 1: Enqueueing ${TOTAL_JOBS} jobs with staggered runtimes...`);

  for (let i = 1; i <= TOTAL_JOBS; i++) {
    const sleepMs = (i % 3 === 0) ? 500 : (i % 2 === 0 ? 200 : 50);
    runCli(`enqueue "{\\"id\\":\\"stress-job-${i}\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, ${sleepMs})\\\\\\"\\"}"`);
  }

  console.log(`[${new Date().toISOString()}] Step 2: Spawning 3 SEPARATE worker OS processes...`);
  const workerProcs = [];
  for (let w = 1; w <= 3; w++) {
    const proc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
      env: { ...ENV, QUEUECTL_WORKER_ID: `proc-worker-${w}` },
      stdio: ['ignore', 'ignore', 'ignore']
    });
    workerProcs.push(proc);
    console.log(`Spawned Worker OS Process #${w} with PID: ${proc.pid}`);
  }

  console.log(`[${new Date().toISOString()}] Step 3: Polling queue until all ${TOTAL_JOBS} jobs finish...`);
  const startTime = Date.now();
  let isComplete = false;

  while (Date.now() - startTime < 30000) {
    await sleep(1000);
    const listOut = runCli('list --json');
    const jobs = JSON.parse(listOut.trim());
    const completedCount = jobs.filter(j => j.state === 'completed').length;
    const processingCount = jobs.filter(j => j.state === 'processing').length;
    const pendingCount = jobs.filter(j => j.state === 'pending').length;

    console.log(`[${new Date().toISOString()}] Progress: Completed: ${completedCount}/${TOTAL_JOBS} | Processing: ${processingCount} | Pending: ${pendingCount}`);

    if (completedCount === TOTAL_JOBS) {
      isComplete = true;
      break;
    }
  }

  // Gracefully stop all 3 worker processes
  for (const proc of workerProcs) {
    if (process.platform === 'win32') {
      try { execSync(`taskkill /F /PID ${proc.pid}`); } catch (e) {}
    } else {
      try { process.kill(proc.pid, 'SIGKILL'); } catch (e) {}
    }
  }

  console.log(`[${new Date().toISOString()}] Step 4: Programmatic Verification...`);
  const finalJobs = JSON.parse(runCli('list --json').trim());

  const completedJobs = finalJobs.filter(j => j.state === 'completed');
  const attemptsDistribution = finalJobs.map(j => j.attempts);
  const duplicateIds = finalJobs.filter((j, idx) => finalJobs.findIndex(x => x.id === j.id) !== idx);

  console.log(`Total jobs in store:       ${finalJobs.length}`);
  console.log(`Completed jobs:            ${completedJobs.length}`);
  console.log(`Duplicate executions:      ${duplicateIds.length}`);
  console.log(`Attempts per job:          ${JSON.stringify(attemptsDistribution)}`);

  const allRanExactlyOnce = finalJobs.length === TOTAL_JOBS &&
    completedJobs.length === TOTAL_JOBS &&
    duplicateIds.length === 0 &&
    attemptsDistribution.every(a => a === 1);

  if (allRanExactlyOnce) {
    console.log(`[${new Date().toISOString()}] SUCCESS: All 25 jobs ran EXACTLY ONCE across 3 concurrent OS processes! Zero duplicates, zero skips.`);
  } else {
    console.error(`[${new Date().toISOString()}] FAILURE: Exactly-once verification failed.`);
    process.exit(1);
  }

  cleanup();
}

runTest().catch(console.error);

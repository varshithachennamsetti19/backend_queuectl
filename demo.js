const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'demo_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'demo.pid') };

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

async function runDemo() {
  cleanup();
  console.log('===========================================================');
  console.log('       queuectl CLI LIVE DEMONSTRATION & WALKTHROUGH       ');
  console.log('===========================================================\n');

  // 1. Enqueue Jobs
  console.log('--- 1. ENQUEUE JOBS ---');
  console.log('Enqueuing successful job: demo-job-success');
  console.log(runCli(`enqueue "{\\"id\\":\\"demo-job-success\\",\\"command\\":\\"echo QueueCTL Demo Success!\\"}"`).trim());

  console.log('Enqueuing failing job with max_retries=2: demo-job-fail');
  console.log(runCli(`enqueue "{\\"id\\":\\"demo-job-fail\\",\\"command\\":\\"node -e \\\\\\"process.exit(1)\\\\\\"\\",\\"max_retries\\":2}"`).trim());

  console.log('\n--- 2. QUEUE STATUS & LISTING ---');
  console.log(runCli('status').trim());

  console.log('\n--- 3. STARTING WORKERS & EXECUTING JOBS ---');
  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '2'], {
    env: ENV,
    stdio: 'inherit'
  });

  await sleep(4000); // Allow workers to process success and initial failure with backoff

  console.log('\n--- 4. DLQ TRANSITION & RETRY ---');
  await sleep(6000); // Allow second attempt to fail and enter DLQ

  console.log(runCli('dlq list').trim());

  console.log('\nRetrying dead job demo-job-fail...');
  console.log(runCli('dlq retry demo-job-fail').trim());

  await sleep(4000);

  console.log('\n--- 5. GRACEFUL WORKER STOP ---');
  console.log(runCli('worker stop').trim());
  await sleep(2000);

  console.log('\n--- 6. CRASH RECOVERY DEMO ---');
  console.log('Enqueuing long job: crash-demo-job');
  runCli(`enqueue "{\\"id\\":\\"crash-demo-job\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, 15000)\\\\\\"\\"}"`);

  const worker2 = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '1'], {
    env: ENV,
    stdio: 'ignore'
  });

  await sleep(1500);
  console.log(`Worker PID ${worker2.pid} claimed crash-demo-job. Hard-killing worker (SIGKILL)...`);
  if (process.platform === 'win32') {
    try { execSync(`taskkill /F /PID ${worker2.pid}`); } catch (e) {}
  } else {
    try { process.kill(worker2.pid, 'SIGKILL'); } catch (e) {}
  }

  console.log('Waiting 16s for heartbeat staleness timeout (15s threshold)...');
  await sleep(16000);

  const { recoverStaleJobs } = require('./src/worker');
  recoverStaleJobs(STORE_PATH);

  console.log('Post-crash recovery queue status:');
  console.log(runCli('list --json').trim());

  console.log('\n===========================================================');
  console.log('         queuectl LIVE DEMO COMPLETED SUCCESSFULLY         ');
  console.log('===========================================================');

  cleanup();
}

runDemo().catch(console.error);

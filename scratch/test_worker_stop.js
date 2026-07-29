const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');

const STORE_PATH = path.join(process.cwd(), '.queuectl', 'stop_test_store.json');
const CLI_PATH = path.join(process.cwd(), 'bin', 'queuectl.js');
const ENV = { ...process.env, QUEUECTL_DB_PATH: STORE_PATH, QUEUECTL_PID_PATH: path.join(process.cwd(), '.queuectl', 'stop_test.pid') };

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

  console.log(`[${new Date().toISOString()}] Step 1: Enqueueing 3-second in-flight job...`);
  runCli(`enqueue "{\\"id\\":\\"stop-job-1\\",\\"command\\":\\"node -e \\\\\\"setTimeout(() => {}, 3000)\\\\\\"\\"}"`);

  console.log(`[${new Date().toISOString()}] Step 2: [TERMINAL 1] Starting workers in background...`);
  const workerProc = spawn('node', [CLI_PATH, 'worker', 'start', '--count', '2'], {
    env: ENV,
    stdio: ['ignore', 'pipe', 'pipe']
  });

  let term1Output = '';
  workerProc.stdout.on('data', data => { term1Output += data.toString(); });
  workerProc.stderr.on('data', data => { term1Output += data.toString(); });

  await sleep(1000); // Allow worker 1 to claim stop-job-1

  console.log(`[${new Date().toISOString()}] Step 3: [TERMINAL 2] Running 'queuectl worker stop' from separate process...`);
  const stopOut = execSync(`node "${CLI_PATH}" worker stop`, { env: ENV, encoding: 'utf8' });
  console.log(`\n=== TERMINAL 2 TRANSCRIPT ===\n${stopOut.trim()}\n=============================\n`);

  // Wait for terminal 1 worker process to finish in-flight job and exit cleanly
  await new Promise(resolve => {
    workerProc.on('exit', (code, signal) => {
      console.log(`[${new Date().toISOString()}] Terminal 1 process exited with code ${code}, signal ${signal}`);
      resolve();
    });
  });

  console.log(`=== TERMINAL 1 TRANSCRIPT ===\n${term1Output.trim()}\n=============================\n`);

  const listOut = JSON.parse(runCli('list --json').trim());
  console.log(`Final in-flight job state: ${listOut[0].state}`);

  if (listOut[0].state === 'completed' && term1Output.includes('All workers shut down cleanly')) {
    console.log(`\n[${new Date().toISOString()}] SUCCESS: Graceful shutdown verified! In-flight job completed before clean exit.`);
  } else {
    console.error(`\n[${new Date().toISOString()}] FAILURE: Worker stop failed.`);
    process.exit(1);
  }

  cleanup();
}

runTest().catch(console.error);

const { exec } = require('child_process');
const fs = require('fs');
const path = require('path');
const { withLock, readStore } = require('./db');
const { getConfig, setConfig } = require('./config');
const { formatJob, PRIORITY_NAMES } = require('./jobs');

const HEARTBEAT_INTERVAL_MS = 3000;  // Worker updates heartbeat every 3s while processing
const STALE_TIMEOUT_SECONDS = 15;   // Jobs un-heartbeated for >15s are considered dead worker crashes
const ZOMBIE_TIMEOUT_SECONDS = 8;    // Jobs un-heartbeated for >8s are considered zombie/stale workers
const RECOVERY_INTERVAL_MS = 5000;   // Check for stale jobs every 5s

/**
 * Returns path to the PID file used for cross-process worker management.
 */
function getPidFilePath() {
  if (process.env.QUEUECTL_PID_PATH) {
    return process.env.QUEUECTL_PID_PATH;
  }
  return path.join(process.cwd(), '.queuectl', 'workers.pid');
}

/**
 * Returns path to the stop flag file used for cross-process graceful shutdown.
 */
function getStopFilePath() {
  return `${getPidFilePath()}.stop`;
}

/**
 * In-memory helper to reset un-heartbeated processing jobs back to pending.
 * Called inside withLock to ensure zero-delay recovery during claiming.
 * 
 * @param {object} store 
 * @param {Date} now 
 * @returns {number} Number of jobs recovered
 */
function resetStaleJobsInStore(store, now) {
  const cutoffTime = new Date(now.getTime() - STALE_TIMEOUT_SECONDS * 1000);
  const nowIso = now.toISOString();
  let recoveredCount = 0;

  for (const job of store.jobs) {
    if (job.state === 'processing') {
      const lastHeartbeat = job.heartbeated_at ? new Date(job.heartbeated_at) : null;
      if (!lastHeartbeat || lastHeartbeat < cutoffTime) {
        job.state = 'pending';
        job.worker_id = null;
        job.heartbeated_at = null;
        job.updated_at = nowIso;
        job.history = job.history || [];
        job.history.push({
          event: 'Recovered',
          timestamp: nowIso,
          details: 'Stale heartbeat timeout detected (>15s). Job reset to pending.'
        });
        recoveredCount++;
      }
    }
  }

  return recoveredCount;
}

/**
 * Registers or updates a worker record in store.workers.
 */
function registerWorker(workerId, pid, overridePath) {
  try {
    withLock((store, save) => {
      store.workers = store.workers || [];
      const nowIso = new Date().toISOString();
      const existing = store.workers.find(w => w.id === workerId);

      const memoryRss = process.memoryUsage().rss;
      const cpuUsage = process.cpuUsage();
      const cpuMs = Math.round((cpuUsage.user + cpuUsage.system) / 1000);

      if (existing) {
        existing.pid = pid;
        existing.heartbeated_at = nowIso;
        existing.cpu_time_ms = cpuMs;
        existing.memory_bytes = memoryRss;
      } else {
        store.workers.push({
          id: workerId,
          pid: pid,
          status: 'IDLE',
          current_job_id: null,
          jobs_completed: 0,
          jobs_failed: 0,
          retries_executed: 0,
          poll_count: 0,
          max_runtime_ms: 0,
          current_runtime_ms: 0,
          started_at: nowIso,
          heartbeated_at: nowIso,
          cpu_time_ms: cpuMs,
          memory_bytes: memoryRss,
          total_execution_time_ms: 0,
          idle_start_time: nowIso
        });
      }
      save(store);
    }, overridePath);
  } catch (err) {}
}

/**
 * Helper to update worker metrics in-place on store object.
 */
function updateWorkerMetricsInStore(store, workerId, durationMs, isSuccess, isRetry) {
  if (!store || !store.workers) return;
  const w = store.workers.find(x => x.id === workerId);
  if (w) {
    const nowIso = new Date().toISOString();
    if (isSuccess) {
      w.jobs_completed = (w.jobs_completed || 0) + 1;
    } else {
      w.jobs_failed = (w.jobs_failed || 0) + 1;
    }
    if (isRetry) {
      w.retries_executed = (w.retries_executed || 0) + 1;
    }
    w.total_execution_time_ms = (w.total_execution_time_ms || 0) + durationMs;
    w.max_runtime_ms = Math.max(w.max_runtime_ms || 0, durationMs);
    w.current_runtime_ms = 0;
    w.current_job_id = null;
    w.status = 'IDLE';
    w.idle_start_time = nowIso;
    w.heartbeated_at = nowIso;
  }
}

/**
 * Updates worker heartbeat and resource utilization in store.workers.
 */
function updateWorkerTelemetry(workerId, status, currentJobId, overridePath) {
  try {
    withLock((store, save) => {
      store.workers = store.workers || [];
      const w = store.workers.find(x => x.id === workerId);
      if (w) {
        const nowIso = new Date().toISOString();
        const memoryRss = process.memoryUsage().rss;
        const cpuUsage = process.cpuUsage();
        const cpuMs = Math.round((cpuUsage.user + cpuUsage.system) / 1000);

        w.heartbeated_at = nowIso;
        w.cpu_time_ms = cpuMs;
        w.memory_bytes = memoryRss;
        w.status = status;
        w.current_job_id = currentJobId;
        if (status === 'IDLE') {
          w.poll_count = (w.poll_count || 0) + 1;
        }
        save(store);
      }
    }, overridePath);
  } catch (err) {}
}

/**
 * Standalone helper to record execution statistics when a worker finishes a job.
 */
function recordWorkerMetrics(workerId, durationMs, isSuccess, isRetry, overridePath) {
  try {
    withLock((store, save) => {
      updateWorkerMetricsInStore(store, workerId, durationMs, isSuccess, isRetry);
      save(store);
    }, overridePath);
  } catch (err) {}
}

/**
 * Unregisters worker record from store.workers on exit.
 */
function unregisterWorker(workerId, overridePath) {
  try {
    withLock((store, save) => {
      store.workers = store.workers || [];
      store.workers = store.workers.filter(w => w.id !== workerId);
      save(store);
    }, overridePath);
  } catch (err) {}
}

/**
 * Atomically claims the next eligible job from the queue under cross-process lock.
 * PRIORITIZATION: Claims highest priority (Critical > High > Normal > Low) first, then oldest created_at.
 */
function claimNextJob(workerId, overridePath) {
  let claimedJob = null;

  withLock((store, save) => {
    const now = new Date();
    const nowIso = now.toISOString();

    // 1. First recover any stale jobs whose worker crashed so they are immediately claimable
    const recovered = resetStaleJobsInStore(store, now);

    // 2. Filter eligible candidate jobs
    const eligibleIndices = [];
    store.jobs.forEach((job, idx) => {
      if (job.state !== 'pending' && job.state !== 'failed') return;
      if (job.run_at && new Date(job.run_at) > now) return;
      eligibleIndices.push(idx);
    });

    if (eligibleIndices.length > 0) {
      // Sort candidates by priority DESC, then created_at ASC
      eligibleIndices.sort((idxA, idxB) => {
        const jA = store.jobs[idxA];
        const jB = store.jobs[idxB];
        const pA = jA.priority !== undefined ? jA.priority : 1;
        const pB = jB.priority !== undefined ? jB.priority : 1;
        if (pB !== pA) return pB - pA;
        return new Date(jA.created_at) - new Date(jB.created_at);
      });

      const targetIdx = eligibleIndices[0];
      const job = store.jobs[targetIdx];

      job.state = 'processing';
      job.attempts += 1;
      job.worker_id = workerId;
      job.heartbeated_at = nowIso;
      job.updated_at = nowIso;

      job.history = job.history || [];
      job.history.push({
        event: `Attempt ${job.attempts}/${job.max_retries}`,
        timestamp: nowIso,
        worker: workerId,
        details: `Claimed by ${workerId} (Attempt ${job.attempts})`
      });

      if (store.workers) {
        const w = store.workers.find(x => x.id === workerId);
        if (w) {
          w.status = 'BUSY';
          w.current_job_id = job.id;
          w.heartbeated_at = nowIso;
        }
      }

      save(store);
      claimedJob = { ...job };
    } else if (recovered > 0) {
      save(store);
    }
  }, overridePath);

  return formatJob(claimedJob);
}

/**
 * Standalone stale job recovery method.
 */
function recoverStaleJobs(overridePath) {
  withLock((store, save) => {
    const now = new Date();
    const recoveredCount = resetStaleJobsInStore(store, now);
    if (recoveredCount > 0) {
      save(store);
    }
  }, overridePath);
}

function getLogTimestamp() {
  const d = new Date();
  const pad = (n) => String(n).padStart(2, '0');
  return `[${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}]`;
}

function logWorker(msg) {
  console.log(`${getLogTimestamp()} ${msg}`);
}

/**
 * Executes a claimed job via shell child_process with detailed retry & exit logging.
 */
function executeJob(job, workerId, overridePath, onComplete) {
  let isFinished = false;
  const startTime = Date.now();
  const startIso = new Date(startTime).toISOString();

  logWorker(`⚡ ${workerId} claimed job ${job.id}`);
  logWorker(`Attempt ${job.attempts}/${job.max_retries}`);
  logWorker(`Executing...`);
  updateWorkerTelemetry(workerId, 'BUSY', job.id, overridePath);

  // 1. Setup heartbeat interval
  const heartbeatTimer = setInterval(() => {
    if (isFinished) return;
    updateWorkerTelemetry(workerId, 'BUSY', job.id, overridePath);
    try {
      withLock((store, save) => {
        const j = store.jobs.find(x => x.id === job.id && x.state === 'processing');
        if (j) {
          const nowIso = new Date().toISOString();
          j.heartbeated_at = nowIso;
          j.updated_at = nowIso;
          save(store);
        }
      }, overridePath);
    } catch (err) {}
  }, HEARTBEAT_INTERVAL_MS);

  // 2. Execute shell command
  const child = exec(job.command, (error, stdout, stderr) => {
    if (isFinished) return;
    isFinished = true;
    clearInterval(heartbeatTimer);

    const nowIso = new Date().toISOString();
    const durationMs = Date.now() - startTime;

    withLock((store, save) => {
      const j = store.jobs.find(x => x.id === job.id);
      if (!j) return;

      j.history = j.history || [];

      if (!error) {
        // SUCCESS: Mark completed
        j.state = 'completed';
        j.heartbeated_at = null;
        j.worker_id = null;
        j.updated_at = nowIso;
        j.history.push({
          event: 'Completed',
          timestamp: nowIso,
          worker: workerId,
          started: startIso,
          finished: nowIso,
          exit_code: 0,
          duration_ms: durationMs,
          details: `Executed successfully in ${durationMs}ms.`
        });
        updateWorkerMetricsInStore(store, workerId, durationMs, true, job.attempts > 1);
        save(store);
        onComplete(null, { job: formatJob(j), status: 'completed' });
      } else {
        const exitCode = error.code !== undefined ? error.code : 1;
        logWorker(`✖ Execution failed (Exit Code: ${exitCode})`);
        const attempts = j.attempts;
        const maxRetries = j.max_retries;

        updateWorkerMetricsInStore(store, workerId, durationMs, false, job.attempts > 1);

        if (attempts >= maxRetries) {
          j.state = 'dead';
          j.heartbeated_at = null;
          j.worker_id = null;
          j.updated_at = nowIso;
          j.history.push({
            event: 'Failed (DLQ)',
            timestamp: nowIso,
            worker: workerId,
            started: startIso,
            finished: nowIso,
            exit_code: exitCode,
            duration_ms: durationMs,
            error: error.message,
            details: `Execution failed (Exit Code ${exitCode}). Retries exhausted (${attempts}/${maxRetries}). Moved to DLQ.`
          });
          save(store);
          logWorker(`💀 Retries exhausted (${attempts}/${maxRetries}).`);
          logWorker(`Moving job to Dead Letter Queue.\n`);
          onComplete(error, { job: formatJob(j), status: 'dead' });
        } else {
          const backoffBase = parseInt(getConfig('backoff-base', overridePath) || '2', 10);
          const delaySeconds = Math.pow(backoffBase, attempts);
          const runAt = new Date(Date.now() + delaySeconds * 1000).toISOString();

          j.state = 'failed';
          j.run_at = runAt;
          j.heartbeated_at = null;
          j.worker_id = null;
          j.updated_at = nowIso;
          j.history.push({
            event: `Failed (Attempt ${attempts})`,
            timestamp: nowIso,
            worker: workerId,
            started: startIso,
            finished: nowIso,
            exit_code: exitCode,
            duration_ms: durationMs,
            error: error.message,
            retry_delay_seconds: delaySeconds,
            details: `Failed (Exit Code ${exitCode}). Scheduled retry in ${delaySeconds}s.`
          });
          save(store);
          logWorker(`🔄 Retrying after ${delaySeconds} seconds...\n`);
          onComplete(error, { job: formatJob(j), status: 'failed', nextRunAt: runAt });
        }
      }
    }, overridePath);
  });

  return {
    kill: () => {
      if (!isFinished && child) {
        child.kill('SIGTERM');
      }
    }
  };
}

/**
 * Calculates auto-scale target count based on pending queue size policy:
 * 0-2 -> 1, 3-5 -> 2, 6-10 -> 4, 11-20 -> 6, 20+ -> 8.
 */
function calculateAutoscaleTarget(pendingCount) {
  if (pendingCount <= 2) return 1;
  if (pendingCount <= 5) return 2;
  if (pendingCount <= 10) return 4;
  if (pendingCount <= 20) return 6;
  return 8;
}

/**
 * Single worker loop instance.
 */
function runWorkerLoop(workerId, overridePath, stateRef, onShutdownComplete) {
  registerWorker(workerId, process.pid, overridePath);

  function poll() {
    const stopPath = getStopFilePath();
    if (stateRef.isShuttingDown || stateRef.stopWorkersMap[workerId] || fs.existsSync(stopPath)) {
      unregisterWorker(workerId, overridePath);
      if (onShutdownComplete) onShutdownComplete();
      return;
    }

    try {
      recoverStaleJobs(overridePath);
      updateWorkerTelemetry(workerId, 'IDLE', null, overridePath);

      const job = claimNextJob(workerId, overridePath);
      if (job) {
        executeJob(job, workerId, overridePath, (err, result) => {
          setImmediate(poll);
        });
      } else {
        setTimeout(poll, 1000);
      }
    } catch (err) {
      setTimeout(poll, 1000);
    }
  }

  poll();
}

/**
 * Manual scaling CLI command: live scale worker pool target count.
 * Example: scaleWorkers('4'), scaleWorkers('+2'), scaleWorkers('-1')
 */
function scaleWorkers(targetOrDelta, overridePath) {
  let resultTarget = 1;

  withLock((store, save) => {
    store.config = store.config || {};
    let current = parseInt(store.config['target_workers'] || '1', 10);
    const arg = String(targetOrDelta).trim();

    if (arg.startsWith('+')) {
      const delta = parseInt(arg.substring(1), 10);
      resultTarget = current + (isNaN(delta) ? 1 : delta);
    } else if (arg.startsWith('-')) {
      const delta = parseInt(arg.substring(1), 10);
      resultTarget = current - (isNaN(delta) ? 1 : delta);
    } else {
      const parsed = parseInt(arg, 10);
      resultTarget = isNaN(parsed) ? current : parsed;
    }

    resultTarget = Math.max(1, Math.min(16, resultTarget));
    store.config['target_workers'] = String(resultTarget);
    save(store);
  }, overridePath);

  return resultTarget;
}

/**
 * Starts N worker processes or worker loops with auto-scaling / manual live scale options.
 */
function startWorkers(count = 1, autoscale = false, overridePath) {
  const pidPath = getPidFilePath();
  const stopPath = getStopFilePath();

  if (fs.existsSync(stopPath)) {
    try { fs.unlinkSync(stopPath); } catch (e) {}
  }

  // Set initial target workers in config
  setConfig('target_workers', String(count), overridePath);
  if (autoscale) {
    setConfig('autoscale', 'true', overridePath);
  }

  const pidData = {
    masterPid: process.pid,
    count: count,
    autoscale: autoscale,
    startedAt: new Date().toISOString()
  };

  const pidDir = path.dirname(pidPath);
  if (!fs.existsSync(pidDir)) {
    fs.mkdirSync(pidDir, { recursive: true });
  }
  fs.writeFileSync(pidPath, JSON.stringify(pidData, null, 2), 'utf8');

  console.log(`[queuectl] Worker supervisor started with ${count} worker(s) (PID: ${process.pid})${autoscale ? ' [AUTOSCALE ENABLED]' : ''}.`);
  console.log(`[queuectl] Press Ctrl+C or run 'queuectl worker stop' from another terminal to stop gracefully.`);

  const stateRef = { isShuttingDown: false, stopWorkersMap: {} };
  const activeWorkerLoops = {};
  let workerIndexCounter = 0;

  function spawnWorker() {
    workerIndexCounter++;
    const workerId = `worker-${process.pid}-${workerIndexCounter}`;
    activeWorkerLoops[workerId] = true;

    runWorkerLoop(workerId, overridePath, stateRef, () => {
      delete activeWorkerLoops[workerId];
      delete stateRef.stopWorkersMap[workerId];
      if (stateRef.isShuttingDown && Object.keys(activeWorkerLoops).length === 0) {
        console.log(`[queuectl] All workers shut down cleanly.`);
        shutdown();
        process.exit(0);
      }
    });
    return workerId;
  }

  // Spawn initial pool
  for (let i = 0; i < count; i++) {
    spawnWorker();
  }

  function shutdown() {
    if (stateRef.isShuttingDown) return;
    stateRef.isShuttingDown = true;
    console.log(`[queuectl] Initiating graceful shutdown... Waiting for active jobs to finish.`);

    try { if (fs.existsSync(pidPath)) fs.unlinkSync(pidPath); } catch (err) {}
    try { if (fs.existsSync(stopPath)) fs.unlinkSync(stopPath); } catch (err) {}
  }

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);

  // Supervisor tick loop: handles auto-scaling and live manual scaling adjustments with explicit scaling logs
  const supervisorTimer = setInterval(() => {
    if (stateRef.isShuttingDown || fs.existsSync(stopPath)) {
      shutdown();
      clearInterval(supervisorTimer);
      return;
    }

    try {
      recoverStaleJobs(overridePath);

      const store = readStore(overridePath);
      let targetCount = parseInt(store.config['target_workers'] || String(count), 10);
      const isAutoscaleOn = autoscale || store.config['autoscale'] === 'true';

      const pendingCount = (store.jobs || []).filter(j => j.state === 'pending').length;
      if (isAutoscaleOn) {
        targetCount = calculateAutoscaleTarget(pendingCount);
      }

      const activeWorkerIds = Object.keys(activeWorkerLoops);
      const currentActiveCount = activeWorkerIds.length;

      if (targetCount > currentActiveCount) {
        const diff = targetCount - currentActiveCount;
        const spawnedIds = [];
        for (let i = 0; i < diff; i++) {
          const wId = spawnWorker();
          spawnedIds.push(wId);
        }
        const reason = isAutoscaleOn 
          ? `Auto-scaler (${pendingCount} pending job(s))` 
          : 'Manual scale request';
        logWorker(`⚡ [SCALING EVENT] Workers pool scaled ${currentActiveCount} -> ${targetCount}. Reason: ${reason}. Started: ${spawnedIds.join(', ')}`);
      } else if (targetCount < currentActiveCount) {
        const diff = currentActiveCount - targetCount;
        const stoppedIds = [];
        for (let i = 0; i < diff; i++) {
          const wIdToStop = activeWorkerIds[i];
          if (wIdToStop) {
            stateRef.stopWorkersMap[wIdToStop] = true;
            stoppedIds.push(wIdToStop);
          }
        }
        const reason = isAutoscaleOn 
          ? `Auto-scaler (${pendingCount} pending job(s))` 
          : 'Manual scale request';
        logWorker(`⚡ [SCALING EVENT] Workers pool scaled ${currentActiveCount} -> ${targetCount}. Reason: ${reason}. Stopping: ${stoppedIds.join(', ')}`);
      }
    } catch (err) {}
  }, 2000);
}

/**
 * Stops workers running in another process.
 */
function stopWorkers() {
  const pidPath = getPidFilePath();
  if (!fs.existsSync(pidPath)) {
    console.log(`[queuectl] No active worker supervisor process found (PID file missing).`);
    return;
  }

  try {
    const content = fs.readFileSync(pidPath, 'utf8');
    const pidData = JSON.parse(content);
    const masterPid = pidData.masterPid;

    const stopPath = getStopFilePath();
    fs.writeFileSync(stopPath, new Date().toISOString(), 'utf8');

    console.log(`[queuectl] Sending stop signal to worker process (PID: ${masterPid})...`);

    if (process.platform !== 'win32') {
      try {
        process.kill(masterPid, 'SIGTERM');
      } catch (e) {}
    }

    console.log(`[queuectl] Stop signal sent successfully.`);
  } catch (err) {
    if (err.code === 'ESRCH') {
      console.log(`[queuectl] Process is not running. Cleaning up stale PID file.`);
      try { fs.unlinkSync(pidPath); } catch (e) {}
    } else {
      console.error(`[queuectl] Error stopping workers: ${err.message}`);
    }
  }
}

/**
 * Generates formatted worker dashboard telemetry objects for queuectl workers.
 */
function getWorkersDashboard(overridePath) {
  const store = readStore(overridePath);
  const workers = store.workers || [];
  const now = new Date();

  if (workers.length === 0) {
    return [];
  }

  return workers.map(w => {
    const lastHeartbeat = w.heartbeated_at ? new Date(w.heartbeated_at) : null;
    const secondsAgo = lastHeartbeat ? Math.max(0, Math.round((now - lastHeartbeat) / 1000)) : 999;
    
    let status = w.status || 'IDLE';
    if (!lastHeartbeat || secondsAgo > STALE_TIMEOUT_SECONDS) {
      status = 'DEAD';
    } else if (secondsAgo > ZOMBIE_TIMEOUT_SECONDS) {
      status = 'ZOMBIE';
    }

    const totalJobs = (w.jobs_completed || 0) + (w.jobs_failed || 0);
    const avgExecMs = totalJobs > 0 
      ? Math.round((w.total_execution_time_ms || 0) / totalJobs) + 'ms'
      : 'N/A';

    const memoryMb = w.memory_bytes 
      ? (w.memory_bytes / (1024 * 1024)).toFixed(1) + ' MB'
      : 'N/A';

    const cpuSec = w.cpu_time_ms !== undefined 
      ? (w.cpu_time_ms / 1000).toFixed(2) + 's' 
      : 'N/A';

    const heartbeatAge = lastHeartbeat ? `${secondsAgo}s ago` : 'N/A';

    const idleTimeSec = w.idle_start_time 
      ? `${Math.max(0, Math.round((now - new Date(w.idle_start_time)) / 1000))}s`
      : '0s';

    return {
      'Worker ID': w.id,
      'PID': w.pid,
      'Status': status,
      'Current Job': w.current_job_id || 'None',
      'Jobs Completed': w.jobs_completed || 0,
      'Jobs Failed': w.jobs_failed || 0,
      'Heartbeat Age': heartbeatAge,
      'Average Runtime': avgExecMs,
      'Current State': status === 'BUSY' ? `BUSY (${w.current_job_id})` : status,
      'CPU Time': cpuSec,
      'Memory Usage': memoryMb,
      'Started At': w.started_at ? w.started_at.replace('T', ' ').substring(0, 19) : 'N/A',
      'Idle Time': status === 'IDLE' ? idleTimeSec : '0s'
    };
  });
}

/**
 * Returns detailed Worker Metrics for `queuectl metrics workers`.
 */
function getWorkerMetrics(overridePath) {
  const store = readStore(overridePath);
  const workers = store.workers || [];
  const now = new Date();

  return workers.map(w => {
    const totalJobs = (w.jobs_completed || 0) + (w.jobs_failed || 0);
    const avgRuntimeMs = totalJobs > 0 
      ? Math.round((w.total_execution_time_ms || 0) / totalJobs) + 'ms'
      : 'N/A';

    return {
      'Worker ID': w.id,
      'Jobs Completed': w.jobs_completed || 0,
      'Jobs Failed': w.jobs_failed || 0,
      'Retries Executed': w.retries_executed || 0,
      'Average Runtime': avgRuntimeMs,
      'Max Runtime': (w.max_runtime_ms || 0) + 'ms',
      'Current Runtime': w.status === 'BUSY' ? `${Math.round((now - new Date(w.heartbeated_at || now)) / 1000)}s` : '0s',
      'Idle Time': w.status === 'IDLE' && w.idle_start_time ? `${Math.round((now - new Date(w.idle_start_time)) / 1000)}s` : '0s',
      'Poll Count': w.poll_count || 0
    };
  });
}

/**
 * Returns Worker Health Status & Diagnostic Explanations for `queuectl health`.
 */
function getWorkerHealth(overridePath) {
  const store = readStore(overridePath);
  const workers = store.workers || [];
  const now = new Date();

  const healthSummary = {
    total_workers: workers.length,
    busy_workers: 0,
    idle_workers: 0,
    zombie_workers: 0,
    dead_workers: 0,
    heartbeat_config: {
      heartbeat_interval: '3s (3000ms)',
      zombie_threshold: '8s (8000ms)',
      dead_threshold: '15s (15000ms)'
    },
    diagnostic_rules: {
      IDLE: 'Worker is active and polling for jobs (heartbeat < 8s)',
      BUSY: 'Worker is actively executing an in-flight job (heartbeat < 8s)',
      ZOMBIE: 'Worker missed heartbeats for >8s (thread blocked or high CPU contention)',
      DEAD: 'Worker missed heartbeats for >15s or process terminated. Stuck jobs are automatically recovered.'
    },
    workers: []
  };

  workers.forEach(w => {
    const lastHeartbeat = w.heartbeated_at ? new Date(w.heartbeated_at) : null;
    const secondsSinceHeartbeat = lastHeartbeat ? Math.max(0, Math.round((now - lastHeartbeat) / 1000)) : 999;
    let healthState = 'IDLE';

    if (!lastHeartbeat || secondsSinceHeartbeat > STALE_TIMEOUT_SECONDS) {
      healthState = 'DEAD';
      healthSummary.dead_workers++;
    } else if (secondsSinceHeartbeat > ZOMBIE_TIMEOUT_SECONDS) {
      healthState = 'ZOMBIE';
      healthSummary.zombie_workers++;
    } else if (w.status === 'BUSY') {
      healthState = 'BUSY';
      healthSummary.busy_workers++;
    } else {
      healthState = 'IDLE';
      healthSummary.idle_workers++;
    }

    healthSummary.workers.push({
      'Worker ID': w.id,
      'PID': w.pid,
      'Health State': healthState,
      'Heartbeat Age': `${secondsSinceHeartbeat}s ago`,
      'Status': w.status,
      'Current Job': w.current_job_id || 'None',
      'Diagnostic': healthSummary.diagnostic_rules[healthState]
    });
  });

  return healthSummary;
}

module.exports = {
  claimNextJob,
  recoverStaleJobs,
  executeJob,
  startWorkers,
  stopWorkers,
  scaleWorkers,
  registerWorker,
  unregisterWorker,
  updateWorkerTelemetry,
  recordWorkerMetrics,
  getWorkersDashboard,
  getWorkerMetrics,
  getWorkerHealth,
  getPidFilePath,
  getStopFilePath,
  HEARTBEAT_INTERVAL_MS,
  STALE_TIMEOUT_SECONDS,
  ZOMBIE_TIMEOUT_SECONDS,
  RECOVERY_INTERVAL_MS,
};

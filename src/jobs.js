const { randomUUID } = require('crypto');
const { withLock, readStore } = require('./db');
const { getConfig } = require('./config');

const PRIORITY_MAP = {
  low: 0,
  normal: 1,
  high: 2,
  critical: 3,
};

const PRIORITY_NAMES = {
  0: 'low',
  1: 'normal',
  2: 'high',
  3: 'critical',
};

/**
 * Parses priority input into a normalized integer (0-3).
 * @param {string|number} priority 
 * @returns {number}
 */
function parsePriority(priority) {
  if (priority === undefined || priority === null) return 1; // Default: Normal
  if (typeof priority === 'number') {
    return Math.max(0, Math.min(3, Math.floor(priority)));
  }
  const str = String(priority).toLowerCase().trim();
  if (PRIORITY_MAP[str] !== undefined) {
    return PRIORITY_MAP[str];
  }
  const num = parseInt(str, 10);
  if (!isNaN(num)) {
    return Math.max(0, Math.min(3, num));
  }
  return 1;
}

/**
 * Formats a job object for output.
 * @param {object} job 
 * @returns {object}
 */
function formatJob(job) {
  if (!job) return null;
  const prioNum = job.priority !== undefined ? job.priority : 1;
  return {
    id: job.id,
    command: job.command,
    state: job.state,
    priority: prioNum,
    priority_name: PRIORITY_NAMES[prioNum] || 'normal',
    attempts: job.attempts || 0,
    max_retries: job.max_retries !== undefined ? job.max_retries : 3,
    created_at: job.created_at,
    updated_at: job.updated_at,
    metadata: job.metadata || {},
    history: job.history || [],
  };
}

/**
 * Enqueues a job into the store under cross-process lock.
 * 
 * @param {string|object} jobPayload 
 * @param {string} [overridePath]
 * @returns {object}
 */
function enqueueJob(jobPayload, overridePath) {
  let parsedPayload = jobPayload;
  if (typeof jobPayload === 'string') {
    try {
      parsedPayload = JSON.parse(jobPayload);
    } catch (err1) {
      try {
        let fixedStr = jobPayload.trim();
        fixedStr = fixedStr.replace(/([{\s,])([a-zA-Z0-9_]+)\s*:/g, '$1"$2":');
        fixedStr = fixedStr.replace(/:\s*([a-zA-Z0-9_./\- ]+?)\s*([,}])/g, (match, val, suffix) => {
          val = val.trim();
          if (val === 'true' || val === 'false' || val === 'null' || !isNaN(Number(val)) || val.startsWith('"')) {
            return `: ${val}${suffix}`;
          }
          return `: "${val}"${suffix}`;
        });
        parsedPayload = JSON.parse(fixedStr);
      } catch (err2) {
        throw new Error(`Invalid JSON payload: ${err1.message}`);
      }
    }
  }

  if (!parsedPayload || typeof parsedPayload !== 'object') {
    throw new Error('Job payload must be a valid JSON object or string.');
  }

  if (!parsedPayload.command || typeof parsedPayload.command !== 'string' || parsedPayload.command.trim() === '') {
    throw new Error('Job payload must include a non-empty string "command".');
  }

  const id = parsedPayload.id || randomUUID();
  const command = parsedPayload.command;
  const priority = parsePriority(parsedPayload.priority);

  let createdJob = null;

  withLock((store, save) => {
    const existing = store.jobs.find(j => j.id === id);
    if (existing) {
      throw new Error(`Job with ID '${id}' already exists.`);
    }

    const defaultMaxRetries = parseInt((store.config && store.config['max-retries']) || '3', 10);
    const max_retries = parsedPayload.max_retries !== undefined 
      ? parseInt(parsedPayload.max_retries, 10) 
      : defaultMaxRetries;

    const now = new Date().toISOString();

    const newJob = {
      id,
      command,
      state: 'pending',
      priority,
      attempts: 0,
      max_retries,
      run_at: null,
      heartbeated_at: null,
      worker_id: null,
      created_at: now,
      updated_at: now,
      metadata: parsedPayload.metadata || {},
      history: [
        {
          event: 'Created',
          timestamp: now,
          details: `Job created with command "${command}" (Priority: ${PRIORITY_NAMES[priority].toUpperCase()})`
        }
      ]
    };

    store.jobs.push(newJob);
    save(store);
    createdJob = newJob;
  }, overridePath);

  return formatJob(createdJob);
}

/**
 * Retrieves a single job by ID.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {object|null}
 */
function getJobById(id, overridePath) {
  const store = readStore(overridePath);
  const job = store.jobs.find(j => j.id === id);
  return formatJob(job);
}

/**
 * Lists jobs, optionally filtered by state.
 * @param {string} [state] 
 * @param {string} [overridePath]
 * @returns {Array<object>}
 */
function listJobs(state, overridePath) {
  const store = readStore(overridePath);
  let jobs = store.jobs || [];

  if (state) {
    jobs = jobs.filter(j => j.state === state);
  }

  // Sort by priority DESC, then created_at ASC
  jobs.sort((a, b) => {
    const pA = a.priority !== undefined ? a.priority : 1;
    const pB = b.priority !== undefined ? b.priority : 1;
    if (pB !== pA) return pB - pA;
    return new Date(a.created_at) - new Date(b.created_at);
  });

  return jobs.map(formatJob);
}

/**
 * Gets aggregated counts for jobs grouped by state.
 * @param {string} [overridePath]
 * @returns {Record<string, number>}
 */
function getJobStatusSummary(overridePath) {
  const store = readStore(overridePath);
  const jobs = store.jobs || [];

  const summary = {
    pending: 0,
    processing: 0,
    completed: 0,
    failed: 0,
    dead: 0,
    cancelled: 0,
    paused: 0,
  };

  for (const job of jobs) {
    if (summary[job.state] !== undefined) {
      summary[job.state]++;
    }
  }

  return summary;
}

/**
 * Lists jobs currently in Dead Letter Queue (state = 'dead').
 * @param {string} [overridePath]
 * @returns {Array<object>}
 */
function listDlq(overridePath) {
  return listJobs('dead', overridePath);
}

/**
 * Retries a dead job from DLQ.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {object}
 */
function retryDlqJob(id, overridePath) {
  let updatedJob = null;

  withLock((store, save) => {
    const job = store.jobs.find(j => j.id === id);
    if (!job) {
      throw new Error(`Job with ID '${id}' not found.`);
    }

    if (job.state !== 'dead') {
      throw new Error(`Job with ID '${id}' is in state '${job.state}', not 'dead'. Only dead jobs can be retried via DLQ.`);
    }

    const now = new Date().toISOString();
    job.state = 'pending';
    job.attempts = 0;
    job.run_at = null;
    job.heartbeated_at = null;
    job.worker_id = null;
    job.updated_at = now;

    job.history = job.history || [];
    job.history.push({
      event: 'DLQ Retry',
      timestamp: now,
      details: 'Job manually retried from Dead Letter Queue. Attempts reset to 0.'
    });

    save(store);
    updatedJob = job;
  }, overridePath);

  return formatJob(updatedJob);
}

/**
 * Edits a job in DLQ before retrying.
 * @param {string} id 
 * @param {object} edits 
 * @param {string} [overridePath]
 * @returns {object}
 */
function editDlqJob(id, edits, overridePath) {
  let updatedJob = null;

  withLock((store, save) => {
    const job = store.jobs.find(j => j.id === id);
    if (!job) {
      throw new Error(`Job with ID '${id}' not found.`);
    }

    if (job.state !== 'dead') {
      throw new Error(`Job with ID '${id}' is in state '${job.state}', not 'dead'. Only DLQ jobs can be edited.`);
    }

    const now = new Date().toISOString();
    if (edits.command !== undefined && edits.command.trim() !== '') {
      job.command = edits.command.trim();
    }
    if (edits.retries !== undefined) {
      const r = parseInt(edits.retries, 10);
      if (!isNaN(r) && r >= 0) job.max_retries = r;
    }
    if (edits.priority !== undefined) {
      job.priority = parsePriority(edits.priority);
    }
    if (edits.metadata !== undefined) {
      job.metadata = typeof edits.metadata === 'object' ? edits.metadata : JSON.parse(edits.metadata);
    }

    job.updated_at = now;
    job.history = job.history || [];
    job.history.push({
      event: 'DLQ Edited',
      timestamp: now,
      details: `Job parameters updated via DLQ edit.`
    });

    save(store);
    updatedJob = job;
  }, overridePath);

  return formatJob(updatedJob);
}

/**
 * Cancels a pending job.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {object}
 */
function cancelJob(id, overridePath) {
  let updatedJob = null;

  withLock((store, save) => {
    const job = store.jobs.find(j => j.id === id);
    if (!job) {
      throw new Error(`Job with ID '${id}' not found.`);
    }

    if (job.state !== 'pending' && job.state !== 'paused') {
      throw new Error(`Only pending or paused jobs can be cancelled. Job '${id}' is currently '${job.state}'.`);
    }

    const now = new Date().toISOString();
    job.state = 'cancelled';
    job.updated_at = now;
    job.history = job.history || [];
    job.history.push({
      event: 'Cancelled',
      timestamp: now,
      details: 'Job cancelled by user request.'
    });

    save(store);
    updatedJob = job;
  }, overridePath);

  return formatJob(updatedJob);
}

/**
 * Pauses a pending job.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {object}
 */
function pauseJob(id, overridePath) {
  let updatedJob = null;

  withLock((store, save) => {
    const job = store.jobs.find(j => j.id === id);
    if (!job) {
      throw new Error(`Job with ID '${id}' not found.`);
    }

    if (job.state !== 'pending') {
      throw new Error(`Only pending jobs can be paused. Job '${id}' is currently '${job.state}'.`);
    }

    const now = new Date().toISOString();
    job.state = 'paused';
    job.updated_at = now;
    job.history = job.history || [];
    job.history.push({
      event: 'Paused',
      timestamp: now,
      details: 'Job execution paused by user request.'
    });

    save(store);
    updatedJob = job;
  }, overridePath);

  return formatJob(updatedJob);
}

/**
 * Resumes a paused job back to pending.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {object}
 */
function resumeJob(id, overridePath) {
  let updatedJob = null;

  withLock((store, save) => {
    const job = store.jobs.find(j => j.id === id);
    if (!job) {
      throw new Error(`Job with ID '${id}' not found.`);
    }

    if (job.state !== 'paused') {
      throw new Error(`Only paused jobs can be resumed. Job '${id}' is currently '${job.state}'.`);
    }

    const now = new Date().toISOString();
    job.state = 'pending';
    job.updated_at = now;
    job.history = job.history || [];
    job.history.push({
      event: 'Resumed',
      timestamp: now,
      details: 'Job execution resumed by user request.'
    });

    save(store);
    updatedJob = job;
  }, overridePath);

  return formatJob(updatedJob);
}

/**
 * Returns execution attempt history for a job.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {Array<object>}
 */
function getJobHistory(id, overridePath) {
  const job = getJobById(id, overridePath);
  if (!job) {
    throw new Error(`Job with ID '${id}' not found.`);
  }
  return job.history || [];
}

/**
 * Returns formatted visual step-by-step timeline array for a job.
 * @param {string} id 
 * @param {string} [overridePath]
 * @returns {Array<object>}
 */
function getJobTimeline(id, overridePath) {
  const job = getJobById(id, overridePath);
  if (!job) {
    throw new Error(`Job with ID '${id}' not found.`);
  }

  const history = job.history || [];
  return history.map((item, idx) => {
    return {
      Step: idx + 1,
      Event: item.event,
      Timestamp: item.timestamp ? item.timestamp.replace('T', ' ').substring(0, 19) : 'N/A',
      Details: item.details || item.error || 'N/A'
    };
  });
}

/**
 * Calculates comprehensive Queue Performance Metrics.
 * @param {string} [overridePath]
 * @returns {object}
 */
function getQueueMetrics(overridePath) {
  const store = readStore(overridePath);
  const jobs = store.jobs || [];
  const workers = store.workers || [];
  const now = new Date();

  const totalJobs = jobs.length;
  const pendingJobs = jobs.filter(j => j.state === 'pending').length;
  const processingJobs = jobs.filter(j => j.state === 'processing').length;
  const completedJobs = jobs.filter(j => j.state === 'completed').length;
  const failedJobs = jobs.filter(j => j.state === 'failed').length;
  const deadJobs = jobs.filter(j => j.state === 'dead').length;

  // Calculate Average Wait Time (created_at -> first execution / completion)
  let totalWaitTimeMs = 0;
  let waitCount = 0;
  let totalExecTimeMs = 0;
  let execCount = 0;
  let totalAttempts = 0;
  let retryAttempts = 0;

  for (const job of jobs) {
    totalAttempts += (job.attempts || 0);
    if ((job.attempts || 0) > 1) {
      retryAttempts += ((job.attempts || 0) - 1);
    }

    if (job.history && job.history.length > 0) {
      const createdEvent = job.history.find(h => h.event === 'Created');
      const claimEvent = job.history.find(h => h.event === 'Claimed' || h.event === 'Attempt');
      if (createdEvent && claimEvent) {
        const waitMs = new Date(claimEvent.timestamp) - new Date(createdEvent.timestamp);
        if (waitMs >= 0) {
          totalWaitTimeMs += waitMs;
          waitCount++;
        }
      }
    }
  }

  // Calculate worker utilization
  const totalWorkers = workers.length;
  const busyWorkers = workers.filter(w => {
    const lastHb = w.heartbeated_at ? new Date(w.heartbeated_at) : null;
    const isAlive = lastHb && (now - lastHb) <= 15000;
    return isAlive && w.status === 'BUSY';
  }).length;

  const utilizationPct = totalWorkers > 0 ? Math.round((busyWorkers / totalWorkers) * 100) : 0;

  // Calculate throughput (completed jobs in last 60s)
  const oneMinAgo = new Date(now.getTime() - 60000);
  const recentCompleted = jobs.filter(j => j.state === 'completed' && new Date(j.updated_at) >= oneMinAgo).length;
  const jobsPerSec = (recentCompleted / 60).toFixed(2);

  const avgWaitSec = waitCount > 0 ? (totalWaitTimeMs / waitCount / 1000).toFixed(2) + 's' : 'N/A';
  const retryRatePct = totalAttempts > 0 ? ((retryAttempts / totalAttempts) * 100).toFixed(1) + '%' : '0.0%';
  const failureRatePct = (completedJobs + deadJobs) > 0 
    ? ((deadJobs / (completedJobs + deadJobs)) * 100).toFixed(1) + '%' 
    : '0.0%';

  return {
    'Jobs/sec (Throughput)': jobsPerSec,
    'Average Wait Time': avgWaitSec,
    'Queue Length': pendingJobs + processingJobs,
    'Pending Jobs': pendingJobs,
    'Processing Jobs': processingJobs,
    'Completed Jobs': completedJobs,
    'DLQ Size (Dead)': deadJobs,
    'Worker Utilization': `${utilizationPct}% (${busyWorkers}/${totalWorkers} Busy)`,
    'Retry Rate': retryRatePct,
    'Failure Rate': failureRatePct,
  };
}

module.exports = {
  formatJob,
  enqueueJob,
  getJobById,
  listJobs,
  getJobStatusSummary,
  listDlq,
  retryDlqJob,
  editDlqJob,
  cancelJob,
  pauseJob,
  resumeJob,
  getJobHistory,
  getJobTimeline,
  getQueueMetrics,
  PRIORITY_MAP,
  PRIORITY_NAMES,
};

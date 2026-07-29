const { Command } = require('commander');
const { 
  enqueueJob, 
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
  getQueueMetrics 
} = require('./jobs');
const { setConfig, getAllConfig, getDetailedConfigTable } = require('./config');
const { 
  startWorkers, 
  stopWorkers, 
  scaleWorkers, 
  getWorkersDashboard, 
  getWorkerMetrics, 
  getWorkerHealth 
} = require('./worker');

const isColorSupported = process.stdout.isTTY && !process.env.NO_COLOR;

const colors = {
  bold: (s) => isColorSupported ? `\x1b[1m${s}\x1b[22m` : s,
  green: (s) => isColorSupported ? `\x1b[32m${s}\x1b[39m` : s,
  red: (s) => isColorSupported ? `\x1b[31m${s}\x1b[39m` : s,
  yellow: (s) => isColorSupported ? `\x1b[33m${s}\x1b[39m` : s,
  cyan: (s) => isColorSupported ? `\x1b[36m${s}\x1b[39m` : s,
  blue: (s) => isColorSupported ? `\x1b[34m${s}\x1b[39m` : s,
  dim: (s) => isColorSupported ? `\x1b[2m${s}\x1b[22m` : s,
};

function formatStatusIcon(status) {
  const s = String(status).toUpperCase();
  if (s.includes('BUSY')) return colors.yellow(`⚡ BUSY`);
  if (s.includes('IDLE')) return colors.green(`🟢 IDLE`);
  if (s.includes('ZOMBIE') || s.includes('STALE')) return colors.yellow(`🟠 ZOMBIE`);
  if (s.includes('DEAD')) return colors.red(`💀 DEAD`);
  return status;
}

function createProgram() {
  const program = new Command();

  program
    .name('queuectl')
    .description('Production-Grade CLI Job Queue System')
    .version('2.1.0');

  // queuectl enqueue '<json>' [--priority <prio>]
  program
    .command('enqueue <jsonPayload>')
    .description('Enqueue a job using JSON string payload')
    .option('--priority <level>', 'Set job priority (low, normal, high, critical)', 'normal')
    .action((jsonPayload, options) => {
      try {
        let payload = jsonPayload;
        if (options.priority && options.priority !== 'normal') {
          try {
            const obj = JSON.parse(jsonPayload);
            obj.priority = options.priority;
            payload = JSON.stringify(obj);
          } catch (e) {}
        }
        const job = enqueueJob(payload);
        console.log(`${colors.green('✔')} ${colors.bold('Job enqueued successfully:')} ${colors.cyan(job.id)} [Priority: ${colors.yellow(job.priority_name.toUpperCase())}]`);
      } catch (err) {
        console.error(`${colors.red('✖ Error:')} ${err.message}`);
        process.exit(1);
      }
    });

  // worker subcommands
  const workerCmd = program
    .command('worker')
    .description('Manage queue workers and auto-scaling');

  workerCmd
    .command('start')
    .description('Start worker supervisor loop in foreground')
    .option('--count <number>', 'Number of worker processes/threads to run', '1')
    .option('--autoscale', 'Enable dynamic queue-depth auto-scaling')
    .action((options) => {
      const count = parseInt(options.count, 10);
      if (isNaN(count) || count < 1) {
        console.error(`${colors.red('✖ Error:')} --count must be a positive integer.`);
        process.exit(1);
      }
      startWorkers(count, !!options.autoscale);
    });

  workerCmd
    .command('scale <targetOrDelta>')
    .description('Manually scale live worker pool count (e.g. 4, +2, -1)')
    .action((targetOrDelta) => {
      try {
        const newTarget = scaleWorkers(targetOrDelta);
        console.log(`${colors.green('✔')} ${colors.bold('Worker pool target updated to:')} ${colors.cyan(newTarget)} worker(s).`);
      } catch (err) {
        console.error(`${colors.red('✖ Error scaling workers:')} ${err.message}`);
        process.exit(1);
      }
    });

  workerCmd
    .command('stop')
    .description('Stop active workers running in another process')
    .action(() => {
      stopWorkers();
    });

  // queuectl workers
  program
    .command('workers')
    .description('Display active worker dashboard and telemetry metrics')
    .option('--json', 'Print raw JSON worker telemetry array to stdout')
    .action((options) => {
      try {
        const dashboard = getWorkersDashboard();
        if (options.json) {
          process.stdout.write(JSON.stringify(dashboard, null, 2) + '\n');
        } else {
          if (dashboard.length === 0) {
            console.log(colors.yellow('No active workers registered.'));
            return;
          }
          console.log(`\n${colors.bold(colors.cyan(`=== Queuectl Worker Dashboard (${dashboard.length} active) ===`))}`);
          
          const formatted = dashboard.map(w => ({
            'Worker ID': w['Worker ID'],
            'PID': w['PID'],
            'Status': formatStatusIcon(w['Status']),
            'Current Job': w['Current Job'],
            'Jobs Completed': w['Jobs Completed'],
            'Jobs Failed': w['Jobs Failed'],
            'Heartbeat Age': w['Heartbeat Age'],
            'Average Runtime': w['Average Runtime'],
          }));

          console.table(formatted);
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error displaying worker dashboard:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl metrics
  const metricsCmd = program
    .command('metrics')
    .description('System and worker metrics telemetry');

  metricsCmd
    .command('workers')
    .description('Display worker performance metrics')
    .option('--json', 'Output raw JSON metrics to stdout')
    .action((options) => {
      try {
        const metrics = getWorkerMetrics();
        if (options.json) {
          process.stdout.write(JSON.stringify(metrics, null, 2) + '\n');
        } else {
          if (metrics.length === 0) {
            console.log(colors.yellow('No worker telemetry metrics available.'));
            return;
          }
          console.log(`\n${colors.bold(colors.cyan(`=== Worker Performance Metrics ===`))}`);
          console.table(metrics);
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error displaying worker metrics:')} ${err.message}`);
        process.exit(1);
      }
    });

  metricsCmd
    .command('queue')
    .description('Display queue throughput and health metrics')
    .option('--json', 'Output raw JSON metrics to stdout')
    .action((options) => {
      try {
        const metrics = getQueueMetrics();
        if (options.json) {
          process.stdout.write(JSON.stringify(metrics, null, 2) + '\n');
        } else {
          console.log(`\n${colors.bold(colors.cyan(`=== Queue Performance Metrics ===`))}`);
          console.table(metrics);
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error displaying queue metrics:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl monitor (live 1s refresh)
  program
    .command('monitor')
    .description('Live TUI queue monitor refreshing every second')
    .action(() => {
      function render() {
        if (process.stdout.isTTY) {
          process.stdout.write('\x1Bc');
        }
        const summary = getJobStatusSummary();
        const workers = getWorkersDashboard();
        const qMetrics = getQueueMetrics();
        const config = getAllConfig();

        const activeCount = workers.filter(w => w.Status !== 'DEAD').length;
        const targetCount = config['target_workers'] || String(activeCount || 1);
        const isAutoscaleOn = config['autoscale'] === 'true';

        console.log(colors.bold(colors.cyan(`========================================================================`)));
        console.log(colors.bold(colors.cyan(`                     QUEUECTL LIVE SYSTEM MONITOR                       `)));
        console.log(colors.bold(colors.cyan(`========================================================================`)));
        console.log(`${colors.bold('Workers Active:')} ${colors.green(activeCount)}   |   ${colors.bold('Target Workers:')} ${colors.cyan(targetCount)}   |   ${colors.bold('Auto Scaling:')} ${isAutoscaleOn ? colors.green('ON') : colors.yellow('OFF')}`);
        console.log(`------------------------------------------------------------------------`);
        console.log(`${colors.bold('Pending:')} ${colors.yellow(summary.pending)}   |   ${colors.bold('Processing:')} ${colors.blue(summary.processing)}   |   ${colors.bold('Paused:')} ${colors.dim(summary.paused)}   |   ${colors.bold('Cancelled:')} ${colors.dim(summary.cancelled)}   |   ${colors.bold('Completed:')} ${colors.green(summary.completed)}   |   ${colors.bold('Dead (DLQ):')} ${colors.red(summary.dead)}`);
        console.log(`------------------------------------------------------------------------`);
        console.log(`${colors.bold('Throughput:')} ${colors.green(qMetrics['Jobs/sec (Throughput)'] + ' jobs/sec')}   |   ${colors.bold('Retry Rate:')} ${colors.yellow(qMetrics['Retry Rate'])}   |   ${colors.bold('Failure Rate:')} ${colors.red(qMetrics['Failure Rate'])}   |   ${colors.bold('Utilization:')} ${colors.cyan(qMetrics['Worker Utilization'])}`);
        console.log(`------------------------------------------------------------------------`);

        if (workers.length === 0) {
          console.log(colors.dim('No active workers running. Run: queuectl worker start --count 3'));
        } else {
          workers.forEach(w => {
            const icon = formatStatusIcon(w.Status);
            console.log(`  Worker ${colors.cyan(w['Worker ID'])} [PID ${w.PID}] -> ${icon} ${w.Status === 'BUSY' ? `(Job: ${w['Current Job']})` : ''} [Heartbeat: ${w['Heartbeat Age']}]`);
          });
        }
        console.log(`\n${colors.dim('Press Ctrl+C to exit live monitor.')}`);
      }

      render();
      setInterval(render, 1000);
    });

  // queuectl status
  program
    .command('status')
    .description('Display status overview of queue and workers')
    .action(() => {
      try {
        const summary = getJobStatusSummary();
        const config = getAllConfig();

        console.log(colors.bold(colors.cyan('\n=== Queue Status Overview ===')));
        console.log(`Pending:    ${colors.yellow(summary.pending)}`);
        console.log(`Processing: ${colors.blue(summary.processing)}`);
        console.log(`Completed:  ${colors.green(summary.completed)}`);
        console.log(`Failed:     ${colors.yellow(summary.failed)}`);
        console.log(`Dead (DLQ): ${colors.red(summary.dead)}`);
        console.log(`Cancelled:  ${colors.dim(summary.cancelled)}`);
        console.log(`Paused:     ${colors.dim(summary.paused)}`);
        console.log(colors.bold(colors.cyan('\n=== Configuration ===')));
        console.log(`Max Retries:    ${config['max-retries'] || '3'}`);
        console.log(`Backoff Base:   ${config['backoff-base'] || '2'}`);
        console.log(`Target Workers: ${config['target_workers'] || '1'}`);
        console.log(`Auto Scaling:   ${config['autoscale'] || 'false'}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error fetching status:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl list [--state <state>] [--json]
  program
    .command('list')
    .description('List jobs by state')
    .option('--state <state>', 'Filter jobs by state (pending, processing, completed, failed, dead, cancelled, paused)')
    .option('--json', 'Print ONLY raw JSON array to stdout')
    .action((options) => {
      try {
        const jobs = listJobs(options.state);
        if (options.json) {
          process.stdout.write(JSON.stringify(jobs, null, 2) + '\n');
        } else {
          if (jobs.length === 0) {
            console.log(colors.yellow('No jobs found.'));
            return;
          }
          console.log(`Found ${jobs.length} job(s):`);
          console.table(jobs);
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error listing jobs:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl dlq list
  // queuectl dlq retry <id>
  // queuectl dlq edit <id>
  const dlqCmd = program
    .command('dlq')
    .description('Manage Dead Letter Queue');

  dlqCmd
    .command('list')
    .description('List dead jobs in the DLQ')
    .action(() => {
      try {
        const deadJobs = listDlq();
        if (deadJobs.length === 0) {
          console.log(colors.green('DLQ is empty.'));
          return;
        }
        console.log(colors.bold(colors.red(`Dead Letter Queue (${deadJobs.length} job(s)):`)));
        console.table(deadJobs);
      } catch (err) {
        console.error(`${colors.red('✖ Error listing DLQ:')} ${err.message}`);
        process.exit(1);
      }
    });

  dlqCmd
    .command('retry <id>')
    .description('Retry a dead job from DLQ (resets state to pending and attempts to 0)')
    .action((id) => {
      try {
        const job = retryDlqJob(id);
        console.log(`${colors.green('✔')} ${colors.bold(`Job '${job.id}' reset to pending state with 0 attempts.`)}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error retrying job:')} ${err.message}`);
        process.exit(1);
      }
    });

  dlqCmd
    .command('edit <id>')
    .description('Edit command, retries, priority, or metadata of a dead job in DLQ')
    .option('--command <string>', 'New command to execute')
    .option('--retries <number>', 'New max retries limit')
    .option('--priority <level>', 'New priority level (low, normal, high, critical)')
    .option('--metadata <json>', 'JSON metadata string')
    .action((id, options) => {
      try {
        const job = editDlqJob(id, options);
        console.log(`${colors.green('✔')} ${colors.bold(`DLQ Job '${job.id}' updated successfully.`)}`);
        console.log(`Run 'queuectl dlq retry ${job.id}' to execute updated job.`);
      } catch (err) {
        console.error(`${colors.red('✖ Error editing DLQ job:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl history <jobId>
  program
    .command('history <jobId>')
    .description('Display attempt history and execution logs for a job')
    .option('--json', 'Output raw JSON history array to stdout')
    .action((jobId, options) => {
      try {
        const history = getJobHistory(jobId);
        if (options.json) {
          process.stdout.write(JSON.stringify(history, null, 2) + '\n');
        } else {
          console.log(colors.bold(colors.cyan(`\n=== Execution History for Job '${jobId}' ===`)));
          console.table(history);
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error fetching job history:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl timeline <jobId>
  program
    .command('timeline <jobId>')
    .description('Display visual step-by-step state progression timeline for a job')
    .action((jobId) => {
      try {
        const timeline = getJobTimeline(jobId);
        console.log(colors.bold(colors.cyan(`\n=== Job Timeline Progression for '${jobId}' ===\n`)));
        timeline.forEach((step, idx) => {
          const arrow = idx < timeline.length - 1 ? '  ↓' : '';
          console.log(`[Step ${step.Step}] ${colors.bold(colors.green(step.Event))} (${colors.dim(step.Timestamp)})\n        └─ ${step.Details}`);
          if (arrow) console.log(colors.yellow(arrow));
        });
      } catch (err) {
        console.error(`${colors.red('✖ Error displaying job timeline:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl cancel <jobId>
  program
    .command('cancel <jobId>')
    .description('Cancel a pending job')
    .action((jobId) => {
      try {
        const job = cancelJob(jobId);
        console.log(`${colors.green('✔')} ${colors.bold(`Job '${job.id}' has been cancelled.`)}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error cancelling job:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl pause <jobId>
  program
    .command('pause <jobId>')
    .description('Pause a pending job')
    .action((jobId) => {
      try {
        const job = pauseJob(jobId);
        console.log(`${colors.yellow('⏸')} ${colors.bold(`Job '${job.id}' paused.`)}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error pausing job:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl resume <jobId>
  program
    .command('resume <jobId>')
    .description('Resume a paused job back to pending')
    .action((jobId) => {
      try {
        const job = resumeJob(jobId);
        console.log(`${colors.green('✔')} ${colors.bold(`Job '${job.id}' resumed to pending state.`)}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error resuming job:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl health
  program
    .command('health')
    .description('Display worker health analysis and heartbeat diagnostics')
    .option('--json', 'Output raw JSON health summary to stdout')
    .action((options) => {
      try {
        const health = getWorkerHealth();
        if (options.json) {
          process.stdout.write(JSON.stringify(health, null, 2) + '\n');
        } else {
          console.log(colors.bold(colors.cyan('\n=== Worker Health Diagnostic Summary ===')));
          console.log(`${colors.bold('Total Workers:')} ${health.total_workers}`);
          console.log(`${colors.bold('Busy Workers:')}  ${colors.yellow('⚡ ' + health.busy_workers)}`);
          console.log(`${colors.bold('Idle Workers:')}  ${colors.green('🟢 ' + health.idle_workers)}`);
          console.log(`${colors.bold('Zombie/Stale:')} ${colors.yellow('🟠 ' + health.zombie_workers)}`);
          console.log(`${colors.bold('Dead Workers:')}  ${colors.red('💀 ' + health.dead_workers)}`);
          
          console.log(colors.bold(colors.cyan('\n=== Heartbeat Configuration ===')));
          console.log(`Heartbeat Tick Interval: ${health.heartbeat_config.heartbeat_interval}`);
          console.log(`Zombie Timeout Threshold: ${health.heartbeat_config.zombie_threshold}`);
          console.log(`Dead Recovery Threshold:  ${health.heartbeat_config.dead_threshold}`);

          console.log(colors.bold(colors.cyan('\n=== Diagnostic Rules & Explanations ===')));
          Object.entries(health.diagnostic_rules).forEach(([state, desc]) => {
            console.log(`  ${formatStatusIcon(state)}: ${desc}`);
          });

          if (health.workers.length > 0) {
            console.log(colors.bold(colors.cyan('\n=== Registered Workers State ===')));
            const formatted = health.workers.map(w => ({
              'Worker ID': w['Worker ID'],
              'PID': w['PID'],
              'Health State': formatStatusIcon(w['Health State']),
              'Heartbeat Age': w['Heartbeat Age'],
              'Current Job': w['Current Job'],
              'Diagnostic': w['Diagnostic']
            }));
            console.table(formatted);
          }
        }
      } catch (err) {
        console.error(`${colors.red('✖ Error checking worker health:')} ${err.message}`);
        process.exit(1);
      }
    });

  // queuectl config (show / set)
  const configCmd = program
    .command('config')
    .description('Manage queuectl configuration and system constants');

  configCmd
    .command('show')
    .alias('list')
    .description('Display all configuration settings and system parameters in a formatted table')
    .action(() => {
      try {
        const configTable = getDetailedConfigTable();
        console.log(colors.bold(colors.cyan('\n=== Queuectl System Configuration & Constants ===')));
        console.table(configTable);
      } catch (err) {
        console.error(`${colors.red('✖ Error fetching config:')} ${err.message}`);
        process.exit(1);
      }
    });

  configCmd
    .command('set <key> <value>')
    .description('Set configuration key (max-retries, backoff-base, target_workers, autoscale)')
    .action((key, value) => {
      try {
        setConfig(key, value);
        console.log(`${colors.green('✔')} ${colors.bold(`Configuration '${key}' set to '${value}'.`)}`);
      } catch (err) {
        console.error(`${colors.red('✖ Error setting config:')} ${err.message}`);
        process.exit(1);
      }
    });

  return program;
}

module.exports = {
  createProgram,
};

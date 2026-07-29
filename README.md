# queuectl - Production-Grade CLI Job Queue System

`queuectl` is a production-grade background job queue system built in Node.js using Commander.js and atomic cross-process file-locking. It provides robust CLI-based job lifecycle management, multi-worker process concurrency, exponential backoff retries, Dead Letter Queue (DLQ) operations, and crash recovery guarantees.

---


Demo Link:- https://drive.google.com/file/d/1KFH_RMoISFwxhRjmHk_Zbesp5DM4WQwj/view?usp=sharing

## Technical Stack & Architecture

- **Language & Runtime**: Node.js (v18+)
- **CLI Framework**: [Commander.js](https://github.com/tj/commander.js)
- **Persistence & Concurrency**: JSON document store (`.queuectl/store.json`) protected by `proper-lockfile` atomic cross-process file locking.
- **Process Model**: Multi-worker supervisor supporting parallel job execution with graceful shutdown signal handling (`SIGTERM`/`SIGINT`).

---

## Installation & Setup

1. **Clone the repository and install dependencies**:
   ```bash
   git clone <repository-url>
   cd backend_queuectl
   npm install
   ```

2. **Link CLI globally (Optional)**:
   ```bash
   npm link
   ```
   *Alternatively, run directly via `node bin/queuectl.js`.*

---

## CLI Command Usage & Examples

### 1. Enqueue Jobs (`enqueue`)
Enqueues a job into the queue using a JSON string payload. Supports optional custom `id` and `max_retries`.

```bash
# Enqueue a job with auto-generated UUID
queuectl enqueue '{"command":"echo hello world"}'

# Enqueue a job with custom ID and explicit max retries
queuectl enqueue '{"id":"job1","command":"sleep 2","max_retries":3}'
```

### 2. View Queue Status (`status`)
Displays a summary count of jobs grouped by state (`pending`, `processing`, `completed`, `failed`, `dead`) and system configuration settings.

```bash
queuectl status
```

### 3. List Jobs (`list`)
Lists queued jobs with optional filtering by state. Supports `--json` flag to print ONLY raw JSON array to stdout for script pipelines.

```bash
# Table list of pending jobs
queuectl list --state pending

# Raw JSON array output (STRICT CONTRACT: prints ONLY JSON array)
queuectl list --state pending --json
```

### 4. Start Worker Supervisor (`worker start`)
Runs N worker process loops in the FOREGROUND. Blocks until stopped.

```bash
# Start worker supervisor running 3 concurrent worker processes
queuectl worker start --count 3
```

### 5. Stop Workers Gracefully (`worker stop`)
Sends a graceful stop signal to running workers from a DIFFERENT terminal or process. Running jobs complete before workers exit cleanly.

```bash
# Run from a separate terminal
queuectl worker stop
```

### 6. Dead Letter Queue (`dlq list` & `dlq retry`)
Manage jobs that failed all retry attempts.

```bash
# List jobs currently in DLQ (state: dead)
queuectl dlq list

# Retry a dead job (resets attempts to 0 and state to pending)
queuectl dlq retry job1
```

### 7. Configure System Settings (`config set`)
Dynamically set global configuration values (`max-retries`, `backoff-base`).

```bash
# Set maximum retry budget for new jobs
queuectl config set max-retries 3

# Set exponential backoff base multiplier (delay = base ^ attempts seconds)
queuectl config set backoff-base 2
```

---

## Configuration Change Scope Rules

- **`max-retries`**: Config setting sets the default retry budget snapshot on **newly enqueued jobs** at enqueue time (`job.max_retries`). Existing enqueued jobs retain their initial snapshotted `max_retries` value to preserve per-job contract stability.
- **`backoff-base`**: Global configuration read dynamically when calculating exponential backoff delay ($\text{delay} = \text{base}^{\text{attempts}}$) upon job failure. Thus, updating `backoff-base` immediately applies to all future backoff retries across both existing and newly enqueued jobs.

---

## Live CLI Demo Script & Video Link

### Automated Terminal Walkthrough
Run the included automated walkthrough script to demonstrate the full CLI workflow live:

```bash
node demo.js
```

### Video Demo Link Placeholder
> **CLI Demonstration Video**: `[Insert Video URL Here - e.g. https://asciinema.org/a/demo-id or YouTube]`
>
> *Recording Instructions*: To record your own terminal session for submission:
> 1. Run `npx asciinema rec queuectl_demo.cast` (or use OBS / Loom).
> 2. Execute `node demo.js` or walk through the commands manually: `enqueue` -> `status` -> `worker start` -> `worker stop` -> `dlq list` -> `dlq retry`.
> 3. Save and insert your video link above.

---

## Running Automated Tests

`queuectl` includes a comprehensive test suite using Node.js built-in test runner (`node --test`).

```bash
npm test
```

### Test Coverage Highlights:
- **`tests/db.test.js`**: File store creation and cross-process file-locking.
- **`tests/jobs.test.js`**: Job schema validation, listing, status summary, DLQ retry, and configuration scope rules.
- **`tests/worker.test.js`**: Atomic job claiming across workers, shell execution, exponential backoff delay calculation, and crash recovery of stale jobs.
- **`tests/cli.test.js`**: Full CLI end-to-end integration tests.

---

## Architectural Decisions & Interview Q&A

Detailed answers to technical design questions regarding atomic locking, crash recovery step-by-step, DLQ retry justification, worker stop signaling trade-offs, and extensibility for priorities are documented in [DECISIONS.md](file:///c:/Users/varsh/backend_queuectl/DECISIONS.md).

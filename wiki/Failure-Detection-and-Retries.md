# Failure detection and retries

This page describes how cronstable decides whether a job run failed (`failsWhen` and `successExitCodes`), the exact precedence order of failure reasons, the retry mechanism with exponential backoff (`onFailure.retry`), and when each of the three report hooks (`onFailure`, `onPermanentFailure`, `onSuccess`) fires.

## Overview

After a job process exits, cronstable computes a single failure reason from the run's exit code and captured output. If the reason is nonempty, the run *failed*. Otherwise it *succeeded*.

A failure triggers `onFailure` reporting. If a retry is configured and not yet exhausted, the daemon schedules another run after a backoff delay. When retries are exhausted, or none was configured, `onPermanentFailure` reporting fires. A success cancels any pending retry and fires `onSuccess` reporting.

## Determining failure: `failsWhen`

`failsWhen` is a per-job (or per-`defaults`) block of four booleans. `RunningJob.fail_reason` (`cronstable/job.py`) evaluates it after the process exits and its streams have been read.

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `producesStdout` | Bool | `false` | If true, any captured standard output marks the run as failed. |
| `producesStderr` | Bool | `true` | If true, any captured standard error marks the run as failed. |
| `nonzeroReturn` | Bool | `true` | If true, an exit code that [`successExitCodes`](#success-exit-codes) leaves out marks the run as failed. By default, that is every code other than `0`. |
| `always` | Bool | `false` | If true, the run always counts as failed, regardless of exit code or output. |

In the strictyaml schema (`cronstable/config.py`), every key of a `failsWhen` map is `Opt(...)`. Defaults come from `DEFAULT_CONFIG["failsWhen"]` and are merged in before a `failsWhen` block is applied, so a partial `failsWhen` block inherits the defaults for the keys it omits. A `defaults:` block merges the same way: a job's `failsWhen` block overrides the keys it sets and inherits the others from `defaults:`. For example, the following block stops stderr output from failing a run and keeps the inherited value of each other key:

```yaml
failsWhen:
  producesStderr: false
```

Output detection considers both retained and discarded lines. A stream counts as nonempty if it has saved content *or* if any lines were discarded (`saveLimit` exhausted, or `saveLimit: 0`). For how `captureStdout`/`captureStderr` and `saveLimit` govern what is captured, see [output capturing](Output-Capturing).

An uncaptured stream cannot produce a failure reason. `producesStderr` fires only when `captureStderr` is enabled, and `producesStdout` fires only when `captureStdout` is enabled.

### Success exit codes

Some programs exit with a nonzero code after a run that worked. `grep` exits with `1` when it finds no match, `diff` exits with `1` when its inputs differ, `rsync` exits with `24` when a source file vanishes during the transfer, and `robocopy` exits with a code from `0` to `7` when it meets no copy error. `successExitCodes` is a per-job (or per-`defaults`) list of the exit codes that pass the `nonzeroReturn` test. The default list holds only `0`.

```yaml
jobs:
  - name: scan-log
    command: grep -c ERROR /var/log/app.log
    schedule: "*/15 * * * *"
    successExitCodes:
      - 0
      - 1
```

This job passes when `grep` exits with `0` or `1`, and fails when it exits with `2`, which `grep` returns for an error such as a file it cannot read. Setting `nonzeroReturn: false` instead would pass every exit code, including the `2`.

The list follows these rules:

- The list is exact. A code passes only when the list holds it, and that includes `0`: a list whose only entry is `1` makes exit code `0` a failure.
- Each code is an integer from `0` to `255`, and a code outside that range is a `ConfigError` at load. cronstable reads the list as a set: it takes the codes in any order and counts a repeated code once.
- A job's list replaces the list that it inherits. The codes from a `defaults:` block are not added to the job's own, so a job can leave out a code that `defaults:` accepts (see [merge semantics](Includes-and-Defaults#successexitcodes-replaces-does-not-append)).
- Only the exit-code test changes. With `nonzeroReturn: false`, no exit code fails the run, whatever the list holds. `producesStdout`, `producesStderr`, `always`, and a [`verify`](Result-Verification) check apply as they do for any other run, and the `verify` command itself passes only with exit code `0`.
- A listed nonzero code passes only for a command that started and exited by itself. A command that could not start fails even when the list holds `127`, the exit code that such a run is recorded with. A run that cronstable terminated never passes through the list: a run that `executionTimeout` ended fails with code `-100`, and a canceled run stays canceled, including on Windows, where a terminated process exits with code `1`. A run killed at its [memory cap](Resource-Limits#memory) fails whatever `failsWhen` and the list say, and a run killed by a signal has a negative exit code, which a list cannot hold.
- A run that passes with a nonzero code is a success. Its record keeps the exit code that the command returned, `onSuccess` fires, and the dashboards show the run as a success.

A list that holds `126` or `127` logs a warning when the configuration loads. A shell exits with `126` for a file that it cannot run and with `127` for a command that it cannot find, so with either code in the list a broken command line ends the run as a success:

```text
job 'scan-log': successExitCodes holds 127. A shell exits with 126 for a file it cannot run and 127 for a command it cannot find, so a broken command would end the run as a success. List only the codes that the program returns for a run that worked
```

The list is part of the [job-set ID](Job-Set-ID) when it differs from the default. [DAG tasks](Orchestration-and-DAGs) accept `successExitCodes` as a launch field and inherit it from `defaults:`. A task that lists one code under both `skipExitCodes` and `successExitCodes` is a `ConfigError`, because the skip is decided first (see [conditional branching](Orchestration-and-DAGs#conditional-branching)).

### Precedence order

`fail_reason` returns the first matching condition, in this fixed order, or `None` if none match:

1. A [`verify`](Result-Verification) check failed -> `"verification failed: <reason>"`.
2. `always` is true -> `"configured to mark every run as failed (failsWhen.always)"`.
3. `nonzeroReturn` is true and [`successExitCodes`](#success-exit-codes) does not list the exit code -> `"command exited with code <n>"`. When the list differs from the default and the command exited by itself, the reason also names the accepted codes: `"command exited with code 2 (successExitCodes accepts 0, 1)"`.
4. `producesStdout` is true and stdout is nonempty or any stdout lines were discarded -> `"command wrote to stdout (configured to count as a failure)"`.
5. `producesStderr` is true and stderr is nonempty or any stderr lines were discarded -> `"command wrote to stderr (configured to count as a failure)"`.

The first match wins, and later conditions are not evaluated. Report templates receive the resulting string as the `fail_reason` variable, and the shell reporter receives it as `CRONSTABLE_FAIL_REASON`. The boolean `failed` is `fail_reason is not None`.

### Special exit codes

The runtime, not the child process, sets two synthetic exit codes:

- **`127`**: the subprocess could not be launched at all, for example because the command does not exist or the argv could not be encoded. `RunningJob` sets `start_failed` and, in `wait()`, assigns `retcode = 127`, so the run counts as an ordinary failure instead of raising an internal error. With the default `nonzeroReturn: true`, this is a failure, even when `successExitCodes` lists `127`.
- **`-100`**: the run exceeded its `executionTimeout` and was canceled. `wait()` sets `retcode = -100` before terminating the process. The code replaces the process's own exit code, so it also marks a run whose own process exited by itself (for example with code 0) while a process that it started held a captured stream open past the deadline. With the default `nonzeroReturn: true`, this is a failure. See [concurrency and timeouts](Concurrency-and-Timeouts#execution-timeout).

A run canceled to make way for a newer instance (`concurrencyPolicy: Replace`) is marked `replaced` and is *not* evaluated for failure, reported, or retried.

### Example

```yaml
jobs:
  - name: strict-job
    command: ./run.sh
    schedule: "*/5 * * * *"
    captureStdout: true
    captureStderr: true
    failsWhen:
      producesStdout: false
      producesStderr: true
      nonzeroReturn: true
      always: false
```

## Retries: `onFailure.retry`

Configure retries under `onFailure.retry`. Retry orchestration lives in `cronstable/cron.py` (`launch_scheduled_job`, `handle_job_failure`, `schedule_retry_job`, `cancel_job_retries`). The per-job backoff state is `JobRetryState` in `cronstable/job.py`.

Retry state is kept in memory by default, so restarting the daemon discards pending retries. Configure a `state:` section to preserve them across restarts (see "Restart-surviving retries" later). With a shared store and leader election, another node can take over the remaining retry attempts when it becomes the job's owner (see "Cross-node retry resume" later).

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `maximumRetries` | Int | `0` | Number of retries after the initial failed run. `0` disables retrying. `-1` retries forever. |
| `initialDelay` | Float | `1` | Delay in seconds before the first retry |
| `maximumDelay` | Float | `300` | Upper bound in seconds on the backoff delay |
| `backoffMultiplier` | Float | `2` | Factor the delay is multiplied by after each retry |

In the schema, the `retry` map and each of its four keys are optional (`Opt(...)`). The preceding `DEFAULT_CONFIG` values are merged in before a `retry` block is applied, so a job that omits `retry` gets these defaults, and a partial `retry` block inherits the defaults for the keys it omits. A `defaults:` block merges the same way: a job's `retry` block overrides the keys it sets and inherits the others from `defaults:`. For example, the following block retries a failed run up to three times. The delays keep their defaults, so the retries wait 1, 2, and 4 seconds:

```yaml
onFailure:
  retry:
    maximumRetries: 3
```

`maximumRetries` is inherited like the other keys. A block that sets only delays retries a failed run only when a `defaults:` block sets a nonzero `maximumRetries`, because the built-in default of `0` disables retrying.

`JobConfig._validate_numeric_ranges` validates the numeric ranges of the merged block, so it also checks the keys that a partial block inherits, and raises `ConfigError` on violation:

- `maximumRetries >= -1`
- `initialDelay >= 0`
- `maximumDelay > 0`
- `backoffMultiplier > 0`

### Exponential backoff

`JobRetryState.next_delay()` returns the current delay, then advances it for the next retry:

```
delay      = current delay (returned, used to sleep)
next delay = min(current delay * backoffMultiplier, maximumDelay)
```

The first retry waits `initialDelay`. Each later retry waits the previous delay times `backoffMultiplier`, capped at `maximumDelay`. With `initialDelay: 1`, `backoffMultiplier: 2`, and `maximumDelay: 30`, the delay sequence is 1, 2, 4, 8, 16, 30, 30, ... seconds. The retry counter (`count`) increments on each `next_delay()` call.

The delay sequence depends only on the retry configuration and attempt number. A saved retry can therefore resume at the same attempt and delay after a daemon restart (see "Restart-surviving retries" later).

### Retry lifecycle

- A retry state exists only when `maximumRetries` is truthy (nonzero). With `maximumRetries: 0`, no state is created and a failed run goes straight to permanent failure.
- A scheduled fire ends the job's retry sequence (`cancel_job_retries(name)`) and creates a fresh `JobRetryState`, so a scheduled run resets any in-progress retry sequence for that job. For a job with no `pool`, the launch does this under the per-job launch lock, after the `Forbid` check and before a `Replace` launch cancels the running instances. A fire that `concurrencyPolicy: Forbid` drops because an instance of the job on this node is still running therefore leaves the retry sequence as it is: the running instance keeps its retries and schedules the next one when it fails, a retry that is already pending stays pending, and the fire creates no retry state. This holds whichever launch started the running instance: a scheduled fire, a retry attempt, a manual start, or a catch-up run. A scheduled fire of a [pooled](Resource-Pools) job ends the retry sequence before it queues its own entry. The `@reboot` run of a job with `maximumRetries: -1` ends it in the same write that queues the entry. If an entry of the job on this host still waits or runs, that entry counts as the `@reboot` run and keeps its retries. When the pool admits the job's earlier queue entry while that is under way, the admitted run starts with the retries of its entry and the fire ends them, so a failure of that run is a permanent failure, as it is for a run of the pooled job that the fire finds already running. The fire's own entry waits with a fresh retry sequence and is admitted with it. A manually triggered run (`POST /jobs/{name}/start`, see the [HTTP control API](HTTP-API)) goes through `maybe_launch_job` directly. It does *not* reset or create retry state, and reuses whatever retry state currently exists.
- On each failed run, `handle_job_failure` fires `onFailure` reporting. If no retry state exists or it was canceled, it fires `onPermanentFailure` and stops. Otherwise, if `count >= maximumRetries` and `maximumRetries != -1`, it cancels the retry state and fires `onPermanentFailure`. Otherwise, it schedules the next retry after `next_delay()` seconds.
- A success (`handle_job_success`) calls `cancel_job_retries` and fires `onSuccess`, ending the sequence. It leaves a retry state alone when that state belongs to another run's launch and has scheduled no retry. The success of an earlier run that overlaps a newer scheduled run therefore leaves the newer run's retries in place. Once the newer run has scheduled a retry, a success of any run of the job ends the sequence: a pending retry is canceled, and a retry attempt that is already running and then fails is a permanent failure. The record of a run canceled through `POST /jobs/{name}/cancel` or the MCP `cron_cancel_job` tool follows the same rule as a success, so a scheduled run that starts beside a canceled run keeps its retries, and a [pooled](Resource-Pools) fire that waits behind one is admitted with them. The rule reads only the retry state of the node that records the run, so it protects a sequence on the node that holds it. A pooled job whose `clusterPolicy` is not `EveryNode` has one retry scope for all nodes that share the state store. A success or an operator cancel recorded by a node that does not hold the sequence ends it for the job: a fire that waits in the pool is then admitted without retries, and a fire that is already running on another node and then fails is a permanent failure. This happens when ownership of the job moves during an overlapping run, and when a manual start on a node that does not own the job succeeds while the owner's scheduled fire waits or runs. A scheduled fire that the cluster concurrency slot drops (`concurrencyScope: cluster`: an instance on a peer holds the slot, or the store cannot answer under `onStoreUnavailable: fail-closed`) leaves the retry state it created with no launch. The job's next success, operator-canceled run, or permanent failure ends that state, unless a launch takes it up first. With `concurrencyPolicy: Replace`, the state stays while this node waits for the slot's holder to yield, and the launch that follows takes it up (see [replace across the cluster](Concurrency-and-Timeouts#replace-across-the-cluster)). A fire that `Forbid` drops for an instance running on this node creates no retry state.
- A manual start that supplies [run parameter](Commands-and-Environment#params) values runs outside the sequence. It takes no retry state, and its success fires `onSuccess`. Its success and its cancellation both leave a pending retry in place. The job's `concurrencyPolicy` decides what happens when such a run meets an attempt of the sequence on the same node:
  - Under `Forbid`, a retry that comes due while the run is in progress waits. `schedule_retry_job` keeps the attempt unconsumed and re-checks after another delay of the same length, floored at one second. The retry of a job in a [resource pool](Resource-Pools) waits in its queue entry instead. With `concurrencyScope: cluster`, a run on another node refuses the due retry as it refuses any other `Forbid` launch, whatever values that run took.
  - Under `Replace`, a start with values that replaces a running retry ends the sequence, because the replaced attempt arms no retry and the replacement carries none. `onPermanentFailure` does not fire. The same holds for a retry whose launch waits for another node to yield the job's [cluster concurrency slot](Concurrency-and-Timeouts#replace-across-the-cluster): a start with values that takes its place ends the sequence. A [catch-up run](Durable-State#missed-run-catch-up) that takes its place ends the sequence too, because a catch-up run also launches without retries. A retry that still waits to fire stays pending.
- If a job is removed from the configuration while a retry is pending, `schedule_retry_job` logs a warning, discards the stale retry state, and skips the run cleanly (no exception).
- A [pooled](Resource-Pools) job checks its retry sequence against the pool's state when a run fails, and a due retry enters the pool's queue. When a run fails while [pool state cannot be read or written](Resource-Pools), `handle_job_failure` logs `Job <name>: deferring its retry guard check` at `WARNING` and continues: it schedules the next retry, or, when no retry remains, counts the permanent failure and fires `onPermanentFailure`. A due retry that cannot enter its pool logs `Job <name> retry #<n> waiting for pool admission: <reason>` at `WARNING` on its first deferral, keeps its attempt number, and checks again after its delay or one second, whichever is longer. When the pool refused the `@reboot` run of a job with `maximumRetries: -1`, the wait before the job's first retry doubles with each check, up to 30 seconds.
- When leader election is enabled (`cluster.electLeader`), `schedule_retry_job` re-checks the cluster gate before relaunching. A transient fail-closed condition (lost quorum, a detected conflict, a rebuilt gossip manager's still-converging view, a backend read error) does *not* end the sequence. `schedule_retry_job` keeps the retry state and re-checks the gate after another delay of the same length, floored at one second, so a keep-alive job survives the interruption. The first deferral of a wait is logged at `INFO` and repeats at `DEBUG`. The pending retry leaves this node only when another node is *positively* identified as the job's owner, and what happens then depends on the store:
  - When cross-node retry resume is active (a shared-topology state store under leader election, see "Cross-node retry resume" later), the retry sequence is **handed off**. The local retry state is canceled, a `handoff` record supersedes the durable pending one, and a `WARNING` is logged. The new owner *resumes the same attempt* from that record, so no `cancelled` run-history record is written.
  - Otherwise the pending retry is **abandoned**. The retry state is canceled and discarded, a `WARNING` is logged, and the abandonment is recorded in the run history as `cancelled`. The failed attempt does not run again elsewhere, and the new owner picks up only the job's *future scheduled firings*.

  Neither path fires `onPermanentFailure`. Retries for `@reboot` jobs belong to the host's current boot and are never handed off. An `@reboot` one-shot has no future scheduled run because its boot run is already recorded. An abandoned `@reboot` keep-alive therefore ends cluster-wide even when resume is active. `EveryNode` retry sequences also stay on their original nodes. See [clustering and leader election](Clustering-and-Leader-Election).
- On shutdown, cronstable starts no more retries, and it waits for one whose process is already starting. Without a `state:` section, that ends every retry sequence for good. With one, a pending retry stays on record, a run that fails during the shutdown saves its next retry, and the next start continues each sequence (see the next section). For a job that restarts cronstable or the computer, set `maximumRetries: 0`, leave `onMissed` at `skip`, and set no [`pool`](Resource-Pools). For a workflow task that does so, leave `retries` at `0`. Otherwise, if the shutdown makes such a job fail or cuts it off, its retry, its late run, or the queue of its pool restarts cronstable or the computer again.

### Restart-surviving retries

Everything in this subsection applies only when a `state:` config section is present (the [durable state store](Durable-State)). Without one, the preceding lifecycle is the whole story and a pending retry dies with the process. The store is server-side, on `state.path`, and is unrelated to the web dashboard's browser-side IndexedDB run ledger.

With `state:` configured, jobs with a nonzero `maximumRetries` persist retry records alongside their in-memory retry state:

- When a retry is scheduled, cronstable asynchronously appends a *pending* record to the job's durable retry stream. It contains the attempt number, the **absolute** `notBefore` deadline, and the job's configuration digest (`cronstable.fingerprint.job_digest`). If the write fails, cronstable repeats it about once a minute while the retry waits, and when it stops. On a shared store, it does so only for an `@reboot` job, because the record could hide a newer one of another node. Until a write succeeds, the retry exists only in memory and can't survive a restart. A job that never needs a retry writes no retry records.
- When a pending retry is resolved, cronstable appends a *settled* record so the next startup will not restore that attempt. If the write fails, cronstable repeats it in the same way, unless the reason is `launched`. Reasons include `launched` (the write described next), `succeeded` (the run succeeded), `superseded` (a fresh scheduled run reset the sequence), `cancelled` (for example, a run canceled from the dashboard), `exhausted` (`maximumRetries` reached), `replaced` (under `Replace`, a run outside the sequence took the place of the retry's attempt; see [Retry lifecycle](#retry-lifecycle)), `owner-moved` (ownership changed without cross-node resume), `superseded-by-run` (a claim scan found a newer durable run), and `job-removed` (the job was removed while the retry waited). Startup validation can also settle a record, as described below. On a shared store, an ownership change writes a `handoff` record instead; see "Cross-node retry resume".
- Just before launching a retry, cronstable settles its pending record with reason `launched`. Writing this first prevents a restart from replaying an attempt that already launched. Under the default `onStoreUnavailable: degrade`, a failed write still allows the retry to launch, so a subsequent crash could cause that attempt to run again after restart. Under `onStoreUnavailable: fail-closed`, cronstable defers the launch and checks again later.
- A graceful shutdown does **not** settle. The shutdown drain cancels the in-process retry tasks but leaves the pending record on top of the stream, and the next boot re-arms exactly that record. A run that fails during the shutdown gets a pending record too, and so does a retry whose launch the shutdown cancels before its process starts.
- At startup, a job whose newest retry record is pending resumes from the saved attempt number and backoff delay. It waits only for the time remaining until `notBefore`; if that time has passed, the retry is due immediately. It uses the ordinary `schedule_retry_job` task, with the same leadership checks, cleanup for removed jobs, and shutdown behavior. A job already retrying or running when the store becomes available keeps its current state.
- A pending record is *settled instead of re-armed* (invalidation) when:
  - The job's configuration digest changed. This check covers only that job's fingerprinted settings, so editing an *unrelated* job does not discard the retry.
  - The job was removed or disabled.
  - The recorded attempt already exhausts `maximumRetries`.
  - The record is older than the job's `startingDeadlineSeconds` (when set), unless the job is an `@reboot` job with `maximumRetries: -1`.
  - For an `@reboot` job, the machine itself rebooted, so the new boot run supersedes the previous retry sequence.

  If the boot marker of an `@reboot` job can't be read, the retry is re-armed and takes the place of the boot run. Every other ambiguous case settles: the bias is no-run over double-run.
- `@reboot` keep-alive continuity: if an `@reboot` job with `maximumRetries: -1` has a durable boot marker showing its boot run already happened during *this* OS boot, its pending retry is re-armed instead of a fresh boot run. If a crash of the daemon interrupts the run of such a job, the run counts as failed, and the next start that finds none of its processes running retries it. A keep-alive supervisor (see "Restart a long-running process" later) therefore survives daemon restarts.

### Cross-node retry resume

Pending retries can also survive a change of node. When the state store's resolved topology is `shared` (see [durable state](Durable-State)), leader election is configured (`cluster.electLeader`), and the cluster manager is running, the new job owner can resume the saved retry sequence.

Only retries for `Leader` and `PreferLeader` jobs whose schedule is not `@reboot` are eligible. Each node manages its own `EveryNode` retries, so it must not claim another node's pending record. Retries for `@reboot` jobs belong to the host's current boot and never move to another node.

This is the operator-level view. The record-level mechanics live in [Durable State's "Restart-surviving retries"](Durable-State#restart-surviving-retries).

- **An ownership change transfers the retry sequence.** When the owning node detects the change, it writes a `handoff` record containing the attempt, job digest, and an immediately due deadline. The new owner can resume that attempt, so the old owner writes no `cancelled` run-history record. It logs a `WARNING`: "handed off: the cluster moved ownership of it to another node; the new owner resumes the ladder from its durable record (cross-node retry resume)".
- **Retries from a crashed owner have a grace period.** The new owner scans for claims about once a minute. It can claim a `handoff` record immediately because the previous owner explicitly released it. Another node's *pending* record becomes eligible 30 seconds after its deadline, allowing time for a slightly late retry. A retry blocked by a leadership check may wait longer than this grace period; the ownership check immediately before launch handles that case.
- **A lease coordinates claims.** The claiming node validates the digest, enabled state, retry budget, `startingDeadlineSeconds`, and absence of a newer local run. It acquires the per-job `retry-claim/<name>` lease (TTL 30 seconds), re-reads the newest retry record to confirm it is unchanged, and checks the *durable* run ledger for a run newer than the retry sequence. If one exists, it settles the record as `superseded-by-run`. Otherwise, it writes its own *pending* record and waits for the write to complete before releasing the lease. It then resumes the retry with only the remaining delay before the saved deadline. The claim is logged at `INFO`: "claimed pending retry #N from host H (cross-node retry resume); due in S seconds". Both run checks compare the instant a run ended with the instant the retry was armed. A run that ended before the retry was armed leaves the retry in place even when the daemon records it afterward. That order occurs for a canceled or timed-out run whose output a surviving process holds open. Neither check for a newer run counts the run of a manual start that supplied run parameter values, because that run is outside the sequence.
- **Ownership is checked again before launch.** With resume active, the node acquires the same claim lease before launching a due retry and confirms that the newest retry record still belongs to it. If another node has claimed or already launched the attempt, this node stops its local retry sequence and logs a `WARNING`: "dropped: another node claimed this retry ladder (cross-node retry resume); it fires there". It writes no settled record, leaving the new owner's record unchanged. If store errors prevent reading the record or coordinating through the lease, `onStoreUnavailable: degrade` allows the launch without this coordination; `fail-closed` defers it.
- **Cross-node resume provides at-least-once semantics.** A node waiting on leadership or cut off from the store can still launch an attempt that another node has claimed. Record ordering and lease expiry compare wall clocks across hosts, so run NTP on every node sharing the mount, as described in [durable state](Durable-State). Older builds in a mixed-version fleet skip the unrecognized `handoff` record kind; they cannot resume those handoffs.

### Retry example

```yaml
jobs:
  - name: flaky-job
    command: ./flaky.sh
    schedule: "*/10 * * * *"
    captureStderr: true
    onFailure:
      report:
        mail:
          from: cron@example.com
          to: ops@example.com
          smtpHost: 127.0.0.1
      retry:
        maximumRetries: 10
        initialDelay: 1
        maximumDelay: 30
        backoffMultiplier: 2
```

### Restart a long-running process

A schedule of `@reboot` runs the job once at cronstable startup. Combined with `maximumRetries: -1`, this relaunches the process whenever it exits with a failure, indefinitely: a way to keep a long-running process alive under cronstable.

```yaml
jobs:
  - name: keep-alive
    command: ./long-running-server
    schedule: "@reboot"
    onFailure:
      retry:
        maximumRetries: -1
        initialDelay: 1
        maximumDelay: 30
        backoffMultiplier: 2
```

By default the keep-alive lasts only as long as the cronstable process: a daemon restart runs the `@reboot` job afresh and loses any pending retry. With a `state:` section configured, both halves become durable: the boot run is deduplicated to once per OS boot, and a pending retry is re-armed across daemon restarts, so the supervisor pattern survives them (see "Restart-surviving retries" earlier). The process also comes back when it ends together with the daemon, during a graceful shutdown or in a crash. Under [leader election](Clustering-and-Leader-Election#reboot-jobs-under-leader-election), set `clusterPolicy: EveryNode` for the job, because a `Leader` or `PreferLeader` process can stay down after a restart.

A graceful shutdown waits for every running job, including this process. If the service manager signals only cronstable, as the packaged systemd unit does, the stop lasts until the service manager's timeout expires and ends both.

Run the process in the foreground, because cronstable supervises the command itself and not a server that the command leaves in the background. A process that exits with `0` has succeeded, so cronstable doesn't start it again, even after a restart. To relaunch the process after every exit, for example a server that exits with `0` when it receives `SIGTERM`, set `failsWhen.always` to `true`.

For `@reboot` semantics, see [schedules and timezones](Schedules-and-Timezones).

## Report hooks

Each hook has its own independent `report` block (Sentry, mail, shell, webhook, push, and eventlog), defaulted from `_REPORT_DEFAULTS` and deep-copied per hook so they do not alias. All six reporters in a block run for the relevant outcome. Reporting errors are logged and do not stop the others. For the report block options, see [reporting (mail, Sentry, shell, webhook)](Reporting).

| Hook | Fires when | Frequency |
| --- | --- | --- |
| `onFailure.report` | Every failed run | Once per failed attempt, including each retry that fails |
| `onPermanentFailure.report` | Retries are exhausted, no retry was configured, or the retry state was canceled. | Once, at the end of a failing sequence |
| `onSuccess.report` | The run succeeded (`fail_reason is None`). | Once per successful run |

With no retry configured, a single failed run fires both `onFailure.report` (always) and then `onPermanentFailure.report` (because there is no retry state). To report only after all retries are exhausted, leave `onFailure.report` empty and configure `onPermanentFailure.report` instead, as in the following example.

```yaml
jobs:
  - name: eventually-consistent
    command: ./run.sh
    schedule: "*/10 * * * *"
    captureStderr: true
    onFailure:
      retry:
        maximumRetries: 10
        initialDelay: 1
        maximumDelay: 30
        backoffMultiplier: 2
    onPermanentFailure:
      report:
        mail:
          from: cron@example.com
          to: ops@example.com
          smtpHost: 127.0.0.1
```

If an `onSuccess` mail has an empty rendered body (after `strip()`), it is suppressed and no email is sent. This applies only to success reports.

## Notes

- `nonzeroReturn` checks `retcode != 0`, so both the synthetic `127` (launch failure) and `-100` (timeout) codes count as nonzero failures under the default.
- The `failsWhen` evaluation runs once per completed run, including each retried run, so a retry that still produces stderr (with `producesStderr: true`) fails again and continues the backoff sequence.
- Output-based failure (`producesStdout`/`producesStderr`) depends on stream capturing. Without `captureStdout`/`captureStderr`, the corresponding condition can never trigger, because nothing is captured.
- During shutdown, `handle_job_failure` returns early if the stop event is set. A job that finishes failing while cronstable is shutting down is *not* reported (`onFailure`/`onPermanentFailure` do not fire). With a `state:` section, the next start runs its next retry. Without one, it is not retried. A job that finishes successfully during shutdown still cancels its retries and fires `onSuccess`.

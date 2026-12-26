# History

## 1.2.78

- The web dashboard follows the system's light or dark setting until you
  pick a theme. With no saved theme, it uses `standard-light` when the
  browser reports a light color scheme and `standard` otherwise, and it
  follows a change of that setting while the page is open. A theme that
  you pick in the settings panel, with `t` or `T`, or from the command
  palette is saved and takes precedence over the system setting. To follow
  the system again, choose **match system** in the settings panel's theme
  list.
- A wallboard follows the same rule. A wall display whose browser reports
  a light color scheme opens in `standard-light` until you pick a theme on
  it, for example with the command palette's **Toggle light / dark**
  command, which works while the wallboard is up.
- The dashboard applies the theme before its first paint, so the boot
  self-test, the access token prompt, the wallboard, the zen screensaver,
  and the Pair a device panel all open in that theme. The page's
  `color-scheme` metadata names the variant in use, light or dark.
- The dashboard loads in a browser that blocks site storage. It starts with
  the default settings, and a token that you enter or a setting that you
  change lasts until you close or reload the page.
- The dashboard's **Next at** column shows the minute that a job runs in,
  even when the browser's clock and the daemon's differ by a few seconds.
- When you enter or change the access token, the dashboard's header shows
  the daemon's version and job-set ID without a page reload.
- When you enter or change the access token, the dashboard's open panels
  load right away: **node resources**, **schedule load**, the **activity
  heatmap**, and a job's **Resources** tab. A request that still carries the
  old token doesn't reopen the token prompt.
- If you left the **activity heatmap** open, it fills as soon as the
  dashboard loads.
- The **node resources** card and a job's **Resources** tab recover on
  their own after a failed read, for example when the daemon restarts.
  A read that fails late doesn't replace newer data in the **Resources** or
  **History** tab.
- A job's `schedule` reads the `@reboot` nickname in any letter case and
  with whitespace around it, as `GET /schedule/preview` and the schedule
  preview in the web and terminal dashboards do. For example,
  `schedule: "@REBOOT"` and `schedule: " @Reboot "` each make a job that
  runs once, when cronstable starts.
- A classic crontab reads every schedule nickname in any letter case, as a
  YAML `schedule` does. The job reports the nickname in lowercase:
  `@reboot` for an `@REBOOT` entry, and `@weekly` for an `@Weekly` entry.
- `GET /jobs`, `CRONSTABLE_JOB_SCHEDULE`, and the `schedule` label of
  `cronstable_job_info` give a YAML job's nickname as the configuration
  spells it, such as `@REBOOT`. `GET /status` and `GET /schedule/why` name
  the reboot schedule in lowercase, as `@reboot`.
- The job-set ID ignores whitespace around a nickname and keeps its letter
  case, so `" @reboot "` and `"@reboot"` share an ID, and `"@REBOOT"` has
  its own. In a classic crontab, the letter case of a nickname leaves the
  ID unchanged.
- `cronstable explain EXPR` explains a cron expression with no daemon
  running and no configuration file. It prints what the expression means,
  the schedule linter's findings with their level, code, and message, and
  the next run times. The command takes everything that a job's `schedule`
  string takes: five, six, and seven fields, nicknames, `@reboot`, `H`, and
  the business-day forms.
- `--tz ZONE` sets the IANA time zone of the run times and of the daylight
  saving time checks, and the default is UTC, as it is for a job. `-n N`
  sets how many runs to list, from `1` to `60`, and the default is `12`.
  `--seed NAME` gives the job name that an `H` expression hashes, so the
  output shows the slot that the job gets. `--json` prints the payload that
  `GET /schedule/preview` returns.
- `cronstable explain` exits `1` for an expression that cronstable rejects
  and for an unknown time zone, with the reason on stderr. Lint findings
  leave the exit status at `0`.
- Each paired device gets a `collapseId` and a `flapId` of its own for an
  alert, so a relay can't tell from them that two devices belong to one
  installation. Both IDs cover the device's push token. Every node that
  shares the device registry derives the same `collapseId` for an alert to
  a device. The daemon ignores cookies from the relay and opens a separate
  connection for each request, because a cookie or a shared connection could
  link the devices too. Thanks to @hufng07 for reporting that equal IDs let a
  relay link devices.
- Upgrade every node of a cluster together. While 1.2.78 runs beside an
  earlier version, an alert that nodes of both versions report can reach a
  device twice. An alert that a daemon raises again after the upgrade, such
  as one for a late run or for an approval gate that still waits, appears
  beside the earlier notification instead of replacing it. A job that the
  relay is suppressing for flapping starts a new flap budget after the
  upgrade.
- A redirect from the push relay counts as a failed delivery: the alert
  doesn't reach the device, and the log and the test alert say so. Following
  one could post an alert to a service that only the daemon can reach. If
  `push.relay.url` names an address that redirects, set it to the relay's
  final address before you upgrade.
- The daemon keeps only the start of an error reply from the push relay, so
  a relay can't use up the daemon's memory or fill its log with a large one.
  The log quotes the reply, so a relay can't write log lines of its own.
- A push alert that cronstable raises while it starts, such as one for a
  workflow run that a crash interrupted or for a job whose overdue retry
  fails right away, reaches the paired devices. An approval gate that still
  waits is announced again after a restart, or when another node takes over
  its run, on the devices as through every other reporter.
- If the push device registry can't be read after you edit `push:` or
  `state:`, alerts go to the devices that the daemon already knew.
- The first alert after an edit of `push:` reads the device registry again, so
  it counts a device that you paired or removed during the edit.
- A damaged record in the push device registry affects only its own device.
  A field that holds a value of the wrong type reads as empty, or as text for
  a number in `id`, and the other devices stay listed and get their alerts.
  The log names the record and the empty field once, without the value.
- A workflow task that cronstable launches at startup, to continue a run that
  a crash or a restart interrupted, can use the job state commands, such as
  `cronstable artifact`, `cronstable state`, and `cronstable secret`. So can
  a job whose retry is overdue at startup.
- After a crash or a restart, jobs and the web page start without waiting for
  the interrupted workflow runs, which continue in the background. If the
  configuration has pools, the next tasks of these runs go first, so scheduled
  workflow runs, retries, and sensors can start late.
- With the default `onMissed: skip`, a workflow run that falls due while a
  starting cronstable reads its configuration and state isn't lost. It starts
  late, unless its `startingDeadlineSeconds` has passed. If several runs of a
  workflow fall due in that time, only the last one starts. With leader
  election, this needs `clusterPolicy: EveryNode`, or a state store that the
  nodes share and a node that leads as soon as it has started.
- The alert for a failed workflow run goes out even if the run ends while
  cronstable scans the stored runs.
- If you accept the same recovery preview again after another node deleted its
  run, the daemon treats the run as a new one. It doesn't start a running task
  a second time, and the alert for a failure goes out.
- Several jobs or workflow tasks can enter a pool at the same moment after a
  start or an edit of `state:`. Jobs with `concurrencyScope: cluster` that
  are due together get their cluster-wide slots too. The first ones check the
  state store's file locks, and simultaneous checks don't disturb each other.
- A job that enters a pool costs the same number of store operations, however
  many start at the same time. At a low `maxOpsPerSecond` or on a very slow
  network share, many pooled jobs can still make the others start several
  seconds late.
- When cronstable stops during a workflow run, it starts no further task after
  its last running job ends, so it can't exit before a task that it started.
  The run continues when the daemon starts again, or on another node that
  shares the state store. If the last job fails the run, cronstable waits up
  to five seconds for the run's notification. The daemon that you stop for the
  upgrade is still the earlier version, so upgrade while no workflow runs.
- If a container restarts while a workflow task runs, the task counts as
  interrupted: it gets its next attempt, or its run fails. That also holds if
  the new daemon, one of its threads, or one of its jobs has the process ID
  that the task had.
- When cronstable stops, a job that waits in a pool doesn't start. It keeps
  its place in the pool for the next start.
- With a `state:` section, a process that an `@reboot` job with
  `maximumRetries: -1` supervises starts again when the daemon restarts,
  after a normal stop and after a `SIGKILL`, unless it ended with exit code
  `0`. The packaged systemd unit sends a `SIGKILL` after 90 seconds, because
  the daemon waits for the process. On a shared state store, each host
  starts its own copy again once every host has this version. With leader
  election, or with a `pool` on a shared state store, the job needs
  `clusterPolicy: EveryNode`. A container needs a fixed host name if the job
  uses a `pool`. If the state store fails or is slow when the daemon starts,
  or `maxOpsPerSecond` is low, the process can start a few minutes late. At a
  very low limit, a process that started or failed shortly before a crash can
  stay down, and one that had just finished can run again. If the queue of
  the job's pool is full, the process starts once the pool has room. In a
  pool too, only one copy starts after the computer crashed or was suspended.
- The daemon that you stop for the upgrade is still the earlier version, and
  a normal stop of it can leave such a process down. After a crash of the
  computer, the earlier version can also leave two copies of a process in a
  pool or, with `concurrencyPolicy: Forbid`, a pool that starts no other job
  until the `queueTimeout` of the process ends. In each case, change a
  setting of the process's job, such as `maximumDelay`, and restart
  cronstable. If you start the job by hand instead, cronstable doesn't
  restart the process when it ends. If several hosts share a state store,
  the earlier version can also leave an old retry of an `@reboot` job in it.
  The job then runs once more after the upgrade, even if it has succeeded
  since.
- With a `state:` section, a job that fails while cronstable stops keeps its
  next retry, so it runs again after the next start, however long the daemon
  was down. To limit how late that can be, set `startingDeadlineSeconds`. An
  `@reboot` job with `maximumRetries: -1` ignores that limit. A stop while the
  job's `onFailure` report goes out or while a retry starts keeps the retry
  too, and no `onPermanentFailure` report goes out.
- With a `state:` section, set `maximumRetries: 0`, leave `onMissed` at
  `skip`, and set no `pool` for a job that restarts cronstable or the
  computer. For a workflow task that does so, leave `retries` at `0`. The stop
  can make such a job fail, for example because it signals the job or because
  the job runs into its `executionTimeout`. Its retry or late run then
  restarts cronstable or the computer again. So does the queue of a pool,
  which starts a run again that was cut off.
- With `onMissed: run-all`, catch-up counts every run that a job missed
  between its last run and the start of the daemon, even if this node runs the
  job again or an earlier leader runs it on schedule before the count. With
  `run-once`, any run after the start, such as a retry, counts as the late
  run. A scheduled run that waits in a pool when cronstable stops runs once
  after the next start, and its `queueTimeout` starts again then. If a job's
  last catch-up run succeeds while cronstable stops, the next start doesn't
  repeat it. If cronstable stops or crashes once the late run of a pooled
  `run-once` job is on record, the next start still makes up for runs that the
  job misses after that.
- When a stop cancels the launch of a job, cronstable gives back the job's
  cluster-wide slot and its pool slots at once. The next daemon can then
  start a run that it owes, such as a missed run or a retry, without waiting
  up to 30 seconds.
- If the state store refuses to record the end of a pooled job or a workflow
  task, a daemon that stops tries once more before it exits. The next daemon
  then doesn't run the job again or fail the task. The last records of a stop
  don't count against `maxOpsPerSecond`, so a low limit can't keep them out of
  the store. The boot markers of `@reboot` jobs don't count against it either,
  so even at a low limit, a start can tell which of these jobs have run. The
  records of retries and of runs in progress let other operations go first, so
  that after a restart, the supervised processes leave room for the run
  records of other jobs. At a limit of 1, the store can still miss some of
  them.
- A webhook report doesn't follow a redirect, and the log shows an error. If
  `webhook.url` names an address that only redirects, for example from `http`
  to `https` or to the same path with a slash at the end, set it to the final
  address before you upgrade. A server that accepts a report and then
  redirects, such as a Google Apps Script web app, still gets it. The daemon
  keeps only the start of an error page from the webhook's server, and the
  log quotes it without the longer parts of the URL, such as a token.
- The daemon closes the connection to a webhook's server after each report, so
  the server can't fill the daemon's memory with data that it sends later.
  Each report opens a new connection, so it needs a working name server even
  if another report went to the same webhook a minute earlier.
- A webhook's server has 30 seconds after its response or the timeout to read
  the rest of a report, over `http` as over `https`. Then the daemon cuts the
  connection, so a server that never reads can't gradually use up the daemon's
  file descriptors, which would keep jobs from starting.
- With uvloop, which the release binaries for most platforms and the `amd64`,
  `amd64v3`, and `arm64` images include, a webhook's server or a push relay
  can't fill the daemon's memory or hold up its jobs with data that it sends
  while a report or an alert is on its way, for example with a stream of
  `100 Continue` responses. A server that resets each new `https` connection
  at once, such as a load balancer without a backend, can't crash the daemon
  or cost it run records.
- Push alerts that go out at the same moment share one name lookup, as webhook
  reports do, so a slow name server doesn't use up the timeout of each alert.
- Mail reports that wait for a name server, for example while it's down, don't
  use up the timeouts of webhook reports, push alerts, and requests to cluster
  peers, and they don't delay other jobs. With uvloop, all jobs wait if the
  daemon opens a listener in that time, for example after an edit of
  `web.listen`. A retry waits for the reports of the failed run.
- A run doesn't wait for its statsd metrics, for example while a name server
  is down. The metrics go out in the background, the start metric first, and
  `duration` covers only the run. When cronstable stops, it waits for the
  metrics that are under way.
- When an edit of `web:`, a renewed token, or a renewed certificate replaces
  the web server, jobs start on schedule, and requests that have just arrived
  get their answers. The old server finishes its requests in the background
  and has up to two minutes for them.
- When cronstable stops, requests in progress get up to four seconds, on the
  web server, on the cluster listener, and on the job API. A long download
  over a slow connection can be cut off.
- When the reader of a live log falls far behind, cronstable stops with exit
  code `0`, and an edit of `web:` takes effect.
- When an edit of `web:` cuts off the live log of a job, the log ends without
  an `end` event, because the run goes on. The web and terminal dashboards
  connect again and show the run up to its last line.
- When you edit `state:` while jobs run, the jobs keep their locks, and their
  `cronstable` commands keep working. A job that waits for a lock keeps
  waiting, other jobs start on schedule, and cronstable records the runs that
  end during the edit. When the certificate of the job API is renewed, running
  jobs also keep their locks, and their commands keep working if
  `jobApi.listen` names a port.
- An edit that changes `jobApi.listen` or sets `jobApi.enabled: false` ends
  the access of running jobs, and cronstable holds their locks until they
  end. An edit that changes the store (`path` or `deploymentId`) or removes
  `state:` also ends their access, and other jobs can take their locks. A
  command that waits for a lock then fails with exit code `1`.
- An edit of `state:` that keeps the store leaves workflows alone: a run that
  is starting several tasks starts all of them, and a run that falls due
  meanwhile starts once the edit is applied. If the edit changes the store, a
  run that is due at that moment starts in the new store, unless a node might
  already have started it. When you undo that edit, a run in the old store
  starts the rest of its tasks.
- After the computer slept, a workflow with `onMissed: run-all` catches up on
  the missed runs even if the computer wakes in the minute of a scheduled run.
- When another node takes over the leadership, the main loop of the former
  leader stays idle, even while scheduled workflow runs are due.
- A job keeps its lock, and a node keeps its workflow runs, when the state
  store fails to write a renewal, because cronstable tries again. As long as
  the store stays the same, the other jobs of the same daemon can't take the
  lock of a running job, even after the computer slept for hours.
- If a node couldn't renew its lease on a workflow run for a while, it waits
  for a renewal before it starts the next task. Nodes whose clocks differ by a
  few seconds then don't both start that task.
- If the state store can't be opened after an edit of `state:`, a node keeps
  the cluster-wide slots of its running jobs and the workflow runs with a task
  in progress, so no other node starts them a second time. Another node can
  take over its other workflow runs.
- When cronstable stops, it tries again to record a pause or resume that the
  state store couldn't record. The pause or resume then survives the restart.
- cronstable reads and writes JSON with Python's standard library on every
  platform. The `speedups` extra, the release binaries, and the container
  images leave out `orjson`, because four of its published vulnerabilities
  have no fixed release: GHSA-x24x-6cph-g679, GHSA-8w9h-qcf8-jg86,
  GHSA-gxwc-9pfr-x84p, and GHSA-xx49-6mph-j9xm.
- A `pip` upgrade leaves an installed `orjson` in place, and cronstable
  doesn't import it. To remove it, run `pip uninstall orjson`.
- Large JSON documents take two to four times as long to read and write as
  they do with `orjson`. Encoding a 1,000-task run document measures 1.1 ms
  locally against 0.3 ms, parsing it 0.8 ms against 0.3 ms, and a
  `GET /jobs` response for 500 jobs 2.2 ms against 1.0 ms. The performance
  report of this release runs both versions without `orjson`, so it leaves
  this cost out.
- An API or MCP response that holds a non-finite number gives it as `null`
  on every platform.
- A classic crontab whose file name isn't valid UTF-8 can't end the daemon or
  keep a cluster from electing a leader. The job names show each invalid byte
  as an escape, for example `caf\udce9.cron:1`. After the upgrade, these jobs
  start a new run history, an `@reboot` job among them runs once more, and
  the job-set ID changes.
- A deeply nested XCom list can't crash the daemon, whatever the system's
  default thread stack size. The mapped task that reads the list gets an
  empty fan-out.
- On macOS, a daemon that runs as root can start a job whose group ID is
  greater than 2147483647, such as one that sets `user: nobody`.
- At log level `DEBUG`, a job that sets `user` or `group` runs as it does at
  other levels: its stderr holds only the job's own output, and a log line
  can't hang its launch.
- The Windows and macOS binaries, every `amd64v3` binary and image, and the
  glibc Linux binaries for `amd64`, `arm64`, `ppc64le`, `s390x`, and `armv7`
  run CPython 3.15.3. On Windows, a listener stays open when a client resets
  its connection (gh-93821). The Windows and Linux builds in this list bundle
  zstd 1.6.0, which fixes CVE-2026-124851.
- The `speedups` extra requires `uvloop` 0.19.0 or later, but earlier than
  0.24. Under a daemon that runs as root, uvloop 0.24.0 can't start a job
  that sets `user`, and its manylinux wheels fail every job launch on a host
  with glibc earlier than 2.26. The container images and the release
  binaries that include uvloop take it under the same limit. An existing
  installation keeps uvloop 0.24.0 until you install the extra again, for
  example with `pip install --upgrade "cronstable[speedups]"`.
- On macOS, a daemon that runs as root uses Python's standard event loop
  instead of uvloop, which can't start a job that sets `user` there.
- Before a release binary bundles uvloop, its build launches a subprocess
  on a uvloop event loop the way the job launcher does, in a new session
  and with pipes for stdout and stderr. A build where that launch fails
  leaves uvloop out, and its binary runs on stock asyncio.

## 1.2.77

- Every key of a `failsWhen` block and of an `onFailure.retry` block is
  optional. A block takes each key it leaves out from a `defaults:` block,
  or from the built-in default when no `defaults:` block sets that key. For
  example, `failsWhen` can hold only `producesStderr: false`, and `retry`
  only `maximumRetries: 3`. A job has the same job-set ID whether a block
  leaves a key out or sets it to the value the job would inherit.
- Jobs and workflow tasks can list the exit codes that count as success in
  `successExitCodes`, for programs that exit nonzero after a run that worked,
  such as `robocopy` (`0` to `7`), `grep` (`1`), and `rsync` (`24`). A code
  in the list passes the `failsWhen.nonzeroReturn` test, and any other code
  fails the run with a reason that names the accepted codes. Each code is
  from `0` to `255`. The list is exact, so a list without `0` makes a clean
  exit a failure, and a job's list replaces the one it inherits from
  `defaults:`.
- A listed code passes only for a command that started and exited by
  itself. A command that can't start, a run that `executionTimeout` ends, a
  canceled run, and a run killed at its memory cap or by a signal never
  become a success through the list. A list that holds `126` or `127` logs a
  warning at load, because a shell returns those codes for a command it
  can't run. On a workflow task, a code listed in both `skipExitCodes` and
  `successExitCodes` is a configuration error.
- A run that succeeds with a nonzero exit code is recorded as a success
  with that code, and the web dashboard shows its exit-code badge in green.
  The list is part of the job-set ID and of a workflow's recovery revision
  only when it differs from the default, so a job or workflow that doesn't
  set it keeps both.
- A job's `schedule` and a workflow's `schedule` accept the `@midnight`
  nickname from `man 5 crontab`, a synonym of `@daily`: the job or workflow
  runs at 00:00 every day. `GET /schedule/preview` and the schedule preview
  in the web and terminal dashboards describe it as "Every day at
  midnight", and duplicate schedule detection groups it with `@daily` jobs.
  A job has the same job-set ID whether its schedule is `@midnight` or
  `@daily`, in YAML and in a classic crontab.
- Each release carries `SHA512SUMS` beside `SHA256SUMS`, and
  `SHA512SUMS.sig`, a detached ML-DSA-87 signature of `SHA512SUMS`. The
  public key is
  `packaging/release-signing/cronstable-release-mldsa87.pub.pem`, and
  `packaging/release-signing/README.md` gives the `openssl` commands that
  check a download. Checking the signature needs OpenSSL 3.5 or later.
- cronstable's hash calls and TLS handshakes run on a Python whose OpenSSL
  is in FIPS mode, such as RHEL 9's. Every hash call in the package is
  SHA-256, and in FIPS mode the FIPS provider computes it.
- The wiki's cryptographic inventory lists every algorithm that cronstable
  uses and where: TLS, push encryption, identifiers, tokens, hashes, and
  release artifacts. cronstable holds no FIPS 140-3 validation or NSA
  approval of its own.

## 1.2.76

- The `-fedora` image is built on Fedora 45 and runs Python 3.15.
- Jobs and workflows can declare run parameters under `params:`. Each
  parameter is a `string`, `integer`, `number`, or `boolean` with a default
  and optional constraints: `allowed`, `minimum`, `maximum`, `pattern`, and
  `maxLength`. A workflow without a schedule can mark a parameter
  `required: true` in place of a default. You supply values when you start
  a job, trigger a workflow, or run a backfill, and a run that gets none
  uses the defaults. A value that doesn't fit the declaration returns `400`
  with the reason under `paramErrors`, and nothing starts.
- A command reads its run's values from `CRONSTABLE_PARAM_<NAME>`
  environment variables, or by running `cronstable param`, which needs a
  `state:` section. Every workflow task, and every job that declares
  `params`, gets only its own run's values: a `CRONSTABLE_PARAM_*` variable
  in the daemon's environment isn't passed on. Anyone with the `view` scope
  can read a run's values, so keep secrets in `secrets:`. A parameter whose
  name ends in a word such as `password` or `token` is a configuration
  error.
- With scoped tokens, supplying values needs the `params` scope as well as
  `control`. A token without `params` can still start, trigger, and
  backfill with the defaults, and gets a `403` when its request carries
  values. `GET /whoami` reports `allScopes: false` for a token that has
  `view`, `control`, and `approve` but not `params`.
- A job run that was started with values is a single attempt outside the
  job's retry sequence. Its failure isn't retried, and its success or
  cancellation leaves a pending retry in place. The run records the
  requesting token's label as `triggeredBy`, and so does a workflow run
  that a trigger or a backfill created.
- Workflows can branch. A task ends `skipped` when its command exits with a
  code listed in its `skipExitCodes`, or when a `when:` condition on a run
  parameter or an upstream XCom value isn't met, in which case the command
  never starts. A condition tests for equality with `equals`, `notEquals`,
  `in`, or `notIn`, or compares numbers with `lessThan`, `lessThanOrEqual`,
  `greaterThan`, or `greaterThanOrEqual`. The task's `skipReason` records
  why, and both dashboards show it.
- A `triggerRule` joins the branches back together. `none_failed` runs a
  task when no upstream failed, even if some were skipped.
  `none_failed_min_one_success` also requires at least one upstream to
  succeed. `all_done_min_one_failed` runs a task only when an upstream
  failed, which makes it a failure handler. Under the default
  `all_success`, a skipped upstream skips the task too.
- `skipExitCodes` and `when:` also work on sensors and mapped tasks, and
  `when:` works on approval gates. A gate whose condition isn't met is
  skipped without asking anyone to decide, and a mapped task whose condition
  isn't met creates no instances. A skip uses no retry attempt, runs no
  `verify` step, and fires neither `onFailure` nor `onSuccess`.
- A `when:` condition is a configuration error when it names an undeclared
  parameter, compares against a value the parameter can never hold, or
  reads XCom from a task that is mapped or isn't upstream. A misspelled
  value such as `equals: ful` fails the load.
- Every workflow task gets its run's logical date in
  `CRONSTABLE_DAG_LOGICAL_DATE`, as a UTC timestamp such as
  `2026-01-05T02:00:00+00:00`. A backfill, catch-up, or recovery run can
  start days after the date it stands for, so use this variable in a
  command that depends on the date. It's empty for a manual run that was
  triggered without a `logicalDate`.
- A workflow that uses `params:`, `when:`, `skipExitCodes`, or a
  `triggerRule` other than `all_success` and `all_done` needs run engine
  level 2. An earlier release refuses such a configuration, and if it picks
  up a level 2 run, it ignores the run's conditions and parameters. On a
  state store that several nodes share, upgrade every node before any
  configuration uses these keys.
- While a live host on a shared store runs a build below the level a
  workflow needs, `GET /dags` names the host in the workflow's
  `fleetWarnings`, and both dashboards show the warning.
- `GET /dags` returns each task's `skipExitCodes` and `when:` conditions. A
  run document records `engine: 2` for a workflow that needs level 2, and
  `whenMet: true` on a task whose conditions were met.
- At load, the daemon warns about three parameter problems: a `pattern`
  with nested repeats such as `(a+)+`, which can take exponential time to
  check; a command that reads a `CRONSTABLE_PARAM_*` variable that its job
  or workflow doesn't declare; and a `cmd.exe` command that expands
  `%CRONSTABLE_PARAM_<NAME>%` for a string parameter with no `allowed` list
  or `pattern`, because `cmd.exe` can run part of the value as a command.
- The daemon also warns at load about `skipExitCodes` that include `1`,
  `2`, `126`, or `127`, because a broken command exits with those codes
  too, and about an `all_success` task that joins branches that can skip,
  because one skipped branch skips the join. A configuration with any of
  these warnings still loads.
- `POST /jobs/{name}/start`, `POST /dags/{name}/trigger`, and
  `POST /dags/{name}/backfill` return `400`, start nothing, and log a
  warning for a body that isn't a JSON object or that has a field the route
  doesn't accept, so a misspelled `params` key can't start a run with the
  defaults. The body is optional on start and trigger.
- On a trigger, `logicalDate` sets the date that a manual run stands for,
  and `requestId` makes the request safe to repeat: a second request with
  the same ID returns the first run with `created: false`. The same ID with
  other parameters or another date returns `409`.
- A backfill response counts the runs that the request created (`created`,
  `runKeys`) separately from the dates that already had a run (`existing`,
  `existingRunKeys`), so repeating a backfill returns `created: 0`. One
  request covers at most 100 scheduled dates. For a longer range, the
  response has `truncated: true` and `nextFrom`, the `from` to send next.
- Backfill, failed-dates recovery, and a trigger's `logicalDate` take RFC
  3339 dates or date-times, such as `2026-01-05` or
  `2026-01-05T02:00:00+00:00`, and read a value with no offset as UTC. They
  refuse the ISO 8601 basic form, such as `20260105T020000Z`, and week
  dates.
- When a manual start of a `concurrencyPolicy: Replace` job has to wait for
  another node to yield the job's cluster concurrency slot,
  `POST /jobs/{name}/start` returns `200` with `pending: true`, and the run
  starts when the slot frees.
- The MCP tools `cron_run_job`, `cron_trigger_dag`, and `cron_backfill_dag`
  take a `params` argument, and `cron_trigger_dag` also takes
  `logical_date` and `request_id`. `cron_backfill_dag` returns the same
  counts and `truncated` flag as the HTTP route. `cron_list_jobs` and
  `cron_list_dags` return each `params` declaration, as `GET /jobs` and
  `GET /dags` do.
- A recovery run reuses its source run's parameter values, and the preview
  lists them. With scoped tokens, executing a recovery needs the `params`
  scope when a stored value differs from its declared default. Recovery
  returns `409` when the stored values don't fit the current declaration.
- A recovery run keeps a skipped branch skipped, and the preview lists those
  tasks under `preservedSkipped`. To decide a branch again, recover from the
  task that skipped: its command runs again, or its `when:` condition is
  read again.
- For a job or workflow that declares parameters, the web dashboard's Run,
  Trigger, and backfill buttons open a form with a field for each
  parameter. In the terminal dashboard, `r` and `t` open a row that takes
  `name=value` pairs, and the backfill row takes the same pairs after its
  dates. When the daemon refuses a request, the form or row stays open and
  shows the daemon's reasons.
- Both dashboards send a `requestId` with each workflow trigger and keep it
  until the daemon answers, for up to 10 minutes after the last attempt, so
  you can send an unanswered trigger again without starting a second run.
  Both warn when the daemon's response doesn't confirm the values you sent
  with a start or a trigger.
- After a backfill, the dashboards report how many runs it created and how
  many dates already had one, and they keep the backfill open on the rest
  of a truncated range. They also show a workflow run's parameter values
  and mark each task that has a `when:` condition or a trigger rule other
  than `all_success`. The web dashboard's History tab lists the values each
  job run took and the token that supplied them.
- A mapped task whose list is empty waits for all of its upstreams and then
  follows its `triggerRule`, as any other task does, so it can end
  `skipped` or `upstream_failed`.
- Workflow catch-up counts missed dates from the latest scheduled or
  catch-up run. Manual runs, backfills, and recovery runs don't move that
  starting point. Retention always keeps that run, so a workflow can hold
  one terminal run more than `retainRuns`.
- If another node takes over a workflow run while a node is reading XCom
  values for it or preparing a recovery run, the first node starts none of
  the run's tasks.
- A daemon that refuses a reloaded configuration keeps running its
  durable-state chores: it writes its store manifest, collects garbage, and
  claims retries from other nodes.
- The Sentry reporter's client sends the daemon's error events without the
  local variables of the stack frames and without HTTP request bodies, so
  neither can carry a parameter value to Sentry.

## 1.2.75

- On Python 3.15, the `speedups` extra installs `isal`, so the daemon
  gzips web and cluster responses with SIMD deflate. The extra requires
  `isal` 1.9.0 or newer, the first release with Python 3.15 wheels.

## 1.2.74

- cronstable requires Python 3.11 or later, and `psutil` 5.9.4 or later
  (its first release with Python 3.11 wheels). On Python 3.10, pip
  installs the last release that supports it.

## 1.2.73

- The MCP log-tail tools, `cron_tail_job_logs` and `cron_tail_dag_task_logs`,
  keep returning new lines after a run's 1000-line output buffer fills: the
  cursor counts the run's lines instead of buffer slots. Each result reports
  `skipped` lines that the buffer dropped between polls, sets `reset` when
  the cursor is past the run's output, and names the run in `started_at`.
  `cron_tail_dag_task_logs` also reports `running`.
- MCP tools describe each argument with its default and range, and say when
  to use a related tool instead.
- `docs/openapi.yaml` describes the fields inside the responses of the job,
  run, resource, DAG, run document, XCom, approval decision, recovery,
  cluster, fleet, and state inspector routes, so a generated client reads
  them as typed fields: a job's retry, SLA, cluster slot and owner, and live
  CPU and memory; a run's skip reason and resource totals; a DAG's latest
  run and each task's trigger rule; every key of a run document's task
  entries; a cluster's peers, conflicts, and lease; and the state store's
  inventory, documents, and records. Every object stays open to keys a
  newer daemon adds, and a test fails when a payload emits a key that its
  schema does not declare. `GET /state/records` returns each record's full
  stored body and refuses only archived-output `logs/` streams. A `runs/`
  record carries the same data that `GET /jobs/{name}/runs` and
  `GET /jobs/{name}/resources` serve. The dashboard's state inspector says
  what each tab shows: KV values as a type and size, and records in full.
- An integer that a cluster peer sends outside the signed 64-bit range
  counts as malformed: an `exit_code` in its job summaries reads as null, a
  `cpu_count` in its node stats is dropped, and a `cluster_size` fails the
  poll, so a generated client can decode every integer in `/cluster` and
  `/fleet`.

## 1.2.72

- The push reporter gives each alert a `flapId` beside its `collapseId`, so
  a relay can suppress a job that fails on every run. A `collapseId` names
  one run. A `flapId` names the source that keeps alerting: a job's
  failures or its successes on one node, one SLA check of a job on one
  node, or one DAG or node event. A cluster node goes by its `nodeName` and
  a standalone daemon by its hostname, so nodes built from one image keep
  separate ids as long as their `nodeName`s differ. Test alerts and
  `approval_waiting` events carry no `flapId`, because each of them has to
  arrive. The id is a keyed hash under the same per-installation salt as
  the `collapseId`, so the relay learns that two alerts share a source but
  not what the source is. A relay that predates the field ignores it.
- Through the hosted relay, a job that fails on every run pages six times
  within 30 minutes, then sends one reminder every 30 minutes until it has
  been quiet for 2 hours. The relay deduplicates one alert that several
  nodes report by its `collapseId`.
- `docs/relay-protocol.md` specifies flap identity and how the hosted relay
  handles a flood. An envelope over a device's rate limit gets a 2xx
  `digested` answer and folds into a burst digest, sent at most every 5
  minutes. Daemon events draw from a rate bucket of their own, so job
  alerts can't hold back an approval gate. The hosted relay answers 429
  only from its edge limiter (6000 POSTs a minute from one IPv4 address or
  IPv6 /64, shared by every daemon behind that address) and when APNs
  throttles the device. It retries a transient APNs failure once and
  spends at most 8 seconds on a send, inside the default 10-second
  `push.relay.timeout`. The document also covers the app's subscription
  proof: its 16-day grace, refunds and revocations, and where and how often
  the app sends it.

## 1.2.71

- A manual start of a deferred `@reboot` job that arrives while the
  scheduler is launching another deferred `@reboot` job leaves the daemon
  running. The manual start counts as that job's boot run, and the scheduler
  doesn't run the job again.
- The FreeBSD package's `rc.d` script starts the service. In `/etc/rc.conf`,
  `cronstable_runas` sets its account (whose primary group owns the state
  directory) and `cronstable_args` adds `cronstable` arguments; `start` warns
  while `cronstable_user` or `cronstable_flags` is set. An upgrade restarts a
  running service once its running jobs finish. An upgrade from 1.2.70 or
  earlier stops it, and the package reminds you to start an enabled, stopped
  service.
- A mail report with `starttls: true` upgrades the connection with STARTTLS
  and fails when the server doesn't offer it. With `tls` and `starttls` both
  `false` (the default), mail and its login go unencrypted even when the
  server offers STARTTLS, and the config load warns about such a login to
  any host but `localhost` or a loopback address. A mail block with `to` and
  `from` that sets both, directly or through `defaults:`, is a config error.
- When the system hostname contains a dot, a mail report's `EHLO` greeting
  gives that name as is and skips the DNS lookup, so a host that can't
  resolve its own name still sends its reports within the 60-second limit.
  For a hostname without a dot, the greeting carries the name that Python's
  `socket.getfqdn()` finds.
- Secret redaction finds JWTs in time proportional to a line's length, so the
  daemon keeps scheduling and serving requests while it archives an output
  line made of many hyphen-joined `eyJ` runs. With `redactArchivedSecrets`
  on (the default), an archived line longer than 1,048,576 characters (1 MiB
  of ASCII text) is stored as `***REDACTED***`.
- An included file changes only the defaults that its own `defaults:` block
  or the files it includes set, and the other defaults of earlier includes
  stay in effect. A jobs-only YAML file or a classic crontab changes none.
- A daemon running from a release binary reads its modules from that binary
  after a package upgrade replaces or deletes it, so it keeps sending reports
  until it restarts on the new binary, including while it finishes its
  running jobs.

## 1.2.70

- cronstable requires `aiohttp` 3.14.4, `sentry-sdk` 2.8.0, `tzdata` 2024.1,
  and `psutil` 5.9.0 or newer, so it installs next to packages that hold
  those dependencies at older releases. A comment in `pyproject.toml` gives
  the reason for each minimum, and a new release of a dependency doesn't
  raise it.
- The extras require `kubernetes` 27.2.0, `uvloop` 0.19.0, `orjson` 3.11.6,
  `isal` 1.7.0, and `zeroconf` 0.149.16 or newer. Building from source
  requires `setuptools` 83.0.0 and `setuptools_scm` 8.0.0 or newer.
- The Nix flake builds with the `sentry-sdk` and `tzdata` that nixpkgs ships.
- On the gossip backend, a `PreferLeader` job whose owner stops moves to a
  surviving node as soon as that node's own poll of the owner fails, even
  while its peers' last reports still list the owner. For a few poll rounds
  after a node loses its link to a peer that other nodes still reach, both
  ends of the link can run that peer's `PreferLeader` jobs.
- On a page opened at a loopback address, the web dashboard's Pair a device
  panel draws no code, since a phone can't dial that address. It names any
  listener with the page's scheme that is bound to a specific address a phone
  can dial, and points to `cronstable pair --public-url`.
- The web dashboard's open History tab adds each new run in place, and a
  workflow's recovery card follows its runs until they finish. The History
  tab of both dashboards gives `paused` as the reason for a slot that a pause
  skipped.
- When the daemon has recorded nothing for a job, the Logs tab of both
  dashboards says so. The web dashboard's open Logs tab also shows a run that
  starts and finishes between two refreshes. When failures don't correlate,
  the verdict bar reads `no two share an exit code and reason`. A pool's
  waiting reason reads `Needs 1 slot` for a one-slot entry, and the job
  filter's placeholder fits beside a full toolbar.
- An overlap that `concurrencyPolicy: Allow` permits logs at INFO, and an
  overlap under `Forbid` or `Replace` logs a warning.
- `web.tls.clientCa`, `cluster.tls`, the job CLI's `CRONSTABLE_STATE_CACERT`,
  and the CLI clients' `--cacert` verify certificates in OpenSSL's strict
  X.509 mode on every Python version, as Python 3.13 and later do by default.
  With OpenSSL 3.0 or later, a CA certificate needs a critical
  `basicConstraints`, a key usage, and a Subject Key Identifier, and a
  certificate it issues needs an Authority Key Identifier. A trust file that
  holds an intermediate CA or a single certificate trusts it directly.
  Listener TLS lists the requirements.
- The web, cluster, and job state API listeners log a warning with the reason
  when a TLS handshake fails, such as a client certificate without an
  Authority Key Identifier or a browser that rejects the listener's own
  certificate. Each logs at most one such line a minute.
- When `concurrencyPolicy: Forbid` starts nothing, because an instance is
  still running or another node holds the job's cluster slot,
  `POST /jobs/{name}/start` answers `409` with the reason, and the
  `cron_run_job` MCP tool returns the reason as a tool error. Under
  `onStoreUnavailable: fail-closed`, a slot store that can't be used, such as
  one that doesn't answer within 10 seconds, gives `503`. Both dashboards show
  the reason.
- The `end` event of `GET /jobs/{name}/logs` carries the `started_at` of the
  run that the stream showed.
- The release performance check fails a timing benchmark measured in three
  or more rounds only when the median of its rounds also exceeds the
  benchmark's limits, so one round that runs unusually fast on the previous
  release can't block a release.

## 1.2.69

- Secret redaction treats a quoted value as ended only when whitespace, a
  delimiter, or a shell metacharacter follows its closing quote. A value
  such as `KEY="part1"part2`, which the shell reads as one word, is
  redacted whole.
- `import-taskscheduler` reports, and does not convert, a trigger that
  names a week other than 1 to 4 or `Last`, a day of the month other than
  1 to 31 or `Last`, or a one-shot start before 1970. The file it writes
  escapes characters YAML cannot hold as written, such as a line break in
  a task's URI or a control character in its command.
- A classic crontab's `CRON_TZ` with a name too long for the zone file
  lookup is reported as an unknown timezone with its file and line.
- A configuration file that uses a sequence as a mapping key fails to load
  with a configuration error naming the file, like any other malformed
  file.

## 1.2.68

- A job's `resourceLimits` caps the CPU, memory, and process count of each of
  its runs, such as `cpu: 1.5`, `memory: 512M`, and `processes: 64`. The caps
  use cgroup v2 on Linux and Job Objects on Windows, and DAG tasks and verify
  checks take them too.
- A run that goes over its memory cap is killed with every process it
  started and fails with `memory limit exceeded (512 MiB)`. A forced cancel of
  a capped run reaches processes that left its process group.
- Where the host cannot enforce a cap, as on macOS, the BSDs, and illumos, the
  run goes ahead without it, the daemon logs a warning, and the run record
  says so. With `resourceLimits.required: true`, the run fails instead.
- The systemd unit in the `.deb` and `.rpm` packages sets
  `Delegate=memory pids`, so memory and process caps work, and cronstable
  and its jobs share CPU with the other system services by nice value. CPU
  caps need `Delegate=yes` in a drop-in from `systemctl edit cronstable`.
  With `OOMPolicy=continue`, the service keeps running when a run is killed
  at its memory cap.
- With `Delegate=yes`, while a job has a `cpu` cap, every run on Linux gets
  a cgroup whose CPU weight follows its `priority`.
- The dashboards, the HTTP API, Prometheus, statsd, and report templates show
  each job's caps, whether a run's caps applied, and memory-cap kills. The
  dashboards also mark a run whose verify check was killed at its memory cap.
- The terminal dashboard's Resources tab shows the live CPU and memory of a
  running job.

## 1.2.67

- The daemon serves status badges for READMEs, wikis, and home dashboards.
  `GET /jobs/{name}/badge.svg` shows a job's verdict, such as `passing` or
  `failing`, and `GET /badge.svg` counts the jobs in the most urgent state,
  such as `2 failing`.
- Badges are on by default. A page on another site can load them straight
  from the daemon only with `web.badges.public: true`, which also serves
  them without the access token. `web.badges: false` turns them off.
- The web and terminal dashboards can copy a badge's Markdown from the
  command palette.
- A dashboard link to a job or a DAG, such as `/#job/nightly-backup`, opens
  its drawer after you save an access token.
- A `web.headers` entry replaces the dashboard page's default header of the
  same name in any letter case.
- cronstable requires `aiohttp` 3.14.5 or newer.

## 1.2.66

- The FreeBSD binary builds link OpenSSL 3.5 from FreeBSD's `openssl`
  package.

## 1.2.65

- A run that has ended keeps its outcome until the daemon records it. A
  `concurrencyPolicy: Replace` launch leaves that run as it is, a `Forbid`
  launch starts its job, and a pooled run that finishes while the pool
  scheduler renews its lease keeps its result. `POST /jobs/{name}/cancel`
  and the MCP `cron_cancel_job` tool ask the runs that have not ended to
  stop. When every run has ended, the request returns `409` and the tool
  reports an error.
- When the daemon cancels a run, it waits up to `killTimeout` for the job's
  own process and stops waiting when that process exits. On every platform
  except Windows, the forced kill of the rest of the process group follows
  within about 0.25 seconds. A workload that needs all of `killTimeout` to
  shut down must be the job's own process: an argv list, or `exec` as the
  last step of a shell command.
- The daemon records a canceled or timed-out run within a time limit when a
  process that the run started holds its output open. A canceled run has
  30 seconds. A run that its `executionTimeout` ended, or a verification
  check that reached `verify.timeout`, has 30 seconds for each stream. The
  daemon then logs a warning, keeps the output captured so far, and records
  the run.
- `executionTimeout` bounds a run until its captured output closes. When the
  job's own process exits inside the deadline and a process that it started
  still holds a captured stream open at the deadline, the daemon times the
  run out and records exit code `-100`.
- When the operating system refuses the daemon's signal to a job's process,
  such as `EPERM` for a command that `sudo` runs, the daemon logs a warning
  and completes the cancel sequence. The process keeps running until it
  exits by itself.
- A recorded run's `finished_at` is the instant the run ended, and `ranAt`
  and the archived output carry the same instant. A canceled or timed-out
  run that is recorded after a later run of the same job leaves the later
  run as the job's last run. `onlyIfLastSucceeded`, `maxTimeSinceSuccess`,
  and missed-run catch-up go by the instant each run ended.
- When two runs of a job overlap, the success of the earlier run leaves the
  retries of the later scheduled run in place until that run has scheduled
  a retry. Once a retry is pending or its attempt is running, a success of
  any run of the job ends the retry sequence. A run canceled through
  `POST /jobs/{name}/cancel` or `cron_cancel_job` follows the same rule.
- When `concurrencyPolicy: Forbid` drops a scheduled fire of a job that has
  no `pool`, the job's retry sequence stays as it is. A scheduled fire of a
  pooled job ends the job's retry sequence before it queues its own entry.
- When the store write that records a pooled entry's completion fails, the
  pool scheduler writes it again on its next pass and on each lease
  heartbeat, every five seconds.
- `GET /pools`, `POST /pools/{name}/queue/{key}/cancel`, and
  `POST /jobs/{name}/start` for a pooled job answer `503` with
  `pool state is unavailable` whenever pool state cannot be read or
  written. `GET /jobs` then answers `200`, and the `pool` object of each
  pooled job carries `queueUnavailable: true`. The MCP `cron_list_pools`,
  `cron_cancel_queued`, and `cron_run_job` tools report the `503` as a tool
  error with the same text. The daemon logs a warning and drops a scheduled
  fire of a pooled job that finds pool state unavailable.
- Once a run is recorded and its reports are sent, the daemon frees the
  run's process handles and the copy of its output that reports read.
- A workflow whose configuration lists a task before its upstreams settles a
  failure in one scheduler pass.
- The workflow retention pass lists a workflow's runs once and deletes them
  in batches of up to 32, each run under its lease. It keeps a run that a
  recovery in preparation or an open recovery batch references. Under
  `state.maxOpsPerSecond` of about 2 or lower, or on a slow store, a busy
  workflow can hold more than `retainRuns` finished runs, and a scheduled
  workflow run can start late.
- A date-range recovery takes the lease of each source run before it writes
  its batch. While retention or another recovery holds the lease of a
  source run, the request answers `409` with
  `source run is busy; retry shortly`. When a source run is gone or its key
  holds another run, the message is
  `recovery preview is stale; preview again`.
- `POST /dags/{name}/recover`, `POST /dags/{name}/runs/{run_key}/recover`,
  and `POST /dags/{name}/backfill` answer `503` whenever the state store
  cannot answer: on a store I/O error or a timeout, on a document that
  cannot be read, and while the configured store has not started. The
  message is `recovery state is unavailable` or
  `backfill state is unavailable`. After a fault during a backfill, the
  same request creates the rest of the runs. The MCP
  `cron_preview_recovery`, `cron_recover_dag`, and `cron_backfill_dag`
  tools report these answers as tool errors.
- Publishing an artifact or an XCom value costs the same at any number of
  names in the scope. Workflow recovery's limit of 10,000 artifacts counts
  names.
- Nodes that share a state store need synchronized clocks, and they should
  move to this release together. Until they do, a node on the previous
  release can answer not found for an artifact or an XCom value while a
  node on this release republishes it.
- Planning a workflow rerun from a task follows each dependency once.
- A configuration directory of more than 1,024 files reloads by reparsing
  only the files that changed. An include tree of that size reparses each
  changed file, each file that includes it, and the entry file.
- A configuration file, an included file, or an `env_file` that changes
  while the daemon loads the configuration is parsed again. So is a
  configuration directory when a file joins or leaves it during the parse.
- A source that cannot be read twice (a pipe, a FIFO, a terminal,
  `/dev/stdin`, or `/dev/fd/N`) is read again only when the file that names
  it is parsed again. Jobs keep the environment read from a piped
  `env_file` across a reload request and across an edit to another file.
- When the configuration named by `-c` is a pipe, a FIFO, or a terminal,
  only a reload request (`SIGHUP` or `cronstable service reload`) reads it
  again. When another source changes, the once-a-minute check logs a
  warning and keeps the loaded configuration. A reload that reads zero
  bytes from such a configuration does the same. In both cases,
  `cronstable_config_last_reload_successful` reads 0.
- A file that two files of one include tree both include is loaded under
  each of them and is no cycle. Only a file that holds `defaults` alone can
  be shared: a shared file that defines a job, a pool, or a `web` or
  `logging` section fails the load. A file that includes itself, directly
  or through other files, fails with `include cycle detected at <path>`.
- A configuration file, a file of a configuration directory, or an included
  file that is not valid UTF-8 is a configuration error. The message is
  `Could not load config file '<path>':` followed by the decoding error.
  Windows PowerShell 5.1 writes little-endian UTF-16 when it redirects
  output to a file, which is the usual cause.
- The file that `cluster.etcd.password.fromFile` names is a configuration
  source, as an `env_file` is: the once-a-minute check parses the
  configuration again when the file changes. Change the password on the
  etcd server before you replace the file.
- Configuration parse time grows in proportion to the number of keys in a
  mapping. A `pools` or `web.headers` block with 2,000 entries loads in
  under a second.
- The jobs and workflow tasks of one configuration file share one read of an
  `env_file` that they name or inherit from `defaults`.
- `cronstable --validate-config` and `cronstable --job-set-id` exit without
  loading psutil. They load asyncio only for a configuration that has a
  `push` section or enables `web.bonjour`.
- `GET /activity` takes two optional query parameters that cap the jobs in
  the response. `jobs=N` returns at most `N` jobs: the first `N` in
  configuration order, or the first `N` by name with `sort=name`. Each
  dashboard draws at most 80 heatmap rows and sends that cap.
- The daemon compresses the dashboard page with zlib at level 9 for the
  first browser that accepts gzip and serves the stored result after that.
  Such a browser downloads about 180 KB. The page answers
  `304 Not Modified` to an `If-None-Match` header that carries its `ETag`
  in weak form or in a list.
- The MCP `cron_list_jobs` tool builds full job rows only for the page that
  it returns, so the cost of a call follows the page size.
- Some terminals send `Alt` with a navigation key as an `Esc` ahead of the
  key's own sequence. On every platform except Windows, the terminal
  dashboard reads that as the plain key, and the panel or drawer that is on
  top stays open.
- Except on Windows, the terminal dashboard asks the terminal to mark each
  paste (bracketed paste), and marked text is text only. The text field
  with the focus takes it without its line breaks and other control
  characters, and no pasted character acts as a shortcut. The Windows
  console marks no paste, so a pasted line break, tab, or escape arrives
  as `Enter`, `Tab`, or `Esc`.
- On Windows, the terminal dashboard reads key events from the console. A
  character outside the Basic Multilingual Plane, such as an emoji, arrives
  as one character, and a character composed with `Alt` and the numeric
  keypad is delivered. `Shift-Tab` steps the tabs of the job drawer and the
  state inspector backward. The dashboard restores the console's input mode
  when it exits, including after an error.
- In the web dashboard, a job's countdown and its **Next at** time stay tied
  to the `/jobs` response that delivered them. When the daemon answers a
  poll with `304 Not Modified`, the dashboard keeps the jobs it holds, and
  their countdowns run on. After the computer sleeps or its clock is set,
  the next poll takes a full response and restarts the countdowns from it.
  The **Next at** label names its day from the browser's local date.

## 1.2.64

- Push, development, the minimum dependency tests, and the binary builds
  require `cryptography` 50.0.2 or newer. The daemon's messages about
  X-Wing sealing give that version and the command
  `pip install "cryptography>=50.0.2,<51"`: the startup line that says why
  post-quantum sealing is off, the pairing and sealing refusals, and the
  warning about paired devices that a node can't seal to.
- cronstable requires `aiohttp` 3.14.4 or newer.
- The glibc Linux binaries for `amd64`, `amd64v3`, `arm64`, `ppc64le`,
  `s390x`, and `armv7` bundle CPython 3.14.8, from python-build-standalone
  release 20261009. The `amd64v3` runtime that `docker/python_runtime.py`
  installs for the other `amd64v3` binaries and for the `amd64v3` Docker
  images is CPython 3.14.8 too, and the local PyInstaller image builds on
  it.
- The Linux builds that compile their own OpenSSL for a `cryptography`
  source build use OpenSSL 3.5.9.

## 1.2.63

- `cronstable pair` prints the iOS app's pairing QR code in the terminal, for
  a server that runs the HTTP API without the dashboard page
  (`web.ui: false`) or a shell with no browser. It is the code that the web
  dashboard's Pair a device panel shows, and it contains the token that the
  command presents. When `--url` is a loopback address, the command puts
  another address of the host in the code: the LAN address, or the address of
  a listener on another interface, such as a VPN's. The daemon must report a
  listener there, and the address must answer with the daemon's instance ID.
  The command sends the token only to `--url`, and `--public-url` sets the
  address that the phone dials. `--format link` and `--format json` print the
  pairing link and the pairing JSON as text, and the JSON escapes a character
  that isn't printable, such as a control character in the server name. The
  terminal dashboard's command palette opens the same code with
  "Pair a device (QR)".
- `GET /whoami` reports `instance`, an ID that the daemon draws at random
  when it starts, and `listeners`, the addresses of its bound TCP sockets.
  The reply to an anonymous request under `web.anonymousScopes` has no
  `listeners`. Every response that the web API serves, including a `401` and
  a `404`, carries the ID in the `Cronstable-Instance` header, so a client
  can tell one daemon from another without presenting a token. The `400` for
  a request that the server can't parse, such as one with a malformed request
  line, doesn't carry the header.
- `cronstable mcp` reports an HTTP redirect as a transport error that names
  the redirect's target, and the `--url` value to pass when the redirect
  leads to the `/mcp` endpoint at another address. The bridge does not follow
  redirects, because each request carries the bearer token. A reply that is
  not HTTP and a `--url` that is not a valid URL get a transport error too.
- `cronstable mcp`, `cronstable pair`, and `cronstable tui` refuse a bearer
  token that contains a line break or another character that an HTTP header
  cannot carry, such as the line ending of a file that the variable was read
  from. The message names the flag or the environment variable and leaves
  the token out.
- `cronstable mcp` and `cronstable pair` send the bearer token as UTF-8, the
  form that the daemon compares, so a token with characters outside ASCII
  authenticates.
- The job state commands (`cronstable state`, `cursor`, `lock`, `artifact`,
  `idempotent`, `secret`, and `xcom`) report an HTTP redirect from the state
  endpoint as an error that names the redirect's target. They do not follow
  redirects, because each request carries the run's token. A reply that is
  not HTTP gets a one-line error. Only a `2xx` reply counts as success, so a
  redirect status that names no target, such as a `302` with no `Location`
  header, ends the command with status 1.
- `cronstable mcp --timeout` takes a finite number greater than 0, and any
  other value is a usage error. `cronstable lock acquire` and `lock run` read
  a negative `--timeout` as 0, and a value of `nan` or `inf` is a usage
  error. Each command waits at most 2,147,483 seconds, about 24.9 days, for
  a reply.
- Every subcommand ends with one line on stderr and status 1 when the reader
  of its output closes the pipe, as `head` does after its last line.
- In the terminal dashboard, `Esc` closes the panel or drawer that is on
  top. When a `401` opens the access token prompt while the command palette
  is open, the palette closes and the prompt takes the keys. The wallboard
  draws the prompt and any other open panel or drawer, and the one on top
  takes the keys, so `cronstable tui --tv` works against a daemon that
  requires a token. With `--job NAME` and no token, the prompt comes first,
  and the job's drawer appears when the prompt closes. With
  `--tv --job NAME`, the drawer opens beside the board. Saving a token
  restarts a log stream that the daemon refused with a `401`.
- The Bonjour advert skips a listener bound to `[::]`. That socket accepts
  IPv6 connections only, and the advert's address record is IPv4. On a host
  with no default route and a hostname that isn't a valid DNS name, such as
  one with a 64-character label, the daemon logs a warning and skips the
  advert.
- Configuration checks read a loopback or wildcard address in every form that
  the host's socket layer reads as an address. On a host that reads `127.1`
  as `127.0.0.1`, `state.jobApi.listen: http://127.1:9000` counts as a
  loopback bind. A form that the host looks up as a name counts as a
  hostname, so the checks treat it as a non-loopback address. So does a form
  with a leading zero that the host's C library reads as octal in one call
  and as decimal in another, such as `0177.0.0.1` on macOS.
- The web dashboard's header keeps its buttons in view at any window width.
  As the window narrows, the header hides readouts, least essential first:
  the job-set ID chip, the node meter's bars, the clock, the version and the
  node meter, and then the summary pills. On a phone-width screen, the token
  button shows only its lock icon. In a window about 375px wide or narrower,
  the connection indicator shows only its dot while it reads `live`, and it
  always shows `no signal` in words. A larger UI scale narrows the header in
  the same way. Content that still doesn't fit, such as a long version
  string, wraps to a second row.
- The web dashboard's command palette has a "Toggle node resources" entry.
  It opens and closes the node resources card at any window width, including
  when the header hides the node meter.
- In the web dashboard, when a `401` opens the access token prompt while the
  command palette is open, the palette closes and the prompt takes the keys.
  The palette shortcut does nothing while a panel that covers the palette is
  open, such as the token prompt or the settings panel. The prompt opens on
  top of every other panel, and `Enter` in its field saves the token without
  activating the control that held the focus before.
- In the web dashboard's log panes, line numbers and timestamps have a
  contrast ratio of at least 4.5:1 in all ten themes. Placeholder text in
  every field uses the theme's faint ink.
- In the web dashboard, the workflows, resource pools, and saved state cards
  align their content to the same 12px gutter as the jobs table. Workflow run
  states and the saved state card's tabs have the square corners of the other
  chips and buttons. The workflow drawer's backfill fields match the token
  dialog's input, and the row wraps in a narrow drawer.
- Web dashboard buttons tint in their own text color while you press them.
  The job drawer's Run button shows a play icon, as Cancel and Pause show
  theirs. The connection indicator's dot uses the ok status color, so the
  color vision setting remaps it. With Reduce motion on, a drawer opens in
  place without sliding. The demo dashboard includes all of these changes.
- cronstable supports Python 3.15 for `pip` and `pipx` installs, and the
  test matrix runs it on Linux, Windows, and macOS. On Python 3.15, the
  `speedups` extra skips `isal`, which has no wheel for that version, so the
  daemon compresses responses with the standard library's `zlib`. The
  `orjson` wheels for Python 3.15 on glibc Linux require glibc 2.39 or
  later. The release binaries and the Docker images bundle Python 3.14 or an
  earlier version.

## 1.2.62

- The Windows setup window shows a cronstable icon in its title bar and on
  its taskbar button: the pendulum from the logo, on the dark tile of the
  iOS app icon. The setup executable, the installed application entry, and
  User Account Control (UAC) prompts keep the full cronstable logo.
- The `dev` extra is the one development dependency list: tox and CI install
  it, as `pip install -e ".[dev]"` does. The two generated lists that tox
  also reads are in `requirements/`: `min.txt` for `tox -e mindeps` and
  `dev-freethreaded.txt` for Python 3.14t.

## 1.2.61

- Gzip web and cluster responses with ISA-L when the `speedups` extra
  installs `isal`. On Linux it compresses a 500-job `/jobs` response 3.5
  times as fast as stock zlib, and aiohttp uses it for the gzip exchange
  between cluster peers. Without `isal`, the daemon uses the standard
  library's `zlib`. `isal` installs only from a wheel, so the amd64 and
  arm64 Docker images include it, as do the `amd64`, `amd64v3`, and `arm64`
  binaries for Linux, macOS, and Windows. The `webapi.gzip_body_500`
  benchmark times the compressor.
- The amd64 and arm64 Docker images include uvloop, the `speedups` extra's
  event loop, as the POSIX binaries do. The other image architectures have
  no uvloop wheel and run on stock asyncio.
- Reduce daemon memory. After parsing its configuration, the daemon frees
  the YAML parse tree, about 20 KB per job, which an idle daemon otherwise
  keeps until its next full garbage collection. An idle daemon with 3,000
  jobs uses 73 MB on Linux instead of 113 MB. On Windows, a finished run
  frees the 64 KiB read buffer of each captured stream once its output is
  drained, so a daemon running 20 jobs every 3 seconds peaks at 69 MB
  instead of 99 MB.

## 1.2.60

- A job's verification record redacts every line of a PEM private key that
  the `verify` command prints, including the base64 body.
- `sentry.maxStringLength` sets the Sentry SDK's `max_value_length`, so
  Sentry truncates longer string values in an event. The default is 8192
  characters, and `0` sets no limit.
- A manual start of a pooled job answers `503` when pool state is
  unavailable. `cron_list_pools`, `cron_cancel_queued`,
  `cron_preview_recovery`, and `cron_recover_dag` report an unavailable
  pool or recovery store as a tool error, matching the `503` from the REST
  routes.
- Before the `kubernetes` cluster backend restarts for rotated TLS files, it
  checks that the kubeconfig, CA, client certificate, and key (or the
  in-cluster CA) load. A half-written file keeps the running backend until a
  later reload, as with the `etcd` and gossip backends.
- Speed up the dashboard's week calendar by reading only each fire's
  instant during the walk. The calendar repaints when any job name or fire
  time in the grid changes, including names that contain `@` or `|`. The
  demo dashboard includes both changes.
- Reduce daemon overhead on frequent paths. Live log streams build each
  line's server-sent event frame from a pre-encoded prefix, and `/jobs`
  skips process, resource, and verification scans for idle jobs. A DAG pass
  stops advancing pending root tasks once it spends its claim quota.
  Configuration parsing does one environment lookup per `${VAR}` reference,
  resolves each distinct `env_file` path once, and skips report checks that
  have nothing to validate.
- Reduce overhead in job output capture, the state store, and the terminal
  UI. Output that is valid UTF-8 decodes without the per-line fallback, and
  a run holds no live-viewer list until a viewer attaches. The filesystem
  state store reads whole files unbuffered and evicts from a full record
  cache in constant time. Pool reads copy the stored document once. The
  terminal UI copies styled text runs as slices when it cuts a row to
  width.
- Pin PyInstaller once, in `pyinstaller/build-requirements.txt`, where
  Dependabot tracks it, and run one shared extras smoke test
  (`pyinstaller/smoke_frozen.sh`) across the POSIX binary builds. Raise the
  test coverage floors to 95% on POSIX and 94% on Windows. Key the
  manylinux wheel cache on its build image. The local PyInstaller image
  builds on CPython 3.14.7, like the release binaries.

## 1.2.59

- WinGet installs and upgrades use signed setup executables that display
  the full cronstable logo in User Account Control (UAC) prompts. Windows
  executables and installed application entries use the same logo. The setup
  installers support upgrades from existing MSI installations. Standalone
  MSI packages are also available.
- MCP tool results carry their data as JSON in a second text block after
  the one-line summary, so clients that pass only `content` to the model,
  such as Claude Desktop, can answer from it. `cron_get_status`,
  `cron_list_jobs`, and the three schedule-authoring tools declare an
  `outputSchema`.
- The MCP server serves protocol revision `2026-07-28` beside `2025-11-25`
  and its predecessors on the same endpoint. A request that carries its
  version in `_meta` is served statelessly, with `server/discover`,
  `resultType`, cache hints, and checks that the `MCP-Protocol-Version`,
  `Mcp-Method`, and `Mcp-Name` headers match the body. The `cronstable mcp`
  bridge sets those headers for such frames and passes the daemon's JSON-RPC
  errors through; its own transport errors use code `-31000`.
  `cronstable mcp --check` reports which era the daemon speaks.
- A `view` token opens a read-only MCP session. `/mcp` requires `view`, each
  tool requires the scope of its REST route, and `tools/list` and the
  prompts show only what the presented token can call. Anonymous access
  (`web.anonymousScopes`) does not reach `/mcp`.
- MCP pauses, resumes, and gate decisions record the presented token's label
  as `by`. A `by` argument to `cron_decide_gate` must be a string of at most
  100 characters, and the server appends it to the label.
- `cron_run_job`, `cron_trigger_dag`, `cron_backfill_dag`,
  `cron_recover_dag`, and `cron_decide_gate` report `destructiveHint: true`
  and `openWorldHint: true`, so clients that confirm risky calls confirm
  these.
- MCP resource templates decode percent-encoded values, so
  `cronstable://jobs/nightly%20backup` reads the job `nightly backup`.
- An MCP prompt is served only when every tool it calls is visible to the
  caller: `backfill_plan` needs `readOnly: false`, and `blast_radius` leaves
  out its workflow and state steps when those toolsets are off.
  `prompts/get` rejects a missing, empty, or non-string argument with
  `-32602`.
- The MCP server completes prompt arguments and resource template variables
  from job names, workflow names, and recent run keys, and identifies itself
  with a description, a website, and the dashboard's icon.
- The MCP server rejects tool arguments a tool does not accept, request IDs
  that are not strings or integers, and JSON-RPC responses posted by a
  client, and its responses echo the negotiated `MCP-Protocol-Version`.
  `cron_pause_job` refuses a Boolean `durationSeconds`, and the recovery
  tools apply the REST checks to `mode`, `plan_token`, and
  `allow_config_change`.
- Every `401` from the web API carries
  `WWW-Authenticate: Bearer realm="cronstable"`.
- A reload that restarts the web API keeps each `http://` listener's socket
  open and passes new connections to the replacement server. Another local
  account therefore cannot bind the port during the restart and collect the
  bearer token that the dashboard, `cronstable tui`, and `cronstable mcp`
  send. The running server stops only after its replacement is built, so a
  replacement that fails to build leaves it serving. `https://` and
  `unix://` listeners close and bind again.
- Saving or clearing the dashboard token rewrites both calendar feed links
  and empties the token field and the pairing sheet, so a shared tab keeps
  no copy of the previous token.
- A DAG run's `configurationRevision` covers the names of task environment
  variables and leaves out their values, so a `view` reader cannot test
  guesses for a secret against it. Recovering a run after an environment
  value changes does not require `allowConfigChange`. Runs whose recorded
  revision includes environment values report a configuration change when
  recovered.

## 1.2.58

- The Windows service refuses to load a configuration that any account
  other than SYSTEM and Administrators can write, or one reached through a
  junction or symbolic link. It checks before it opens its log or reads a
  file, records the reason and the `icacls` fix in the Application event log
  as event ID 1020, and stops with a code that `cronstable service status`
  explains. It repeats the check before every reload, and a reload that
  fails the check keeps the jobs already loaded. `cronstable service
  install` refuses the same paths, including a per-user directory named
  with `-c`. A local account that creates `C:\ProgramData\cronstable`
  before `cronstable init` runs therefore cannot have its jobs run as
  SYSTEM. If another account can write to the configuration directory,
  the service remains stopped until the printed `icacls` commands restrict
  write access.
- The MSI creates `C:\ProgramData\cronstable` when it does not exist,
  with the same ownership and permissions as `cronstable init`:
  the Administrators group owns the directory, and only SYSTEM and
  Administrators can write to it. Uninstalling keeps the directory. The
  MSI preserves existing directories and their permissions.
  The service starts at the next boot with no jobs and loads configuration
  added later within a minute.

## 1.2.57

- Windows installers and executables identify themselves as `cronstable`
  in User Account Control (UAC) prompts, including installs through WinGet.
- Build Nix dependency overrides and Intel Mac recipe backports without
  their upstream test suites. No binary cache holds these builds, so every
  CI run repeated those suites, and their timing tests failed on the Intel
  Mac runner. Builds still check imports and smoke-test the installed CLI.

## 1.2.56

- Reduce shared-pool overhead by scanning each pool's entries once when
  attaching queues to job status responses. Avoid sorting the entire queue
  to count waiting entries, select the next admission, or recover the first
  32 queued entries. Preserve priority, enqueue-time, and ID ordering, with
  regression tests for queue selection and scan counts. Clean up unused
  and legacy typing imports.
- Speed up dashboard success-rate sorting by counting each job's history
  once per sort. Reuse one local-time formatter for chart axes and hover
  labels until the next redraw. Apply both changes to the demo dashboard,
  with browser tests for updated histories, sort order, and formatting
  across locales and timezones.
- Start each architecture's Docker images as soon as its own cryptography
  wheel build finishes, allowing other architectures to progress
  independently. Use the same scheduling for releases and container
  refreshes, retaining complete image validation before publication.
- Move Docker build caches to registry tags scoped by distribution and
  platform, with writes restricted to main-branch builds outside pull
  requests. Container refreshes bypass build caches, and release
  publication continues to use the verified OCI artifacts.
- Cache Python build dependencies for post-quantum and ARMv6 wheel builds,
  and source-built wheels for FreeBSD binaries. Include Python platform,
  ABI, installed FreeBSD packages, and relevant build settings in toolchain
  fingerprints. Trim rebuildable cache data before enforcing the 512 MiB
  upload limit, preserve built wheels and source archives where possible,
  and raise the combined managed cache budget to 6 GiB. Add regression
  coverage for cache isolation, trimming, and architecture scheduling.
- Validate browser coverage from the full test suite's JUnit report,
  removing the second browser-suite run. Require results for every listed
  browser module and reject failures, errors, and unexpected skips while
  accepting expected failures. Update the browser-report and release
  workflow regression checks for the new enforcement path.
- Clarify performance reports and release notices with explicit regression
  limits, measurement noise, absolute runtime and memory limits, missing
  comparisons, and override outcomes. Describe startup-overhead adjustment
  and label chart changes as lower or higher time or memory usage, keeping
  the existing performance checks intact.

## 1.2.55

- With no arguments and a missing default configuration, `cronstable` prints
  setup help and exits `0`. Explicit configuration requests exit `1` when
  configuration is missing or invalid. MSI smoke tests exercise WinGet's
  launch check in a clean Windows profile before release.

## 1.2.54

- Make scheduled runs and occurrence lists agree across daylight-saving
  gaps. Preserve every shifted spring-forward run in calendar feeds and
  schedule calculations, and retain real local-time matches between shifted
  runs during half-hour transitions such as Australia/Lord_Howe. Avoid
  scanning the transition boundary when the next competing match already
  determines the answer, keeping DST lookup within the performance gate.
- Treat exited but unreaped POSIX processes as dead during crash recovery.
  Zombie children left behind after a daemon crash no longer keep runs
  open indefinitely or prevent `@reboot` jobs and DAG tasks from recovering.
- Respect the full retry delay even when an event-loop timer wakes early,
  including retries restored after a restart on Windows.
- Require the expected success statuses from etcd and Kubernetes lease
  APIs, so redirects and unexpected responses cannot be mistaken for a
  successful lease operation. Limit etcd token refresh to one retry per
  request, including when several endpoints fail.
- Support rotating kubeconfig `tokenFile` credentials in the built-in
  Kubernetes transport, with inline tokens taking precedence. Resolve CA,
  client-certificate, client-key, and token paths relative to the kubeconfig
  directory. When a CA is configured, trust that CA without adding system
  roots. Accept an empty user entry and report malformed entries as
  configuration errors.
- Harden dashboard rendering by escaping additional counters and state
  values, ignoring malformed URL fragments, retaining defaults for stored
  preferences with the wrong type, and handling non-finite timestamps.
  Correct cluster-policy sorting and separate swimlane history storage from
  its on/off preference; existing browser swimlane history is reset once.
- Refresh the dashboard's next-run time when it crosses a minute boundary,
  keeping incremental row updates consistent with a fresh render. Anchor
  absolute next-run times to each response so clock jitter cannot shift them.
- Improve dashboard keyboard focus when opening overlapping panels and
  returning to a refreshed job row. Remove closed overlays from the tab
  order, and keep long text, configuration chips, schedule warnings, and
  workflow drawer controls usable on narrow screens. Update the demo copy
  of the dashboard with the same fixes. Make dialog buttons focusable as soon
  as their panel opens, so Tab cannot escape during its opening animation.
- Close HTTP error responses promptly in the job CLI and MCP CLI instead
  of leaving their connections open until garbage collection.
- Reap Windows taskkill helpers when their caller is cancelled or the helper
  times out, preventing subprocess transports from surviving shutdown.
  Stop the pool scheduler even when an older Python event waiter loses its
  cancellation during shutdown.
  Drain replacement-cancellation tasks before fleet tests close their loops.
  Stop claimed retries before tests inspect their durable claim records.
  Await retry launch and cancellation cleanup before closing test loops.
  Drive simulated Kubernetes failover rounds without competing background
  renewals, while retaining separate coverage of the automatic renewal loop.
  Keep etcd connection-failure diagnostics useful when a timeout has no
  message, and test kubeconfig certificate paths using native OS paths.
  Close the Task Scheduler export file before the live Windows import test
  reads it, retaining strict resource-warning checks.
  Drain job completion work before test fixtures close their pools, matching
  daemon shutdown and preventing late completions from restarting workers.
  Bound pool contention stress tests by their total workload deadline,
  preserving capacity checks under slow Windows file locks and coverage.
- Require cryptography 50.0.1 or newer for push, development, minimum
  dependency tests, and binary builds, addressing the OpenSSL, PKCS#7,
  and certificate-verification security advisories. Intel macOS and
  32-bit Windows attempt patched source builds for X-Wing instead of
  bundling the vulnerable cryptography 48.x line. If a build cannot seal
  X-Wing, it retains X25519 encrypted push; open the companion app to
  reconnect and update existing X-Wing pairings before relying on push
  delivery after such an upgrade.
- Raise the aiosmtplib minimum to 5.1.3, including its STARTTLS
  response-injection fix, and the strictyaml minimum to 1.7.3 to avoid an
  unimportable withdrawn release. Keep generated minimum dependency pins
  visible to Dependabot scans, while retaining `pyproject.toml` as their
  source of truth.
- Refresh minimum versions of sentry-sdk, tzdata, psutil, zeroconf, crontab,
  and Hypothesis, keeping the package declarations and generated dependency
  lists in sync.
- Build current sentry-sdk and tzdata sources for Nix when nixpkgs lags
  behind the required minimum versions, retaining dependency checks. Read
  Nix dependency lists from `pyproject.toml` and smoke-test the installed CLI
  after static checks pass. Preserve Intel Mac Nix support with the 26.05
  toolchain and current Python package recipes; validate all advertised Nix
  systems and build on both Linux and Intel macOS in CI. Isolate Intel Nix
  compatibility in one adapter and document continued support and eventual
  retirement across binary, Homebrew, pip, and Nix delivery.
- Make Sentry's Nix dependency test wait for its asynchronous request rather
  than a fixed 100 ms. Separate Nix evaluation, dependency builds, and CLI
  smoke tests so each failure is identifiable.
  Give Intel Nix SMTP tests a local hostname so sandboxed DNS cannot stall
  their client and server fixtures; retain all protocol and security tests.
- Keep Python 3.10 TLS tests running under strict warning checks, with a
  narrowly scoped exception for its upstream SSL wrapper cleanup bug.
- Upgrade affected CI workers to a patched Docker engine through a shared
  setup action, restoring 32-bit networking on Ubuntu 26 while retaining
  container security protections across binary, wheel, and image builds.
- Validate container refresh source commits against the trusted workflow's
  main-branch history before checkout or execution. Reusable image and wheel
  builders reject mutable, divergent, and non-refresh source overrides,
  addressing GitHub Actions cache-poisoning findings.
- Start required tests after static checks, then overlap binary and image
  builds with those tests once package checks and source preflight pass.
  Keep every required test and artifact check in the publication gate.
  Finish every required Python test row to report failures across platforms.
  Schedule advisory Nix builds and experimental coverage after the required
  Python matrix so they cannot hold workers ahead of required tests; run
  those checks even if a required test fails, to expose independent failures.
  Bound Nix dependency build concurrency to avoid oversubscribing Intel
  workers. Retain an Ubuntu 24 host for the FreeBSD ARM64 VM, which fails
  to boot on Ubuntu 26; other Linux workers use Ubuntu 26.
- Treat partial APT index downloads as failures across CI and Docker builds,
  so network retries refresh the index before dependency installation.
- Retry macOS signing when Apple's timestamp service is unavailable, while
  retaining mandatory secure timestamps, verification, and notarization.
- Rebuild the latest stable release's Docker images daily and on demand
  with freshly pulled base images and compatible Python dependencies,
  including rebuilt post-quantum wheels. Keep the released application
  version, update its versioned and `latest` image aliases, and publish
  dated `-rebuild-` tags. Validate the complete platform set before
  publication and skip publishing if the latest release changed meanwhile.
- Refresh OS packages in rebuilt container runtimes and remove unused
  Python packaging tools and Ubuntu's Pebble executable. Preserve the
  configured runtime user and include matching dependency source notices.
  Run release tests, per-platform runtime and license checks, and Trivy
  scans before publishing; fixable high or critical vulnerabilities block
  a refreshed image, with scan reports retained as CI artifacts.
- Make the macOS demo installer wait for old daemon and gateway processes
  to exit and release their ports before restarting. Verify that listeners
  belong to the newly launched agents and report the deployed version;
  refuse to replace an unrelated port owner. Parse Cloudflare tunnel JSON
  separately from stderr warnings so an outdated-version warning cannot
  hide an existing tunnel.
- Add real-process crash and restart tests for runs, retries, pauses,
  workflows, approval gates, and shared-store takeover, plus hard-kill
  scenarios for frozen binaries. Exercise cross-process state contention,
  lease and pool ownership, failed writes and renames, disk-full and
  permission errors, and compatibility with a saved version-1 state store.
- Test etcd and both Kubernetes transports against socket-based fake
  servers, and add a required CI job against real etcd and Kubernetes
  servers, including TLS and authentication. Add property-based tests for
  schedules, daylight-saving transitions, configuration and crontab
  parsing, Task Scheduler imports, redaction, JSON, and calendar output.
- Expand browser tests against a real daemon to cover hostile content,
  authentication and scopes, connection recovery, job actions, log
  streaming, workflow controls, keyboard navigation, preferences, mobile
  layouts, and dashboard views. Require these suites to execute in the
  Chromium CI job and distinguish expected failures from skipped tests.
  Use an explicitly slow job and initialized browser history for the run
  anomaly test, avoiding assumptions about host process-startup speed.
- Extend required tests to macOS and Linux ARM64, test the declared minimum
  dependencies on Python 3.10, and exercise real Windows Task Scheduler
  exports. Add experimental free-threaded Python 3.14 coverage with a
  generated dependency list that omits orjson and tests the standard-library
  JSON fallback. Guard against optional test dependencies silently missing.
- Move Linux GitHub Actions workers to explicit Ubuntu 26.04 x64 and ARM64
  runner labels across tests, builds, nightly checks, container refreshes,
  and release jobs, including the generated Docker platform matrix.
- Add nightly extended property tests, repeated randomized suite runs,
  Python development-mode checks, and mutation tests. Treat warnings as
  errors, report timed-out tests before the process timeout, and clean up
  test resources explicitly. Isolate release-helper and Pro test settings,
  include release-helper tests in source distributions, and refresh pinned
  CI actions and the container vulnerability scanner.
- Rewrite README, CLI help, dashboard messages, module explanations, and
  wiki pages for clearer setup and troubleshooting. Expand TLS and
  clustering guidance, dashboard and terminal references, and contributor
  instructions for generated files, test environments, and Pro tests.

## 1.2.53

- Fix `onMissed` recovery after system sleep, long stalls, and forward
  clock jumps in the same daemon process (#17). Stateful jobs recover
  skipped slots through the existing bounded, checkpointed catch-up path,
  preserving concurrency rules, pauses, jitter, and retry isolation.
  A normal start after resume satisfies `run-once`, including a failed
  attempt; `run-all` excludes the current scheduled slot from its backfill.
- Reduce resident memory by freeing superseded log-buffer storage and
  completed passthrough and Windows Event Log payloads, allocating log rings
  only when output arrives, and caching the dashboard directly as bytes
  without a duplicate decoded copy. Add a regression benchmark for memory
  retained by completed log streams.
- Clarify labels, help and error messages across the web and terminal
  dashboards, CLI, MCP tools and documentation. Use terms such as
  "Workflows", "Schedule load", "Job actions" and "Live logs", and explain
  schedule matches, daylight-saving changes and hashed run times more
  precisely.
- Generate all eight Dockerfiles from a shared template and distro settings,
  and derive development and frozen-binary dependency files from
  `pyproject.toml`. CI checks that generated files are current, and container
  and binary builds share the optional-library verification code.
- Define simple job-option defaults, YAML validation and fingerprint rules
  together, preserving the job identities used by saved retries and reboot
  markers.
- Fix intermittent binary acceptance-test startup failures by assigning
  distinct loopback ports to the web API and job API.
- Cap the push extra's newer `cryptography` release line below version 51,
  raise the binary acceptance tests' pytest minimum to 9.1.1, and update the
  CI artifact-download action to 8.0.1.

## 1.2.52

- Add shared resource pools for jobs and DAG tasks, with weighted capacity,
  durable priority queues, deadlines, and dashboard/API/MCP controls.
- Add result verification before recording success or starting downstream
  tasks, with diagnostics and the job's existing failure and retry handling.
- Add workflow recovery previews for retrying failed tasks, restarting from
  selected tasks, or replaying failed dates while reusing retained results
  and artifacts.
- Reduce overhead for staggered job starts and completions, concurrent
  workflow status reads, and large workflow graphs in the terminal UI.
  Prometheus skips repeated searches for schedules with no future runs.
- Make the hosted demo interactive through a separate gateway, with bounded
  sample actions, lighter workloads and Docker/launchd setup. Demo policy
  stays outside the standard daemon and dashboard.
- Fix WinGet release dates and package metadata.

## 1.2.51

- Release CI validates credentials, package recipes and dependency sources
  before the expensive builds, and prepares packages, checksums, manifests
  and the source offer before publishing. Docker platforms build independently,
  use native ARM64 runners, and publish the exact images validated by CI
  without rebuilding. Experimental coverage runs separately from the release
  gate; bounded compiler caches speed up repeated emulated builds.

- Release downloads add `amd64v3` builds for CPUs with the full x86-64-v3
  feature set, including AVX2. Every existing amd64 binary and package
  format has a counterpart: Linux glibc and musl binaries, `.deb`, `.rpm`
  and `.apk` packages, macOS binaries, FreeBSD binaries and `.pkg` packages,
  OpenBSD, NetBSD and illumos binaries, and Windows `.exe`, `.zip` and
  `.msi` downloads. All eight Docker distros add explicit `-amd64v3` tags,
  such as `latest-amd64v3` and `latest-alpine-amd64v3`, with versioned tags
  too. These builds optimize the embedded CPython runtime: Linux uses
  digest-pinned python-build-standalone v3 runtimes, and the other systems
  compile CPython from source. Dependency wheels keep their upstream
  build settings. The download guides recommend `amd64v3` for compatible
  CPUs and call `amd64` the compatibility build for other or uncertain
  hosts. Existing asset URLs, Docker tag defaults, and Homebrew, Scoop
  and WinGet downloads keep their current CPU requirements. The packages
  retain the same native architecture metadata, install paths and services;
  package managers do not check v3 support, so choose one variant per
  installation.

## 1.2.50

- Push alerts are sealed with post-quantum encryption wherever the daemon
  can. Every alert is end-to-end encrypted, so the relay that forwards it
  never sees plaintext, but the `x25519` sealing behind that is the kind a
  future quantum computer could break, and traffic recorded today could be
  decrypted then. A device paired under the `xwing` suite closes that
  window: its alerts are sealed with X-Wing (ML-KEM-768 + X25519), a
  hybrid of post-quantum and classical key exchange, through HPKE in base
  mode (HKDF-SHA256, AES-256-GCM). The `push` extra carries the
  `cryptography` library that seals it on every platform with a wheel, so
  post-quantum sealing needs no further install step. `GET /whoami` names
  the suites a daemon can seal to as `sealableSuites`; the app pairs under
  `xwing` when it is listed, moves an existing `x25519` pairing up on its
  own once a daemon starts advertising `xwing`, and moves an `xwing`
  pairing back down if its daemon stops sealing it. The post-quantum key
  material costs 1136 bytes of the fixed notification budget, so an
  `xwing` alert carries a shorter log tail. A daemon without the library
  refuses `xwing` pairings and says so at startup, `x25519` pairings are
  unchanged, and the wire construction is normative in
  `docs/relay-protocol.md`.
- Post-quantum sealing ships in every release binary and container image
  whose platform can compile it. Where PyPI publishes no `cryptography`
  wheel, CI builds the library from source against an OpenSSL 3.5 it
  installs or builds: for the Linux builds without a wheel (including the
  glibc `linux-armv6` for the Raspberry Pi 1 and Zero), for
  `windows-arm64`, for the FreeBSD, OpenBSD, NetBSD, and illumos builds,
  and for every image platform. A build that fails to compile the library
  ships without the suite, and each one that succeeds proves itself with a
  real X-Wing seal before it is frozen in. Intel
  macOS and 32-bit Windows carry `cryptography` 48.x, the last line with a
  wheel for them. The `linux-ppc64le` binary needs glibc 2.28 rather than
  2.17, the floor of the only ppc64le wheel. The `illumos-amd64` binary
  also carries the push reporter itself, with libsodium from the OmniOS
  extra publisher. `linux-mips64le` and `linux-armel` seal `x25519` only,
  because no Rust toolchain exists for their architectures.
- A daemon event alert whose subject or message is empty leaves that field
  out of the sealed plaintext instead of sending it as `null`, which is what
  the relay protocol's field contract specifies.
- The reaper learns of a finished job through a done callback on that job's
  wait task, and filing the completion is one list append however many jobs
  are running. Draining 500 completions one at a time with 500 jobs running
  measures 6 ms locally against 50 ms.
- A bare `cronstable --version` prints the version before it builds the
  argument parser and its subparsers. The command measures 54 ms locally
  against 64 ms.
- The SLA pass walks a memoized list of the jobs that carry an `sla` block
  and reads the latch map to find a latch left on a job whose block a
  reload removed. One pass over 2,000 jobs with 20 SLA blocks measures
  0.02 ms locally against 0.15 ms; over 10,000 jobs with 100 blocks,
  0.09 ms against 0.79 ms.
- The Prometheus scrape carries a rendered block on each shared per-job
  label set, renders small integral values from a table filled on the
  first scrape, builds each sample line as one string, and keeps its
  sorted job order between scrapes. Two renders of a 500-job exposition
  with run counters measure 8.7 ms locally against 13 ms.
- The calendar feed folds each line once as it builds it, describes each
  distinct schedule without an `H` item once, and stops a capped entry
  before converting the fire it drops. A 500-entry, seven-day feed
  measures 25 ms locally against 43 ms.
- The configuration parser forks a strictyaml position pointer with one
  list copy, passes a value holding no `$` through the interpolation walk
  without a call, and hands every job with a clean schedule the same empty
  findings list. A 300-job parse measures 96 ms locally against 108 ms, an
  interpolation walk over 2,000 references 41 ms against 49 ms, and a full
  garbage collection with 100,000 jobs resident 34 ms against 99 ms.
- The filesystem state store writes each atomic file through its raw
  descriptor, opened in binary mode on every platform, lists a records or
  documents root with `scandir` so the directory test reads each entry's
  own type, sorts each stream listing once in the order the caller reads it,
  and takes its try-lock through the one lock routine's non-blocking lane.
  Twenty repeat listings of an unchanged 2,000-record stream measure 83 ms
  locally against 103 ms, and a garbage-collection sweep over 2,000 unkept
  streams 103 ms against 169 ms.
- The dashboard's schedule engine jumps a restricted hour, minute, or
  second field straight to its next listed value, keeps one collator for
  every name sort, memoizes each schedule's prose, counts the running,
  failing, ok, and paused jobs in one pass, and checks a fleet poll against
  the response text it parsed. The log drawer keeps its search pattern
  compiled across streamed lines, caches each line's stripped and lowercased
  text, writes the match count only when it changes, and shows `bad regex`
  in its place for a pattern that doesn't compile. Counting the matches in
  a 5,000-line buffer measures 0.04 ms locally against 0.28 ms, and a cold
  week walk over 500 schedules 1.75 ms against 4.2 ms.
- The terminal dashboard caches short SGR sequences and their bounded
  rewrites per theme. Discarded control sequences and oversized rewrites
  stay out of the cache. The log drawer, the DAG log tab, and the tail view
  bind their style helpers and stream markers once per frame. Restyling a
  5,000-line drawer measures 17 ms locally against 25 ms, and a drawer
  scroll walk with steady repaints 67 ms against 101 ms.
- Config load rejects a job whose name matches a DAG's schedule job
  (`dag:<dag name>`), including collisions across files and includes.
  Other `dag:` job names and classic crontabs named `dag` are valid.
- A failed cluster peer poll removes the peer from agreement, including
  failures while parsing telemetry. Invalid telemetry fields are discarded
  while the peer's membership observation is processed.

## 1.2.49

- A job on the host's local clock (`utc: false` with no `timezone`) fires by
  the host's DST rules. The scheduler arms it in `LOCAL_ZONE`, a tzinfo
  whose offsets come from the C library, so the engine resolves each civil
  match as it does for an explicit zone: a daily 09:00 job fires once at
  09:00 on both transition days, a wall time the clocks skip fires once at
  the shifted time, and a repeated wall time fires on its first occurrence
  only. Such a job used to be armed against the offset in force at arming,
  so the first fire after a transition landed an hour off: an hour late in
  spring, and in fall an hour early plus the correct fire, a duplicate run.
  The heatmap, the pressure panel, the calendar feed, `/schedule/why`, the
  startup countdown, the Prometheus next-run gauge and the TUI's agenda
  share that frame, so every view shows the instants the scheduler fires. A
  timestamp outside the C library's range (before 1970 on Windows) resolves
  through the offset of a year with the same calendar layout. The schedule
  lint reads a local-clock job in that frame too, so its DST notes name the
  host's transitions as they name a zoned job's. Wherever the host offset is
  one value across a computation's reach (the engine's look-back, the
  answer, a walk's window), the scheduler's next-fire arithmetic, the
  heatmap, the calendar feed and the TUI's week walk run on that fixed
  offset, for the cost of a fixed-offset zone.
- The TUI's schedule tab computes a `utc: false` job's next-runs list on the
  host clock it names as the reference frame, and lints a local-clock job
  in the host clock, as the daemon does.
- A catch-up evaluation that finds nothing owed closes the job's open
  checkpoint, and so does one that sets a job aside for good (disabled,
  `onMissed: skip`, or without a cron schedule) while a checkpoint from an
  earlier boot is still open. A job that is paused when the boot
  evaluation reaches it pins its pre-pause watermark under an `open`
  record in `catchup/<job>`; when
  the pause lifted with no backlog that record stayed newest, so a later
  restart hoisted the watermark back to the pin and replayed the ordinary
  runs since as missed, one run under `run-once` and up to 100 serialized
  runs under `run-all`. The close is written only when a pin exists (one
  listing of the checkpoint streams tells the boot which jobs carry one),
  so a plain boot appends nothing to the stream, and the listing is taken
  only when a pass reaches such a job. A pin that cannot be read, or whose
  close is dropped, keeps the job pending for the next recheck; after
  three such passes the job is set aside with the pin left open and a
  warning names it, so a store outage cannot hold every catch-up recheck
  open for its whole length.
- The cluster `Replace` listener cancels the instances a peer's cancel
  record names in the background and keeps renewing the slot lease while
  they drain. A drain longer than the lease had left (the default
  `killTimeout` of 30 against a `slotTtlSeconds` of 30 renewed every 10)
  used to let the lease expire under the still running instance, so the
  pursuing node launched beside it and the holder logged a takeover that
  blamed a store outage. The pursuit's bound of twice `slotTtlSeconds` still
  applies, so a job with a large `killTimeout` wants a larger
  `slotTtlSeconds`.
- A `state` section reload that names the same store (the same `path` and
  `deploymentId` as the backend resolves them: a respelled path or an
  explicit `deploymentId: default` is the same store) keeps the held cluster
  concurrency slots and their renewers across the backend rebuild, and a
  changed `slotTtlSeconds` applies from the next renew. Any
  other edit to the section (`maxRunsPerJob`, `gcGraceSeconds`, a job API
  key) used to drop them, so the lease expired under the live run and a peer
  could start a second instance of a `Forbid` job. Such a reload also keeps
  the DAG task completions the reaper has handed over but not yet recorded:
  they apply to the same documents and go in on the next flush, and a
  flush that finds no backend yet holds them. A reload that moves the
  store, or removes the section, leaves the lease behind to lapse by TTL and
  logs a warning for each live cluster-scoped run whose fence stays in the
  old store.
- A DAG task whose claim write lands in the store after the owning node's
  own write timeout gave up waiting on it is released (a plain task back to
  pending, a sensor to its idle shape between pokes) on that node's next
  advance and re-claimed at once, with its attempt count unchanged. The node
  keeps a per-process record of every task instance it claimed and launched,
  so a claim whose launch intents never reached it is recognized by its
  absence there and logged as a warning naming the run and tasks. A release
  write that fails is retried on the following advance while the pass still
  launches every task it claimed. A launch the daemon cancels before its
  subprocess starts (a `state` section reload while the task waits behind
  the spawn gate) is released the same way. The record forgets a run once
  the store shows it finished or collected, whichever node finished it, so
  a node handing runs to its peers holds nothing for them. A completion the
  node drops instead of recording (its DAG or task left the configuration
  while the instance ran, or a reload moved the store) keeps its record:
  the task ran, so its entry is not a lost claim and is never released to
  run a second time. Such a task
  otherwise sat running under the owner's process token with no subprocess
  for the daemon's lifetime, its lease keeping peers out, and a restart then
  failed it as a crash without it ever having run.
- A blank path in a gossip `cluster.tls` block is a `ConfigError` at load.
  The schema required the `ca`, `cert` and `key` keys but accepted a blank
  scalar (what a template renders for an unset variable), and an empty `ca`
  reached the SSL context builders as "no client CA": the `/peer` listener
  then required no client certificate while the daemon logged that it was
  serving mTLS, and the poller verified peers against the system root store.
  `cronstable --validate-config` reports `cluster.tls.ca must be a non-empty
  path; a blank value would disable peer authentication`; the observability
  overlay mesh applies the same rule under `cluster.observability.tls`.
  `build_server_ssl_context` and `tlsutil.build_mutual_client_ssl_context`
  refuse an empty CA on their own with a `ValueError`, outside the
  `OSError`/`SSLError` set the loadability dry runs swallow.
- The cluster-size and coordination-policy conflict checks compare the
  declared N and policy of every reachable peer, whatever job set it runs. A
  resize rolled out together with a job change puts the old and new config
  generations on different job-set ids, so the two sides see each other as
  syncing or drifted while each still reaches a quorum under its own N.
  Comparing only agreed peers let both sides elect a leader, and every
  Leader job defined in both configs ran twice until the roll left one side
  short of a quorum. Such a roll is a conflict on every node from the first
  gossip round, and Leader jobs stand down until every member of the new
  peer list declares the new N. A pure job change at a fixed N declares one
  N everywhere and raises no conflict.
- `cronstable init` hands a machine-wide configuration directory to the
  Administrators group and writes it a DACL that carries an OWNER RIGHTS
  entry holding the directory's owner to read. `%ProgramData%` lets any
  local account create a directory and become its owner, and an owner holds
  WRITE_DAC whatever the DACL says, so a directory that was only restricted
  stayed reopenable by whoever pre-created it with a plain `icacls /grant`;
  with the entry in place that grant is refused. Where the caller cannot
  assign the owner, which is what an unelevated prompt gets, the DACL still
  goes on and `init` names the owner it could not change together with the
  fix. An existing machine-wide directory takes the starter first, then
  the hand-over, then its DACL, so a write that fails changes nothing.
  `init` refuses such a directory when another account owns it and the
  hand-over is refused (the starter it wrote comes out again), and it
  refuses a junction or symbolic link standing at the path; in either
  case it leaves the directory as it found it. A
  directory holding `JOBS.YAML` is a live setup: `init` judges names
  case-folded, as the loader does.
- The startup permission check reads the owner as well as the DACL. On a
  path outside the user profiles (the service host's own profile holds no
  user's directory, so for a service every profile counts as outside) it
  reports an owner other than SYSTEM, Administrators or TrustedInstaller,
  unless an OWNER RIGHTS entry limits that owner to read, and it reports a
  junction or symbolic link standing at the path, whether or not the link's
  target lets it read a descriptor, and it leaves alone a reparse point
  that redirects nothing, such as a cloud-file placeholder. The daemon's
  one-time warning, `cronstable service install` and `init` print one
  wording of the finding with the recipe, which gains the OWNER RIGHTS
  grant and a second command, `icacls "<dir>" /setowner *S-1-5-32-544`,
  because icacls refuses `/setowner` beside `/grant`; a junction gets its
  own sentence, since no permission on a link changes what its target
  holds. A configuration directory under a user profile is never reported
  for its owner by a user's own daemon or by `init`; the shared `Public`
  and `Default` profiles count as outside, and a launcher that scrubs
  `USERPROFILE` is read through `HOMEDRIVE`/`HOMEPATH` or `APPDATA` before
  every path is taken as outside.
- The dashboard heatmap, the `.ics` feed and the TUI week view walk a
  host-clock schedule frame by frame: each stretch the host keeps one
  offset takes the engine's fixed-offset path, and only the bracket around
  a DST transition walks with live offsets, so a window that holds a
  transition costs the slower path for that bracket alone. The schedule
  lint keys its per-zone memos for the host clock on the host's current
  name and offset plus its offset on the first of each month, so two host
  zones that agree today but transition differently never share an entry,
  and the key is re-read once a minute, not on every lookup.
- The dashboard's schedule engine walks a `utc: true` job in date
  arithmetic, with no zone lookup, and reads a zoned job's offset through
  the browser's zone tables twice per hour a walk touches rather than twice
  per fire. The week calendar walks each distinct schedule and frame once
  per day window, so an edit to one job's schedule re-walks that schedule
  and not the fleet. The radar keeps each schedule's next fire until it
  passes, so a poll on an unchanged fleet walks nothing. Opening the week
  calendar over ten thousand UTC jobs used to block the page for seconds,
  and the radar's walk of that fleet cost a tenth of a second on every
  poll; both are down to milliseconds.

## 1.2.48

- Every dashboard and TUI screenshot, the animated hero reel and theme row,
  and the logo loops are re-shot on the `standard` default. The theme
  stills show carolina, amber, green and modern dark plus standard light.
- The dashboard's `exit N` badge stays on one line with its age in the
  Last run column, and a closed job drawer casts no shadow onto the page
  edge.
- The TUI's schedule tab names the job's configured timezone as the
  reference frame; the `utc` flag only applies when no timezone is set,
  as in the daemon.

## 1.2.47

- The sealed push ciphertext is capped at 3800 base64 characters, derived
  from a measurement: APNs' 4096-byte frame, minus the 189 bytes the relay's
  own envelope costs (asserted by the relay's `tests/apns-size.spec.ts`
  against the payload it builds), minus a 107-byte reserve for future
  protocol fields. `test_ciphertext_cap_fits_the_apns_frame_with_its_reserve`
  re-derives the arithmetic on the daemon side so neither side can drift
  onto an estimate. Under `x25519` that leaves 2802 bytes of plaintext,
  about 35 log-tail lines on a typical failure alert; the earlier
  3000-character cap left 1202 bytes of the frame unused.
- Push alerts name their sealing suite. `POST /push/devices` accepts an
  optional `suite`, `GET /push/devices` reports one on every record, and the
  relay envelope carries it, so the relay and the companion app read the
  algorithm instead of inferring it from a key or ciphertext length.
  `x25519` (libsodium sealed box) is the default, and an absent value reads
  as `x25519` everywhere, so existing pairings and older apps keep working.
  `xwing` (X-Wing: ML-KEM-768 + X25519) is registered with its key and
  ciphertext sizes but is unsealable until PyNaCl exposes libsodium 1.0.22's
  `crypto_kem_*`; the daemon refuses a pairing under it with a 400 instead
  of storing a record whose every alert would fail. Public-key length is
  checked against the named suite at pairing.
- Payload fitting is per device: each device's copy of an alert is trimmed
  to its own suite's plaintext budget, so a device paired under a
  wider-ciphertext suite is trimmed harder without taking log lines from
  the devices beside it. The collapse id is derived from the untrimmed
  payload. It hashes `run_id`, which fitting drops as a last resort, so an
  oversized alert previously coalesced under a different id than the same
  alert reported by a node whose copy fit; per-device fitting would have
  widened that to one id per suite.
- A daemon posting to a relay that enforces a smaller cap recovers instead
  of dropping the page. 3000 characters is the floor every conforming relay
  accepts. When a ciphertext over the floor comes back 400 with an error
  naming `ciphertext`, the daemon re-fits that device's payload to the
  floor, posts once more, and warns once per process that the relay is
  behind. The alert reaches the phone with fewer log lines. Deploy the relay
  before the daemons that post to it.
- The terminal dashboard paints fewer bytes per frame. `Painter.style`
  returns a plain foreground span as one concatenation, `cut_to_width`
  slices ASCII runs between escapes instead of walking them character by
  character, `scrub_non_sgr` and `sanitize_log_line` return printable text
  before their regex passes, `panel_frame` builds its border spans once per
  panel, and the jobs table shares one glyph table, one clock read and its
  separator and marker spans across every row of a frame. The spark column
  is styled once per poll rather than once per frame.
- The log drawer with wrap on carries its row tally between frames: a frame
  counts only the lines the buffer gained, a head trim at the 5000-line cap
  drops the same number of leading entries, and the visible window is found
  by bisection. A steady repaint of a full buffer measures 0.07 ms locally
  against 0.77 ms.
- The schedule tab parses the expression once per job and holds its
  next-fire list until the first fire is due, then rebuilds the list from
  the held parse. The history and resources tabs, the incident timeline
  entries and the fleet matrix are built once per payload and sliced per
  frame; a retheme rebuilds the two that carry ink.
- The command palette ranks its rows once per query and payload, and typing
  or pressing Esc does not rank at all. A palette frame over 2,000 jobs
  measures 0.11 ms locally against 12.4 ms.
- A release can override the performance gate. The manual run form has a
  `perf` dropdown (`gate`, `accept`, `ignore`), and a pushed commit subject
  that starts with `[perf:ignore]` does for everything what `[perf:accept]`
  does for relative regressions: the comparison still runs and lands in the
  release notes under a line naming the override, but a regression, a budget
  breach, a dead gate or a failed perf job no longer holds the release. The
  strongest request in a push wins.

## 1.2.45

- Releases now attach `cronstable-linux-armv6`, a glibc ARMv6 hard-float
  binary, which is what a Raspberry Pi 1, Zero or Zero W running Raspberry Pi OS
  actually needs. Until now the only ARMv6 build was musl, and Raspberry Pi OS
  is glibc: it names `/lib/ld-musl-armhf.so.1` as its interpreter, which no
  Raspberry Pi OS package provides, so that hardware had no working binary at
  all. The build compiles from source on Raspbian bookworm against the Python
  3.11 it packages, because Debian's armhf port is ARMv7 and neither
  `library/debian` nor python-build-standalone has an ARMv6 target.
- Releases now attach `cronstable-linux-armel`, a glibc ARMv5 soft-float binary
  for Kirkwood devices: the SheevaPlug, QNAP TS-x1x, D-Link DNS-320, Zyxel
  NSA325 and Pogoplug. It is built on Debian bookworm armel, the last suite that
  serves those machines, and that base is frozen: armel was dropped from
  bookworm's security archive and from the official Debian images, so the OS
  layer under this binary receives no further updates. The architecture is also
  absent from Debian forky, so it has a fixed horizon.
- Releases now attach Alpine packages, `cronstable-linux-<arch>.apk` for all
  nine architectures the musl builds cover. Each installs the musl binary, an
  OpenRC service running as the `cronstable` user, and a starter configuration
  in `/etc/cronstable.d`. They are unsigned, so `apk add` needs
  `--allow-untrusted`. Stopping the service gives cronstable two minutes to
  drain its running jobs, since `supervise-daemon` would otherwise kill them
  after five seconds.
- Releases now attach FreeBSD packages, `cronstable-freebsd-amd64.pkg` and
  `cronstable-freebsd-arm64.pkg`. Each installs the binary, an `rc.d` script
  that runs the daemon under `daemon(8)` as the `cronstable` user, and a
  configuration sample. They are built by FreeBSD's own `pkg create` inside the
  virtual machine that produced the binary, and each one is installed, started
  and removed there before it ships.
- The `armv6` binary is ARMv6 code throughout, so it runs on the Raspberry Pi
  1, Zero and Zero W it is built for. It previously carried 27 members of
  ARMv7 object code: under emulation an ARMv6 container reports `armv7l` from
  `uname`, so pip installed musl `armv7l` wheels for the whole
  aiohttp/multidict/yarl/propcache/frozenlist stack and every `zeroconf`
  Cython module, and those instructions do not exist on an ARM1176 core. The
  lane now sets `_PYTHON_HOST_PLATFORM`, sysconfig's cross-build hook, so pip
  generates `armv6l` tags and those wheels stop being candidates; the C
  extensions compile in the container against its ARMv6 compiler instead.
- Every 32-bit ARM binary now has its ABI asserted from the frozen bytes,
  which is the check that would have caught the above. `elf_floor.py` reads
  each bundled object's float ABI out of `e_flags`, and its `Tag_CPU_arch` and
  `Tag_FP_arch` out of `.ARM.attributes`, then fails the job when a member
  declares the wrong float ABI, needs a newer instruction set than the lane
  targets, or needs a newer floating-point unit. None of it is visible to a
  functional test: a smoke test under emulation runs ARMv7 instructions
  perfectly well, and the fault only appears on the hardware. The ARMv6 lanes
  also pin the emulated core to an ARM1176, so such an instruction faults
  during the build. `tests/test_ci_fences.py` requires the assertion on every
  ARM row.

## 1.2.44

- The 64-bit glibc Linux binaries require glibc 2.17, down from 2.38. That
  covers every glibc distribution still in production, including RHEL, Alma
  and Rocky 7 onward, Amazon Linux 2 and 2023, SLES 12 onward, Debian 8
  onward and Ubuntu 14.04 onward, where before only Ubuntu 24.04 and newer
  could start the binary at all. The `amd64`, `arm64`, `ppc64le` and `s390x`
  builds move into manylinux2014 containers and freeze a
  python-build-standalone interpreter, which is what sets the number; the
  container matters as much as the interpreter, because pip picks wheels
  against the running glibc. `armv7` moves to `manylinux_2_31_armv7l` and
  requires glibc 2.31, which reaches Raspberry Pi OS bullseye, Debian 11 and
  Ubuntu 20.04; `i686` moves to Debian bookworm and requires 2.36.
- Every glibc binary lane now proves its libc requirement from the frozen
  bytes. `.github/scripts/elf_floor.py` unpacks the one-file bundle, parses
  `.gnu.version_r` across the bootloader and all of its embedded shared
  libraries, and fails the job when the highest `GLIBC_x.y` exceeds the floor
  that lane declares. Nothing else can see this: the smoke test runs on a
  libc newer than the binary needs, so a dependency publishing a
  higher-tagged wheel used to raise the requirement with CI green throughout.
  The same step rejects an interpreter built with an executable stack, which
  ships fine and then fails at run time on SELinux-hardened hosts.
- Every container base image is pinned to an explicit distro release. The
  musl binaries are built on Alpine 3.23 and require musl 1.2.5, which is
  Alpine 3.20 and later; the floating `python:3.14-alpine` tag had walked
  from Alpine 3.19 to 3.24 and taken the requirement with it.
- The MIPS lane builds against a `snapshot.debian.org` slice of Debian
  bookworm rather than the live archive. Bookworm's LTS phase covers neither
  mips64el nor mipsel, its security index already lists neither, and the
  bullseye mipsel index is gone entirely, so the live index will disappear on
  an unannounced date.
- Releases now attach `cronstable-linux-loong64` and
  `cronstable-linux-loong64-musl`, LoongArch binaries for glibc and musl
  hosts. Both are compiled from source under emulation, PyInstaller's
  bootloader included, since PyPI publishes no LoongArch wheels. They target
  the new-world ABI that upstream Debian and Alpine use; hardware running an
  old-world distribution such as Loongnix, Kylin or UOS is a different,
  incompatible ABI.
- Releases now attach `cronstable-openbsd-amd64`, `cronstable-netbsd-amd64`
  and `cronstable-illumos-amd64`. Each is built in a hardware-accelerated
  virtual machine of that system, since no runner offers one and PyInstaller
  cannot cross-compile. The OpenBSD binary targets OpenBSD 7.9, which offers
  no cross-release ABI guarantee, so a new asset follows each release; it
  ships without `orjson`, because OpenBSD's Rust predates that package's
  minimum. The illumos binary is built on OmniOS r151054 LTS and runs
  anywhere the illumos ABI does, including OpenIndiana and SmartOS zones.
- Releases now attach `.deb` and `.rpm` packages for `amd64`, `arm64`,
  `i686`, `armv7`, `ppc64le`, `s390x` and `riscv64`. Each installs the
  release binary as `/usr/bin/cronstable` alongside a systemd unit, a starter
  configuration in `/etc/cronstable.d`, and a `cronstable` service account,
  and declares the glibc version its binary needs, so a host too old for it
  refuses the install instead of failing at first run. The service is left
  stopped and disabled: the shipped configuration schedules no jobs, so
  starting it is `systemctl enable --now cronstable` once you have edited the
  file. Removing a package leaves `/etc/cronstable.d` and
  `/var/lib/cronstable` behind.
- cronstable ships a systemd unit, `packaging/systemd/cronstable.service`.
  It runs as the `cronstable` user, reloads the configuration on `SIGHUP`
  through `systemctl reload`, and lets cronstable drain its own running jobs
  on stop rather than having systemd signal them directly.
- Releases now attach `cronstable.json`, the Scoop manifest for the release,
  rendered from the published `SHA256SUMS`. Submitted once to
  `ScoopInstaller/Extras`, it self-updates from that same file every four
  hours, so `scoop install cronstable` tracks releases with nothing pushed
  from here.
- The repository is a Nix flake. `nix run github:ptweezy/cronstable` and
  `nix profile install github:ptweezy/cronstable` build cronstable from
  source against nixpkgs' Python and dependency set, needing no writable
  temp directory at startup. A `nix flake check` job keeps it evaluating.
- The installation documentation states outright that a `-musl` binary is not
  a fallback for a glibc host that is too old. It names
  `/lib/ld-musl-<arch>.so.1` as its interpreter, so a glibc kernel finds
  nothing and the shell prints `not found`, which reads like a corrupt
  download rather than the wrong-libc error it is.
- Releases now attach `cronstable-linux-mips64le`, a 64-bit little-endian
  MIPS binary for glibc hosts such as Loongson and Cavium Octeon
  machines. It is built in an emulated Debian bookworm container, the
  last Debian suite carrying that port, against the Python 3.11 packaged
  there. No MIPS wheels are published for anything, so the whole
  dependency stack and the PyInstaller bootloader are compiled from
  source; `uvloop`, `pynacl` and `zeroconf` all build, while `orjson`
  does not, and that binary uses the standard library JSON encoder.
  There is no musl MIPS build, because Alpine has no MIPS port.
- Every Windows, FreeBSD and MIPS binary now goes through one shared
  architecture check, `.github/scripts/assert_arch.py`, which reads the
  PE machine field or the ELF class, endianness and machine rather than
  parsing the output of `file`. All three ELF fields are compared
  together, since `EM_MIPS` alone does not separate 64-bit little-endian
  MIPS from the 32-bit and big-endian variants.
- Releases now attach FreeBSD binaries, `cronstable-freebsd-amd64` and
  `cronstable-freebsd-arm64`, for FreeBSD 14 and 15 hosts such as
  TrueNAS, pfSense and OPNsense. PyInstaller cannot cross-compile and no
  runner offers FreeBSD, so both are built in a FreeBSD 14 virtual
  machine, amd64 with hardware acceleration and arm64 under full-system
  emulation. PyPI publishes no FreeBSD wheels, so every compiled
  dependency is built from source there; the arm64 build ships without
  `orjson` and uses the standard library JSON encoder.
- Windows releases now cover 32-bit x86 alongside x64 and ARM64, in all
  three shapes: `cronstable-windows-i686.exe`,
  `cronstable-windows-i686.zip` and `cronstable-windows-i686.msi`. The
  32-bit package installs to `C:\Program Files (x86)\cronstable` when it
  is run on 64-bit Windows, and to `C:\Program Files\cronstable` on a
  32-bit host. Use it only where Windows itself is 32-bit.
- Every Windows and FreeBSD binary is now checked against its declared
  architecture before it is packaged, by reading the PE machine field or
  the ELF `e_machine` field. A build that resolved the wrong interpreter
  can no longer ship under another architecture's name.
- The default dashboard theme is now `standard`, the flat neutral one,
  in place of `carolina`. The theme pickers and the `t` cycler in the
  browser and the TUI lead with it, as does `--theme`, and a browser or
  terminal that already remembers a theme keeps the one it has.
- CI tooling updates
- Documentation updates
- The state-backed `@reboot` once-per-boot dedupe now works on macOS and
  the BSDs: with no `/proc` to read, the boot instant comes from the
  kernel's own `kern.boottime` record (via psutil, already a core
  dependency). Previously the daemon lacked any boot identity on those
  platforms, so every daemon restart re-ran `@reboot` one-shots.
- A starting daemon that finds the previous daemon's run of an `@reboot`
  job still running on this host now treats that surviving run as this
  boot's run and skips the duplicate launch, whatever the boot marker
  says: the boot gate and the deferred cluster launch paths both consult
  the in-flight reconciliation's finding. The remembered pid is pinned to
  its process start time, so a pid the OS recycled never counts as the
  survivor -- and reconciliation closes an open record whose live pid
  provably belongs to a younger process (the record of a run cut short by
  power loss, whose pid an unrelated process holds after the reboot).
- In-place rewrites of `web.authToken`/`authTokens` `fromFile` secret
  files now take effect without a restart: the token sources are
  fingerprinted like TLS certificates, so the next housekeeping pass (or
  a `SIGHUP`) rebuilds the web app against the rotated secret, while a
  half-written rotation (an emptied file) keeps the running listener up
  and retries.
- `SIGHUP` requests an immediate config reload, and forces a reparse even
  when file stats are unchanged (a `fromFile` credential rewritten in
  place, a coarse-mtime filesystem); the request survives a failed parse
  and keeps retrying until one succeeds. Previously the signal fell
  through to its default action: it killed the daemon outright and the
  shutdown drain never ran, even though the wiki told operators to reload
  with `SIGHUP`/`cronstable reload`.
- The Windows service takes that same forced reload as an SCM control:
  `cronstable service reload` (or `sc control cronstable paramchange`)
  reparses the configuration immediately, even when file stats are
  unchanged, and retries after a failed parse, exactly as `SIGHUP` does.
  Previously the service accepted no reload control and Windows waited
  on the housekeeping pass; a console run on Windows still does.
- The dashboard's tab title reports live fleet state, worst condition
  first: connection lost, cluster alert, jobs failing (named outright when
  only one is), jobs running, or a quiet fleet with its healthy count and
  next fire. The readouts are plain words with middle-dot separators, and
  running jobs show their elapsed time. When several jobs fail or run at
  once, the title rotates complete readouts every few seconds and pages
  through each job by name rather than truncating. A hidden tab keeps
  polling at a slow 30-second cadence so the title stays current in the
  background, and on a cluster node the title signs with the node's name.
  The page carries a favicon: the cronstable pendulum mark.
- Jobs on the packaged builds (the Homebrew formula, the release
  binaries, the Windows service) can shell out to the `cronstable` CLI:
  the daemon strips PyInstaller's private `_PYI_*` process-linkage
  variables from the environment of every job, DAG task and shell
  reporter, and `cronstable lock run` does the same for the command it
  wraps. Previously those inherited variables made the frozen CLI's
  bootloader refuse to start (its parent is the job's shell, not the
  daemon it expects), so on a frozen install every `state`, `cursor`,
  `lock`, `xcom` and `secret` call from a job failed before the
  subcommand ran, and usually silently: defensively written commands
  (`... || true`) exited 0 while writing nothing. The release binary
  lanes run this shape against each built binary and assert the durable
  write rather than the exit status.
- The dashboard's "Pair a device" QR encodes a deep link: a phone-camera
  scan opens the companion app, or a landing page with install pointers
  when the app is missing, with the pairing payload riding in the URL
  fragment. The link's base follows `push.relay.url`; the copyable string
  stays the raw pairing JSON.
- `web.anonymousScopes: [view]` grants credential-less requests read-only
  view scope for public boards: the dashboard draws view-only chrome,
  mutating routes answer 403, and `GET /push/devices` stays token-gated.
  `/whoami` reports the grant under the reserved `anonymous` label and
  carries the pairing QR's `pairLinkBase`.
- Dependency floors raised to clear published security advisories
- Build and CI toolchain version bumps
- Development consolidated onto a single `main` branch; the wiki publishes
  from `main`, and the README and wiki pages link to it
- Release CI runs get their own concurrency group, where they start at once
  and run to completion regardless of other pushes

## 1.2.41

Hot paths in the scheduler, the cluster gossip,
the HTTP payload builders and the TUI do less work.

- Cron expressions whose day columns are plain lists match and advance
  through a fast path: set membership instead of the L/W/# machinery,
  with the weekday carried forward day to day rather than rebuilt from
  the date.
- A scheduler pass reads the clock once and judges every pause window,
  SLA observation and sleep interval against that instant.
- Cluster gossip precomputes what cannot change while the daemon runs
  (peer URLs, the peer count, the `electLeader` flag), fetches the
  job-set id once per payload instead of once per field, and latches a
  settled view instead of re-deriving it every poll.
- Payload builders copy less: log listings slice the ring in place,
  `GET /jobs` swaps its computed fields into the body it already owns,
  Prometheus label dictionaries are reused across scrapes, and
  fingerprint templates render from the job's variable mapping instead
  of a copy of it.
- The filesystem state backend precomputes its per-job paths and caches
  the filesystem-safe name encoding instead of re-encoding it on every
  keys listing.
- The TUI folds its per-poll aggregates in a single pass over the jobs
  and skips re-rendering panels whose inputs did not change.

## 1.2.40

More Windows work: a service host, a Task Scheduler importer, and a
reporter that writes to the Windows Event Log.

- Windows release assets are now Authenticode signed for both
  architectures: the one-file exe, the exe inside the zip, and the MSI.
  Signing runs through Azure Artifact Signing.
- The readers that answer "which run is the newest" judge by finish time
  instead of by position in the stream. Chaining orders the appends one
  node makes. It cannot order what a peer node sharing the mount appends
  through its own process, so the last record in `runs/<job>` can still be
  an older run. After a restart a job's latest run is now the newest one
  it finished, so `GET /jobs`, the dashboard and the
  `cronstable_job_last_run_*` gauges can no longer report a failure for a
  job whose newest run succeeded. The retry ladder's superseded-by-run
  watermark, the `maxTimeSinceSuccess` reference, the
  `onlyIfLastSucceeded` memo, and `last_duration`, `last_cpu_seconds` and
  `last_rss_bytes` on `/jobs/{name}/runs` and `/jobs/{name}/trends` all
  fold the same way. A slot takeover reconciling another node's
  interrupted run no longer overwrites a newer local run either: the
  synthetic row it installs carries the interrupted run's start instant,
  which is often older than a run this node already recorded. A run of
  this node that a crash interrupted is still the latest run no matter
  what finished around it, because its record stands in the instant that
  run started and `concurrencyPolicy: Allow` (the default) lets an
  overlapping instance finish after it; folding there would hide the
  crash. Runs sharing a finish instant resolve to the later one in the
  stream, the answer the positional read gave. Reading a run listing
  never re-orders it: after a restart the history ring is rebuilt in
  finish order, and from then on it grows in the order this node observed
  the completions. A listing shows every row, so an inverted pair moves a
  cell rather than changing a verdict, and an interrupted run reads
  better where it was seen than where it began.
- `maxRunsPerJob: 1` retains two run records per job and logs the
  adjustment once at startup. The prune keeps the newest records by write
  order, so a retention of one leaves no room for a pair that landed
  inverted, and the run it deletes is then the newer one, which nothing
  can recover. The prune stays write-ordered on purpose: a crash-reconciled
  record under `onMissed: run-once` or `run-all` deliberately carries an
  interruption instant and no finish time, so a finish-keyed prune would
  have no key for exactly the records the reconciliation path writes.
- Jobs can say which directory they start in. The new `workingDirectory`
  key becomes the working directory of the job's process, so a `.bat` or a
  script written around relative paths no longer depends on wherever the
  daemon happened to be launched from, which on an elevated Windows console
  is the system directory. It is the equivalent of the "Start in" box on a
  Task Scheduler action, and it works in a `defaults:` block and on a DAG
  task like every other launch field. cronstable expands `~` and `${VAR}`
  and makes the result absolute at load. A directory that does not exist is
  not a load error: config load runs on hosts that are not the target, so
  the OS decides at spawn and a bad value records the run as a launch
  failure whose log line names the directory. It is deliberately not part
  of the job-set id, so replicas running the same jobs from paths their own
  hosts spell differently still agree on what they are running.
- Jobs can declare a `priority`, one of `idle`, `below-normal`, `normal`,
  `above-normal` and `high`. On Windows it becomes the process's priority
  class at creation; on POSIX the job's process group is reniced to an
  absolute value just after the spawn. How far a Windows class carries is
  asymmetric: descendants inherit `idle` and `below-normal`, while
  `above-normal` and `high` apply to the job's own process, since Windows
  resets an unflagged child of an above-normal or high parent to NORMAL. So
  a `shell: cmd` job at `high` gets cmd.exe at HIGH and the programs cmd.exe
  launches at NORMAL. POSIX renices the whole group and a later fork
  inherits the value, so it has no such split. `normal`, the default, is the
  one level that is never applied. Raising a priority needs
  `CAP_SYS_NICE` or `RLIMIT_NICE` headroom on POSIX: cronstable says so once
  at config load and names the job, and a kernel that then refuses leaves
  the run going at the priority it inherited instead of failing it.
  `realtime` is deliberately not offered, since a runaway job at that class
  outranks the threads servicing disk, keyboard and mouse. The level is part
  of the job-set id when it is set, and rides on `GET /jobs` the same way.
- Ten endpoints that answered a `404` with aiohttp's own `404: Not Found`
  now say what was not found. `GET /jobs/{name}`, its trends and its log
  stream name the job, and the DAG task log stream names the DAG.
  `/schedule/why` and `/jobs/{name}/calendar.ics` answer `no job or DAG
  schedule named ...`, because both resolve a DAG's schedule as readily as
  a job, so the older phrasing described a lookup neither route performs.
  The MCP tool over the same lookup, `cron_why_no_run`, says the same thing
  and now points at `cron_list_dags` alongside `cron_list_jobs`.
  On the loopback endpoint jobs use for durable state, the four `get`
  routes name the missing key, cursor, artifact or secret, and the scoped
  three name the scope they looked in, which is the calling job's own name
  unless the request passed one. That endpoint also gained the error
  envelope the web API already had, so its `401`, the router's `404` and
  `405`, an oversized body's `413` and an unexpected `500` now arrive as
  `{"error": "..."}` rather than plain text a client has to sniff for.
  A DAG's run and XCom routes no longer report every DAG as nonexistent on
  a daemon with no `state:` section: run documents only live in a durable
  store, and the `404` now says which of the two it was.
  The published claim covers only what these two applications serve.
  A request that fails before it reaches one, meaning a malformed request
  line, an unparseable method token, request headers past 8190 bytes or an
  unrecognised `Expect:`, gets a plain-text answer from the HTTP server
  itself, and the cluster peer transport is a separate mTLS listener that
  answers its own bodyless `4xx`. The wiki and the OpenAPI spec now say
  that, and every `4xx` and `5xx` in the spec declares the envelope as its
  response body.
- The coverage gate now reads the Windows code on the Windows CI rows. Every
  Windows branch carried a plain `# pragma: no cover`, which hid it from the
  measurement on Windows as well, while the POSIX branches that cannot run
  there stayed in the denominator and counted as missed; `platform.py` scored
  69% on a Windows run for code that was largely not the code being run.
  There are now three pragma forms: a bare one that hides a branch on every
  OS, and a `(windows)` and `(posix)` pair that hide it only where it cannot
  execute. Each interpreter environment in `tox.ini` has an arm per OS that
  selects the matching profile and carries its own floor. On a Windows
  run `platform.py` now measures 250 statements at 87.67% instead of 149 at
  69.14%. The POSIX side barely moves: 22,329 statements at 96.72%, four
  fewer than before, and those four are the Windows-only user/group
  rejection and priority advisory in `config.py`, which could never run on
  a POSIX cell and were being counted there as missed. The floors are
  unchanged in this release, since honest per-cell numbers have to be read
  off a real CI run rather than one developer machine.
  One number will move for no regression: the merged Codecov figure behind
  the README badge. It is a union across two exclusion sets now, so the
  POSIX reports leave out a Windows-tagged line no Windows test happens to
  reach, and the merged view counts it as missed. Both Codecov
  statuses stay `informational`, so the drop annotates a pull request and
  cannot fail one.
- `cronstable import-taskscheduler` converts Windows Task Scheduler XML
  exports into cronstable jobs, so a Windows estate does not have to be
  retyped. It reads what the documented commands actually emit, including
  the two shapes that stop a parser before any conversion happens:
  `schtasks /query /XML` without `ONE` writes one XML declaration per task
  inside a single root, and the declaration lies about the encoding whenever
  the export passed through a redirect, since `Export-ScheduledTask` returns
  a string stamped UTF-16 that PowerShell writes as UTF-8. Time, calendar
  and boot triggers convert, including the two calendar forms cron can
  express exactly, the nth weekday of a month and the last one. `Exec`
  actions become list-form commands split by the Windows argument rules and
  checked by rebuilding the line, along with the working directory, the
  execution time limit, the instance policy and the priority.
  It is a converter rather than a config-directory loader, which is where it
  departs from what was planned, and the reason is that exporting a task
  does not unregister it: a loader would silently double-run an estate on
  first start. The output is YAML to read, edit and commit.
  Everything that could not be carried across is reported with the element
  responsible and, where one exists, a remedy. On a whole-machine export
  that list is longer than the converted one, and the documentation says so
  with the numbers: of 195 tasks registered on a stock Windows 11 machine,
  111 act through a COM handler, 97 use an internal notification trigger and
  57 have no trigger at all. Those are Windows' own plumbing rather than
  schedules.
  Several refusals exist because the naive mapping would produce
  configuration that cannot load or does not do what the task did. An
  execution time limit of `PT0S` means no limit in Task Scheduler while
  cronstable requires one greater than zero, so it emits nothing rather than
  making 34 of those 195 tasks a load failure. A repetition converts only
  when its occurrences over a day are exactly the product of an hour set and
  a minute set, because a cron minute and hour field multiply, so `PT1H`
  converts and `PT90M` is refused rather than silently doubled. Seconds are
  always dropped, because one imported registration artefact would set the
  whole daemon ticking every second for every other job too. A principal is
  reported and never emitted as `user:`, which is a config-load error on
  Windows and would produce a file that cannot load on the platform it was
  converted for.
- cronstable installs itself as a Windows service. `cronstable service
  install -c C:\ProgramData\cronstable` registers it with the Service
  Control Manager, so it starts at boot and runs whether or not anyone is
  logged on, which is the first thing a Windows evaluation asks for and
  the one thing the documented lifecycle (a console window stopped with
  Ctrl-C) could not do. `remove`, `start`, `stop` and `status` round out
  the set, and `run` is what the SCM invokes; typed by hand it says so
  rather than appearing to hang. It is a ctypes shim over advapi32, in the
  shape the platform module already used for its kernel32 work, so it adds
  no runtime dependency, no PyInstaller hidden import and no second binary.
  Stopping drains running jobs exactly as Ctrl-C does, and the service
  keeps reporting the stop as in progress for as long as the drain takes,
  so an hour-long job does not make Windows call the service hung. The same
  mechanism covers startup, so a slow configuration parse is never a failed
  start. Windows' own recovery actions are configured at install, along
  with the flag that makes them apply to an orderly exit carrying a nonzero
  code rather than only to a crash, without which they would have been
  decorative here. `POST /shutdown` stops the service cleanly and it stays
  stopped.
  Two things an operator has to know, both documented rather than papered
  over. The published one-file executable, which is also what winget
  installs, cannot host a service at all: its bootloader unpacks itself and
  runs the program in a child process, so the process the SCM starts and
  watches never registers. `install` refuses that shape by name and points
  at pip, pipx or the existing `schtasks` recipe. And a service has no
  console, which is what the graceful CTRL_BREAK step of a job kill needs,
  so `killTimeout` bounds nothing unless the service is installed with
  `--console`; that is off by default because an allocated console changes
  what a job inherits, and the trade is written out in full.
  A service also has no stderr, so `service run` opens a rotating bootstrap
  log before anything else and refuses to start if it cannot. Without it a
  service that fails to start is undiagnosable: its standard streams are
  not merely redirected somewhere unhelpful, they are `None`, so the
  default logging setup formats every record, fails to write it, and
  swallows the failure too.
- A sixth reporter, `eventlog`, writes job outcomes to the Windows Event
  Log, which is where a Windows shop's monitoring already looks: Event
  Viewer, a Windows Event Forwarding subscription, SCOM, every SIEM
  connector. It sits in the same `report` block as the other five and fires
  from the same hooks. Each record carries a stable event id (1000
  succeeded, 1001 failed, 1002 failed permanently, 1003 overdue, 1010 and
  1011 for daemon events) and eleven insertion strings in a fixed order, so
  a rule written against it keeps working; there is deliberately no
  template, because the id and the field positions are the contract.
  cronstable does not register its event source, since that needs an HKLM
  write and buys nothing without a message DLL, so Event Viewer prefixes
  the rendered text with its generic "description cannot be found" note.
  That costs the prose only: the provider, the id, the level and every
  insertion string are all present, so the XML view, `wevtutil`, forwarding
  and SIEM connectors read the record normally. Writes go to a background
  thread because registering a source and writing a record are both
  synchronous calls into the Event Log service, and reports run inline on
  the completion path. Fields are capped by arithmetic rather than trimmed
  at the API, because a vector past the combined ceiling makes the write
  fail outright, which would drop exactly the alerts for the jobs that
  produced the most output. `includeOutput` is off by default, the opposite
  of push's `includeLogTail`, because the Application log is readable by
  every local account. On any other platform the reporter does nothing and
  the load warns once, naming every hook that asked for it, rather than
  refusing: nothing can be installed on Linux to satisfy a refusal, so one
  config directory still serves a mixed fleet.
- An `onLate` block that enables only the push reporter and sets no `sla`
  thresholds is now refused at config load, as the same block naming any
  other reporter already was. The check that decides whether an `onLate`
  would really fire predates push and never learned about it, so such a
  hook loaded cleanly and then never fired, which is the silent outcome
  the check exists to prevent.
- Retiring an Event Log writer releases its source handle. A reload that
  renames `report.eventlog.source` drops the old writer without waiting
  for it, which is deliberate, but the handle was only ever released by
  the wait, so each such reload leaked one. The writer's own thread
  releases it now, as it finishes draining. The cap on live writers
  counts what sits in the registry rather than what has left it, so it
  bounded this leak at nothing.
- A secret or bearer token read with `fromFile` is decoded as UTF-8, and a
  leading byte-order mark is stripped along with the surrounding
  whitespace. Both readers took the locale encoding before, which made the
  same file two different secrets on Linux and Windows, and left a mark
  written by Notepad or a PowerShell redirect on the front of the value.
  A token with one passed the non-empty check, so the daemon started
  authenticated and answered 401 to the token its operator had written.
  `env_file` was already read this way; these were the two readers the
  earlier fix did not cover. A secret file genuinely encoded in the local
  code page and holding a non-ASCII byte now fails to load instead of
  resolving to a different string on each platform.
- Running as a Windows service no longer logs a warning and a traceback
  for every batch of captured job output. A service has no standard
  streams, so cronstable skips the copy it would echo to its own stdout,
  and logs that once. The captured lines still reach the reports, the log
  tail and `archiveOutput`, as they always did.
- `import-taskscheduler` converts a command line containing `%SystemRoot%`
  or any other `%VAR%` into a string `command` rather than a list. Task
  Scheduler expands environment variables before it launches anything and
  cronstable expands nothing, so those jobs used to load cleanly and then
  fail every run looking for a file with a percent sign in its name. A
  string command runs through `%ComSpec% /c` on Windows, which expands
  them at run time on the machine the job runs on. On a 195-task export
  from a stock Windows 11 install this is 18 of the 31 jobs it emits.
- The import report no longer labels a task NOT CONVERTED while its jobs
  sit live in the file it just wrote. A task whose second trigger did not
  carry across is now PARTIAL, and NOT CONVERTED means what the YAML says
  it means. The report is the only place that lists which tasks Task
  Scheduler is still running as well, so it had to agree with itself; on
  the same export, 11 of the 24 converted tasks were labelled wrongly.
- One task the importer cannot read no longer costs the whole export. A
  duration or timestamp it cannot parse becomes a blocking note for that
  task, as every other unconvertible thing already was, instead of
  ending the run with a single line and no file. The same applies to one
  unreadable file in a scanned directory.
- `cronstable init` restricts the directory it creates on Windows when any
  local account could otherwise write to it. `%ProgramData%` grants
  `BUILTIN\Users` the right to create files and a new directory under it
  inherits that, so the documented machine-wide setup let any local
  account add a job that a service then ran as SYSTEM. The directory now
  gets full control for LocalSystem and the Administrators group and read
  for everyone else, with inheritance severed. A per-user directory under
  `%APPDATA%` has no such permission and is left as it is. Where the
  directory already exists, the daemon says so once at startup and prints
  an `icacls` line that fixes it.
- The DAG advance pass does less work per entry. The tasks and fan-out
  tables are resolved once per pass instead of once per task or
  dependency, the common terminal states settle on one comparison rather
  than two frozenset lookups, the cycle check walks the graph once, and
  a claim builds its entry from a prepared template. In the same vein,
  config fingerprinting splices the canonical bytes of unchanged hook
  blocks instead of re-encoding them per job, the run stats behind
  `/jobs/{name}/trends` fold their listing in one walk, and the stream
  reader and output mirror shed per-line work. Digests and document
  bytes are unchanged.
- An advance pass refuses a run document that records null where a task
  entry or the fan-out map belongs, naming the entry, before anything
  is copied or claimed. Nothing writes those shapes, so they mean a
  damaged or hand-edited document, and what happened before depended on
  iteration order: an early null crashed the pass, and a late one read
  as absent, which could start a task whose upstreams had failed.
- A `%VAR%` in an imported task's Start-in directory is a blocking
  note. The cmd.exe route that carries a `%VAR%` command cannot carry a
  working directory, since the OS applies it before any shell runs, so
  the task's YAML is emitted commented out with the literal path in
  place to edit, rather than live and failing every spawn.
- `report.eventlog.source` is validated on DAG task templates as it is
  on jobs and `notify:`. A reserved log name or a path separator on a
  task's hook loaded cleanly and surfaced only at runtime, as a dropped
  record or one filed under the log's own key.
- The printed `icacls` remedy grants read to Authenticated Users, the
  same permissions `init` itself applies. As printed before, it severed
  inheritance without the read grant, after which an unelevated
  `cronstable` read the machine-wide directory as holding no
  configuration and fell back to the per-user path.
- Stopping the daemon waits for the Event Log writers on one shared
  deadline. Each writer was joined with the full flush timeout in turn,
  so several writers behind a wedged Event Log service could hold
  shutdown for that many multiples of it.
- `service install` sets its recovery actions again. The handle it
  configured the service through carried only the change-config right,
  and Windows refuses a recovery plan containing a restart action unless
  the handle also carries the start right, even from an elevated prompt.
  Every install therefore registered the service and then failed with
  "could not set the recovery actions: access denied", exiting 1 with no
  recovery configured. The handle now requests both rights for exactly
  that call.

### Packaging

- A one-directory Windows build ships beside the .exe. Every release
  now attaches `cronstable-windows-amd64.zip` and
  `cronstable-windows-arm64.zip`, each holding a single `cronstable`
  directory (`cronstable.exe` beside `_internal`), so extracting into
  `C:\Program Files` yields the `C:\Program Files\cronstable\cronstable.exe`
  path the Windows documentation already uses. The zip exists because the
  one-file `.exe` cannot host the Windows service: its bootloader runs the
  program in a child process the Service Control Manager never sees, so
  `cronstable service install` refuses it by name, and until now the
  service reached pip and pipx installs only. The one-directory build has
  no child process and hosts a service normally; the refusal message now
  points at the zip and the MSI alongside pip and pipx. The build comes
  from the same spec behind a new `CRONSTABLE_BUNDLE` switch (the
  release lane's `both` mode emits the one-file and one-directory
  layouts from a single analysis), and the Windows release lane proves
  each zip against the real SCM (`service install`, `status`, `remove`
  under a CI-scoped name) before attaching it. winget continues to install the portable one-file executable.
- An MSI for managed machine-wide deployment. Every release also
  attaches `cronstable-windows-amd64.msi` and
  `cronstable-windows-arm64.msi`, WiX-built per-machine installers for
  GPO, Intune and SCCM. The MSI installs the one-directory build to
  `C:\Program Files\cronstable`, puts the install directory on the system
  `PATH`, and registers the `cronstable` service with exactly the
  settings `cronstable service install` writes, including the recovery
  actions and the flag that applies them to orderly failure exits; a
  parity test holds the two spellings equal. A first install registers
  the service without starting it, because there is no configuration yet
  and a start would burn the recovery retries; an upgrade stops the
  running service for the file switch and starts it again when the
  existing install's configuration directory is present, and
  `STARTSERVICE=1` starts it on a first install whose configuration was
  deployed ahead of the package. `CONFIGDIR` and `ADDPATH` are
  remembered across upgrades, so a fleet push never has to repeat them;
  passing one on an upgrade command line changes it. Uninstalling
  removes the service, the files and the `PATH` entry and leaves
  `C:\ProgramData\cronstable` alone. The release lane installs and
  uninstalls each MSI for real on the runner, asserting the registered
  ImagePath and recovery actions in between, and drives a real major
  upgrade that proves a custom configuration directory survives and the
  service comes back up.
- Windows binaries, zips and MSIs are Authenticode-signed. On a
  release, a dedicated job signs the one-file executables, each zip's
  inner `cronstable.exe` and both MSIs with Azure Artifact Signing,
  rebuilding the zips and MSIs from the signed payload, so the
  published `SHA256SUMS` and release assets describe signed bytes.
  Every signature gets an RFC 3161 timestamp and outlives the
  short-lived signing certificates. Without the signing secrets the
  release ships unsigned with a warning, as before.

## 1.2.39

Windows fixes and additions. The first of many updates to address Windows first-class support.

- `shell: cmd` actually runs the command. cronstable now spawns it the way
  the Windows default shell has always been spawned: the command string
  goes to `%ComSpec% /c` untouched, while every other shell keeps its argv
  and `-c`. Before, cmd.exe was handed the POSIX `-c`, started an
  interactive shell, printed its banner, read EOF and exited 0, so the job
  recorded a clean success forever without ever running anything. Going
  through the command processor rather than an argv also keeps embedded
  double quotes intact, which cmd.exe's own quoting rules would otherwise
  mangle. The shell reporter had the same flaw and the same fix.
- Jobs are spawned in their own Windows process group. Ctrl-C in the
  daemon's console no longer kills every in-flight job with 0xC000013A
  and then reports each one failed through every configured reporter;
  a graceful daemon shutdown now genuinely waits for running jobs, as the
  docs always said.
- Job termination on Windows is a real two-step: a trappable
  CTRL_BREAK_EVENT to the job's process group, then, `killTimeout`
  seconds later, the `taskkill /F /T` tree kill. A job can now catch
  the break (`signal.SIGBREAK`) and flush before exiting, and
  `killTimeout` means on Windows what it means on POSIX. Where no
  console is shared (a service context) the graceful step degrades to
  the immediate tree kill, as before.
- Closing the daemon's console window and OS shutdown now trigger the
  graceful drain (a native console-control handler; Python's signal module
  never surfaces those events), bounded by the few seconds of grace
  Windows grants. Logoff is deliberately not one of them: only session-0
  processes receive that event, it fires for every user's sign-out, and
  draining on it would stop an unattended daemon whenever anyone closed
  an RDP session.
- `POST /shutdown` runs the same graceful drain as Ctrl-C/SIGTERM, for
  supervised and console-less deployments. It is refused unless the
  request carries a bearer token granting the `control` scope, even where
  the rest of the API is open.
- The Windows default config path prefers the machine-wide
  `%ProgramData%\cronstable` whenever that directory holds configuration,
  falling back to the per-user `%APPDATA%\cronstable` as before, so a
  service account and an interactive administrator resolve the same
  configuration. An empty machine-wide directory does not take over: it
  would load zero jobs and suppress the config-not-found error with it.
- `cronstable init` writes a commented starter configuration into the
  default config directory, a directory of your choosing, or the one named
  by `-c`, and the config-not-found error now names the path it looked in
  and suggests it.
- A config directory's YAML files are matched case-insensitively, the rule
  the single-file path and the classic-crontab filename markers already
  followed. Windows preserves a name's case without distinguishing it, so
  a `JOBS.YAML` written by an editor that upper-cases the suffix was
  silently skipped, and a directory holding only such files parsed to zero
  jobs with no error path reporting that.
- Captured job output decodes as strict UTF-8 with an OEM-code-page retry
  on Windows, so `dir` output and localized OS messages keep their
  accents instead of collapsing to replacement characters. The
  passthrough mirror writes the daemon's own stream encoding rather than
  hardcoded UTF-8, on every platform: under an explicit non-UTF-8 locale a
  POSIX daemon's mirror now shows `?` for what that encoding cannot
  represent, where it used to write UTF-8 bytes the stream never claimed
  it could carry.
- A classic crontab assigning `SHELL=` an absolute POSIX path is refused
  at config load on Windows with the assignment's file:line (every entry
  below it would otherwise fail at spawn); a POSIX `PATH=` assignment
  warns. `env_file` files with a UTF-8 BOM no longer corrupt their first
  variable's name.
- The Windows executables carry a version resource (product, version,
  copyright in Properties > Details), and a failed winget manifest
  submission now fails the release run. Three suppressions on that job (a
  job-level `continue-on-error`, an `exit 0` on the missing token, and a
  wrapper that swallowed the update's own exit status) had left it unable
  to fail, the same failure mode that froze the homebrew tap across
  several releases while every run stayed green.
- The wiki's Windows pages were corrected to match: the job-termination
  table described the pre-1.2.36 kill order, killTimeout was documented
  as bounding a wait that did not exist, and console close was claimed to
  reach SIGBREAK, which it never did. Running on Windows now also carries
  a running-unattended section (Task Scheduler recipe, log-file config,
  stop path, firewall note) and the Fast Startup caveat for `@reboot`.
- Each job's run-ledger writes are chained, so two completions close
  enough to overlap (a `concurrencyPolicy: Allow` pair, a retry firing
  straight after its parent's failure, a catch-up burst, crash
  reconciliation racing a live completion) can no longer land in
  `runs/<job>` out of order. The record filename that orders the stream is
  minted inside the append, on whichever pooled worker thread runs it, so
  an unordered pair inverted often (measured 28 of 60 back-to-back pairs
  against the real filesystem store) and left the OLDER run newest: the
  run a restart then restored as `last_run`, and the one an at-the-bound
  prune kept while deleting the newer. Chaining is per job, so unrelated
  jobs still write concurrently, and it is the same guard the in-flight,
  retry-ladder and pause streams already used against the identical
  hazard.

## 1.2.38

Reduction of code. Fixing of bugs and optimizations throughout.

- The package is about 4,600 lines smaller. None of it was meant to change
  behavior. `cron.py`, `cluster.py` and `__main__.py` account for most of
  it, the backends share their lease helpers through
  `cronstable/backends/_common.py`, and the argparse definitions moved to a
  stdlib-only leaf, so no CLI invocation pulls in the client HTTP and TLS
  graph just to build its parser. The suite follows: `test_cron.py` is
  split by subject and the fixtures every file was copying now live in one
  place.
- The README is a third shorter, each example stack shares one certificate
  generator and node entrypoint instead of carrying its own, the six
  screenshot scripts became one, and the logo engine has a single
  hand-maintained copy that the demo page and logo lab are generated from.
- Every web API failure reaches the client as the JSON error envelope. An
  unhandled error used to escape to aiohttp's own handler, which answers
  plain text (or HTML on an `Accept`), so the 500 was the one status a
  client could not parse the way it parses the rest. A store call that
  outruns its budget answers 504 rather than 500. The reason goes to the
  log, never into the body.
- The three endpoints that serve text (`/version`, `/job-set-id` without a
  JSON `Accept`, and the schedule lint's text form) ignore a `Content-Type`
  set under `web.headers`, like every other route. A deployment that set
  one saw those three come back as 500s.
- `GET /activity` takes the same clamped `limit` the other capped listings
  take. Its default still serves the whole retained window.
- A DAG catch-up offset elapsing during a graceful stop no longer creates
  runs and forks task subprocesses on the way out. The sleepers are
  interruptible and are cancelled with the rest of the launch-adjacent
  work, and the checkpoint stays open, so the next boot resumes the slots
  still owed.
- A run document recording a mapped index it holds no entry for is repaired
  instead of wedging. The claim pass materialises the missing instance and
  fails it with a reason, so the run terminalises, releases its advance
  lease and becomes eligible for retention. Under 1.2.37's absent-instance
  rule alone, such a run stayed open for the life of the daemon.
- The DAG summary memo is invalidated even when the write that should have
  busted it times out or raises. An abandoned store call can still land, so
  a failure could leave the fleet reading a stale run summary for the whole
  memo window.
- One unreadable job during boot reconciliation degrades to a logged skip.
  It used to abort the rest of the boot tail (DAG reconcile, retry re-arm,
  the job API start) while the other workers kept mutating scheduler state
  behind it.
- The mail, Sentry and webhook reporters read a `fromFile` secret on the
  executor, the rule the launch path already followed, so a hung secret
  mount no longer blocks the scheduler from the completion path. A start
  cancelled while staging those secrets hands its concurrency slot back.
- Two warnings that latched for the life of the process now re-arm per
  episode: the passthrough mirror's "backed up, dropping output" once its
  consumer drains, and the candidate-set truncation once the fleet fits the
  cap again. The truncation warning also stops re-firing every poll round
  on ordinary membership churn, and `candidates_truncated` is re-derived on
  a node nobody polls rather than reporting whatever the last build saw.
- An oversized `/peer` response that shedding the fleet view cannot bring
  under the cap is logged as an error saying peers will record the node
  oversized and drop it from their quorum. A peer advertising an empty node
  name is refused rather than counted toward quorum.
- A statsd `job_started` emission cancelled while its transport is still
  opening no longer evicts that live transport from the pool, and one that
  fails is logged the same way whichever arm catches it.
- Filesystem store housekeeping stats an idempotency document before
  reading it, so a GC pass no longer opens and parses every permanent claim
  and every live TTL on the one lane its budget shares. A JSON `true` in
  `expiresAt` reads as unclassifiable rather than as expired.
- Byte payloads decode as strict UTF-8 on hosts without orjson, matching
  orjson's own contract, so a BOM or a UTF-16 mapped-task XCom is refused
  everywhere instead of parsing on one host and failing on the next.
- The terminal dashboard's activity card retains the same 80 jobs the web
  card and its own fan-out fallback do, instead of holding a row list per
  job at fleet scale, and an approval gate parked on a decision paints as
  pending again.

## 1.2.37

- `catchupJitterSeconds` now spreads DAG catch-up replays the way it always
  spread plain-job backfills: the same deterministic per-name offset,
  slept out on a spawned task so one dag's spread never stalls the
  scheduler pass. The key was accepted and validated on dag schedules but
  silently never applied. The deferred replay also checkpoints the
  watermark it owes (a `catchup-dag/<dag>` stream, the twin of the job
  engine's `catchup/<job>`) before the sleeper spawns and closes the
  cycle after the last run document lands. A restart during the offset
  used to lose the backfill to run documents created meanwhile; now it
  resumes from the checkpoint. And after the sleep the replay re-checks
  `onMissed`, the schedule type, and cluster ownership, as the job
  backfill always has.
- Every 4xx and 5xx body the web API serves is now one JSON envelope,
  `{"error": "<reason>"}`, across the job, DAG, schedule, state, and push
  routes alike, including the auth middleware's 401 and the router's own
  405 (wrong method) and 404 (unmatched path). Previously the body was
  JSON on some handler families, plain text on others, and empty on a
  few, so a client had to sniff per endpoint. The envelope's own content
  type wins over a `web.headers` one in any spelling, the rule `/metrics`
  and the live tails already followed, and every other endpoint now keeps
  its own content type the same way, whether it serves JSON, the
  dashboard page, or a calendar feed. A deployment that set a content
  type there used to see those routes come back as 500s.
- The activity heatmap on both dashboards fills from one `GET /activity`
  request instead of a `GET /jobs/{name}/runs` per job per refresh. The
  endpoint serves every job's retained runs reduced to the three plotted
  fields, on the same shared-product machinery as `/jobs` and `/fleet`
  (ETag, gzip, busted by the local events that change run history), and
  both clients keep the per-job fan-out as a fallback against a daemon
  that predates it.
- `GET /metrics` shares one build across the scrapers that arrive while it
  is rendering, instead of only across those that arrive after it finishes.
  On a large job set the render runs on a worker thread, and every scraper
  landing during it used to start a render of its own: a Prometheus pair
  plus an agent and a federation puller hitting the same second paid four
  full builds of a body that runs to tens of megabytes. A local change
  (a run, a launch, a pause, a reload) that lands mid-render also no longer
  loses its cache invalidation to the older build finishing afterwards, on
  `/metrics` and `/jobs` alike.
- `/cluster` reports `candidates_truncated`, and the daemon logs a warning,
  when the bridge-discovered candidate set outgrows what a node may
  advertise. Past that point a `spread` job whose owner falls in the
  dropped tail can run on more than one node, which is not something an
  operator should have to infer from run history. The cap itself moved from
  256 names to 512, matching the per-node job-summary cap, which is still
  half the peer response budget in the worst case.
- `POST /jobs/{name}/start` and `/cancel` answer with the same JSON acks
  their MCP twins return (`{"started": ...}` and `{"cancelled": ...,
  "instances": N}`) instead of empty 200s, and the DAG run listing and
  trigger responses carry the subject under `name` as well as `dag`, the
  key the job routes use.
- Every capped listing takes a `limit` query parameter; the old spellings
  (`count` on the schedule preview, `per_job` on the calendars, `runs` on
  the resources series) keep working as aliases read when `limit` is
  absent. `GET /jobs/{name}/runs`, the one run listing without a cap,
  gained the same clamped `limit` its DAG and MCP twins had; its default
  still serves the whole retained window.
- The schedule describers no longer speak confidently about schedules the
  engine refuses to load. Wrap-around ranges (`fri-mon`), steps that
  escape their field (`*/12` on months, `59/1` on minutes), and the
  classic-crontab-only `@midnight` all read as a `Custom schedule:` line
  now, in the daemon's describer and the dashboard sandbox alike; every
  engine-legal quirk (`sat-sun`, `0-0`, `30/20`) keeps its prose.
- The terminal dashboard paints DAG states from an explicit port of the
  web page's map instead of a spelling-guess ladder, so `upstream_failed`
  shows fail-red (it painted neutral), `up_for_retry` amber, and
  `skipped` the neutral off ink; a parity test pins the map to the
  engine's vocabulary and the web's map both.
- An operator-configured `web.headers` Content-Type or proxy-buffering
  override no longer breaks the live log tails: the SSE protocol headers
  win over the configured map in any spelling, the same guard `/metrics`
  already had.
- A state-section reload that swaps in a healthy store clears the `@reboot`
  gate's "store timed out, stop probing" latch along with the other
  per-store verdicts; the latch used to survive for the life of the
  process, leaving boot-marker dedupe degraded on a healthy replacement
  store.
- The mail, Sentry, and webhook reporters resolve their
  value/fromFile/fromEnvVar secrets through the same shared resolver as
  everything else, so an unreadable `fromFile` is a clean logged skip
  instead of a traceback out of the completion path, and none of the
  three echoes an env var's name to the logs (mail's long-standing rule,
  now shared).
- The document-key listing applies the same round-trip check the stream
  and namespace listings use, so a foreign file in a namespace directory
  reads as "listing unavailable" instead of decoding into a key that
  addresses a different or nonexistent document; keys carrying a lone
  surrogate now list correctly instead of failing the listing.
- The two mapped fan-in reductions share one absent-instance rule: an
  entry missing for a run-recorded index holds the run open (it reads as
  pending), where the run terminaliser used to skip it and could complete
  a run whose group still read running to every downstream.
- The `dev` extra installs the same list as `requirements_dev.txt` again
  (it had drifted, missing orjson, pynacl, and zeroconf, so an
  extra-based checkout ran the suite with the optional-dependency test
  arms silently skipping); a new test pins the two lists equal.
- Reference-doc gaps closed: the configuration reference now covers
  `notify:`, `push:`, `report.push`, `web.authTokens`, and `web.bonjour`,
  and the HTTP API page documents the `retry`/`rebootPending`/
  `concurrencyScope`/`slot` job fields, run records' `ranAt`, the
  running-row `never_fires` flag, the error envelope, and the new acks.
  `docs/openapi.yaml` declares the envelope, acks, and `limit`
  parameters.
- The statsd timers (`.duration`, plus `.cpu` under `monitorResources`)
  no longer carry a literal `@0.1` sample-rate flag. Nothing was ever
  sampled (every run sends exactly one observation), so the flag made
  rate-honoring statsd servers weight each observation 10x. If your
  dashboards divided by 10 to compensate, remove that correction when
  upgrading.
- A DAG whose catch-up replay hits the 100-run cap now logs the same
  warning the job engine's cap always logged, naming
  `startingDeadlineSeconds` and `onMissed: run-once` as the escape
  hatches; the truncation used to be silent.
- A DAG task that never started reports `failReason: "launch failed"` on
  both paths that can get it there; one of the two used to say
  `"launch error"` for the same situation.
- `cronstable state` sends its error and refusal messages to stderr, the
  convention every other cronstable command already follows; success
  summaries and inventories stay on stdout, so piping them is now clean.
- A typo'd `--log-level` exits as a normal usage error naming the valid
  levels instead of an `AttributeError` traceback, and lowercase
  spellings (`--log-level debug`) now work; `--help` also explains that
  `-v` is validate-config, not verbose.
- `tox -e mypy` (the CI type gate) installs the package and drops its
  global `--ignore-missing-imports`, which had silently typed every
  third-party surface as `Any`; the deps that legitimately cannot
  resolve are now enumerated per-module in `pyproject.toml`, so a new
  unresolvable import fails the gate.
- Loading a large configuration is much faster, and the cost per job no
  longer climbs with the size of the file. Parsing scaled with the square
  of the job count: 1,000 jobs took 0.9 s, 4,000 took 12.5 s, and 8,000
  took 49.6 s. The cause sat in strictyaml's bundled copy of ruamel, whose
  sequence deep-copy re-copies the sequence's annotations once per element
  instead of once in total, and `jobs:` is normally the only long sequence
  a config has. cronstable now corrects that method at import time when it
  finds it uncorrected, and the same three files parse in 0.4 s, 1.4 s and
  2.8 s. Startup, `--validate-config`, `--job-set-id` and every config
  reload pay the lower cost.
- A peer that gossips an empty node name can no longer stand the whole
  cluster down. The empty string passed every validation the peer payload
  applies (it is printable and well under the length cap) yet sorts below
  every real name, so one buggy or hostile peer made every node that saw
  it elect `''` as leader. No node matched that name, every `Leader` job
  stopped firing cluster-wide, and `/cluster` still reported the cluster
  quorate and conflict-free. Empty names are now rejected where the peer
  payload is parsed, and all three places that fold peer names into the
  election spell the guard the same way.
- The `quorate_vouched` set a node advertises on `/peer` is capped, like
  the `@reboot` ran-set beside it. It is the one re-advertised set built
  entirely from absorbed peer data, so an inflated upstream peer could
  walk a healthy node's own response past the size cap that honest peers
  enforce, and they would then record it as an oversized failure and drop
  it from their quorum. The list is sorted before it is capped, so every
  node keeps the same prefix and the lowest names, which is what the
  election reads. As a backstop, a response that exceeds the cap anyway
  now sheds its observability-only job summaries rather than shipping a
  body peers will reject.
- `GET /metrics` is compressed for scrapers that accept gzip, which
  Prometheus always does. Exposition text is the same metric names and
  label blocks repeated once per job, so it compresses about 17x: at
  10,000 jobs a 22.0 MB scrape becomes 1.32 MB for roughly 7 ms of CPU.
  It was the largest recurring payload the daemon served and the only
  large one going out uncompressed.
- `GET /metrics` and `GET /fleet` share one built response across the
  clients that ask for it within a second, the way `GET /jobs` already
  did. Several scrapers landing together used to each rebuild the whole
  metric universe on the event loop, and every open dashboard tab paid a
  full fleet merge, which is O(nodes x jobs). `/fleet` also gained the
  ETag and gzip its sibling poll endpoints had; a local change (a run, a
  launch, a pause, a reload) still busts all three memos so it renders on
  the very next poll.
- A DAG task renamed while a run is in flight no longer wedges that run
  forever. If the renamed task was the one a mapped task fans out from,
  the run document held an entry under the old name and none under the
  new one, and the mapped placeholder waited on a task that would never
  appear. The run never reached a terminal state, so it renewed its
  advance lease for the life of the daemon, retention never collected it,
  and every advance pass copied the whole document to change nothing. The
  placeholder now fails with a reason naming the missing source, which is
  the rule the dependency and completion checks already applied.
- A job that emits a very long line without a newline (a progress bar, a
  binary blob, a stuck writer) no longer stalls the scheduler. The bytes
  carried between reads were rebuilt on every read, which is quadratic:
  at the 16 MiB `maxLineLength` default that measured 10.1 s of pure
  copying on the event loop for one line. The pieces are now carried and
  joined once, measured at 11 ms, and the length cap is applied without
  ever assembling the over-long line.
- Housekeeping is back to at most once per wall-clock minute on
  deployments that run DAGs. The gate looked only at whether a cron job
  fires at second granularity, but the DAG orchestrator also shortens the
  loop's sleep, so a config with DAGs and no second-level job re-ran the
  whole config reload, cluster, web, push, state and SLA block on every
  DAG wake.
- The DAG task log pane in the dashboard is bounded and no longer slows
  down as it fills. It appended by rebuilding the whole buffer and
  measured the buffer's height once per line, both of which cost more the
  more lines were showing, and unlike the job log pane it had no line
  cap at all. It now uses the same append path as the job log.
- Container images build their dependency layers from `pyproject.toml`
  alone, with the source tree copied only at the end, so a commit that
  touches only source reuses the cached dependency layers instead of
  recompiling every dependency for every distro and architecture. Release
  builds deliberately miss that cache so a release still resolves every
  dependency fresh. The build context also drops the documentation,
  wiki, benchmark and packaging trees it never read, about 48 MB.
- The webhook reporter shares one connection pool per daemon instead of
  opening a fresh connection, and a fresh TLS handshake, for every
  report. Each report keeps its own session, so its own timeout and
  cookie jar, while the sockets and the SSL context underneath are
  pooled and held for 90 seconds, long enough that a minutely job's next
  report rides the connection its last one opened. The pool is
  deliberately uncapped and is closed on a graceful stop.
- The pipes of a capturing job no longer take `maxLineLength` as their
  flow-control watermark. That number was there for the reader's old
  `readuntil` call; the chunked reader has enforced the line cap itself for
  a while, so all the setting still did was let asyncio buffer up to twice
  `maxLineLength` (32 MiB by default) per stream per running job before it
  paused the child. The watermark is the reader's own 64 KiB chunk size
  now, and the cap is unchanged.
- Boot-time in-flight reconciliation reads jobs sixteen at a time, like the
  run-history warm-up and the retry re-arm on either side of it. It was
  the last strictly sequential per-job store read on the startup path, so a
  large crontab on a network mount paid one full read latency per job
  before the first scheduling pass, and an unhealthy store cost one read
  timeout per job instead of one for the pass. Each job is still reconciled
  exactly once, and its own open and closed writes stay ordered.
- The terminal dashboard's activity heatmap no longer dies with a
  `KeyError` when it meets a run outcome its shading ladder does not know.
  The lookup sat inside the paint loop, so a single unrecognised outcome
  took the whole running dashboard down once per frame; an unknown outcome
  now paints in the unknown ink, and a parity test fails the build if the
  ladder falls behind the outcome vocabulary.
- The dashboard's fleet view no longer stacks overlapping `/fleet` requests
  when the daemon answers slower than the poll interval. It was the one
  secondary poll the earlier in-flight sweep missed, so it added a request
  per cycle against a per-origin connection budget the held log tails
  already draw on. A test now holds every secondary poll to the guard, not
  just this one.
- The MCP `cron_query_metrics` tool formats the metric universe on the
  default executor rather than the event loop once the resident job count
  clears the threshold `GET /metrics` already uses (the family build, which
  reads live scheduler state, stays on the loop), and it shares one built
  sample snapshot across the callers that arrive within a second, the way
  `GET /metrics` shares its response. An agent polling metrics no longer
  stalls job dispatch at fleet scale.
- The three reporting contexts (a job run, an SLA breach, a `notify:`
  event) name their shared `template_vars` key set once, and a parity test
  holds all three to it. A template written for `onFailure` is meant to
  render unchanged on `onLate` and on a notify event, and a missing name
  renders empty instead of raising, so drift between them was invisible at
  runtime. No key name or value changed.
- The cluster's "a peer declared this coordination value and it is not
  ours" check is one shared predicate now, read by the mutual-agreement
  exclude set and by both conflict detectors, and the set of declared
  fields those two halves cover is fenced by a test. A new coordination
  field can no longer reach the detector without also dropping the
  diverging peer from the agreeing set we gossip. No behaviour change.
- What the wheel ships is derived from the source tree and diffed against
  what `pyproject.toml` declares, so a new subpackage or a new runtime data
  file that never reached `packages` or `package-data` fails a test instead
  of shipping a wheel missing the dashboard page or a whole backend.
  MANIFEST.in's add-backs inside the pruned `docs/` tree are checked to
  still exist too.
- Every example config under `example/` is parsed by the real parser,
  cross-section validation included, so a schema change that leaves the
  examples teaching an old spelling is caught here instead of by whoever
  copied one. Compose files and Kubernetes manifests are classified out by
  rule rather than by a skip list, so a newly added example has to parse.
- The differential that replays the cron golden corpus through both the
  dashboard's client-side schedule engine and the daemon's now runs in
  CI, where playwright is a dev dependency and one matrix cell installs
  the browser. It had been self-skipping everywhere, including on the
  machines that changed either engine, so that cell now also proves the
  test passed rather than skipped (a browser-revision skew between the
  two installers would otherwise restore the silent skip). The
  differential compares validity verdicts as well as the previews of
  mutually-valid expressions: the sandbox's step parsing is strict the
  way the engine's is, where it used to salvage numeric prefixes and
  confidently describe `*/2.5`-style schedules the daemon refuses to
  load.
- A second YAML-parse benchmark, `config.parse_yaml_3k`, gates the config
  parse at a job count where a complexity regression is visible. The
  quadratic `Seq` validation fixed above shows up at 300 jobs, the size
  `config.parse_yaml_300` measures, as a 38% bulge that a loaded runner can
  argue with; at 3,000 jobs it is 5.3x.
- The logo engine now has one hand-maintained copy instead of four. The
  dashboard keeps its inline copy (that page must stay a single
  self-contained file), the demo's is generated from it by
  `scripts/build_demo.py`, and the logo lab and comparison page share an
  extracted `docs/logo-engine.js`. A test pins the extract to the
  dashboard's copy and fails either page for regrowing an inline one,
  where only the dashboard and demo pair had a drift guard before.
- A finished run's live-log ring buffer is released once a newer run
  supersedes it. Only the newest run's logs are replayable, but every
  retained history entry kept its full ring in memory anyway, so a
  long-running daemon with chatty jobs slowly pinned unservable log
  buffers, up to fifty rings per job.
- Lease heartbeats skip the directory flush. A renew or release only moves
  the expiry of a lease whose fence it keeps, and losing such a write to a
  crash just means the lease expires a little earlier, so an idle HA pair
  no longer spends tens of thousands of directory flushes a day
  maintaining its election. Writes that issue or bump a fence keep the
  full crash-durability barrier, and every lease write still flushes its
  own bytes before the rename.
- `GET /dags` answers an unchanged conditional poll with `304 Not
  Modified` and compresses large bodies for clients that accept gzip;
  `GET /cluster` compresses too. The per-dag run listing behind the
  `/dags` rollup and the run drawer is also served from a short
  memo between local changes, so dashboard polling of a quiet store no
  longer performs one store listing per dag per poll per viewer.
- A mapped task's fan-out list is parsed from the artifact's bytes
  directly (no decoded second copy) and, past 64 KiB, on a worker thread.
  Parsing a multi-MB XCom inline used to stall the scheduler loop for
  tens of milliseconds per expansion.
- `fromFile` secrets are read on a worker thread when a run is staged.
  The read sits inside the launch chain, so a slow or hung secret mount
  (a Kubernetes secret volume, NFS) used to stall the event loop itself
  rather than just that launch.
- Boot rehydration reads the ledger sixteen jobs at a time instead of one
  by one. Warm-up ran before the first scheduling pass, so its wall clock
  was pure boot delay: seconds at fleet scale on local disk, minutes on a
  network mount, and a hung mount now costs one read timeout, not one per
  job.
- Subprocess spawns are gated sixteen at a time when one slot launches
  many jobs. The fork/exec setup is synchronous work on the event loop,
  and an ungated 500-job burst occupied it for up to a second each minute
  boundary while web requests and cluster heartbeats waited.
- One built `GET /jobs` response (payload, ETag, body, gzip) is shared
  across every poller for up to a second, and locally recorded runs,
  launches, pauses and reloads rebuild it immediately. A wallboard plus N
  dashboard tabs used to cost N identical builds per poll cycle.
- The state garbage collector sweeps idempotency documents whose TTL
  lapsed a whole grace window ago. An expired claim is already
  re-winnable, but its document stayed on disk forever, so the documented
  per-event dedupe pattern grew a flat directory without bound.
- Job output mirrored to the daemon's own stdout/stderr is written by a
  dedicated thread with a bounded queue. The write used to run on the
  event loop, so a consumer that stopped reading (a stopped
  `docker logs`, a suspended console) froze the entire daemon; now it
  wedges only the mirror, which sheds its oldest batches (the queue is
  bounded in both count and bytes) until the consumer drains.
- Dashboard: the header mark's glow is applied per drawn primitive
  instead of on the whole svg, whose animated geometry forced a
  near-half-viewport filter re-raster every frame; the per-second
  relative-time sweep skips cells whose text did not change; the
  secondary poll fetches (`/cluster`, `/node`, `/dags`, `/state`) skip a
  cycle while their previous request is still in flight instead of
  stacking connections against the browser's per-origin cap; and the
  balance-recovery planner skips a frame after any pass that overran its
  budget, so weak machines drop to half-rate planning instead of dropped
  frames (validated by a knockover Monte Carlo: 24 of 24 seeds caught
  and held at forced half rate; `planBudgetMs: 0` pins the budget off
  for deterministic captures).
- A live SSE log tail delivers a burst of lines as one joined write per
  wake instead of one timer task, one frame build and one transport
  write per line per viewer, which cost the scheduler's loop thousands
  of coroutine steps a second under a chatty job. The framing benchmark
  moved with the code: `webapi.sse_burst_20k` times the burst path and
  retires `webapi.sse_frame_20k`, whose per-line seam no longer exists.
  The smoke test's never-skip net is now derived from
  `benchmarks/expected_gated.txt` instead of hand-copied from it, which
  is the gap that had let the old metric die silently.
- TUI: the heat overlay's per-job run fetches run as a background task
  with a few requests in flight, instead of strictly one at a time
  inside the poll loop, which froze every panel for the sum of up to 40
  round trips each refresh; entries for jobs removed by a reload are
  pruned.

## 1.2.36 (2026-08-03)

Defect fixes from a full-application review.

- Windows: cancelling a job (executionTimeout, Replace, shutdown, or the
  cancel API) now kills the process tree while its root is still alive.
  Before, the real workload of a shell-form command could survive as an
  orphan, and a Forbid job could double-run after a timeout.
- The Forbid/Replace launch gate is serialised per job. A manual start
  racing the scheduled fire (or a double-click on Run) could previously
  launch two instances of a Forbid job.
- DAG catch-up after a suspend or a forward clock jump honours `onMissed`
  and the same catch-up limit plain jobs use, instead of replaying every
  missed occurrence.
- Duplicate job names are refused at config load; previously all but the
  last definition silently never ran.
- A web listener whose every bind fails (port still held by a draining
  predecessor, say) is retried on the next housekeeping pass instead of
  staying down for the life of the process.
- SSE log tails end at web teardown instead of waiting out aiohttp's
  60-second shutdown timeout, so a web, TLS, or MCP config change no
  longer stalls scheduling while open dashboard tails drain.
- CORS preflights reach the `/mcp` OPTIONS route with authentication on, so
  browser MCP clients on `mcp.allowedOrigins` can connect to a
  token-protected daemon.
- The MCP `cron_decide_gate` tool requires the `approve` token scope, like
  the REST decision route it fronts.
- Bearer-token redaction covers the full RFC 6750 charset: tokens carrying
  `+`, `/` or `~` no longer escape redaction, whole or in part. The Basic
  pattern learned the base64url alphabet too.
- The durable store keeps record names monotonic across a backward clock
  step. Pruning could otherwise delete a just-written record while keeping
  stale future-dated ones, and the missed-run/retry watermarks could skip
  new history.
- Stream names carrying lone surrogates (from non-UTF-8 crontab filenames)
  round-trip the store audit exactly; the orphan-blob sweep no longer
  deletes artifact payloads such streams still reference.
- Removing `expand:` from a task while a run is mid-flight no longer wedges
  that run: the recorded fan-out keeps dispatching and the run reaches a
  terminal state.
- Boot reconciliation of DAG runs isolates a stalled or unreadable run
  document. One bad document used to abort state rehydration entirely,
  which also skipped starting the job API.
- Custom `web.metrics.durationBuckets` no longer discard the persisted
  duration histogram on every restart.
- Dashboard: the drawer Logs pane re-attaches when a new run starts
  producing output; a poll that never settles can no longer freeze all data
  loading behind a still-green "live" indicator; the live CPU/RSS chip and
  the command cell update when their rendered values change.
- TUI: a run finishing in the local future (clock skew against a remote
  daemon) no longer crashes the heatmap, and 8-bit C1 escape sequences from
  job output are stripped like their 7-bit forms.
- The MCP stdio bridge pins its stdio to UTF-8, so non-ASCII tool results
  no longer kill it on Windows consoles.
- CI: a fork pull request from a branch named `main` can no longer cancel
  an in-flight release, and the pyinstaller Docker build works from the
  repo-root context again.

## 1.2.35 (2026-07-27)

- Code cleanup - removal of dead and unused code
- Author email update

## 1.2.34 (2026-07-27)

- Logo changes: simplification
- Address GitHub security findings

## 1.2.33 (2026-07-25)

A performance-audit release, the follow-up to 1.2.32's engine pass. That
release took the hot frames a profiler shows; this one takes the distributed
costs only end-to-end measurement shows, across the durable state store, the
run loop's between-fires bookkeeping, the web and metrics endpoints, config
parsing, the cluster paths, and both UIs. It adds no configuration surface.
Where a rewrite touches observable output, the old and new paths were pinned
against each other during review: the cron-expression work by a 3,000-case
differential against 1.2.32's engine (the golden vectors are untouched),
redaction byte-for-byte over a hostile corpus, and the Prometheus value
formatter over 9,000 fuzz cases. The benchmark gate that will hold these wins
grows from 8 to 24 armed metrics, and the audit surfaced and fixed a
long-standing Windows locking race (see Fixes).

### The state store pools its worker threads

- **Blocking store calls dispatch to pooled daemon threads** instead of
  spawning a thread per operation, which cost about 130 microseconds of pure
  dispatch per call, several times the store work itself on a read from a
  warm page cache. Abandonability is unchanged: a worker rejoins the pool
  only once its operation returns, so one wedged in a dead-mount syscall is
  never handed more work and the next call spawns a replacement.
- **Lease and coordination traffic gets its own lane**: a dedicated slot
  pool, and an exemption from the write rate limiter, so a burst of bulk
  record writes (or bulk workers wedged on a hung mount) can never queue a
  lease renew past its TTL and expire a live holder's fence.
- **Re-reads of unchanged record files are served from a validated
  in-memory cache**, capped by entry count and total bytes. Entries are
  admitted only after full schema validation, every hit hands the caller a
  private copy, and strict reads bypass the cache in both directions.
- **Documents a caller has already validated can be dumped as trusted**,
  skipping the portability pre-walk; the dump's own failure path re-walks
  and raises the same `UnsupportedValue` it always did.
- **Per-operation store statistics** (count, errors, seconds, measured on
  the worker thread around the store work itself) accumulate per label and
  surface through the backend's stats.

### The run loop does less between fires

- **The due-fire heap tolerates stale entries** and compacts in one pass
  only when they outnumber live jobs, instead of rebuilding eagerly.
- **Pause refresh and cross-node retry-claim scans run on their own
  intervals**, re-anchored when the state backend generation changes,
  rather than riding every housekeeping tick; the claim scan enumerates the
  store's retry streams once instead of probing one stream per configured
  job.
- **Reload reparse runs with the garbage collector held**: the parse's
  temporary object storm no longer triggers collections over the live job
  set mid-reload, and the config signature that decides whether anything
  changed is computed off the event loop. Two new gated metrics
  (`config.reload_gc_100k`, `mem.gc_pause_100k`) watch exactly this.
- **`ResourceMonitor.stop()` reuses the ticker's last process-tree
  snapshot** for the final sample instead of a fresh table walk; per-member
  readings are taken live, and members spawned inside the final interval
  are absent from that sample, the same blind spot the periodic samples
  already carry.

### Web responses render off-loop and revalidate

- **`GET /` and `GET /jobs` answer with a strong validator and gzip**: a
  repeat dashboard load revalidates into an empty 304 instead of resending
  the document, and clients that accept gzip get the compressed body.
- **`GET /metrics` renders in two phases**, snapshotting the metric
  families and building the exposition text on the executor; the per-label
  block memo introduced in 1.2.32 now persists across scrapes (label values
  are part of its key, so it can never serve a stale block).
- **JSON responses are written from pre-encoded bytes**: the Content-Type
  is bare `application/json` (bodies are UTF-8) and non-ASCII values are
  sent raw rather than `\uXXXX`-escaped.
- **SSE log-tail replay is one write** of the retained buffer instead of a
  write per retained line, and per-line frames are encoded through the same
  trusted-dump fast path.
- **statsd endpoints are opened once and reused** (refreshed after 60
  seconds, never cached on a failed open, queued bytes bounded) instead of
  an open-send-close per emit.

### The dashboard and the TUI redraw only what changed

- **The jobs table diffs per-row signatures** and rebuilds exactly the rows
  whose rendered inputs moved; countdown cells keep ticking client-side.
  The pendulum logo's LQR gain seed is computed once per parameter set and
  cached.
- **The TUI's line clipping and padding take an ASCII fast path**, SGR
  color runs dispatch on a single token scan, heat-strip and ANSI-scrub
  results are cached with pruning, wrapped-log windows are sliced by
  arithmetic instead of wrapping the whole buffer, and the log search
  carries its match state incrementally across appends instead of
  rescanning the tail.

### Config parses less and remembers job identity

- **Included files ride the content-hash parse cache** that already served
  config directories, so an unchanged include is not reparsed; cycle and
  overlap detection are unchanged.
- **A crontab parsed once is carried through the defaults merge** instead
  of being reparsed per job, schedule lint results are cached per parse,
  and a job whose `onLate` block is the untouched default settles that
  validation with one identity test.
- **Job digests share a per-reload memo** for the config blocks jobs share
  (the digest bytes are unchanged, so persisted fingerprints and the golden
  are unaffected), and SLA payload views are precomputed at parse time.
- **The cron-expression engine got a further pass** over its search
  internals and its equality check (resolved-text comparison first), pinned
  by the differential above; parse error messages are unchanged.

### Cluster and backend paths stop re-deriving

- **Rendezvous-hash ownership streams its candidate bytes** and memoizes
  answers against the peer-state mutation generation, the gossiped fleet
  summary body is cached as bytes and replayed for 304 responses, and
  `@reboot` advertising reuses the same gates as the membership test.
- **The etcd campaign tries a plain linearizable range read first** and
  falls to the create-if-absent transaction only when the key is empty; the
  Kubernetes backend gets its own client pool. Lease fencing semantics are
  unchanged in both.
- **Redaction pre-screens each line with a casefolded gate** for the secret
  keywords before running the full pattern pass; import-time checks pin the
  gate letters to the keyword set, and output is byte-identical to 1.2.32.

### Startup and the thin clients

- **The daemon no longer imports PyNaCl to learn it exists**: the startup
  probe asks importlib for the module spec (the real import cost about 10
  ms and 1 MB of RSS on every start, for a reporter most installs never
  configure). The import happens at the first sealed-box use; a PyNaCl
  installation that is findable but broken now surfaces there, as a
  per-send `PushError`, instead of at config load.
- **`--validate-config` and `--job-set-id` answer without building a
  scheduler**, and the `jobcli` / `mcp` / `tui` entry stubs register their
  flags without importing asyncio or the daemon; a parity suite asserts the
  stubs match the real registrations flag for flag.
- **The push log-tail trim bisects** to the drop count instead of removing
  one line at a time (verified equivalent over 400 randomized payloads).

### The benchmark gate doubles its coverage

- **16 more metrics are release-gated** (state mutation, reload GC, idle
  wake rate, SSE fan-out, resource-monitor stop, DAG advance, cluster
  ownership, web UI render and append, push sealing among them), bringing
  the expected-gated ledger to 24; `push.seal_500` arms now that the
  baseline release ships the module.
- **Five new absolute ceilings wait in a `proposed` block** (not read by
  the comparer) until one release publishes a CI-observed value to size
  them against; the local measurements recorded there (for example
  `state.mutate_document_1k` at 1.161 s, `webui.render_term_5k` at 69 ms)
  exist to make that later sizing auditable.
- **About 790 lines of new tests pin the rewrites**: the worker pool's
  wedge and spawn-failure paths, record-cache isolation, the Prometheus
  two-phase seam, resource-monitor sampling, CLI stub parity, and fast
  path versus slow path agreement in the portable JSON codec.

### Fixes

- **Two schedulers sharing a Windows state directory could crash a claim
  pass on first contact with a fresh lock file.** The lock bootstrap
  (msvcrt needs a byte present before it can lock one) raced: both sides
  could observe the empty file, and the loser's own bootstrap write then
  landed on the winner's just-locked byte range, which Windows rejects, so
  a `PermissionError` escaped the lease acquire instead of the loser
  waiting its turn. Present since the durable store's lock files were
  introduced; this release's pooled lease dispatch made rivals arrive
  close enough together to hit it. The loser now falls through and
  contends on the lock; two regression tests cover the simulated loss and
  the real byte-range collision.

## 1.2.32 (2026-07-25)

An alerting-reach release, with a round of hot-path tuning alongside it. A
fifth reporter delivers end-to-end encrypted push alerts to paired devices
through a hosted relay that never sees plaintext; a device-pairing API and a
dashboard QR panel manage those pairings; a new `GET /whoami` tells any client
what its bearer token may do; and an opt-in Bonjour/mDNS advert lets a
companion app on the same network find the daemon without a typed URL. Both
capabilities are optional extras (`push`, `discovery`) and both fail closed at
config load: a config that asks for either on an install without the library
refuses to start instead of silently not alerting or not advertising.

A full CPU-efficiency review then took the remaining cost out of the cron
engine, the Prometheus scrape and the run loop's per-tick bookkeeping. Every
figure in those sections is from an A/B benchmark of this release against the
previous one on the same machine, and every change is output-identical:
the engine's answers are pinned by the golden vectors plus a 104,244-case
differential against the previous implementation, and a scrape renders
byte-for-byte the same exposition text.

### End-to-end encrypted push alerts (the `push` reporter)

- **A fifth reporter, `push`, seals every alert to each paired device's public
  key** (a libsodium sealed box: X25519 + XSalsa20-Poly1305) and hands the
  ciphertext to a hosted relay that forwards it to the platform push service
  (APNs). The relay sees only a device token, a ciphertext, an opaque
  collapse-id hash, a priority, and an event flag, never job names, hostnames,
  or log lines, so a self-hosted daemon can use a shared relay without
  trusting it. See the
  [Push Notifications wiki page](wiki/Push-Notifications.md); the versioned
  wire contract is [`docs/relay-protocol.md`](docs/relay-protocol.md).
- **`report: push:` rides the existing report schema** on `onFailure` /
  `onPermanentFailure` / `onSuccess` / `onLate` and under `notify.report`, so
  DAG failures, approval gates, and leader/quorum events can push too. Its
  keys: `enabled` (default `false`), `priority` (`time-sensitive` or
  `passive`, relayed as the APNs interruption level), and `includeLogTail`
  (default `true`).
- **A daemon-global `push:` section says where alerts go and where pairings
  live**: `push.relay.url` (required, http(s)) plus an optional
  `push.relay.timeout`, and registry storage that rides the durable `state:`
  store when one is configured (one document per device, cluster-visible,
  never swept by state GC) or a local `push.devicesFile` otherwise.
- **The sealed payload always fits the platform cap**: the ciphertext is sized
  so the relay's final APNs JSON stays under APNs' 4096-byte limit, trimming
  the log tail oldest-first (the newest lines carry the failure) and keeping
  the alert's identity (name, kind, host) intact.
- **Push is a new optional extra (`push`, PyNaCl) and fails closed**: a
  `push:` section without PyNaCl installed, `report.push.enabled` anywhere
  without a `push:` section, a `push:` section with neither a `state:`
  section nor `devicesFile`, and a `push:` section on a daemon whose web API
  listens on a routable address with no `web.authToken`/`web.authTokens`
  (the `/push/devices` pairing endpoints would answer anyone who can reach
  the listener; `push.allowUnauthenticated: true` is the override) are all
  `ConfigError`s at parse time. The release
  binaries bundle PyNaCl per architecture behind a sealed-box verification
  step (a broken build is dropped); a lane that cannot build it ships without
  the extra, and the config error then says so.

### Device pairing API and dashboard QR

- **Four new endpoints manage the paired-device registry**:
  `GET /push/devices` lists pairings (push tokens redacted to their trailing
  characters), `POST /push/devices` pairs a device
  (`{name, platform, publicKey, pushToken}`; the same public key pairing
  again updates its record in place and keeps its id, so revocation
  references stay stable), `DELETE /push/devices/{id}` revokes one, and
  `POST /push/devices/{id}/test` round-trips a test alert through the relay
  so a silent phone is debuggable from the dashboard. All ride the existing
  listeners, bearer tokens, and scopes (`view` to list, `control` to mutate)
  and answer `404` until a `push:` section is configured, so a reload that
  adds the section needs no web-app restart.
- **The dashboard gains a "Pair a device" panel** (command palette and
  settings): a QR code of `{v: 1, name, url, token}` plus the same JSON as a
  copyable string, with a warning when the stored token is the all-scopes
  one, pointing at a scoped
  [`web.authTokens`](wiki/HTTP-API.md#scoped-tokens-webauthtokens) entry for
  phones instead.

### `GET /whoami`

- **A new introspection endpoint describes the presented bearer token**:
  `{authenticated, label, scopes, allScopes}`, so a companion app can show
  what it is allowed to do and the dashboard can warn before its pairing QR
  hands a phone the all-scopes token. With no token configured there is no
  auth middleware to match against: `authenticated` is `false`, `allScopes`
  is `true`, and every scope is effectively granted.

### Bonjour/mDNS LAN discovery (`web.bonjour`)

- **`web.bonjour: true` advertises the web API as a `_cronstable._tcp` mDNS
  service**, so a companion app (or `dns-sd -B _cronstable._tcp`) finds the
  daemon without a typed URL. The advert names one LAN-reachable listener
  (the first bound https listen entry another machine can dial, else the
  first such http one; loopback and unix listeners are never advertised) and
  carries the instance name (the hostname, or the map form's `name:`
  override), that listener's actually bound TCP port (correct even for an
  ephemeral `:0` listen) and scheme, and a TXT record `v` (the daemon
  version); its SRV target is a dedicated `<name>-cronstable.local.`
  hostname, never the machine's own `.local` name. No secrets are
  advertised; a discovered client still needs a bearer token to read
  anything. See the [LAN Discovery wiki page](wiki/LAN-Discovery.md).
- **It requires the new `discovery` extra (python-zeroconf) and a TCP
  listener**, both enforced at parse time: `web.bonjour` without the library,
  or with every `web.listen` entry a unix socket, is a `ConfigError`. Unlike
  push, a *runtime* mDNS failure only logs and leaves the advert off until
  the next config apply: discovery is a convenience and must never take down
  a scheduler.

### The cron engine tests fewer candidates per search

- **The day walk stops calling a method per candidate day.** Both day columns
  are plain value sets in all but the L / W / `#` schedules, and the
  unrestricted spelling of either column has already expanded to that
  column's full range, so the both-restricted AND rule needs no special case:
  such a schedule now tests a day with two set lookups inline, carrying the
  weekday forward instead of building a fresh `datetime.date` for it. The
  `_day_matches` / `_dom_matches` call pair it replaces was about 28% of a
  `next()` on the profile, because the loop runs once per candidate day and a
  sparse schedule (`0 0 29 2 *`) walks most of a month to find its answer.
  Schedules that do use the L / W / `#` families take the old path unchanged.
- **The month length is computed, not looked up.** `calendar.monthrange`
  validates its argument through an `enum.Month` lookup and computes the
  month's first weekday, the half of its result pair this engine never reads;
  the arithmetic that replaces it measured about 12x cheaper, and it runs
  once per candidate month and once per `test()`.
- **The time-of-day columns are binary-searched.** Locating the first
  matching hour, minute and second used to scan the sorted columns one value
  at a time, so a plain `* * * * *` seeded at 10:30 stepped through roughly
  40 values; `bisect` gets there in a couple of probes.
- **A per-call copy is gone from every search entry point.** `next`, `prev`
  and `occurrences` each opened by stripping a tzinfo to get a naive civil
  label, which for an already-naive argument only bought a copy of it; the
  aware paths of `next` and `occurrences` then overwrote that label with a
  properly seeded one without ever reading it.
- Together: `next()` over 20k plain tabs is 37% faster, `test()` over 200k
  matches 38%, occurrence enumeration 36%, `next()` over complex tabs 18%,
  and zoned `next()` across real DST transitions 15%. The scheduler inherits
  it: reseeding a 100k-job index is 39% faster, a cold 100k-job build 12%,
  and a due-fire pass 16%. The iCal feed (17%) and the schedule preview
  endpoints (21%) ride the same searches.

### Prometheus scrapes build each label block once

- **A sample's `{k="v",...}` block is memoized for the pass.** One job's
  label set recurs across about nine families in a scrape (each counter,
  each gauge), and the block was reassembled from a generator expression, a
  `str.join` and a `format` per label every single time; only the escaping
  was cached. Keying the memo on the label items collapses that to one
  assembly per distinct label set, and the one- and two-label shapes that
  are nearly every sample skip the generator machinery entirely on a miss.
  The memo lives and dies with the one render pass, so nothing is served
  stale across scrapes.
- **The per-sample line is built inline** in the renderer instead of through
  a helper whose call frame and `(name, block)` tuple cost more than the two
  lines they saved. Rendering a 500-job scrape is 29% faster; on a 3,000-job
  fleet the exposition step measured 85ms before and 71ms now, for the same
  72,006 samples and byte-identical output.

### The run loop and the payload builders stop repeating themselves

- **The sub-minute check is memoized.** `run()` asks whether any enabled job
  fires at second granularity on *every* loop iteration, which a second-level
  job makes once a second, and the underlying scan is O(all jobs). It was
  worst-cased exactly where it hurts most, since the scan only short-circuits
  early when a second-level job happens to sit near the front of the job set.
  The answer can only change on a reload, so it now rides the same cache
  lifecycle as the job-set fingerprint and is cleared wherever the job set is
  swapped.
- **`/jobs`, `/status`, `/summary` and the gossiped fleet summaries read the
  clock once per request** instead of once per job. Besides the redundant
  work at fleet scale, this makes each snapshot internally consistent: every
  countdown is now measured from one instant rather than from instants
  drifting apart across the loop. The `/jobs` payload for 500 jobs is 8%
  faster, and the MCP tool dispatch that shares these builders 24%.

## 1.2.30 (2026-07-23)

A reporting, orchestration-visibility, and API-contract release. Report
payloads now carry the run's host, schedule, start time and ledger id; a global
`defaults:` block finally reaches DAG tasks; a new `notify:` block reports on
DAG failures, approval gates, and leadership changes (not just job runs); the
REST API gains a single-job and a batched-summary endpoint; the web API can now
issue **scoped, per-device bearer tokens** so a phone or wallboard need not
carry an all-powerful token; and the whole HTTP control API is now described by
a CI-checked OpenAPI spec. Every change is useful to existing webhook/ntfy/CLI
users, not just to API clients. (Rename this `Unreleased` heading to the cut
version at release time; see [Contributing](CONTRIBUTING.md#releasing).)

### Richer report payloads

- **`template_vars` gains `host`, `schedule`, `started_at` and `run_id`**, so a
  webhook, ntfy, mail or Sentry report can identify the run (which node ran it,
  its crontab line (object schedules rendered), the ISO-8601 start instant, and
  its [durable-ledger](wiki/Durable-State.md) id) without the template digging
  through `environment`. `started_at`/`run_id` are `None` before a run starts
  and on an `onLate` breach (which describes a run that did not happen); `host`
  and `schedule` are always populated. Existing templates are unaffected.
- **The shell reporter exports `CRONSTABLE_HOST`, `CRONSTABLE_RUN_ID` and
  `CRONSTABLE_STARTED_AT`** alongside the existing `CRONSTABLE_*` variables, so
  a notify script sees the same run context.

### The global `defaults:` block now covers DAG tasks

- **A DAG task inherits the file's `defaults:` block just as a job does**:
  global `shell`, `environment`, `env_file`, capture, `monitorResources`,
  run-scoped `secrets`, and reporter (`onFailure`/`onSuccess`) config now
  reach DAG tasks, with the task's own value winning on any key it sets.
- **DAG task runs now fire their `onFailure`/`onSuccess` reporters**, set
  per-task (a new report-only task key; there is no `onFailure.retry` on a
  task, attempts stay graph-driven) or inherited from `defaults:`. Every
  failed attempt reports via `onFailure`; cancelled and replaced instances do
  not report, matching job semantics. Reports are spawned off the reaper, so
  a slow reporter never stalls completion handling or the graph advance.
  Previously a task template was built over the built-in defaults only, so a
  global reporter or environment silently skipped DAG tasks. Graph-shape fields
  (`dependsOn`, `triggerRule`, `retries`, `expand`, `onReject`, the poke
  settings) are never touched by `defaults:`, and the DAG's synthetic
  schedule-trigger job stays on the built-in defaults so a global reporter fires
  per DAG **run**, not on every tick.

### Daemon event notifications (`notify:`)

- **A new top-level `notify:` block reports on daemon and orchestration
  events**, over the same four reporters (sentry / mail / shell / webhook) a job
  uses. It fires on `dag_failure` (a DAG run ended failed), `approval_waiting`
  (an approval gate began awaiting a decision, once per gate), `leader_change`
  (this node acquired or lost scheduled-job leadership), and `quorum_loss` (this
  node left quorum). An optional `events` allow-list filters which fire; the
  default is all. Its default templates key on the event (`event` / `subject` /
  `message`) rather than the completed/failed job wording, and it has its own
  Sentry grouping. Until now only job runs could report; DAG failures, gate
  waits, and cluster events never fired a notification. Notifications are
  fire-and-forget and never block the scheduler, cluster loop, or a DAG advance.

### New REST endpoints

- **`GET /jobs/{name}`** returns one job's detail in the identical shape as an
  entry of `GET /jobs`, so a client can refresh a single job without pulling and
  filtering the whole fleet. (The same detail was already an MCP tool,
  `cron_get_job`; this puts it on REST too.)
- **`GET /summary`** returns one batched fleet overview for an at-a-glance
  client (a widget, a status tile): fleet job counts (total / enabled /
  disabled / running / paused / failing / never-fires), the soonest upcoming
  fire, this node's identity, and its compact cluster role: one small poll
  instead of folding the whole `/jobs` array.

### OpenAPI specification

- **The HTTP control API is now described by an OpenAPI 3.0 spec at
  [`docs/openapi.yaml`](docs/openapi.yaml)**, kept honest by two CI checks:
  `.github/scripts/check_openapi.py` (`tox -e openapi`) validates the document
  itself (schema, refs, duplicated keys), and `tests/test_openapi.py` diffs the
  spec's paths and methods against the served route table
  (`cronstable.cron.WEB_ROUTES`, now the single source the aiohttp app builds
  its routes from) in both directions, so a route added or renamed without a
  spec edit fails the suite. It is the contract a generated client is built
  from; the [HTTP-API wiki page](wiki/HTTP-API.md) remains the field-by-field
  reference.

### Scoped web bearer tokens (`web.authTokens`)

- **A new `web.authTokens` list issues per-device bearer tokens, each with its
  own scopes** (`view` / `control` / `approve`), so a phone, a wallboard, or a
  CI trigger need not carry the all-powerful `web.authToken`. `view` covers
  every read-only `GET`; `control` covers the mutating `POST`s (start / cancel
  / pause / resume, DAG trigger / backfill) and `POST /mcp`; `approve` covers
  only the DAG approval-gate decision. `control` and `approve` each imply
  `view`. A recognised token that lacks a route's scope is now **`403
  Forbidden`** (naming the token and the missing scope), distinct from the
  `401` for an unknown token. New routes get a safe default (a `GET` needs
  `view`, any other method needs `control`), so nothing is ever unguarded by
  omission.
- **The scalar `web.authToken` is unchanged**: it remains an all-scopes token,
  every configured token is accepted, and both keys compose. Each scoped entry
  resolves its secret from the same `value`/`fromFile`/`fromEnvVar` sources and
  **fails closed** the same way (a configured-but-empty entry refuses to start
  the web API); two tokens resolving to the same secret are refused at startup,
  since matching is by secret and only one entry's scopes could apply.
  `mcp.enabled`'s fail-closed gate is satisfied by either key.
- **Revoke a device** by dropping its entry and reloading; its optional `label`
  identifies it in logs and 403 bodies. These transport scopes are unrelated to
  the loopback job-state API's key-value `scope`. See the
  [HTTP-API wiki page](wiki/HTTP-API.md#scoped-tokens-webauthtokens).

## 1.2.29 (2026-07-21)

A configuration release.  A YAML config can now pull its own values from the
environment.  `${VAR}` and `${VAR:-default}` in any string value are expanded
from cronstable's process environment when the file loads, so one config file
serves many environments without a wrapper entrypoint templating the YAML from
env first.  A listen address, a state path, a timezone, an `include` path or a
webhook URL can come from an environment variable while the config itself stays
declarative.  It is opt-in by syntax: a config that never writes `${...}`
behaves exactly as before, and expansion introduces no new keys.

### Environment-variable interpolation

- **`${VAR}` expands to an environment variable and `${VAR:-default}` supplies
  a fallback** when the variable is unset or set-but-empty (the shell's `:-`).
  `$$` is a literal `$`, so `$${VAR}` stays `${VAR}`.  Only these braced forms
  are recognised: a lone `$`, a bare `$VAR`, or a malformed `${...}` is left
  exactly as written, so a value that never used the syntax passes through
  untouched.
- **An unset variable with no default is a hard `ConfigError`** that names the
  variable, the config value it appeared in (e.g. `web.listen[0]`), and the
  file.  A missing deploy-time variable therefore fails at load, and
  `cronstable --validate-config` catches it in CI or a deploy check before the
  scheduler ever starts.
- **Expansion runs after the document is validated**, over the parsed values,
  so it reaches every string-typed field.  A consequence is that a numeric key
  cannot itself be a bare `${VAR}` (its value fails schema validation before
  expansion is reached); put the variable inside a string, as in
  `listen: ["0.0.0.0:${PORT}"]`.  The section builders then validate the
  expanded value, so an interpolated `state.path` that resolves to empty is
  rejected the usual way.
- **Each file is expanded against the environment as it is parsed.**  An
  `include` path is an ordinary string value, so it too may be built from a
  variable (`- ${ENVIRONMENT:-prod}.yaml`), and an included file resolves its
  own references.  An environment value is never rescanned for further
  `${...}`, so a variable cannot expand into another expansion.
- **Job, DAG-task and shell-reporter `command`/`shell` are left untouched**:
  their `${VAR}` belongs to the runtime shell, which expands it against the
  job's own environment (`env_file`, per-job `environment`, staged secrets) at
  execution time, not the daemon's.  The `logging` section is likewise left for
  Python's `logging.config`, whose `$`-style formatters legitimately write
  `${asctime}` in a `format` string; interpolating it would fail an otherwise
  valid logging config to load.
- **The job-set id is taken over the expanded config**, so a job set that
  interpolates per-environment values gets a different id per environment by
  design (the deployments really are running different job sets).  Keep
  interpolated variables out of fingerprinted job fields if one id must compare
  across environments.

## 1.2.28 (2026-07-21)

A performance and hardening release.  The cron engine, the config loader, the
web and metrics endpoints, the cluster mesh and the durable store each do the
same work with fewer CPU cycles, fewer allocations and fewer redundant reads,
and two guards bound memory on the durable write and mapped read paths.  It
introduces no new configuration.

### The cron engine and schedule analytics

- **The fire walk stops recomputing the month length for every candidate
  day.**  `CronTab._day_matches` now receives the month's last day from the
  caller that already holds it (`test`, and the forward and backward civil
  walks), rather than calling `calendar.monthrange` again per day.  On a
  schedule-pressure scan over a thousand per-minute jobs that removed on the
  order of a million redundant calls per request.  The result is byte for byte
  the same, checked by a differential fuzz against the previous engine across
  221k cases spanning next, prev, test and occurrences in naive and DST-aware
  frames.
- **The DST linter scans each zone once instead of once per job.**  The
  schedule linter used to walk 366 days of UTC offsets for every zoned job on
  every config load.  The transition days in a year are now computed once per
  (zone, year) and cached, so a fleet sharing a zone pays the scan a single
  time and every later reload reuses it.  The findings are unchanged.
- **The collision heatmap walks each distinct schedule once.**  A fleet
  duplicates schedules heavily, and the fire enumeration depends only on the
  schedule and the zone, never on the job name, so `schedule_pressure` now
  walks each distinct (schedule, zone) once and replays the resulting cells
  for the jobs that share it.

### Config loading

- **A one-file edit no longer reparses the whole config directory.**  When a
  watched file changes, the reload used to rebuild every job in the directory
  through strictyaml.  A per-file cache now returns the unchanged files'
  already-parsed configs and reruns the parser only for the file that changed.
  An entry is validated by hashing each input's bytes (the file, its
  transitive `include`s and its jobs' `env_file`s), so a size-preserving edit
  whose modification time is pinned back (a coarse-granularity network
  filesystem, or tooling such as `rsync -a`, `cp --preserve=timestamps` or a
  backup restore) is still picked up.  Reading the bytes is work the reload
  already did; only the parse is skipped.
- **A job's schedule is compiled once per load.**  The linter reads the
  `CronTab` the scheduler already built instead of parsing the expression a
  second time.
- **A shared `env_file` is read once per document** rather than once per job
  that names it.

### The web API

- **JSON responses are encoded with orjson.**  A shared response helper
  serializes the data endpoints with orjson and compact separators, falling
  back to the standard library for any value orjson rejects, and every web
  route, the cluster `/peer` body and the server-sent-events line encoder go
  through it.
- **`GET /jobs` answers conditional requests.**  The response carries a content
  `ETag` and honors `If-None-Match` with a `304`, so a poll that finds nothing
  changed does not re-encode or re-send the body.  The tag is computed over the
  payload with each job's relative countdown swapped for its absolute next-fire
  instant, so it holds steady while the countdown ticks and moves the moment a
  fire lands or any other field changes.  For a large fleet the encode runs off
  the event loop.
- **The SLA trends drawer stops rescanning the ledger on every poll.**
  `GET /jobs/{name}/trends` serves its built payload for a few seconds and
  drops that cache the instant a run for the job finishes, so a drawer several
  clients are watching reads up to `TREND_SCAN_LIMIT` ledger records at most
  once per window instead of once per poll.

### Metrics

- **Label escaping is skipped when there is nothing to escape,** and each
  distinct label value is escaped once per scrape rather than once per sample,
  so a job name that appears across dozens of series is processed a single
  time.
- **The MCP metrics query filters structured samples directly.**
  `cron_query_metrics` reads the metric families in place rather than rendering
  the full exposition text and parsing it back with a regular expression.

### The cluster mesh

- **Ownership is derived once per pass, not once per job.**  The spread-owner
  and available-member sets are memoized and the member names are pre-encoded,
  so `job_owner` and `available_job_owner` no longer rebuild the member list
  for every job; the per-job, per-peer encoding collapses to one derivation a
  pass.

### The durable store

- **The newest-record lookup stops at the first match.**
  `artifact_get_record` scans the stream once and stops early instead of
  paging the whole listing twice, cutting a representative newest-record read
  by close to a third.
- **`_derive_max` no longer sorts the whole listing;** it anchors on the
  maximum and sorts only the small set of newer records the fold needs for its
  tie-break.
- **Durable writes are bounded in time and in number.**  Every run-record,
  inflight, counter and archive write runs under the state-operation timeout,
  and the pending-write set is capped: past the cap a write is shed and counted
  as `cronstable_state_dropped_writes{kind="overflow"}` rather than queued
  without limit.
- **Mapped-XCom reads are bounded in size.**  A mapped fan-in checks a
  record's declared size and refuses an oversized blob before fetching it, and
  a list past the item cap is returned unwalked, so one runaway upstream cannot
  exhaust a downstream task's memory.

## 1.2.27 (2026-07-21)

A transport release.  Every HTTP surface cronstable serves could previously
be encrypted only by putting a reverse proxy in front of it; now the daemon
can do it itself.  `web.listen` accepts `https://` addresses, the job-facing
state API accepts one too, the certificates behind both are declared in
config rather than in a sidecar, a web certificate replaced in place is
picked up while the daemon runs, and every client that dials a web listener
gained the same four options for saying which CA to trust and what
certificate to present.  The listener can also be told to require a client
certificate, so it authenticates its callers at the transport instead of
only encrypting them.  Each block below is optional and empty by default.

The machinery is the cluster mesh's, which has spoken mutual TLS since
1.1.x: its context builders, its on-disk certificate fingerprint and its
"does the new material load yet?" dry run moved into a shared
`cronstable/tlsutil.py`, a standard-library-only leaf module, and the
cluster's own functions delegate to it under their existing names.
`cluster.tls` is unchanged.

### Web listeners speak TLS, optionally mutual

- **`web.listen` accepts `https://` entries**, served from a new `web.tls`
  block whose `cert` and `key` are required together.  The context is built
  once per app start and applied per listener, not per runner, so a listen
  list can mix `http://` and `https://` entries serving the same app on one
  process, each with its own transport.  `unix://` listeners stay plaintext:
  they are confined to the host's filesystem, where the socket's own
  permissions (`web.socketMode`) are the access control.
- **`web.tls.clientCa` requires a client certificate signed by that CA**
  (mutual TLS).  It is required, never merely requested: a client that
  presents nothing is refused at the handshake rather than completing it and
  being sorted out later.  The CA file is consequently the caller allowlist,
  because a server does no hostname verification and accepts any certificate
  that CA ever signed, so it wants to be a CA minted for this purpose rather
  than a shared organisational one.
- **`mcp.enabled` is now allowed on a routable listener with no
  `web.authToken` when `web.tls.clientCa` is set**, since mTLS authenticates
  the caller.  Plain `https://` does not qualify and still raises the
  original configuration error: encryption is not authentication.
- **Misconfigurations fail at parse time**, so `--validate-config` catches
  them: a cert without its key or a key without its cert, a `clientCa` with
  no certificate of the listener's own, TLS material with no `https://`
  listener to use it (it would be silently ignored), and an `https://`
  listener with no material to serve.  Whether the files exist or load is
  deliberately not checked there; config parsing touches no filesystem,
  `--validate-config` may run somewhere that is not the deployment target,
  and a mounted Kubernetes secret need not exist at first boot.  That check
  happens at the listener, which logs and declines to start rather than
  falling back to cleartext on a port an operator asked to encrypt.

### The job state API no longer has to be plaintext

- **`state.jobApi.listen` accepts an `https://` URL** served from
  `state.jobApi.tls.cert` and `.key`, with the same paired validation.  The
  endpoint hands every run a bearer token and stages that job's secrets, so
  it is the surface where cleartext cost the most.
- **Jobs are handed a trust anchor.**  `state.jobApi.tls.ca` is injected into
  every run as `CRONSTABLE_STATE_CACERT` and read by the in-job CLI, so
  `cronstable state|cursor|lock|artifact|idempotent|secret` can verify a
  certificate no public root signed, which is the normal case for an
  internally-issued one.  Note the asymmetry with `web.tls.clientCa`: this
  `ca` is the client-side anchor the daemon gives its jobs, not a CA that
  authenticates callers.  The in-job CLI has no TLS flags at all and no way
  to switch verification off, by design: nothing running inside a job should
  be able to downgrade the channel carrying that job's own secrets.
- **An in-place rotation of the endpoint's certificate is picked up while
  the daemon runs**, the same as a web certificate.  The `cert`/`key` files
  are fingerprinted as the listener loaded them; a change (same paths, new
  bytes, which is how cert-manager, Vault and Kubernetes secret refreshes
  renew) rebuilds just this listener on the next housekeeping pass, without
  disturbing the store backend or its leases, and gated on the new material
  loading first so a half-written refresh keeps the old certificate up.
  `state.jobApi.tls.ca` is exempt, because jobs read it fresh by path.
- **A wildcard host over `https://` is a configuration error.**  Jobs dial
  the address they are handed and no certificate carries a SAN for every
  interface, so `https://0.0.0.0:9000` could only ever fail verification.
  Name the interface explicitly.
- **The advertised URL now prefers the configured host over the bound one**,
  which also fixes a latent bug: a plaintext `listen: 0.0.0.0:9000` used to
  advertise `CRONSTABLE_STATE_URL=http://0.0.0.0:9000`, which happened to
  work on Linux and failed on Windows.  The bound address is still used when
  nothing was configured, where the ephemeral loopback default makes it the
  right answer.
- **Mutual TLS is deliberately not offered on this endpoint.**  The per-run
  bearer token already authenticates the caller, and requiring client
  certificates would mean injecting key material into every job's
  environment.
- **`allowNonLoopbackBind` changed its wording, and gained a warning.**  Its
  configuration error no longer asserts that the endpoint is plaintext or
  tells the reader to add a reverse proxy, because TLS is now available in
  process.  Enabling it alongside a plaintext off-host listen logs a warning
  naming the exposure at every boot.  It is a warning and not an error: the
  documented pairing was a reverse proxy, and that remains a valid answer.

### Certificates rotate in place

- **An in-place rotation restarts the web listener.**  The SSL context is
  built once and never reloaded, so new bytes at the same paths, which is
  exactly how cert-manager, Vault and a Kubernetes secret refresh renew,
  would otherwise be invisible until the old certificate expired.  An
  `(mtime, size)` fingerprint of the configured files is compared on the
  ordinary housekeeping reload and a change restarts the listener.
- **The restart is gated on the new material loading.**  Make before break is
  impossible here, because the new runner binds the port the old one still
  holds, so a half-written rotation (none of those refreshes is atomic across
  the files) would otherwise tear down a working listener and then fail to
  rebuild it.  When the new material does not load, the running listener is
  kept, a warning says why, and the next reload retries.
- **The restart drops connections open at that moment**, including the SSE
  log streams the dashboard and the terminal dashboard hold open.  They
  reconnect on their own; a live log tail blips.
- **The job state API listener does not do any of this.**  It builds its
  context once at startup, so rotating its certificate needs a daemon
  restart.

### The clients gained a consistent verification surface

- **`--cacert`, `--client-cert`, `--client-key` and `--insecure`**, with the
  identical names and meanings in `cronstable tui` and the `cronstable mcp`
  stdio bridge (and in the thin `__main__` stubs that advertise them without
  importing either).  Each falls back to an environment variable
  (`CRONSTABLE_WEB_CACERT`, `CRONSTABLE_WEB_CLIENT_CERT`,
  `CRONSTABLE_WEB_CLIENT_KEY`, `CRONSTABLE_WEB_INSECURE`), the same flag then
  env precedence the bearer token already used, so one exported set of
  variables serves every client.  With none of them set the clients build no
  context at all and keep exactly the transport they had.
- **`--insecure` warns on stderr every time.**  Verification is off but the
  `Authorization` header is still sent, so the bearer token goes to whoever
  answers the connection.
- **`--client-key` without `--client-cert` is refused.**  A key alone cannot
  present an identity, so the only alternative to failing is accepting the
  flag and ignoring it, which would leave the caller believing it had
  authenticated to a listener that had in fact refused it.
- **A failed handshake reads as a failed handshake.**  `urllib` delivers one
  wrapped as a generic connection error, which would have sent an operator
  hunting a firewall or a wrong port while the socket connected fine; both
  the MCP bridge and the in-job CLI now tell the two apart and name the CA
  variable or flag involved.
- **Client hostname verification is on**, so a certificate must cover the
  name actually dialled: `https://127.0.0.1:8443` needs an IP SAN for
  `127.0.0.1` and `https://localhost:8443` needs a DNS SAN.  This is the most
  likely first-run failure.
- **The webhook reporter has no CA option yet.**  `report.webhook` still
  verifies against the system trust store only, so an endpoint holding an
  internally-issued or self-signed certificate cannot be reported to.

See [Listener TLS](https://github.com/ptweezy/cronstable/wiki/Listener-TLS)
in the wiki for the full configuration, certificate requirements and the
trust models.

## 1.2.26 (2026-07-20)

Two operator features land this release: a runtime job pause and per-job SLA
(late-run) monitoring, each wired through the HTTP API, the web and terminal
dashboards, Prometheus, and MCP.  Both are control-and-alerting layers only:
neither changes what a job runs or when, and both stay off the scheduling hot
path.  A pause is runtime-only state, and the `sla`/`onLate` config keys are
excluded from the job-set-id fingerprint, so replicas never read either as
drift.  The rest of the branch hardens their edge cases; one internal change
stands apart from both.

### A job can be paused at runtime

- **`POST /jobs/{name}/pause` holds a job's scheduled fires; `/resume` ends the
  hold.**  The body is optional: `durationSeconds` (default `3600`, range `1`
  to `2592000`) or, exclusively, an absolute `until` (future, at most 30 days
  out, naive timestamps read as UTC), plus a `note` (at most 500 chars) and
  `by` (at most 100 chars).  An unknown job is `404`; both time keys at once, an
  out-of-range or past deadline, a wrong type, or an oversized field is `400`.
  Re-pausing overwrites the window, which is how a pause is extended.  Both
  routes sit behind `web.authToken` and the cross-site request defense, like
  `start` and `cancel`.
- **A pause is always bounded.**  Every pause carries an `until`; there is no
  indefinite pause (edit `enabled: false` for that).  Expiry takes no timer: an
  elapsed window reads as absent everywhere at once, and the once-a-minute
  housekeeping pass sweeps the record and logs the auto-resume, with nothing to
  reconcile if the daemon restarts across the deadline.
- **Skipped slots are recorded, not silent.**  Each due slot inside the window
  writes a synthetic run-ledger row with `outcome: "skipped"` and
  `skip_reason: "paused"` (no `started_at`, no `exit_code`), so history shows a
  deliberate skip rather than a gap, and stamps neither success nor failure.
- **Interactions are conservative.**  Catch-up owes nothing for a paused
  window, including slots the daemon slept through.  Pending retries defer
  rather than cancel.  Manual `start` still launches a paused job (a disabled
  one is refused `409`), and `cancel` and running instances are untouched.  A
  paused `@reboot` job defers its once-per-boot run instead of forfeiting it,
  firing when the pause lifts (still exactly once per OS boot).  SLA checks are
  suppressed while paused, and any active OVERDUE clears on the pause itself.
- **Durable and fleet-wide with a state store.**  Without a `state:` store a
  pause is in-memory and forgotten on restart.  With one, each pause and resume
  appends to a durable `paused/<job>` stream (newest wins): boot rehydrates
  active windows before the first fire, every node sharing the store honours the
  pause, and a resume revokes it fleet-wide even on a node that had not yet seen
  it.  Propagation rides the housekeeping pass (up to about a minute; the
  accepting node applies it immediately), and the fire-time check is
  memory-only, so an unreadable store never blocks firing.
- **Every surface shows it.**  `paused` is always present on `GET /jobs`
  (`{since, until, note, by, channel}` or `null`); `/schedule/why` adds a
  `paused` note naming expiry, actor, and note; the dashboards add a **Paused**
  status, a `⏸` chip, a summary pill, and a `p` toggle; Prometheus adds
  `cronstable_job_paused{job_name}` and counts skips under
  `cronstable_job_runs_total{status="skipped"}`; MCP gains `cron_pause_job` and
  `cron_resume_job` in the `act` toolset.  `channel` records the acting surface
  (`api` or `mcp`).

### Per-job SLA monitoring with an onLate hook

- **A new `sla:` block declares three independent thresholds (seconds).**
  `maxTimeSinceSuccessSeconds` (no successful finish in the window: the
  dead-man check for a wedged or silently dead job), `lateAfterSeconds` (a due
  slot has not started within the window), and `maxRuntimeSeconds` (a run has
  been going longer than the window; observes only, never kills, use
  `executionTimeout` to enforce).  Each is off (`null`) until set and must be
  `> 0`.
- **A new `onLate` reporting hook, the fourth alongside onFailure /
  onPermanentFailure / onSuccess.**  It fires once per breach through the same
  mail, sentry, shell, and webhook reporters, with defaults reworded for an
  overdue condition (an "is overdue" mail subject and body naming check,
  threshold, observed value, and last success, a Slack-compatible webhook body,
  and the sentry fingerprint `["cronstable", "sla", "{{ name }}"]` so breaches
  group apart from run failures).  Configuring an `onLate` reporter with no
  `sla` threshold set is a load-time `ConfigError` (`onLate requires sla`).
- **Evaluated in-process, once per minute, memory-only.**  A state store is not
  required (it does improve the staleness reference across restarts).  With no
  success on record the check references when the monitor first saw the job, so
  a fresh boot ages into the breach rather than paging instantly.  Disabled and
  paused jobs are skipped, and time a job spends paused or disabled is credited
  to the staleness check, so a resumed or re-enabled job gets a fresh window
  instead of paging the instant it comes back.  Under leader election only the
  owning node evaluates, so one breach pages once and an ownership handoff does
  not false-page.
- **Breaches latch per `(job, check)`.**  Entry fires `onLate` once, sets
  `cronstable_job_late{job_name, check}` to `1`, increments
  `cronstable_job_sla_breaches_total`, and logs a warning; nothing re-fires
  while the breach holds; recovery clears the gauge and logs, with no recovery
  report.  The latch is in-memory, so a still-breached check reports once more
  after a restart.  Reports dispatch off the scheduler loop, ordered after the
  same job's in-flight completion reports.
- **Breach variables.**  `sla_check`, `threshold_seconds`, `observed_seconds`,
  and `last_success_at` join the standard template set (run-shaped fields
  empty), and the shell reporter also receives them as `CRONSTABLE_SLA_CHECK`,
  `CRONSTABLE_SLA_THRESHOLD_SECONDS`, `CRONSTABLE_SLA_OBSERVED_SECONDS`, and
  `CRONSTABLE_LAST_SUCCESS_AT`.
- **Every surface shows it.**  `GET /jobs` carries an `sla` object for
  configured jobs (`{thresholds, state, breaches}`, `observed_seconds`
  re-measured at payload time); the dashboards add an **OVERDUE** badge (row,
  drawer, wallboard) independent of run status; Prometheus adds
  `cronstable_job_late` and `cronstable_job_sla_breaches_total`; MCP observe
  tools `cron_list_jobs` and `cron_get_job` return the same object.
- **The monitor cannot report its own death.**  An in-process check dies with
  the daemon; pair it with the external Prometheus staleness alert on
  `cronstable_job_last_success_timestamp_seconds` as the outside backstop.

### An unrelated internal change

- **The classic-crontab control-character guard is rebuilt from explicit code
  points.**  The refused set (C0 controls minus TAB and LF, DEL and the C1
  range, and the Unicode line and paragraph separators) is unchanged, so every
  crontab that parsed before parses the same; enumerating the points instead of
  a literal range keeps the TAB/LF carve-out visible and clears a
  static-analysis false positive (CodeQL `py/overly-large-range`).

## 1.2.25 (2026-07-19)

A bounding and hardening release.  The previous two passes made the hot
paths cheap; this one puts ceilings on the paths that had none, so a
fleet's worst minute is bounded rather than merely fast on a good one.
The batching work lands where a fan-out finishes all at once, the
ceilings land where a queue or a stream could previously grow with the
workload, and the benchmark harness learns to tell a real regression
from runner noise.  All figures below are from an A/B benchmark of this
release against 1.2.24 on the same machine, interleaved rounds, with the
scenario sizes noted per figure.

The hardening half comes from a property-based fuzzing campaign that
drove the parsers, encoders and state machines with several million
generated inputs across 38 surfaces, then re-argued every candidate
against the module's own documented contract.  The four critical and
seventeen high-severity defects it confirmed are fixed in the sections
below ("A fuzzing campaign..." onward), each with a regression test
pinning the fuzzer's repro; the medium- and low-severity findings are
catalogued for a follow-up pass.

### DAG completions land in one write per flush

- **A mapped fan-in used to pay a full run-document rewrite per finished
  task**: each completion took its own locked read-modify-write and fsync
  of the whole document and its own graph advance, so a thousand
  instances finishing together cost a thousand of each.  Completions are
  now buffered while the reaper drains a batch and applied through one
  batched transform per run, followed by a single advance for the whole
  batch.  Every mark keeps its own proc-token, attempt and poke fences
  and applies against only its own task entry, so a superseded or
  duplicate completion is still dropped on its own while the rest of the
  batch lands.  Finishing a 1,000-instance fan-in dropped from 13.3s to
  12.7ms.
- **A completion is now durable at the next reaper flush rather than
  the instant the task is reaped.**  A crash inside that window leaves
  the task's entry reading `RUNNING`; boot reconciliation recovers it by
  pid liveness exactly as it recovers a task the daemon died while
  running, so no outcome is lost, but the recovery path is
  reconciliation rather than the record itself.
- **One job's failure to finish no longer strands the rest of its
  batch.**  Buffering made the reaper's per-job work shared: a job that
  raised while being finished (a state backend answering 503 during its
  finish step is enough) abandoned the remaining jobs in that batch and
  skipped the flush, leaving completions that earlier jobs in the same
  batch had already buffered sitting in memory until some unrelated job
  happened to complete.  Finishing a job is now guarded per job, and
  the flush runs whether or not one of them raised.
- **`/dags` stops re-parsing finished runs.**  The rollup listed and
  fully parsed every retained run document of every dag on every call,
  which a three-second dashboard poll repeated forever.  Run terminality
  is monotonic, so each terminal run's summary is now cached and the
  rollup reads only keys plus the documents that are new or still
  running, falling back to a single bulk sweep past
  `DAG_ROLLUP_BULK_THRESHOLD` (8) unread documents or on a backend with
  no keys-only listing.  A warm rollup dropped from 11.1ms to 1.7ms.
  Switching state backends drops that cache along with the rest of the
  per-store bookkeeping: run keys are derived from the dag name and
  logical date, so the new store's live run reuses the key of whatever
  the old store had finished under it, and nothing rebuilds this cache
  on a timer to correct it later.

### Queues and streams gain ceilings

- **A live-log subscriber can no longer pin a run's whole output.**  The
  1,000-line ring buffer bounded what the dashboard showed but not what
  a subscriber's delivery queue held, so one stalled SSE viewer (a
  backgrounded tab, a full TCP window) accumulated every line the job
  ever wrote.  Subscriber queues are now bounded at
  `LIVE_LOG_SUBSCRIBER_QUEUE_LIMIT` (8,192 lines, ample headroom over
  the ring) and overflow drops the oldest queued line, so a viewer that
  falls behind keeps receiving current output instead of a growing
  backlog.  A viewer more than 8,192 lines behind now misses lines in
  its live tail; captured output, archived runs and failure reports are
  unaffected, and a reconnect re-snapshots the ring.  The number of
  lines dropped this way is counted per stream.
- **Artifact and XCom streams bound to their distinct names.**  A put
  appended a record and superseded versions accumulated until the job
  was garbage collected, so a job republishing one name every minute
  grew its stream without limit.  Appends now carry a name-keyed prune
  that keeps the newest record per name and drops the superseded ones,
  amortised on the same one-in-eight cadence as the existing bounded
  prune, with the orphaned blobs reclaimed by the next sweep.  Only the
  newest record per name was ever readable, so nothing that was
  reachable becomes unreachable, but the older records are now deleted
  rather than retained, and the first put per stream after upgrade
  prunes the history already accumulated.  Listing a 1,000-put stream
  of ten names dropped from 820ms to 9.2ms.
- **An over-range cron field costs O(1) instead of an allocation.**
  Enumerating a field materialised its whole range before checking any
  value, so `1-2000000000` allocated billions of integers before the
  first bound check could reject it, which also defeated the promise
  that an unparseable schedule degrades to prose rather than failing.
  Enumeration is lazy and raises on the first out-of-range value; every
  schedule that parsed before yields identical values.

### A dependency gate reads a probe page

- **`onlyIfLastSucceeded` materialised the full 50-record history
  window on every scheduled fire** to find an outcome that is almost
  always in the newest few records.  It now probes the newest
  `DEPENDS_GATE_PROBE` (8) records and widens to the full window only
  when the probe came back full and held nothing but cancellations and
  skips, so the skip window is preserved exactly.  Evaluating the gate
  dropped from 64.8ms to 33.3ms.

### The CLI stops importing what it will not run

- **Every job-spawned thin client paid for the terminal dashboard.**
  Registering `cronstable mcp` and `cronstable tui` imported their
  modules, and importing the TUI runs a 7,000-line module body and
  pulls in `unicodedata`'s C table.  Every `cronstable state get`,
  `lock` and `xcom pull` a job runs builds that parser first, so two
  commands almost never invoked taxed the ones invoked constantly.
  Both subcommands now register as stubs and import their real modules
  only when dispatched, with a parity test holding the stub flags
  in lockstep with the real definitions.  `cronstable --version` fell
  from 128ms to 113ms, and against the interpreter's own floor
  cronstable's share of it fell from 108ms to 93ms.

### The dashboard paints only what changed

- **The fleet matrix rebuilt its nodes-by-jobs grid on every poll.**
  Relative ages moved out of the built markup into spans the
  once-a-second tick refreshes, which lets the render skip the whole
  `innerHTML` rebuild and reflow when the payload, the failures-only
  filter and the owner set are all unchanged.
- **Log search match counts update incrementally** as lines arrive
  instead of rescanning the buffer, with a full rescan only when the
  query itself changes.
- **A hidden tab drops to a 30-second poll, or stops.**  A backgrounded
  viewer kept the daemon serving its full jobs, cluster and dags fan-out
  every interval forever.  A hidden tab now stops polling entirely and
  resyncs once immediately on return rather than waiting out an interval,
  unless one of the three opt-in features that read the poll is on:
  desktop notifications, the audible alarm, or the run ledger.  With any
  of those armed it keeps polling at 30 seconds.  All three refresh only
  off the poll and all three exist for the tab nobody is watching, so
  pausing outright silenced new-failure notifications, left the alarm
  sounding on whatever the last poll saw, and punched a hole in the
  ledger for as long as the tab was backgrounded.

### Untrusted text stops reaching wire formats verbatim

- **A failed job launch no longer logs the child's environment.**  The
  spawn arguments carry a full copy of the daemon's own environment
  plus the loopback state-API token, and both the debug line on every
  launch and the error path when a spawn fails formatted that whole
  structure into the log record.  Any secret the operator exported to
  cronstable, and a live credential for its own state API, reached
  journald or syslog and anything shipping from them, at a level no
  production configuration filters out.  The environment is now
  summarised as a count; the argv, the failure and the encoding that
  make the message useful are unchanged.  Output redaction covers
  archived job output only and never applied here.
- **DAG task ids reject control characters.**  An id reaches log sinks
  and durable keys verbatim, so an embedded CR or LF could forge or
  split daemon log lines.  The C0 range and DEL are now refused at
  config load; the printable set is unchanged.
- **A statsd prefix cannot inject samples.**  CR, LF, `:` and `|` are
  stripped from the configured prefix, none of which is legal in a
  statsd metric name, so a working prefix is unchanged.
- **Prometheus label values escape CR** as well as LF, backslash and
  quote.  LF remains the only line delimiter, but a raw CR inside a
  quoted value is not valid in the exposition grammar and can confuse
  strict scrapers.
- **Blob digests are validated before they become paths.**  A digest is
  content-addressed lowercase sha256 hex by construction; anything else
  is now refused rather than joined into a filesystem path, so a
  crafted `sha256` field in a restored archive cannot escape the blob
  directory.

### A fuzzing campaign: shared state survives hostile values

- **A job can no longer brick a named lock for the entire fleet.**
  `lock acquire` coerced its caller-supplied TTL with a bare `float()`,
  so `--ttl inf` (which argparse accepts without complaint) flowed into
  `expires_at = now + inf`; orjson persists that as `expiresAt: null`,
  every later read then failed as unreadable, acquire failed closed,
  release could not repair it and the sweeper refused to reclaim it --
  one request left the lock denied to everyone, forever.  A non-finite
  `ttl` or `blockSeconds` is now a 400, a finite TTL is clamped into
  [5s, `MAX_LOCK_TTL`] (30 days), and the idempotency-claim TTL gets the
  same finiteness check.
- **Lone surrogates are stopped at the portability gate.**
  `ensure_portable` had no string branch at all, so a value holding an
  unpaired surrogate (surrogateescape-decoded OS data is enough) passed
  the gate on every host -- and a stdlib node then persisted a record no
  orjson node could ever write or parse, splitting the fleet.  Strings
  and object keys are now walked and a codepoint in U+D800..U+DFFF is
  rejected at write time, identically on both backends.
- **Durable JSON gains a nesting-depth ceiling.**  No depth bound was
  defined anywhere, so the accepted-document set was whatever each
  backend's encoder happened to tolerate: orjson's encoder hard-fails
  at 256 while its parser reads to 1024 and the stdlib reaches ~1000
  both ways, so a stdlib node could persist a 256..1023-deep document
  every orjson node could read but never write back -- permanently
  wedging any read-modify-write path, a DAG run advance included.  The
  gate itself recursed unboundedly and blew the stack (a ~2KB body is
  1,000 levels deep).  One `MAX_DEPTH` (128) is now enforced with an
  explicit counter on both backends, so a too-deep value is a clean
  rejection -- never a RecursionError, and never a document only half
  the fleet can rewrite.
- **An integer wider than 64 bits is a parse error on every host.**
  The stdlib parser preserves `18446744073709551616` as an exact int
  the portability gate rejects, while orjson silently narrowed it to a
  lossy *float* the gate happily accepted -- so the same upstream bytes
  produced a mapped fan-out on one node and an empty one on another,
  and the very pre-check built to catch the value could not see it.
  `loads()` now rejects out-of-window integer literals uniformly (a
  cheap 19-digit prescan gates a verified parse); every boundary value,
  19-digit timestamp and big float literal parses exactly as before.
- **A state scope is matched exactly, never normalised.**  The scope --
  the isolation boundary between jobs' durable state -- was `strip()`ed
  after authorization checked the raw string and before the store named
  the on-disk path, so `report`, `report␠` and `report\xa0` silently
  collapsed onto one namespace (a job could read and overwrite another
  job's private state without appearing in any `stateAllowedScopes`),
  and a whitespace-padded job's on-disk scope diverged from the GC
  keep-set built from its exact config name, letting collection delete
  a live job's artifacts.  A scope that is not equal to its own
  `strip()` is now refused with a clear 400; distinct scope strings can
  never share a namespace.  A job whose YAML name carries a quoted
  leading/trailing space loses state access until renamed -- previously
  it was silently sharing another job's.

### A fuzzing campaign: the cron engine tells one story at a DST edge

- **`prev()` no longer starves the event loop for a far-future query.**
  For an aware anchor past the 2099 horizon the backward scan stepped
  one fire instant at a time from the anchor down to the horizon --
  measured ~1.8s of CPU per year for a per-minute schedule, roughly
  four hours for `at: 9999-01-01` -- and `cron_why_no_run` runs it
  synchronously on the scheduler's event loop, so one schema-valid MCP
  argument (an LLM's hallucinated year is enough) froze dispatch, the
  web server and cluster heartbeats until the node lost leadership.
  The scan now starts at the horizon's edge, where the answer lives.
- **`occurrences()` honours the fold of its start.**  `datetime.now()`
  in a DST zone returns `fold=1` for one hour every autumn, and the
  iterator dropped it, re-offering the repeated hour's first-leg fires
  -- instants up to a full DST shift in the *past*, while `next()`
  correctly named the future one.  The schedule preview, the job-explain
  payload and the TUI all read `occurrences()`, so the dashboard showed
  a "next" fire that had already happened and missed-run detection
  reported a run the scheduler never performed.  Candidates are now
  compared through UTC against the fold-aware start, exactly as
  `next()` compares them.
- **A spring-forward no longer swallows the shifted fire.**  A fire
  whose civil label sits inside the gap (`59 2 * * *` on changeover day)
  really happens one shift later -- but once `now`'s wall label passed
  the schedule's label, `next()` abandoned the day even though the real
  instant was still ahead, silently dropping that day's run for every
  daemon start, reload or re-seed landing in the window; 252 of 598
  IANA zones were affected, by up to three hours.  The scan now rewinds
  its seed by the offset jump when a recent transition makes that
  necessary (one extra offset probe otherwise), and discards candidates
  through the same resolved-UTC guard, so an already-past instant is
  never returned.  `next()`, `occurrences()` and `prev()` now agree on
  one fire set in absolute time, and a regression test holds that
  identity across both transition days, both folds and five zones.

### A fuzzing campaign: the redactor closes its own gaps

- **The credential guard redacts what the detector detects.**  The two
  URL-userinfo helpers -- written specifically to keep passwords out of
  logs -- located the authority by splitting on a literal `://`, with
  two subtly different fallbacks: a protocol-relative
  `//user:pass@host` endpoint was invisible to both (the password went
  verbatim into a ConfigError the reload loop re-logs every cycle), and
  a trailing-`://` shape made the detector and redactor disagree, so
  the "always redacted" error path echoed the cleartext secret.  Both
  helpers now share one RFC 3986 authority locator, so nothing the
  detector flags can reach a log unredacted; the campaign's enumeration
  of 81 credentialed endpoint shapes had found 31 leaking.
- **Output redaction is linear again -- and off the event loop.**  The
  URL-password pattern backtracked quadratically on a long
  scheme-character run followed by `://` and an `@`-less tail: a clean
  4.0x runtime per input doubling on job-controlled stdout, blocking
  the entire event loop from inside the archive path (extrapolating to
  days at the default 16MiB line cap).  The scheme is now anchored and
  bounded, restoring amortised-linear scans (2.0x per doubling, 1.35s
  to 2.5ms at 32KB), and the archive scrub runs in a thread executor so
  a future pattern regression degrades that one write, not job
  dispatch.
- **`PGPASSWORD=` and friends are recognised as the credentials they
  are.**  The key pattern's word-boundary lookbehind rejected an
  alphanumeric prefix, so the *separated* compound forms
  (`MY_PASSWORD=`) redacted while the unseparated vendor forms libpq
  and friends actually use -- `PGPASSWORD=`, `DBPASSWORD=`,
  `MYSQLPWD=`, exactly what `set -x` echoes -- passed through verbatim
  into an archive stamped `redacted: true`.  The key may now carry a
  compound prefix (with the scan still provably linear), and
  `REDISCLI_AUTH` joins the list explicitly.

### A fuzzing campaign: classic crontabs parse as the file reads

- **Crontab lines are physical, LF-delimited lines.**  Parsing split on
  `str.splitlines()`, whose Unicode line-boundary set (VT, FF, FS/GS/RS,
  NEL, U+2028/U+2029) is wider than cron's LF-only model -- so text
  sitting inside a `#` comment (one line in every editor, `cat`, `git
  diff` and code review) became a live job, a mid-line FF silently
  truncated a command, and error line numbers drifted from the file's.
  FF is the classic Emacs page separator, so this needed no malice --
  and doubled as a review-evasion vector.  Both the parser and the
  content sniffer now split on LF alone (one trailing CR tolerated), so
  a comment is a comment for its whole length and every job name and
  error names the physical line.
- **Control characters in a live crontab line are refused, with
  file:line.**  A NUL in a command, environment value or `SHELL=` built
  a job the OS can never spawn, and the `ValueError` out of the spawn
  call escaped every guard on the launch path and killed the whole
  scheduler -- re-fired on every tick.  The crontab front end (the sole
  route to that shape; the YAML reader already refuses control
  characters) now rejects C0/C1 controls (tab excepted) in live lines
  with a clear per-line error, and the spawn guard additionally treats
  `ValueError` as an ordinary start failure so any future unspawnable
  argv is retried by the reaper rather than fatal.  A command with a
  mid-line FF, previously truncated silently, is now refused rather
  than half-honoured.

### A fuzzing campaign: configuration mistakes fail closed

- **A schedule-object value must be exactly one cron field.**  The
  object form rendered its values into a whitespace-joined line that
  the engine re-splits, so a *blank* value deleted its column and
  shifted every later field left -- `second: "0"` plus a leftover
  `year:` turned "every second at :00" into "hourly at minute 0", a
  silent 60x rate change with no error, no warning and no lint finding
  -- and an embedded space injected a column and shifted fields right.
  Every provided value must now render as one non-empty,
  whitespace-free token or the parse fails naming the offending key.
- **Secret resolution cannot crash-loop the daemon.**  `_resolve_secret`
  caught `OSError` and `UnicodeDecodeError`, but a NUL in a `fromFile`
  path raises `ValueError` and a lone-surrogate path or env-var name
  raises `UnicodeEncodeError` (reachable from a pure-ASCII file via
  YAML `\u` escapes) -- and on the per-fire job-secret staging path
  anything but ConfigError escapes the scheduler loop and recurs at
  every fire of that job.  Both source branches now catch broadly and
  re-raise as ConfigError naming the key.
- **strictyaml's own validators can no longer escape config parsing.**
  Its numeric prefilters accept `''`, `'.'`, `'-'` and `'_'`, which
  `float()`/`int()` then reject with a bare `ValueError` -- so an
  `executionTimeout:` left with no value (an ordinary typo, reaching
  every one of ~26 Float/Int keys) surfaced as a raw traceback at
  startup and as "please report this as a bug" in the reload log, and
  a control character anywhere in a file aborted a whole
  config-directory load via a strictyaml `AttributeError`.  Both are
  now translated to the ConfigError every caller already handles.

### A fuzzing campaign: gates and dispatchers stop wedging

- **A destructive MCP gate tests identity, not truthiness.**
  `cron_backfill_dag` read `args.get("dry_run", True)`, which applies
  the default only when the key is *absent* -- and `dry_run: null` is
  precisely how an MCP client or LLM encodes "unspecified", so the two
  encodings of the same intent diverged into opposite outcomes and a
  present-but-falsy value started a real backfill on a tool the
  registry itself marks destructive.  Only the literal `false` now
  takes the executing branch, mirroring the existing confirm gate.
- **Non-finite numeric arguments clamp instead of erroring.**  `1e999`
  is a well-formed JSON number the stdlib parser reads as infinity, and
  `int(inf)` raises `OverflowError` -- which none of the MCP numeric
  coercion helpers caught, turning a schema-valid `limit`/`offset`/
  `tail` on fifteen tool/argument pairs into an opaque -32603 protocol
  fault the model cannot self-correct from.  All three helpers now fall
  back to their documented clamp or default.
- **A task retyped to mapped mid-flight fails cleanly instead of
  wedging its run forever.**  Adding `expand:` to a task while an
  entry sat parked `up_for_retry` routed it exclusively through the
  mapped placeholder path, which only handles fresh pending entries --
  so the retry never fired, the run never terminalised, its advance
  lease was held for the life of the daemon and every advance paid a
  full document copy to do nothing.  Such a stale-shaped entry is now
  failed with an explanatory reason so the run finishes and the next
  run expands normally; genuinely in-flight attempts and parked
  approval gates keep their own recovery paths.
- **The object-form `schedule:` reaches the shell reporter.**  The
  reporter's child environment carried `schedule_unparsed` verbatim,
  and for the object form that is a dict -- the spawn died in
  `os.fsencode`, so `onFailure`/`onSuccess` shell reports silently
  never executed for any job whose schedule was spelled as an object.
  The environment now carries the rendered crontab line, as the status
  payload and Prometheus already do, and the reporter's spawn guard
  catches the type errors the "never propagated" contract promises to
  absorb.
- **The TUI sorts like the web dashboard.**  The terminal port compared
  names by code point -- every uppercase-initial name first -- where
  the web uses `localeCompare`'s root collation, so the two frontends'
  *default* first screen disagreed for any mixed-case fleet, on the
  name column and on every column's tie-break.  The TUI now sorts on a
  collation-equivalent key (case-insensitive primary, lowercase first
  on a pure case tie), verified against the browser's collation for
  mixed-case fleets.

### The benchmark gate learns what noise looks like

- **A regression must now clear the measurement's own scatter to gate.**
  Each side's round-to-round coefficient of variation is estimated (from
  three rounds up, by a median absolute deviation, so one throttled
  round cannot inflate the band and hide a real regression behind it),
  the two sides are combined in quadrature, and a change over its
  declared limit gates only if it also exceeds two of those bands.
  Unknown scatter never suppresses, so the guard can only make the gate
  more conservative.  Suppressed changes are reported rather than
  silently dropped, and every metric's band is shown alongside its
  delta.
- **Benchmarks split into two tiers with their own round counts.**  The
  cheap deterministic in-process metrics run five rounds per side, which
  tightens the noise estimate they are judged against; the nine
  subprocess metrics (cold start, imports, peak RSS) run two, since each
  round spawns processes.
- **Startup metrics are gated on cronstable's own share.**  Each side's
  measured interpreter floor is subtracted before the delta is computed,
  so a change is judged against the part cronstable controls rather than
  diluted by process spawn and interpreter init.  Displayed values stay
  the raw totals.  The absolute floor a change must also clear is capped
  on that same subtracted scale: the 10ms default is sized for the ~40ms
  raw totals, and applied to a single-digit-millisecond own share it
  swamped the percentage limit entirely, so `startup.import_cronexpr`
  could double cronstable's own import cost and still pass.  A startup
  metric now gates where its declared limit says it does, at 25% of the
  own share, with a 2ms floor below which the own share's scatter is too
  large to judge.
- **A metric that ran on neither side is reported as ungated.**  A
  metric skipped on both the baseline and the current side produced no
  row, no violation and no mention anywhere in the summary, so a gate
  that had compared nothing still printed an unqualified pass.  Both
  sides' skips are now listed in the report and warned about in the job
  log, and the pass line carries the count of metrics actually compared.
- **The web-dashboard renders are gated rather than recorded.**
  Playwright was installed only into the current side's environment, so
  every `webui.*` metric skipped on the baseline, and a metric with no
  baseline is reported without a gate; the three render benchmarks could
  not have failed a release at any magnitude.  Both sides now install
  it.  Releases predating the `?perf=1` hook still skip on the baseline,
  so these gate from the next release onward rather than immediately.
- **Nine benchmarks were added and three rescaled**, covering the DAG
  fan-in and claim paths, the artifact stream, the dependency gate, the
  TUI's log restyle and search, and the schedule duplicate scan.  Three
  more time the web dashboard's row, fleet and log-count renders in a
  headless browser through a `?perf=1` hook that is inert without it.
- **Regression labels no longer fall outside the chart.**  A large
  improvement clamped to the axis put its percentage label on top of the
  metric-name gutter; a label that will not fit outside its bar is now
  drawn inside the bar's end, in a near-black that clears contrast
  against both fills in light and dark themes.
- **The release chart draws every compared metric.**  The diverging bar
  chart cut the suite to a top-N of movers, so the release image showed
  a slice rather than the run; it now grows to fit all compared rows,
  with an alternate-row wash to carry a name across the gutter, tick
  labels at both ends of the (now taller) plot, and a footnote counting
  metrics measured on only one side, whose numbers stay in the
  release-notes table.

### Build, test and release plumbing

- **The repository is LF-only and CI enforces it.**  `.gitattributes`
  now stores and checks out every text file with LF on all platforms
  including Windows under `core.autocrlf=true`, images are declared
  binary, and a static-analysis step fails the build if a CRLF or
  mixed-ending blob ever reaches the index.
- **The coverage floor rises from 85% to 90%**, against a measured
  91.9% on the lowest matrix cell, and the suite grows by roughly 336
  tests (about 7,300 lines) covering the filesystem state backend's
  garbage collection, migration, blob and lease internals, the DAG
  state machine and scheduler, the web payload builders and state
  inspector, cluster gossip and leadership renewal, resource sampling,
  the CLI entry point and cron parsing edge cases.
- **Images and binaries shed dead weight.**  The eight container builds
  uninstall pip from the virtualenv after the last step that needs it,
  removing 11.4MB per image, and the frozen binary excludes sixteen
  stdlib modules it never loads (GUI toolkits, curses, readline,
  sqlite3 and the developer stdlib), removing a further 172KB.
- **`winget` manifest updates are temporarily warning-only**, since
  `wingetcreate update` bumps an existing manifest and cannot succeed
  until the initial submission merges into `microsoft/winget-pkgs`.
- Build tooling moves to uv 0.11.29 and
  `pypa/gh-action-pypi-publish` 1.14.1.

## 1.2.24 (2026-07-18)

A second performance pass, aimed at the work a fleet repeats continuously:
terminal painting, cluster gossip and election gates, durable-cursor reads,
DAG document traffic, and the trends endpoint.  All figures below are from
an A/B benchmark of this release against 1.2.23 on the same machine, with
the scenario sizes noted per figure; medians of repeated runs, variance
within a few percent.

### The terminal dashboard paints what it shows

- **The job drawer's log pane** used to re-run its ANSI rewrite over every
  buffered line on every paint (a full 5,000-line tail is 10,000 regex
  passes per frame, repeated once a second while idle and up to 30 times a
  second under output floods), then slice out the ~40 visible rows.  It now
  computes the visible window first and transforms only those rows, through
  a bounded per-line cache that a theme change empties: a steady-state
  paint over a full tail dropped from 8.6ms to 0.02ms.  The DAG logs tab
  gets the same treatment.
- **The multi-tail console** merged and sorted every buffered line of every
  tail per paint (20,000 tuples for four full tails); it now merges only
  the slice of each tail that can reach the visible window, which is exact
  because each tail is already time-ordered: 1.8ms to 0.33ms per paint.
- **Log search match counts** recompute only when the query or the buffer
  changed, instead of rescanning the whole tail once per frame while the
  search box is open.

### Election gates stop re-deriving the same answer

- **The election-derived peer sets** (mutual agreement, eligibility, bridge
  and vouched contenders, the conflict scans) are pure functions of the
  last poll round's observations, yet every owner and leader gate check
  re-derived the whole cascade, about six times per `job_owner` call.  Each
  derived set is now memoized against a mutation generation that every
  peer-state write rolls, so the cascade runs once per observation change:
  a `job_owner` check against 50 agreed peers dropped from 185us to 36us,
  and the saving repeats per due job at every fire, per job in the
  once-a-minute claim scan, and per dashboard poll.
- **Serving `/peer`** rebuilt the full payload and its ETag before it could
  answer a conditional poll with a 304, so a converged round was only cheap
  for the network, never the CPU.  The handler now reuses the last built
  payload and tag while the election state is unchanged and the build is
  under a second old (a bound indistinguishable from the poller having
  polled a second earlier): 256us to 1.2us per steady-state conditional
  response, once per configured peer per poll interval, with the node-stats
  header still sampled fresh on every request.

### Durable cursors fold instead of rescanning

- **`derive_max`** (the cursor behind catch-up and cross-node retry
  claims) parsed every retained run record on every call to recompute a
  maximum that is monotonic by contract.  The filesystem backend now keeps
  a per-stream watermark and parses only records appended since the last
  call; a wholesale stream wipe (unlike a bounded prune, which always
  leaves the newest record standing) is detected and drops the memo, so a
  recreated stream defines its cursor alone.  A repeat derive over 1,000
  ten-KB records: 64ms to 1.0ms, paid per catch-up job per service pass at
  boot.

### DAG advances touch the run document once

- **Reconcile and claim share one read-modify-write**: an advance used to
  pay one locked full-document pass to recover crash-interrupted tasks and
  a second to expand, propagate, and claim, even when nothing had changed.
  The two halves now compose into a single transform in the common case
  (mapped tasks awaiting expansion still pre-read their upstream lists
  between two RMWs, the old shape), and a read-only pre-scan skips the
  transform's full-document copy when it can prove no task is claimable,
  due, recoverable, or terminalisable, erring toward the full pass on any
  doubt.  Advancing a quiescent 1,000-instance fan-out dropped from 4.4ms
  (two locked parses, two deep copies) to 1.8ms (one locked parse, no
  copy, no rewrite), at least once a minute per active run plus after
  every task completion.
- **Launch batches stamp their pids in one write**: recording each launched
  task's OS pid cost a full-document rewrite per subprocess, up to 32 per
  pass against a document holding up to 1,000 task entries.  The whole
  batch now lands in one RMW under the same per-entry proc-token and
  attempt fences (a stale entry is dropped alone while the rest applies):
  stamping 32 launches into a 1,000-entry document fell from 364ms to 11ms
  of store traffic per pass.

### The trends endpoint leaves the event loop alone

- **`GET /jobs/{name}/trends`** (and MCP `cron_get_job_trends`) parsed up
  to 5,000 ledger records and made four full window-filter passes on the
  scheduler's event loop, stalling launches, gossip, and output pumping
  for the duration: a 13.8ms stall per request against a 5,000-record
  ledger.  The parse and aggregation now run on the executor like the
  pressure and calendar payloads, each record's age is computed once for
  all nested windows in a single pass, and the per-record output-stream
  allocation is gone.  End-to-end latency edged down (244ms to 221ms, the
  read itself dominating); the loop now spends only thread-switch
  granularity on the request instead of the whole aggregation.

## 1.2.23 (2026-07-18)

A performance release: the hot paths flagged by a full efficiency review now
do their work once instead of per poll, per map instance, or per stored
record.  All figures below are from an A/B benchmark of this release against
the previous one on the same machine.

### Status payloads read the scheduler's own index

- **`/jobs`, `/status`, and the gossiped fleet summaries** no longer re-run
  a cron-engine search per job per request: they read the next-fire index
  the run loop already maintains (the same source the Prometheus next-run
  gauge reads), keeping the engine search only for the startup window before
  the index is seeded.  Builds 4-7x faster on a 300-job fleet, and the
  saving repeats on every dashboard poll and every cluster gossip exchange.
- **A running job with a dead schedule** used to earn its `never_fires`
  flag by searching the remaining calendar horizon on every poll (about a
  millisecond each time for `0 0 31 2 *`); the answer now comes from the
  dead-schedules latch in constant time.  A schedule that dies while the
  daemon runs (a fixed year slipping into the past) now joins that latch
  with the same warning a seed-time-dead schedule gets, instead of leaving
  the fire index silently.

### DAG runs advance with less store traffic

- **One document read fewer per advance**: the crash-reconcile step already
  observes the run document inside its locked read-modify-write, so the
  advance reuses that body instead of re-reading the same document before
  the claim.
- **Completion bursts coalesce**: when many task completions land at once
  (a mapped fan-in), the spawned advances collapse into at most the pass
  already running plus one follow-up that observes the whole burst, instead
  of one full pass per completion.  A burst of 20 completions measured 20
  advance passes and 60 durable document operations before, 2 passes and 4
  operations now.
- **The claim transform is cheaper on large fan-outs**: the dependency
  verdict is resolved once per task instead of once per map instance, and
  the transform's working copy of the run document is cloned through the
  orjson fast path when the `speedups` extra is installed.  A claim pass
  over a 1000-instance fan-out dropped from 3.2ms to 1.5ms, all of it time
  spent holding the document lock.

### Artifact lookups stop reading whole streams

- **Reading an artifact by name** probes the newest 64 records first and
  only then falls back to the full scan, so the common lookup (a recently
  published name) no longer reads the scope's entire publish history: 65ms
  to 5ms against a 1500-record stream, for every `cronstable artifact get`
  and every mapped-task expansion.  Looking up a name that was never
  published costs one probe page on top of the old full scan.
- **The dashboard's XCom tab** fetches each value directly by the blob
  digest its own listing already holds, instead of re-listing the run's
  whole artifact stream per entry: at 200 entries that is one stream read
  instead of 201, and the tab renders 2.5x faster.

### Job completion leaves the reaper's hot loop

- **Reporters no longer run inline on the reaper**: each finished run's
  report and retry-arm sequence is spawned as its own tracked task, chained
  per job so overlapping instances of one job are still handled in finish
  order, and drained in full on graceful shutdown.  One slow SMTP server or
  webhook used to delay every other job's completion, slot release, and
  retry arming daemon-wide: with a reporter that takes half a second, the
  next job's completion waited 524ms before and 0.1ms now.  Mail reports
  also gained an overall 60-second bound (aiosmtplib's default only bounds
  each individual protocol step).
- **The reaper is fully event-driven while jobs run**: the job-launch
  signal joins its wait set, replacing the 1-second poll that re-counted
  the running set.  A daemon babysitting one long-running job used to wake
  86,400 times a day for that; now it wakes only when a job starts or
  finishes.
- **Job output passthrough batches per pipe drain**: mirroring a job's
  stdout/stderr to the daemon's own used to cost a blocking write and flush
  on the event loop for every line; lines are now coalesced and written
  once per drained read.  A 20,000-line job drains in 55ms instead of
  132ms, and a stalled daemon-stdout pipe no longer freezes the event loop
  once per line (a broken pipe is logged and skipped; capture and the live
  web tail are unaffected).

### Durable writes carry their own housekeeping

- **The bounded-stream prune rides inside the append**: every run, retry,
  in-flight, manifest, counter, and archive append used to be paired with a
  separate re-list-and-sort prune call that usually deleted nothing.  The
  bound now travels with the append (one store dispatch instead of two) and
  the actual re-list runs on one append in eight per stream, so a stream
  may briefly hold up to seven records beyond its bound before the next
  due prune trims it.  Recording one bounded run record: 6.0ms to 4.9ms,
  half the worker dispatches.
- **Serialization sheds its pre-flight walk where it can**: with the
  `speedups` extra installed, the fleet-portability check now walks
  payloads only for the one hazard orjson cannot catch itself (a NaN or
  infinite float); oversized integers and non-string keys are refused by
  the serializer and reported as the same error as before.  A run record
  with a full resource series serializes in 69us instead of 93us, and the
  lease record written on every ~10s renew, built entirely from the
  daemon's own values, skips the walk outright: 0.18us instead of 0.89us.

### Cluster and DAG background chatter thins out

- **The etcd backend re-reads the `@reboot-ran` key every 60 seconds**
  instead of on every ~5-second renew round once it is synced and has no
  marks to persist, matching the filesystem backend's cadence: roughly
  17,000 fewer etcd reads per node per day.  A leadership gain or a known
  lease loss still forces an immediate unthrottled read-back, so the
  failover double-fire guard is unchanged.
- **The DAG adopt scan stops re-reading finished runs**: run terminality is
  monotonic, so each node remembers which run documents it has seen finish
  and the 30-second orphan scan reads only the runs it does not know yet,
  discovering the rest from a single key listing (a new backend capability
  that lists document keys without opening any body).  With `retainRuns:
  50` that is one directory listing instead of 50 document reads and
  parses per dag per cycle: 5.8ms to 2.6ms per scan on local disk, with
  the gap growing on networked stores where each read is a round trip.  A
  periodic full pass and the hourly GC rebuild the cache from actual
  bodies.

### Frames and samples get cheaper

- **The terminal dashboard's string machinery gained ASCII fast paths**:
  width measurement and row cutting now short-circuit for escape-free
  ASCII (nearly every character of every frame), the ANSI matcher runs
  only at escape characters instead of at every position, and theme
  colours are compiled to SGR fragments once per theme instead of
  re-parsing hex per span.  Assembling a 60-row frame's strings dropped
  from 6.2ms to under 0.1ms.
- **Concurrently monitored jobs share one process-table snapshot**: per-run
  resource monitors used to each walk the entire process table every
  sampling tick; a shared ticker now takes one snapshot per tick and each
  due monitor derives its own process tree from it, keeping per-monitor
  intervals and the per-member CPU/memory reads unchanged.  Eight
  monitored jobs sample in 2.8ms per tick instead of 27.3ms.

## 1.2.22 (2026-07-18)

The schedule dialect learns to speak business days, and the scheduler's own
fire enumeration becomes something you can put on a calendar.

### Business-day schedule forms

- **Four additive day forms**, straight from the Quartz family the dialect
  already borrows `?` from: `L-<n>` in day-of-month counts back from the
  month's final day (`L-3` = three days before it), `<n>W` fires on the
  weekday nearest day `n` (a Saturday 15th resolves to Friday the 14th, a
  Sunday 15th to Monday the 16th, flipped inward at the month's edges so the
  fire never leaves the month), `LW` is the month's last weekday, and
  `<d>#<n>` in day-of-week is the month's n-th such weekday (`5#3` = third
  Friday, the sibling `L5` always wanted).  The golden compatibility
  corpus pins the new forms from the engine's own recorded vectors
  (flagged `"extension": true`) alongside the legacy ones.
- **Every schedule surface understands them from parsed ground truth**: the
  plain-English describers (server and dashboard), the linter (month
  reachability generalizes: `31W` warns about April, `L-28` in February
  earns the leap-day-only note), the no-run explainer, semantic duplicate
  grouping (`fri#3` equals `5#3`), pressure, previews, and the MCP schedule
  authoring tools.  Wrong-field uses keep the hint machinery: `#` outside
  day-of-week and `W` outside day-of-month name the right field, and
  Quartz's trailing-L (`5L`) points at the `L5` spelling.
- **The dashboard's client engine reaches full parity with the daemon's**:
  it now parses the whole day-form family (including the legacy `L` and
  `L<n>` forms it never previewed before), and a differential test replays
  the entire golden corpus through both engines instant-for-instant.  Two
  degenerate-quirk gaps fixed on the way: a day-of-week range ending in 0
  now wraps like the engine (`sun-sun` fires daily), and bare-start steps
  in day-of-week expand over 0-6.

### Calendar export and the week calendar

- **`GET /calendar.ics` and `GET /jobs/{name}/calendar.ics`** serve upcoming
  fires as standard iCalendar feeds: one event per fire from the scheduler's
  own occurrence walk in each job's timezone, emitted as UTC instants with
  stable UIDs (subscribed clients update in place), block lengths from run
  history (5-minute floor), `TRANSP:TRANSPARENT` so maintenance windows do
  not mark on-call busy, and descriptions that carry the schedule and its
  plain-English reading but never the command line.  `?days=` (default 14,
  max 60) and `?per_job=` bound the feed; truncation is announced in-band.
- **Calendar clients cannot send bearer headers**, so with `web.authToken`
  set the `.ics` paths (only) accept the token as a `token` query
  parameter, the secret-address model calendar services use; every other
  path still refuses query tokens.
- **A week calendar in the dashboard** (the `◫ week` toolbar button): seven
  browser-local day columns of hue-keyed fire chips with a live now-line,
  quarter-hour collision splitting, and click-through to each job's
  Schedule tab, which now links the per-job `.ics` feed.  Jobs firing more
  than ~8x/day summarize into a "background hum" strip under the grid
  instead of flooding it.  The demo mirror carries the full view, and its
  synthetic fleet gained business-day showcase jobs.
- **The terminal dashboard keeps feature parity**: the same panel under
  the same palette command ("Toggle week calendar"), terminal-shaped: a
  seven-day by 24-hour shaded fire grid, a scrollable UTC agenda of the
  calendar-worthy fires, and the identical background-hum rule, computed
  locally from the `/jobs` snapshot like the pressure panel, so it works
  against older daemons too.

## 1.2.21 (2026-07-18)

The in-house cron engine grows a safety net and a toolbox.  A schedule that
can never fire again (a fixed past year, `0 0 30 2 *`) used to vanish
silently: it simply never entered the fire index.  Now it is loud everywhere:
config load logs a `never-fires` warning, the scheduler warns once when it
drops the job, `/status` and `/jobs` report `never_fires`, and the dashboards
badge it.  It stays a warning rather than an error on purpose (a past year is
also the working idiom for parking a job).

### The schedule linter

- **Advisory findings for legal-but-suspect schedules**, computed by the new
  shared `cronstable/croninfo.py` and reported identically by config-load
  logging, `GET /jobs` (`schedule_findings`), the TUI cron sandbox, and the
  TUI job drawer's schedule tab (which renders the daemon-computed findings
  straight from the payload): `never-fires`, whose message tells an
  exhausted year column apart from a date that never exists;
  `day-fields-both-restricted` (this dialect's AND rule vs. Vixie's OR, the
  classic crontab-import surprise); `uneven-step` (`*/7` minutes fires at
  :56 then :00 four minutes later); `skipped-months` (day 31 never occurs in
  April); `leap-day-only`; and DST notes (`dst-skipped-time`,
  `dst-repeated-time`) with the actual transition dates, computed in the
  job's own timezone.

### One engine behind every preview

- **`GET /schedule/preview`** parses, describes, previews and lints any
  expression with the daemon's own engine, so tooling can ask the daemon
  itself instead of re-implementing cron.  `describe_cron`/`next_fires`
  moved from the TUI into `cronstable/croninfo.py` (the TUI re-exports
  them), so the terminal sandboxes compute with literally the scheduler's
  code.  The web page's client-side preview stays a convenience, but it
  now applies the engine's AND day rule when day-of-month and day-of-week
  are both restricted (it used to preview Vixie's OR: fire days the
  daemon would never run) and phrases its description the way the daemon
  does.

### Engine additions (`cronstable/cronexpr.py`)

- **`CronTab.prev()`**: the backward mirror of `next()`: seconds since the
  most recent occurrence strictly before now, for missed-run and late-run
  reasoning without replaying the schedule forward.  Both `prev()` and the
  timezone-aware `next()` resolve DST edges through real instants (the
  `occurrences()` policy below), so neither reports a negative delay
  across a spring-forward gap nor mishandles the second leg of a
  fall-back hour.  The naive golden vectors against the replaced
  parse-crontab library still pass byte-for-byte; the aware DST-edge
  vectors are deliberately corrected, because the legacy library answers
  those with civil arithmetic (in the worst case, a negative delay).
- **`CronTab.occurrences()`**: iterate the exact instants the scheduler
  would fire.  Steps through real instants across DST: a spring-forward
  wall time is yielded once at its shifted label, a fall-back repeat fires
  its first occurrence only.  `next_fires` previews now ride this iterator.
- **Read-only field-set properties** (`minutes`, `hours`, `days_of_month`,
  `last_day_of_month`, `months`, `days_of_week`, `last_days_of_week`,
  `years`, `seconds`), so tooling works from the engine's ground truth
  instead of re-parsing expression text.
- **`?` accepted** standing alone in the day fields (the Quartz spelling of
  "unrestricted"; a 7-field Quartz expression now parses verbatim), and
  parse errors that smell of Quartz (`#`, `W`, the seconds-first 6-field
  layout) carry a hint naming the dialect and how to convert.

### Hashed schedules: `H * * * *`

- **Jenkins-style `H` fields** (`H`, `H(a-b)`, `H/n`, `H(a-b)/n`, any field
  but the year) hash the job's name to a stable slot, killing the `:00`
  thundering herd without random jitter, which would break the "was this
  run late?" question a monitoring product must keep answerable.  The hash
  is a per-field-salted SHA-256 of the job name: identical across
  restarts, reloads, replicas and versions (the concrete slots are pinned
  by tests), so `H H * * *` picks an uncorrelated minute and hour, and a
  job's bare `H` minute agrees with its `H/15` phase.  In day-of-month,
  every rangeless `H` form (bare `H` and `H/n` alike) hashes over 1 to
  28, never skipping short months; `H(1-31)` opts back in.  Renaming a
  job re-hashes its slots.  Resolution happens at parse time, so
  matching, the next-fire search and semantic equality see plain values;
  the linter attaches a `hashed-slot` note naming the resolved
  expression, `GET /jobs` serves it as `schedule_resolved`, and
  `GET /schedule/preview` grew a `seed` parameter so sandboxes can
  resolve prospective `H` schedules.  Classic crontab files accept `H`
  lines too (seeded by their line-derived names).  Both sandboxes know
  the form: the web page explains a valid `H` schedule while still
  flagging an invalid one, the TUI does the same instead of claiming the
  daemon would reject it, and the TUI job drawer analyzes the resolved
  spelling from the payload, so an `H` job gets the same description,
  preview and lint as any other.

### Fleet-level schedule analysis

- **`GET /schedule/pressure`**, the collision heatmap: every enabled
  schedule's fires over the next 24h (up to 168h), enumerated with the
  scheduler's own engine (timezone- and DST-exact, sub-minute schedules
  weighted, DAG schedules included) and bucketed into an hour-by-minute
  grid with per-minute histograms, the busiest-minute headline, the empty
  minutes, and the heaviest cells with their jobs.  Disabled and `@reboot`
  jobs are excluded and counted.  The walk runs on a worker thread over
  an immutable snapshot, so a big fleet's enumeration cannot stall the
  scheduler loop.
- **`GET /schedule/duplicates`**: groups of jobs whose schedules fire on
  the identical instants, by the engine's own semantic equality (`*/5`
  equals `0-59/5`, `@hourly` equals `0 * * * *`) and the resolved
  timezone, so two midnight jobs in different zones are not called
  duplicates.
- **`GET /schedule/suggest`**: the least-loaded minute (`period=hourly`)
  or minute and hour (`period=daily`) for a new job, scored on the same
  24h fire walk, deterministic ties breaking circularly away from the
  busiest slot (an idle fleet is told `:30`, not `:00`), with runners-up
  and the `H` spelling that keeps future jobs spreading themselves.
- **The web dashboard** grew a schedule-pressure card (grid heatmap,
  minute histogram, duplicate groups as clickable chips, suggest-a-slot
  buttons, UTC/local display toggle) plus a compact pressure strip on the
  wallboard; the job drawer shows what an `H` schedule resolved to, and
  every client-side preview computes from the resolved form.  **The TUI**
  has the same panel as an overlay, computed on a worker thread from its
  `/jobs` and `/dags` snapshots with the identical shared analyzers (one
  fire walk feeds the heatmap and both suggestions), so it works against
  older daemons.  **Three read-only MCP tools** (`cron_schedule_pressure`,
  `cron_schedule_duplicates`, `cron_suggest_slot`) serve the same
  payloads to agents.

### Schedule authoring and debugging for agents

- **`GET /schedule/why`** answers "why didn't this job run at 09:00?"
  from ground truth: given a job and a timestamp, the new
  `croninfo.why_no_run` decomposes the engine's own match test field by
  field ("minute matched; day-of-week Tuesday is not in Monday and
  Friday"), renders each field's accepted values in prose (ranges
  collapse, weekday and month names, the `L` forms spelled out), and
  brackets the probe with the nearest real fire on each side.  Notes
  call out the two semantics that make a miss genuinely confusing: the
  dialect's day-field AND rule (when exactly one restricted day field
  matched, classic Vixie cron would have fired) and DST transitions (a
  skipped wall time fired at its shifted label instead; a repeated one
  fired once).  Aware timestamps convert into the job's own timezone,
  naive ones read as wall time there; `@reboot` and disabled jobs
  answer honestly, and a DAG's `dag:<name>` schedule job resolves too.
- **Three more read-only MCP tools** make an agent a schedule author,
  not just a reader: `cron_validate_schedule` (parse and lint an
  expression before it becomes a job: the engine's exact error with its
  Quartz dialect hints, advisory lint findings, the first upcoming
  fire, and prospective `H` resolution via `seed`),
  `cron_explain_schedule` (plain-English description plus the next N
  fires in a chosen zone plus lint, for round-tripping a proposed
  schedule to a human before it ships), and `cron_why_no_run` (the
  explainer above, with a one-line verdict that points at
  `cron_list_runs` when the schedule DID select the instant).  All
  three ride the `observe` toolset; the server's `initialize`
  instructions steer agents to validate before proposing.

### Packaging

- **winget**: `winget install ptweezy.cronstable` installs the self-contained
  Windows release binary (`amd64` or `arm64`), no Python required. A new
  `winget` release job updates the manifest in `microsoft/winget-pkgs`
  automatically on every release, the same way the existing `homebrew` job
  keeps the Homebrew tap current.

## 1.2.20 (2026-07-17)

This release gives the web dashboard a **terminal twin**: `cronstable tui`
opens the same board in a terminal -- an SSH session, a tmux pane, a box where
a browser is one window too many.  It is a pure client of the daemon's
existing HTTP control API (the daemon itself is untouched by this release),
it adds **zero new dependencies** (the standard library plus the already-core
`aiohttp`), and it keeps the web page's muscle memory: the shortcut table is
the same sixteen keys, now enforced by a test that parses the rows out of the
web page's own source.  The final cut also reflects an adversarial review of
the whole surface -- the notable outcomes are documented below because they
are load-bearing guarantees, not incidental polish.

### The terminal dashboard (`cronstable tui`)

- **The whole board makes the trip.** The jobs table (status glyphs,
  next-fire countdowns, duration sparklines, live CPU/memory chips, the owner
  column under a spread cluster, filter/sort/status segments); the job drawer
  with the live **SSE log tail** (search with `n`/`N`, follow/wrap/timestamps
  toggles, save-to-file), run **history** with success rate and per-run bars,
  **resources** for monitored jobs, and the **schedule tab**; the fuzzy
  **command palette**; the **verdict bar**, **incident timeline**, and
  **mitigate console** with its Markdown writeup; the **multi-tail** merging
  up to four live logs; the **DAG drawer** (runs, an ASCII task graph,
  per-task states, approval gates decided with `a`/`R`, XCom, task logs,
  trigger and backfill); the **cluster panel**, **fleet matrix**, node
  resources, activity **heatmap**, and next-fire radar; the durable-state
  inspector; the **cron sandbox**; the **wallboard** with its `NO SIGNAL`
  banner and zen screensaver; and the BIOS-style **boot self-test**, probing
  the daemon for real (at most every 12 hours; any key, `--no-boot`, or a
  settings toggle skips it).

- **The schedule tab cannot disagree with the scheduler.** The next-fire
  preview runs the daemon's own `CronTab` engine, stepping in absolute time
  so a window that crosses a DST transition shows the true fire instants (no
  phantom or hour-shifted entries), and the plain-English description states
  the engine's deliberate rule that a day must satisfy **both** day-of-month
  and day-of-week when both are restricted ("on the 13th, and only on
  Friday") -- the daemon's documented parse-crontab semantics, not standard
  cron's OR.  An expression the engine would reject (month `13`, weekday `8`)
  degrades to prose in the sandbox instead of raising.

- **Hostile bytes die before the frame.** A TUI paints raw bytes into the
  operator's terminal, so everything remote is scrubbed in layers: log
  content keeps only SGR colour (re-inked per theme) while every other
  escape family -- CSI with private parameters, OSC (title, clipboard),
  DCS/SOS/PM/APC strings, single-character escapes like a hard reset, bare
  trailing ESC -- is stripped; every *other* API-derived string (job and DAG
  names, node/peer names arriving over cluster gossip, XCom keys, server
  error text in toasts) passes the same scrub in the text helpers; and the
  final row assembly drops any non-SGR escape as a last line of defense.  A
  malicious peer advertising an OSC 52 node name cannot write the operator's
  clipboard; a job that runs `reset` cannot tear down the board from inside
  its own log pane.

- **Tails do not repeat themselves.** The daemon replays a finished run's
  retained buffer on every SSE re-attach, and the stream carries no run
  identity -- so the tail holds a replay aside until it diverges from what is
  already on screen: an identical replay that simply ends again is the old
  run repeated and is dropped whole, while divergence is the next run's
  output and flushes through (runs stack up behind their end markers, like
  the page).  Idle re-attaches back off geometrically, so an open drawer on
  a finished job stops re-downloading its log every five seconds.

- **Responsive from the first frame.** The input and paint loops start
  before the first data load, boot-probe API calls race the skip key, and
  every HTTP call carries a bounded connect timeout (with a read timeout
  above the daemon's SSE keep-alive cadence on streams) -- so against an
  unreachable daemon the header says "disconnected" and `q`/Ctrl-C work,
  rather than a blank, un-quittable screen while probes time out.  Manual
  refresh (`g`, and the refresh after every action or token entry) performs
  a fetch even with polling paused (`--poll 0`), and Ctrl-K on the wallboard
  stays inert rather than opening an invisible palette that could fire
  unseen actions.

- **Same themes, same accessibility, same keys.** The five hues in phosphor
  (dark) and paper (light) variants, `t`/`T` cycling, the colour-vision-safe
  remaps, and an `--ascii` glyph mode for limited fonts; preferences persist
  in a small JSON file (`%APPDATA%\cronstable\tui.json` on Windows,
  `$XDG_CONFIG_HOME/cronstable/tui.json` elsewhere).  Flags mirror the
  page's hash routes: `--tv` (the wallboard), `--job NAME` (deep-link a
  drawer), plus `--url`, `--token`/`--token-env` (default
  `CRONSTABLE_WEB_TOKEN`; a `401` opens the token prompt, and the token is
  kept for the session only, never written to the prefs file), `--theme`,
  `--poll`, `--boot`/`--no-boot`.  Works on Linux, macOS, and Windows (a
  msvcrt reader thread and VT-mode enablement stand in for termios), and
  ships in the same package and binaries as the daemon.

- **The CLI stays light.** `cronstable.tui` defers its `aiohttp` import
  until the app actually starts, so registering the subcommand costs every
  other `cronstable` invocation nothing.

### Documentation and tests

- **A README section and a Terminal-Dashboard wiki page** (options, every
  key, the panel tour), with screenshots captured from the real TUI driven
  against the running grand-tour fleet by a new
  `docs/screenshots/capture_tui.py`, alongside the web dashboard's existing
  pipeline.

- **A headless, tty-free test harness** boots the real app against a fake
  daemon on a loopback port, drives it with a scripted key queue, and
  asserts on painted frames -- the same suite runs on POSIX CI and a Windows
  checkout.  The keyboard-parity test extracts the shortcut table from
  `fillHelp()` in the web page's source (failing loudly if the parse finds
  nothing), so the two frontends cannot drift apart silently.

## 1.2.19 (2026-07-17)

A docs-website-and-CI release: no functional changes -- the package, the CLI,
and every shipped binary behave exactly as in 1.2.18.  The feature-comparison
chart grows to cover the orchestration and fault-tolerance surface the daemon
already ships, and the wiki stops drifting by hand -- CI now publishes it.

- **The comparison chart expands from 24 capabilities to 35.** The matrix now
  scores the rows that were cronstable's strongest differentiators and simply
  went unlisted: sub-minute schedules, the extended cron dialect, `@reboot`,
  configurable failure conditions, and the depends-on-past gate under
  scheduling; dynamic task mapping and poll-until-true sensors under
  orchestration; cluster-wide concurrency scope and crash-resume of in-flight
  runs under fault-tolerance; archived-output secret redaction; and state-store
  backup/restore/migrate.  cronstable is native on all 35; the runner-up
  (Airflow) is at 18.  The `— not available` legend entry is dropped -- a blank
  cell already reads as "no" -- and both renders (`docs/comparison.md` and the
  `docs/comparison.html` page) carry the identical 35-row matrix.

- **The wiki is published by CI instead of by hand.** A new ungated `wiki` job
  in the pipeline mirrors `wiki/*.md` onto the project's GitHub wiki (a
  separate `.wiki.git` repo) on **every push to `develop`**, making `wiki/` in
  this repo the single source of truth.  The previous manual clone-copy-push
  had drifted -- pages a week stale -- exactly the way an unautomated step
  always does.  The mirror is authoritative, so it deletes: a page edited from
  the wiki's web UI is reverted on the next `develop` push, and the job prints
  every add/modify/delete to the run log.  It publishes from `develop` (never
  `main`, whose merges would race the per-branch `concurrency` key), is guarded
  to the canonical repo so forks don't redden, and needs no PAT -- a
  `GITHUB_TOKEN` with `contents: write` can push a repo's own wiki.
  `CONTRIBUTING.md` and the releasing wiki page gain an **Editing the wiki**
  section documenting the flow and the deliberately-dead bare `[Page](Page)`
  links.

- **The pendulum-logo tooltip drops its interaction hints.** The header
  wordmark's hover title no longer spells out "sweep your cursor through it to
  nudge it, right-click to knock it over"; it now just names the mark ("the
  cronstable logo, the l is a self-balancing double pendulum").  The physics is
  unchanged -- only the tooltip copy -- and the edit is applied identically to
  the dashboard (`cronstable/web/index.html`) and its demo mirror
  (`docs/demo/index.html`).

- **CI housekeeping.** Dependabot bumped `softprops/action-gh-release` from
  `v3.0.1` to `v3.0.2` in the release job.

## 1.2.18 (2026-07-15)

A reliability release: correctness and hardening fixes across the job runner,
the cluster backends, the DAG scheduler, and the web API, with no config
migrations and no behavior change for a healthy single-node install.  Two
scheduler-crash paths are closed, a clustered `@reboot` failover double-fire is
sealed on etcd, the control API gains an always-on cross-site defense, and a
family of unbounded or undecodable inputs can no longer wedge the daemon.

- **Jobs run in their own process group, and cancellation takes the whole tree
  down.** A job that leaves a helper behind (`sh -c 'helper & main'`) used to
  strand its run forever: terminating only the process cronstable spawned left
  the helper holding the job's stdout/stderr write-ends, so the pipe never
  reached EOF, `wait()` never returned, the slot was never released, and under
  `concurrencyPolicy: Forbid` the job never ran again.  Jobs now spawn in a
  fresh session/process group (`start_new_session` on POSIX; the process tree
  is walked by `taskkill /T` on Windows), and `cancel()` signals the **group** --
  `SIGTERM`, then an unconditional `SIGKILL` after `killTimeout` -- so
  descendants that outlive a killed shell go down with it and `executionTimeout`
  bounds the run's work rather than just its root process.  As defense in depth
  for a descendant that escaped the group (it called `setsid` itself, or Windows
  lost the orphan from the tree), the post-kill stream drain is now bounded, so
  the run always leaves `running_jobs` -- at the cost only of output already
  lost -- and cronstable closes its end of the job's stdout/stderr pipe once
  that drain returns, so such a run does not leak the pipe's read-end file
  descriptor until garbage collection.

- **Cancelling a never-spawned run is a no-op, not a scheduler crash.** A job
  whose command failed to spawn registers with `proc=None`; the next fire's
  `Replace` branch -- and the cluster slot-renewer -- then cancel whatever
  `running_jobs` holds, and both run *outside* the scheduler loop's
  `try/except`.  `cancel()` raising `RuntimeError("process is not running")`
  there could take down the whole daemon on the second fire after a bad deploy;
  it now logs and returns, and the reaper still completes the run through its
  `start_failed` path.

- **A clustered `@reboot` can no longer double-fire across an etcd failover.**
  Leadership and the persisted `@reboot-ran` record live at separate etcd keys
  read by separate requests, so a failover leader whose ran-set read blipped
  could answer "not run yet" from a stale cache and re-run a one-shot the
  previous leader had already marked.  The etcd backend now applies the same
  conservative read-side gate the filesystem backend uses: between gaining
  leadership (or a known lease loss) and the first completed read-back, it
  answers `@reboot-ran` queries by deferring -- the one-shot stays pending and
  is re-asked next wakeup -- rather than risking a second run.  The shared
  `RebootRanUnknownError` moves to `cronstable.leadership` (re-exported from
  `backends.filesystem` for compatibility); Kubernetes needs no gate, since its
  ran-set rides the very Lease read that wins leadership.

- **A transient store blip no longer freezes a mapped DAG task into an empty
  fan-out.** A mapped task's expansion is recorded once and never recomputed, so
  reading its upstream list at an instant the store could not answer (an
  `ESTALE`/`EIO` on a shared NFS/EFS mount) used to be indistinguishable from
  "published nothing" -- silently skipping the task's entire fan-out while
  reporting success downstream.  `artifact_get`/`artifact_get_record` gain a
  `strict=` mode that propagates an unreadable record instead of skipping it,
  and the expansion read now maps a store error to **unknown** (stay unexpanded,
  retry next pass), reserving the empty fan-out for a definitively absent,
  non-list, or blob-gone (`410`) result.

- **Cross-site request defense for the control API.** An always-on middleware
  refuses cross-site browser requests to the mutating endpoints
  (`POST /jobs/{name}/start`, `/cancel`, `/dags/{name}/trigger`, `/backfill`,
  task decisions).  Those POSTs are CORS "simple requests" -- sent without a
  preflight -- so without this any web page an operator happened to visit could
  fire them at a localhost-bound daemon (classic CSRF, and the DNS-rebinding
  variant).  Same-origin requests, and clients that send no `Origin` (curl,
  monitoring), always pass; a foreign `Origin` is refused `403`.  A new
  `web.allowedOrigins` allow-lists trusted cross-origin dashboards, a specific
  `Access-Control-Allow-Origin` response header is folded in automatically, and
  `Access-Control-Allow-Origin: *` disables the gate (logged loudly).  `/mcp`
  keeps enforcing its own `mcp.allowedOrigins`.  The gate complements, not
  replaces, `web.authToken`, and is the default posture when no token is set.

- **The shell reporter is bounded.** Reports run inline on the reaper -- the
  daemon's single job-completion loop -- so a notify command that never exits
  (`curl` with no `--max-time`, a script that reads stdin) would freeze
  completion handling for *every* job daemon-wide.  A new `report.shell.timeout`
  (default 60 s) kills the reporter's whole process group on expiry and lets
  completion proceed.

- **Undecodable secret and token files fail cleanly instead of crash-looping.**
  A `fromFile` secret pointing at binary data (a `.p12` bundle, a gzip, a key
  with a stray high byte) raised `UnicodeDecodeError` from the read, which only
  `ConfigError` callers handle -- so it escaped the scheduler loop and
  crash-looped the daemon at every fire of that job, or 500'd web startup.
  `config._resolve_secret` and `web.authToken.fromFile` now surface a clean
  `ConfigError`.

- **Smaller hardening across the surface.**  Bearer-token comparison now runs on
  bytes, so a non-ASCII `Authorization` header is a clean `401` rather than a
  `500`; secret redaction now catches the space-less `Authorization:Basic <b64>`
  form (still requiring a separator, so ordinary prose is untouched); the
  job-state base URL brackets IPv6 literals so `CRONSTABLE_STATE_URL` is
  parseable (`http://[::1]:8080`); the semaphore `acquire` endpoint caps
  `permits` at 1024, rejecting an absurd count up front instead of launching up
  to a billion sequential store probes; the state CLI's binary artifact/xcom
  verbs tolerate a non-JSON error body (a bare plaintext `401`) instead of
  printing a `JSONDecodeError` traceback.

- **Two in-memory leaks pruned.**  A reload now drops the `last_run` /
  `run_history` display data of removed jobs -- unreachable once the job is gone,
  and worst under classic crontabs, whose `<file>:<line>` job names are reminted
  by every line added or removed above them -- and the DAG scheduler sweeps the
  per-run advance locks it accumulated for every run it ever touched, keeping
  only those still owned, held, or awaited.

## 1.2.17 (2026-07-14)

A docs-and-examples release: no functional changes -- the package, the CLI,
and every shipped binary behave exactly as in 1.2.16.

- **Each example owns its compose file.** The eight `docker-compose-*.yml`
  files that lived in the repo root now sit in the example they belong to, as
  `example/<name>/docker-compose.yml`, next to that example's config and
  README.  Commands change accordingly -- `docker compose -f
  example/cluster/docker-compose.yml up` instead of `docker compose -f
  docker-compose-cluster.yml up` -- and the READMEs, wiki, and in-file comments
  are updated to match.  The root `docker-compose.yml` is untouched: `docker
  compose up` still boots the `demo` quickstart from a fresh clone.

- **The MCP example joins the gallery.** `example/mcp` -- an agent driving the
  scheduler over `POST /mcp` -- was missing from the README's example table.

## 1.2.16 (2026-07-14)

The dashboard's public-face release.  The wallboard is redesigned around what
a wall viewer actually glances for, the header wordmark becomes a live
control system, and the project gains a feature-comparison chart plus a
zero-install live demo of the dashboard.  Every product change is contained
to the dashboard page (`cronstable/web/index.html`); the daemon, scheduler,
CLI, configuration, and APIs are untouched.

- **Wallboard tiles lead with the glanceable fact.** Instead of showing every
  job the same next-fire countdown, each tile now leads with the datum its
  state makes urgent: a failing tile shows **when it failed and its exit
  code**, with the age counting up live between polls; a running tile shows
  **elapsed time**, turning amber once the run exceeds twice its longest
  recent duration (with 60 s of slack for short jobs); healthy tiles keep the
  countdown.  Elapsed times are an honest observed-since lower bound (stamped
  when this browser first saw the run -- the `/jobs` payload has no start
  field), never an invented start time.  The status hue now fills the whole
  tile rather than just a glyph and a 1 px border, so state reads at TV
  distance, and the footer tally represents every health bucket -- pending,
  unknown, and cancelled jobs are counted instead of silently dropped.

- **A verdict headline at TV scale.** The dashboard's correlation verdict
  (single failing job + exit code, correlated fleet event, or cluster alert)
  used to vanish on the wallboard along with the header that carries it.  It
  now renders as a full-width headline strip above the grid, distilling scope
  and likely cause into one sentence instead of "count the red tiles".  The
  strip is rewritten only on a real change, so its screen-reader status
  region announces each verdict once, not once per poll, and its age ticks
  live between polls (the main verdict bar's age now ticks too).

- **The grid fits itself to the glass.** A TV has no one to scroll it, so a
  new fit governor re-decides the layout on every paint, resize, and zoom
  change: a handful of jobs on a big screen grows its tiles and type
  proportionally to use the glass; a crowded fleet first scales full tiles
  down -- name, glance line, and run-history sparkline all kept -- before
  conceding anything; only past the readability floor does it step down to
  compact tiles, and even those keep the sparkline whenever their stretched
  rows leave it room; and if even compact overflows, the healthiest tail is
  cut behind an explicit footer chip computed from what was actually cut
  (`+22 offscreen . none failing`, turning red with exact counts if failing
  or unknown tiles ever overflow a whole screen).  The board never silently
  clips a failure behind a scrollbar nobody can reach.

- **Wallboard correctness fixes.** The `unknown` state was missing from the
  worst-first sort order, which left the entire tile ordering unspecified
  whenever an interrupted job was on the board -- fixed.  Grid rebuilds are
  now skipped when the structure is unchanged, so tile animations no longer
  restart on every poll and the exit button keeps keyboard focus.  The
  escalation INCIDENT stamp moved from an absolutely-positioned overlay --
  which could cover the worst (first) tile or hide beneath the NO SIGNAL
  banner -- to an in-flow strip that can do neither, and leaving the
  wallboard now tears escalation state down symmetrically, so re-entering
  after a recovery no longer flashes a stale stamp and vignette over a
  healthy grid.  Navigating away from `#tv` by URL (back button, address-bar
  edit, kiosk script) actually exits the wallboard and preserves the target
  deep link, and a DAG drawer left open can no longer desync the `#tv` hash.
  Keyboard shortcuts ignore modifier chords -- Ctrl+A is select-all again,
  not a silent alarm acknowledgement.

- **The l balances itself now.** The block glyph that used to spin beside the
  wordmark is retired: the `l` in the header's "cronstable" is a **live
  cart-and-double-pendulum simulation** -- the full nonlinear dynamics
  integrated at 240 Hz (RK4) and balanced by an LQR controller whose gains
  are computed in your browser at page load from a numerical linearization.
  Not a canned animation: while the daemon is live the letter stands upright,
  riding out little gusts; sweep your cursor through the header to brush it
  aside, right-click to knock it clean over.  Lose the daemon and its motor
  cuts -- the letter collapses out of the word and swings.  When the signal
  returns, an energy-shaping swing-up threaded by a receding-horizon
  cross-entropy planner carries it back into the balance controller's basin,
  and every catch is verified by a two-second closed-loop rollout before it
  is committed; a hard recovery gets running room (the right end of the track
  swings open toward mid-page, then eases home once the letter stands).
  Reduced motion parks a still pose that stays honest about daemon state --
  upright when live, hanging when not; without JavaScript the span prints a
  plain roman l; the SVG is absolutely positioned, so none of this moves the
  layout.  Tuned and Monte-Carlo-tested headlessly: recovery median ~15 s,
  ~100% by 90 s, zero unverified catches in a 10-minute soak.

- **How cronstable compares.** A new `docs/comparison.md` scores 24
  capabilities -- AI and agent control, scheduling core, orchestration,
  distribution and fault tolerance, observability, platform -- against
  yacron, supercronic, Ofelia, dkron, Cronicle, Kubernetes CronJob, and
  Apache Airflow.  Every competitor cell was checked against that project's
  official docs and adversarially re-verified; the MCP server remains the row
  nothing else in the field ships natively, Airflow included.
  `docs/comparison.html` is the same chart as a standalone styled page ("As
  simple as cron, as capable as Airflow, in one daemon") with an MCP
  spotlight and a path into the live demo.

- **A live demo with nothing to install.** `docs/demo/index.html` is the real
  dashboard page with a synthetic backend injected ahead of it: it patches
  `window.fetch`, so the untouched SPA runs against a deterministic nine-node
  "meridian" fleet derived from the wall clock -- countdowns tick,
  long-runners stay running, a staged incident flares and self-clears, and
  every view works (jobs, drawers, DAGs, cluster, fleet, wallboard, state,
  boot self-test).  No network request ever leaves the page, and it serves
  from GitHub Pages or any static host.

- **Assets, docs, and capture tooling.** The README wears the new mark:
  `logo-balance.gif` replaces `logo-spin.gif`, recorded by stepping the real
  simulation deterministically at 50 fps, so the loop plays the product story
  with the real controller -- theme glitches physically knock the pendulum,
  the big one cuts the signal, and the word heals through a verified catch.
  The social card lifts the logo engine straight out of the dashboard page so
  it can never drift from the shipped mark, the still-capture scripts park
  the pendulum at exact upright so screenshots stay pixel-identical across
  themes, and a new `docs/logo-lab.html` preserves the standalone harness the
  mark was tuned in.  The wiki's wallboard section is rewritten for the new
  tiles, the failure glyph across the dashboard and docs swaps the heavy
  ballot cross for a symmetric one that sits better next to the check mark,
  and the full screenshot set is regenerated.

## 1.2.15 (2026-07-14)

A maintenance release: no functional changes to cronstable itself -- the
package, the CLI, and every shipped binary behave exactly as in 1.2.14.  It
consolidates the project's separate CI workflows into one gated pipeline,
hardens the release automation and updates the contributor
docs to match.

- **One CI/CD pipeline.** The former `build.yml`, `docker.yml`, and `tox.yml`
  are folded into a single `release.yml` that builds and tests the whole product
  on every push and pull request -- the tox lint/mypy/pytest matrix, the wheel +
  sdist, every self-contained binary (Linux glibc and musl across the full arch
  set, macOS arm64/amd64, Windows amd64/arm64), and all eight Docker images --
  and gates a release on all of it.  Nothing publishes on an ordinary commit; a
  release still ships the PyPI upload, the GitHub Release with every binary and a
  single `SHA256SUMS`, the container images, and the Homebrew tap update, but
  only after the entire build + test matrix is green.

- **Reliable release publishing.** The consolidated pipeline attaches every
  release asset in one shot as the GitHub Release is created (no separate attach
  step that could fail against an already-published, immutable release), and the
  Homebrew tap update is no longer best-effort -- if the tap cannot be updated
  (for example, a missing token) the release now fails loudly instead of
  finishing green with a stale formula.

- **Hardened release trigger.** A `1.3.0` was published in error before this
  release: the trigger substring-matched whole commit messages, so a commit
  *body* that merely discussed the bare `[release]` marker out-bumped the
  intended `[release:patch]`. `1.3.0` is withdrawn (yanked on PyPI, its GitHub
  release and container tags removed) and contains exactly what ships here as
  `1.2.15`. The trigger now scans only commit subject lines, only honors a
  marker at the very start of the subject, and when several commits carry one,
  the latest commit's marker wins.

- **Contributor docs.** `CONTRIBUTING.md` and the "Contributing and Releasing"
  wiki page are rewritten for the single-pipeline flow.

## 1.2.13 (2026-07-08)

cronstable becomes drivable by an AI agent.  A new, opt-in **MCP server**
exposes the scheduler over the [Model Context
Protocol](https://modelcontextprotocol.io), so Claude, Cursor, VS Code
Copilot, or any MCP client can **observe** every job, DAG, the cluster/fleet,
metrics, and the durable state store the way an operator reads the dashboard
-- and, when you opt in, **act** (run or cancel a job, trigger / backfill /
approve a DAG).  It is read-only by default, served two ways from one
implementation -- a `POST /mcp` endpoint on the existing web listeners and a
`cronstable mcp` stdio bridge for desktop clients -- and, like the rest of
cronstable, hand-rolled in pure Python with **no new dependencies**.  It stays
off unless an `mcp:` section sets `enabled: true`, so a plain install pays
nothing and behavior is unchanged without it.

- **The `mcp:` section and its two transports.** Configuration lives under a
  new optional top-level `mcp:` block that rides the `web:` listeners -- a
  `web` section is required, because there is nowhere else to serve it.
  `enabled: true` turns on a **stateless Streamable-HTTP** JSON-RPC 2.0
  endpoint at `POST /mcp`, pinned to MCP revision `2025-11-25` (no
  `Mcp-Session-Id`; `GET /mcp` is `405`), and exposes the `cronstable mcp`
  **stdio bridge** that desktop clients launch as a subprocess.  Both paths
  run the same server code.

- **Tools, grouped into opt-in toolsets.** The default `observe` toolset is
  read-only -- status, jobs, per-job runs / trends / resources, cluster,
  fleet, node load, a metrics query, version, and live log tails (twelve
  tools).  `dags` adds DAG, run, and XCom reads plus task-log tails; `state`
  adds a redacted durable-state inspector; `act` adds mutating job control
  (`cron_run_job`, `cron_cancel_job`), and `dags` gains DAG control
  (`cron_trigger_dag`, `cron_backfill_dag`, `cron_decide_gate`) once writes are
  enabled -- 23 tools with every toolset on and `readOnly: false`.  Mutating
  tools require an explicit `confirm: true`, carry honest `destructiveHint`
  annotations, re-check the same authorization as the REST route, and
  `cron_backfill_dag` previews as a dry run unless it is called with both
  `dry_run: false` **and** `confirm: true`.

- **Resources and prompts, both read-only and on by default.** Resources are
  URI-addressable read-only snapshots a client can attach as context --
  `cronstable://status`, `cronstable://cluster`, `cronstable://fleet`,
  `cronstable://version`, and templates for jobs, runs, DAGs, and state
  namespaces -- and every critical read is *also* a tool, because client
  support for resources is uneven.  Prompts are canned triage playbooks that
  chain the read tools: `triage_job_failure`, `why_did_dag_run_fail`,
  `blast_radius`, `fleet_health_summary`, and `backfill_plan`.  Both are scoped
  by the enabled toolsets (a DAG resource appears only with the `dags` toolset)
  and can be turned off (`resources: false`, `prompts: false`) for a
  tools-only client.

- **Safe by default.** `readOnly: true` is the default and strips every
  mutating tool regardless of toolset, so an agent gets look-but-don't-touch
  until you opt in.  `/mcp` inherits `web.authToken` exactly like the data
  routes and is never in the public set; enable it with no token on a routable
  (non-loopback, non-socket) listener and cronstable **fails closed at config
  load** (without a token the web app installs no auth middleware at all, so
  `/mcp` would be wide open) -- restrict `web.listen` to loopback/sockets, set
  a token, or set `mcp.allowUnauthenticated: true` when a proxy terminates
  auth.  A present, non-allow-listed `Origin` is refused `403` (a DNS-rebinding
  defense; browser clients go on `mcp.allowedOrigins`), an oversized body is
  refused `413` (`maxBodyBytes`, 1 MiB default), and any list tool's `limit` is
  capped at `maxRows` (200) with an opaque cursor for the remainder.
  `cron_inspect_state` mirrors the dashboard's metadata-only stance: KV values
  collapse to a size/type summary and secret *names* appear without their
  values.

- **One source of truth for REST and MCP.** The web layer's read handlers are
  refactored so each endpoint's data is produced by a reusable `*_payload`
  method -- `status_payload`, `jobs_payload`, `cluster_payload`,
  `fleet_payload`, `node_payload`, the per-job runs / resources / trends
  projections, `dags_payload`, the `state_*_payload` family, and new
  poll/cursor log-tail projections -- and both the REST routes and the MCP
  tools call those same methods, and the same `start_job_by_name` /
  `cancel_job_by_name` action paths, so `GET /jobs` and `cron_list_jobs` can
  never drift apart.  The web app now also rebuilds when only the `mcp` config
  changes, so flipping `readOnly` or adding a toolset takes effect on the next
  reload.

- **The `cronstable mcp` stdio bridge.** A featherweight stdlib client --
  imported lazily so it never pulls the daemon graph into CLI start-up --
  reads newline-delimited JSON-RPC on stdin and forwards each frame to a
  running daemon's `/mcp`, writing replies to stdout and logs to stderr.
  `--url`, `--token` / `--token-env` (defaulting to the `CRONSTABLE_WEB_TOKEN`
  env var), and a `--check` handshake that runs `initialize` + `tools/list`,
  prints the negotiated protocol and tool count, and exits.  It needs a
  reachable running daemon -- the right model for an ops tool.

- **Docs, an example, and a rebuilt README.** New wiki pages (MCP and
  MCP-Server-Design), an `mcp` row and full option table on
  Configuration-Reference, and a `POST /mcp` section on HTTP-API.
  `example/mcp` (with `docker-compose-mcp.yml`) boots a single node with the
  server on and every toolset enabled -- a steady `heartbeat`, an intentionally
  failing `flaky-export`, a long `slow-report`, and an on-demand
  `on-demand-sync` -- and walks through wiring Claude Code / Desktop, Cursor,
  and VS Code to it.  The README now leads with an animated dashboard reel
  (every frame a real running fleet, WebP with a GIF fallback) and a
  ten-theme / two-font showcase, adds a written tour of the dashboard's
  accessibility options (interface font, UI scale, color-vision-safe palettes,
  reduced motion), lists the MCP server among the features, moves the yacron
  fork attribution to the foot of the page, and -- at last -- says how to
  pronounce the name: *kraahn-stuh-bl, like constable*.

- Internal: the MCP server ships with a dedicated `tests/test_mcp.py` suite --
  the `initialize`/capability handshake, toolset and `readOnly` gating, the
  `confirm` and dry-run write guards, `maxRows` clamping and pagination, the
  fail-closed no-token check and the Origin / body-size / batching HTTP
  defenses, resource and prompt scoping, and the featherweight-bridge import
  cost -- and the release workflow's finalize job, which has no
  `actions/checkout` (so `gh release download/upload` could not infer the
  repository and died with "not a git repository"), now sets `GH_REPO`
  explicitly.

## 1.2.12 (2026-07-08)

The package finishes becoming **cronstable**.  Everything that was still
named `yacron2` -- the import package, the `python -m` entry point, the
console-script command, and the PyPI distribution -- is now `cronstable`, so
the name is consistent all the way from `pip install` through `import` to the
CLI.  The fork has shipped as cronstable in its repo and docs for a while;
this release moves the code's own identifiers to match, so nothing user-facing
still answers to the old name.

- **The `yacron2` package is renamed to `cronstable`.** The source tree moves
  from `yacron2/` to `cronstable/` and every intra-package import follows, so
  `import yacron2...` becomes `import cronstable...` and `python -m yacron2`
  becomes `python -m cronstable`.  The web assets, backends, and cluster
  modules move with it; no module contents change, only their home.

- **The CLI command and PyPI distribution are renamed.** The console script the
  wheel installs is now `cronstable` (it was `yacron2`), and the project
  publishes to PyPI as `cronstable` -- `pip install cronstable`.  The repo,
  Docker image, and container registry are `ptweezy/cronstable`.  Update any
  scripts, service/unit files, or `pip`/import references that still say
  `yacron2`; there is no compatibility shim, so the old names stop resolving.

- **Release-pipeline hardening.** The release workflow now pushes the version
  tag with a scoped `RELEASE_TOKEN` rather than the default `GITHUB_TOKEN` --
  GitHub refuses to let the Actions app push a tag whose commit touches
  `.github/workflows/` without the `workflows` scope it cannot be granted -- and
  the PyPI publish runs with `skip-existing`, so a release interrupted after the
  upload (before the tag and GitHub Release) can be retried without burning the
  version.

## 1.2.10 (2026-07-07)

cronstable now parses cron expressions itself.  This release retires the
third-party `crontab` (parse-crontab) library in favor of a small,
stdlib-only engine that lives in the tree -- so the scheduler owns the one
piece of syntax every job depends on, the dialect is documented and tested
where it is implemented, and the install carries one dependency fewer.
Compatibility is not aspirational: it is pinned by golden vectors recorded
from the old library across 180+ expressions and fixed instants (DST
transitions, leap days, month/year boundaries, the year cap, ambiguous
fall-back folds).  Nothing changes for existing configs -- the dialect, the
timezone model, and the strictly-future fire semantics are all preserved
vector-by-vector.

- **`cronstable/cronexpr.py`: the built-in cron engine.** A new `CronTab` class
  parses the crontab dialect cronstable has always accepted (5/6/7 fields,
  ranges, steps including bare-start `5/15`, lists, case-insensitive
  `jan`/`mon` names, `0`-`7` weekdays with `6-0` wrap, `L`-last-day and
  `L5`-last-Friday forms, `@`-nicknames) and answers the scheduler's two
  questions: `next()` (strictly future, DST-correct across UTC-offset
  changes, capped at the 2099 horizon so dead schedules drop from the index)
  and `test()`.  A stdlib-only leaf module -- `calendar` and `datetime`, no
  third-party imports.

- **The `crontab` dependency is dropped.** Removed from `pyproject.toml` and
  every import site (`config.py`, `cron.py`, `crontabs.py`, `dagrun.py`,
  `prometheus.py`); classic crontab-file loading and YAML `schedule` strings
  now share the same in-house engine, so both formats still accept identical
  expressions.

- **Golden-vector compatibility harness.** `tests/gen_cron_golden.py`
  records `next()`/`test()` answers from the original parse-crontab library
  into `tests/data/cron_golden.json`; `tests/test_cronexpr.py` replays them
  against the new engine so any behavioral drift fails the suite.  This is
  the proof that "behavior-compatible" is a fact, not a hope.

- **`mergedicts` reimplemented.** The config defaults-merge helper is
  rewritten with the identical semantics -- dicts merge recursively, an empty
  YAML section (`None`) never wipes a populated default, `environment` and
  `secrets` lists merge by key/name, sentry `fingerprint` replaces rather
  than appends, and all other lists concatenate -- and now returns a `dict`
  directly, retiring the `dict(mergedicts(...))` wrappers at every call site.

- **Dashboard accessibility pass.** The web UI gains an **interface font**
  toggle (the terminal monospace, or a proportional sans "reader mode" for
  easier reading, with logs and cron strings kept monospace either way),
  app-level **color-vision** palettes (deutan / tritan status-color remaps,
  status glyphs always distinct too), whole-UI **zoom**, and a
  **reduce-motion** switch, each reachable from Settings and the command
  palette and persisted across sessions.

- **Docs.** The "Schedules and Timezones" wiki page now documents the full
  dialect the engine owns -- the day-of-month-AND-day-of-week rule (Friday
  the 13th, deliberately kept over Vixie's OR), the `L` forms, the
  1970-2099 year horizon -- and Installation, Migration-from-yacron,
  Classic-Crontabs, Architecture-and-Internals, and the README are updated to
  point at the built-in engine instead of the removed library.

## 1.2.9 (2026-07-07)

Resource monitoring grows a time axis. 1.2.8 answered "what did that run
use?" with two numbers per run; this release records **how the run used it**
-- a per-run CPU/memory chart series with a user-tunable sampling cadence --
and puts proper charts in the dashboard: a live view of the running
instance, the recorded profile of any recent run, per-run trend strips, and
a whole-node history chart behind the header meter. Everything rides the
existing HTTP+JSON surface and the durable run ledger; nothing changes for
existing configs (`monitorResources: true` still means what it meant, with
the same 1s cadence).

- **`monitorResources` map form.** Alongside the bool, the option now takes
  a map: `enabled` (default true -- writing the map at all opts in),
  `interval` (seconds between process-tree samples, default `1.0`, floor
  `0.1`), and `history` (chart points kept per run, default `240`, `0` for
  summary-only, ceiling `2000`). Validated at load time with the other
  numeric ranges, merged normally under `defaults:`, and accepted by DAG
  tasks. Not fingerprinted, like the bool before it.

- **Per-run chart series.** Each monitored run now records a
  `[t, cpu%, rss]` point per sample, downsampled in place once it exceeds
  the `history` cap: adjacent buckets merge with *mean* CPU but *peak* RSS,
  so the memory spikes people monitor for survive downsampling, and a run
  of any length stays a few KB with uniform bucket widths. The series is
  embedded in the durable run record's `resources.series` -- charts survive
  restarts and are bounded by the existing `state.maxRunsPerJob` pruning --
  and is deliberately **excluded** from the polled `/jobs` and
  `/jobs/{name}/runs` payloads, which keep their summary-only shape.

- **`GET /jobs/{name}/resources`.** A lazy, chart-grade endpoint: the
  run-so-far series of every currently-running monitored instance (plus its
  live instantaneous readings) and the recorded series of recent finished
  monitored runs, capped by a `runs` query parameter. `monitored: false`
  with empty lists distinguishes "never opted in" from "no data yet".

- **`GET /node/history` + `web.nodeHistory`.** A background sampler records
  the node's CPU/memory (the same cgroup-aware percentages `GET /node`
  reports) into an in-memory ring -- every 5s, keeping the last hour, by
  default. It follows the web app's lifecycle, is on whenever the web API
  is on, and is tuned or disabled via `web.nodeHistory`
  (`interval`/`points`, or `false`). A gap wider than the cadence in the
  returned points means the daemon was down, not idle.

- **Dashboard: the Resources tab and the node card.** The job drawer gains
  a **Resources** tab: CPU and memory drawn as separate small-multiple
  charts (one honest 0-based axis each, never dual-axis) with a synced
  crosshair and tooltip, chips to flip between the live instance and recent
  runs, a refresh-cadence selector for the live view (1s-10s, persisted),
  and clickable per-run CPU-time / peak-memory trend strips. Clicking the
  header node meter opens a **node resources** card charting the retained
  node history. Chart inks are the theme-aware blue/amber pair
  (colorblind-safe and contrast-checked against every theme surface, light
  and dark), gaps in sampling break the line rather than lying across it,
  and unmonitored jobs get a pointer at the config instead of an empty
  chart.

- **Examples.** The grand tour (`_defaults.yaml` + `platform.yaml`) and the
  large-cluster demo now use the map forms -- a 0.5s sampling cadence with
  the default 240-point series, and a 2s x 1800-point node history ring --
  so their resource-heavy jobs light the new charts up out of the box.

## 1.2.8 (2026-07-07)

This release answers "what is this actually *using*?" Opt-in per-job
**resource monitoring** records every run's CPU time and peak memory and
carries the numbers everywhere a run already reports -- the dashboard, the
HTTP API, Prometheus, statsd, and failure reports -- while a new `GET /node`
endpoint and a `cluster.observability` block put live whole-node load beside
the jobs, on every node in the fleet. One footprint note: **psutil joins the
core dependencies**, the fork's first addition to the core install (it ships
wheels for the mainstream targets and builds from source elsewhere).
Behavior is unchanged without the new config: `monitorResources` is off by
default and the observability overlay is opt-in.

- **Per-job resource monitoring (`monitorResources: true`).** A
  psutil-backed sampler polls the run's whole process tree and records its
  total CPU time (user and system) and its sampled peak resident memory.
  Accounting is best-effort by design: a process that exits mid-sample, a
  platform that denies the read, or psutil failing outright simply yields
  whatever was captured so far -- monitoring never crashes a job, never
  delays it, and never changes its success/failure verdict. Peak RSS is a
  sampled high-water mark and per-member CPU is banked as the tree shrinks,
  so the long, heavy runs that matter are measured well; only a child that
  spawns *and* exits within a single sampling gap escapes entirely.

- **The numbers surface everywhere a run does.** The dashboard overview
  shows live CPU/memory chips on a running job, and the history tab adds
  per-run CPU and peak-memory columns and stats. The HTTP API carries
  `resources` on each run in the history, live `running_resources` on a
  running job, and windowed CPU/RSS aggregates in the job stats. Prometheus
  grows `cronstable_job_cpu_seconds_total{job_name, mode}` (user/system),
  `cronstable_job_peak_rss_bytes`, and last-run CPU/RSS gauges -- emitted only
  once a job has a monitored run, and persisted across restarts by the
  durable metrics snapshot. A monitored run's statsd stop datagram gains a
  `cpu` timer and a `max_rss` gauge (an unmonitored job's datagram is
  unchanged), and failure reports get `cpu_seconds` / `max_rss_bytes` (and
  friends) plus `CRONSTABLE_CPU_SECONDS` / `CRONSTABLE_MAX_RSS_BYTES` template
  variables.

- **`GET /node`: the node's own live load.** A new endpoint samples the
  serving host's CPU and memory fresh per request -- whole-host utilisation
  plus the daemon's own footprint -- and drives a node meter in the
  dashboard header. It is container-aware: under a cgroup v2 limit
  (Docker/Kubernetes limits, systemd slices) the numbers describe the
  daemon's *slice* -- the effective memory limit with reclaimable page cache
  excluded (the same accounting `docker stats` shows) and utilisation of the
  CPU quota -- with memory and CPU switching over independently. Unlimited
  cgroups, cgroup v1 hosts, and non-Linux platforms report whole-host
  numbers, and the response shape never changes.

- **`cluster.observability`: gossip as a secondary data plane.** Opt in and
  every node shares its whole-node CPU/memory across the cluster. Under
  `backend: gossip` the reading rides the election mesh as a small
  `X-Cronstable-Node-Stats` response header on full and `304` responses alike,
  so a sharing cluster's steady-state round still costs headers only. The
  lease backends (`kubernetes`/`etcd`/`filesystem`), which have no
  node-to-node channel of their own, can stand up a *second,
  election-inert* gossip mesh purely for observability data -- which also
  brings the fleet view to lease-backed clusters. The dashboard's cluster
  panel gains per-peer load meters and the fleet view puts each node's live
  load in its column header. Like the run summaries, node stats are
  best-effort display data: a malformed peer payload degrades to "no data",
  never poisoning the view or any decision.

- **Dashboard themes.** A new `carolina-light` theme joins the palette, and
  `carolina` replaces `amber` as the default.

- **Docs and examples.** The README is rebuilt around a sixty-second quick
  start, four tutorials (alerting and retries, durable restarts, a first
  DAG, two-replica leader election), and a screenshot tour of the
  dashboard; the screenshots themselves are now reproducible via a scripted
  pipeline under `docs/screenshots/` that captures a live grand-tour fleet.
  The grand tour gains resource-monitored CPU- and memory-heavy demo jobs
  and the observability overlay, and the new features are documented on the
  wiki's Configuration-Reference, HTTP-API, Clustering, Metrics, and
  Reporting pages.

## 1.2.7 (2026-07-06)

This release makes cronstable **stateful**. An opt-in durable state store lets
the scheduler remember across restarts -- retries that survive a daemon
restart, `@reboot` that really means once per boot, Prometheus counters that
do not reset -- and turns a shared directory into fleet-wide coordination:
cluster-scoped concurrency, cross-node retry takeover, and leader election
with nothing but a mount both nodes can reach. On top of the store sit a
state API handed to every job (key-value, cursors, fleet locks, idempotency
claims, artifacts, run-scoped secrets) and durable **DAG orchestration**
(dependencies, XCom, fan-out, sensors, approval gates, backfills) with
crash-resume. All of it is opt-in: without a `state:` block (and a `dags:`
block for pipelines) nothing changes -- no new behavior, no new files on
disk, and the zero-new-dependency, architecture-portable core install is
untouched.

- **A durable state store behind a single `state:` block.** `state.path`
  names a directory -- a local disk or a shared NFS/EFS-style mount -- and
  the daemon keeps everything under `<path>/<deploymentId>`: append-only
  JSON record streams, mutable documents, content-addressed blobs, and
  `flock`-guarded TTL leases with monotonic fence counters. The write
  discipline is crash-safe on POSIX and Windows alike (atomic
  temp-plus-rename with directory fsyncs; a record that cannot be parsed is
  quarantined, never trusted and never fatal), files are owner-only
  (`0o700`/`0o600` -- archived job output is exactly where secrets live),
  and archived output additionally passes through a conservative
  best-effort secret redactor before it is written. A store outage degrades
  the stateful features, never scheduling: durable writes are
  fire-and-forget, reads on scheduling paths are bounded and fall back,
  store calls run on abandonable worker threads so a hung hard mount cannot
  wedge the daemon or its shutdown, and `state.maxOpsPerSecond` throttles
  everything except lease renewals, which must never queue behind bulk
  work. The full model is documented on the wiki's Durable-State page.

- **Restart-surviving scheduling.** With a store configured, a pending
  retry re-arms after a daemon restart instead of vanishing; `@reboot`
  distinguishes a real boot from a mere restart (and, under election, runs
  once per fleet); Prometheus counters persist across restarts; the run
  ledger, optionally archived output (`archiveOutput`), and catch-up
  checkpoints are durable; and in-flight run records let a restarted daemon
  settle the runs that died with it, so failure handlers and retries fire
  for work a crash orphaned.

- **Garbage collection that can prove absence.** Every node periodically
  writes a manifest of the jobs, scopes, and dags it carries; GC deletes a
  stream only when no recent manifest references it *and* its newest record
  is older than `state.gcGraceSeconds` (default seven days), and it defers
  wholesale until the retained manifest history spans a full grace window
  -- "nobody has manifested yet" never reads as "nobody wants this".
  Artifact streams and payload blobs age out with their scope, run
  documents of removed dags are collected by the daemon that owned them,
  and of the lease files only the per-run DAG advance class is ever
  reclaimed: every other lease carries fences that persist in durable
  records, so it is never deleted at any age. A node that is merely down
  loses nothing.

- **Fleet HA through a shared directory.** A new `cluster.backend:
  filesystem` runs leader election over the same flock-and-lease machinery
  -- no gossip ports, no Kubernetes, no etcd -- and composes with
  everything clustering shipped in 1.2.1. `concurrencyScope: cluster` makes
  `concurrencyPolicy: Forbid`/`Replace` hold fleet-wide through per-job
  slot leases (a `Replace` fired anywhere cancels the run wherever it
  lives; a crashed holder's slot frees by TTL), a pending retry left by a
  dead node can be claimed and resumed by a survivor -- serialized on a
  claim lease and re-checked under it; the contract is at-least-once,
  honestly -- and `@reboot` under election survives leader failover in the
  safe direction: a takeover can delay a one-shot, never double-run it.

- **Every job gets a state API.** With `state.jobApi` (on by default once a
  store is configured) the daemon serves a loopback-only HTTP endpoint and
  injects its address and a per-run bearer token into each job's
  environment; the `cronstable` binary doubles as the client. `cronstable state
  get/set/delete/keys` is durable KV; `cronstable cursor` keeps resumable
  positions; `cronstable lock` gives fleet-wide mutexes and semaphores backed
  by the same TTL leases the cluster uses, with fencing tokens and a
  `lock run --` wrapper; `cronstable idempotent` makes run-once guards honest
  (exit `0` fresh, `5` duplicate, `1` transport or store error); `cronstable
  artifact` stores content-addressed payloads under configurable size caps.
  A job's `secrets:` block stages secrets over the endpoint for exactly one
  run -- resolved fresh, served only to that run, never in the environment
  and never in the durable store -- read back with `cronstable secret get`.
  Scopes default to the job's own name; `stateAllowedScopes` opens shared
  ones.

- **DAG orchestration.** A new `dags:` section defines multi-step pipelines
  on the job grammar: tasks with `dependsOn` and per-task retries, XCom
  hand-off between tasks (`cronstable xcom push/pull`), mapped fan-out over a
  pushed list (capped, launched in bounded batches), sensors that poke on
  an interval, and approval gates a human resolves from the dashboard or
  API. Dags run on cron schedules (the job schedule grammar, minus
  `@reboot`), manual triggers, and date-range backfills. A per-run advance
  lease makes exactly one node drive each run; when a driver dies, the
  lease lapses and a peer adopts the run mid-flight, reconciling exactly
  what was and was not still running. Run history is retained per-dag and
  collected under the same grace rules. See the wiki's
  Orchestration-and-DAGs page.

- **Dashboard and HTTP API.** The dashboard gains DAG cards with a run
  drawer and task graph (trigger, backfill, and approve/reject inline),
  cluster/HA chips, per-job durable run history, and a metadata-only state
  inspector -- streams, documents, leases, and blob inventory by name and
  size, never values. The HTTP API adds the matching `/dags/...` routes
  (runs, XCom, live task logs) and `/state` inventory routes, and the
  Prometheus endpoint grows state-store and DAG metric families. All routes
  are documented on the wiki's HTTP-API page.

- **Store administration.** `cronstable state backup` writes an owner-only
  `.tar.gz` of the whole store, safe against a live daemon; `state restore`
  merges it back atomically (fence-aware, refuses a non-empty store without
  `--force`, and is not safe while a daemon uses the store); `state
  migrate` copies a store across paths or mounts without a reader ever
  seeing a torn record; `state gc [--dry-run]` runs or previews a
  collection pass; `state check` verifies the store is usable and prints an
  inventory; `state migrate-schema` rewrites records of older known
  schemes.

- **Packaging and examples.** orjson joins uvloop in the `speedups` extra,
  accelerating the durable-state and cluster-gossip JSON paths through
  `cronstable._json`, whose stdlib fallback is behavior-identical -- the core
  install stays zero-new-dependency and architecture-portable, and the
  prebuilt binaries bundle orjson wherever a real wheel or verified source
  build exists, with a verify-or-strip step mirroring uvloop's. New
  examples: `example/job-state` (the CLI primitives), `example/dag` and
  `example/dag-cluster` (pipelines, single-node and fleet), and
  `example/grand-tour` (a docker-compose fleet exercising the whole
  feature set end to end).

## 1.2.6 (2026-07-03)

A toolchain and packaging release. There are **no behavior, API, or
configuration changes** and **no change to the core dependency footprint**: the
published wheel/sdist and the release binaries are built from the same sources
as before and install exactly the same runtime dependencies. The work adopts
[uv](https://docs.astral.sh/uv/) across the paths where it pays off -- CI, the
build/release pipeline, and the local dev loop -- refreshes the container base
images, and pins the CI action versions.

- **uv on the runner-native CI, build, and dev paths.** The dist build
  (`uv build`), the runner-native PyInstaller binaries (macOS, Windows, and the
  all-wheels Linux arches, each installed into a throwaway `uv venv` and frozen
  with `uv run`), the version probe (`uv run --no-project --with
  setuptools-scm`), and `twine check` (`uvx twine`) all run through uv now:
  parallel downloads and a shared global wheel cache make them markedly faster,
  and the results are behavior-identical. `UV_PYTHON_DOWNLOADS=never` keeps uv on
  the exact interpreter `setup-python` pinned rather than fetching a managed one,
  and `UV_HTTP_TIMEOUT` carries the same transient-network hardening the pip
  paths had.

- **The emulated foreign-arch binary legs stay on pip, on purpose.** The
  musl and glibc-extra binary jobs (armv7/armv6, ppc64le, s390x, riscv64, i686)
  build inside `docker run` containers under QEMU, where uv is not a fit: its
  official image is amd64/arm64 only and it has no musl ppc64le/s390x wheels, so
  pip remains the arch-portable choice there and keeps `PIP_RETRIES`/`PIP_TIMEOUT`
  hardening. The uvloop bundling and per-arch `--version` smoke test are
  unchanged on every leg.

- **uv in the local dev loop.** `tox.ini` now declares `requires = tox-uv`, so a
  plain `tox` auto-provisions its environments and installs dependencies with uv
  (much faster, behavior-identical); `tox-uv` is added to the `dev` extra and
  `requirements_dev.txt`. `CONTRIBUTING.md` documents the uv quickstart
  (`uv venv`, `uv pip install -e ".[dev]"`) alongside the unchanged stock
  `venv`+`pip` path, and notes the `tox --runner virtualenv` escape hatch for
  anyone who wants the legacy runner.

- **Refreshed container base images.** The Docker variant matrix moves to
  current bases: `ubuntu` 24.04 -> 26.04 (Python 3.12 -> 3.14), `rhel` UBI9 ->
  UBI10, `fedora` 41 -> 44 (3.13 -> 3.14), `opensuse` Leap 15.6 -> 16.0 (3.11 ->
  3.13), and `distroless` to Python 3.13. The Debian/Alpine images and every
  image tag stay as they were.

- Internal: every CI-consumed action is pinned to an exact version
  (`checkout@v7.0.0`, `setup-python@v6.3.0`, `setup-uv@v8.2.0`, the docker/*
  actions, etc.), and a `dependabot.yml` is added to keep those pins and the
  Python dev dependencies current.

## 1.2.5 (2026-07-03)

A performance and footprint release. There are **no behavior or configuration
changes**: every schedule fires exactly as before, the metrics endpoint renders
byte-for-byte identically, and the core install stays zero-new-dependency. The
work trims CPU on the daemon's hottest repeating paths -- the once-a-minute
config reload, every Prometheus scrape, and each cluster poll / gossip round /
lease renew -- lowers steady-state memory, and adds an optional faster event
loop.

- **Optional uvloop event loop (`speedups` extra).** `pip install
  cronstable[speedups]` swaps asyncio's selector loop for uvloop's faster
  libuv-based one, speeding every I/O path cronstable drives: cluster gossip and
  lease HTTP, the web dashboard, and the Prometheus scrape. It is entirely
  opt-in and best-effort -- `__main__` selects uvloop lazily on POSIX and falls
  back to stock asyncio, behavior unchanged, whenever it is absent or
  unimportable -- so it stays off the core install to keep the baseline
  architecture-portable. Windows always uses its Proactor loop (there is no
  uvloop build there, and the Proactor loop is required for subprocess support
  anyway). The prebuilt POSIX binaries now bundle uvloop wherever it builds: a
  wheel where one exists, an otherwise verified source build, with a start-up
  self-test (`verify_uvloop.py`) that uninstalls a miscompiled build (a real
  risk under QEMU emulation) before freezing so the binary cleanly runs on
  asyncio instead. An arch where uvloop cannot build ships the asyncio binary
  exactly as before.

- **The once-a-minute reload no longer reparses an unchanged config.** The
  scheduler rereads and reparses the config every minute so an on-disk edit is
  picked up promptly, but strictyaml is a slow pure-Python parser and reparsing
  an unchanged file was pure wasted work (in a worker thread, but still real CPU
  plus thread-pool churn). `reload_config` now compares a cheap `os.stat`
  fingerprint -- `(path, mtime_ns, size)` per file, plus the config directory's
  own mtime -- of exactly the files the last parse read (the top-level config,
  every transitively `include`d file, and each job's `env_file`) and skips the
  reparse entirely when nothing has changed, returning the already-loaded
  config. A genuine edit, a vanished file, or a new entry dropped into a config
  directory still reparses on the next pass.

- **Cheaper Prometheus scrapes.** The job-set fingerprint (`job_set_id`, queried
  on every scrape and every cluster poll / gossip round / lease renew) is a pure
  function of the loaded jobs, so it is now computed once per reload and
  memoized rather than re-deriving its per-job deepcopy / JSON / SHA-256 each
  time. The `job_next_run_timestamp` gauge reads the scheduler's authoritative
  next-fire index instead of re-walking every crontab and building two aware
  datetimes per job per scrape (falling back to a direct computation only in the
  brief start-up window before the index is seeded). The histogram `le` label
  strings are precomputed once from the bucket bounds rather than re-rendered for
  every bucket of every job on every scrape.

- **Lower steady-state memory and faster attribute access.** `JobConfig` -- one
  instance per configured job for the life of the process -- now declares
  `__slots__`, trimming its per-instance `__dict__` and speeding the attribute
  reads on the scheduling hot path. Fingerprint redaction is now copy-on-write
  instead of `deepcopy`, so the long immutable report templates (the sentry body,
  the webhook body) are shared by reference rather than duplicated on each
  fingerprint. The PyInstaller binaries are now built with `optimize=2`, which
  strips docstrings and (side-effect-free, internal-invariant) asserts from the
  frozen bytecode -- cronstable's modules are deliberately docstring-dense, so this
  shrinks the binary and lowers resident memory for the life of the daemon.

- **The idle scheduler no longer polls once a second.** The job reaper waited on
  its "any job running?" event with a one-second timeout, waking every second
  even when nothing was running. It now blocks on the event outright -- the wait
  condition can only change when a job launches or shutdown is signalled, both of
  which set the event (shutdown now does so explicitly, so the reaper exits
  promptly) -- so a fully idle daemon does no per-second work. A related fix reads
  the running-jobs map with `.get()` so a concurrency check can no longer leave a
  phantom empty entry that would spin the reaper hot at shutdown.

- Internal: the reload skip cache (change detection, the failed-parse and
  worker-thread paths), the memoized fingerprint, and the scrape reading the
  seeded next-fire index are covered by new tests; the uvloop bundling is gated
  behind a build-time verification step and the per-arch `--version` smoke test.

## 1.2.4 (2026-07-03)

This release re-implements the scheduler core added in 1.2.3 without changing
what it does: every schedule fires exactly when it did before, and there are no
configuration changes. The daemon no longer wakes on a fixed cadence and tests
every job against the clock; it keeps each job's next fire time in an index and
**sleeps until the soonest one is due**, servicing only the jobs whose moment
has arrived.

- **Per-wake cost scales with jobs *due*, not jobs *configured*.** The previous
  loop matched every enabled job against the clock on every tick -- and with a
  second-level job present that tick was once a second, so the whole job set was
  scanned every second. The scheduler now maintains a next-fire index (each
  job's next-fire instant, mirrored in a min-heap), sleeps until the earliest
  entry, and touches only the jobs actually due. An idle wake over a large fleet
  is an O(1) heap peek that runs zero cron matching; a wake with a cohort due
  matches only that cohort. A deployment running thousands of sparsely-scheduled
  jobs pays dramatically less per wake, and adding a second-level job no longer
  imposes a per-second scan of everything else.

- **Robust across wall-clock and NTP steps.** The sleep is realized against the
  event loop's monotonic clock, and firing compares the wall clock against
  fixed, forward-only next-fire instants. A clock step **backward** (an NTP
  correction or a manual set) now defers the pending fire instead of re-running
  a slot that already fired; a large step **forward**, a resume from suspend, or
  an RTC-less boot corrected far ahead resumes at the current slot in O(1)
  instead of enumerating and replaying every occurrence in the skipped span. The
  bounded catch-up for a genuinely overrun pass -- a slow config reload, a burst
  of simultaneous launches -- is retained, still capped at the ten-second
  `CATCHUP_LIMIT`, and now covers minute- and second-level jobs by the same
  path.

- **De-duplication is now structural.** A fired slot cannot fire twice because
  advancing the index moves a job's next fire strictly past the slot it just
  fired; the old per-slot "did this already run?" gate is gone (`_last_run_slot`
  is kept only for status/introspection). All the surrounding guarantees are
  preserved: a job fires exactly once per matching slot, a mid-period restart
  skips the period already under way (the index is seeded strictly-future at
  start-up), `@reboot` jobs run once at boot, a config reload landing on a job's
  own boundary minute does not skip that fire, and housekeeping (config reload,
  cluster and web upkeep, logging) still runs at most once a wall-clock minute.

- Internal: the next-fire index, monotonic sleep, clock-step handling, reload
  reconciliation, and a fleet-scale performance demonstration are covered by a
  new batch of scheduler tests; the wiki's "How the scheduler ticks" section is
  rewritten to describe the index.

## 1.2.3 (2026-07-02)

This release brings **second-level (sub-minute) scheduling**: a job can now
fire at second granularity, either through a new `second` field on the schedule
object or a full seven-field crontab string. The scheduler keeps its historical
once-a-minute cadence -- and its zero overhead -- until some enabled job
actually asks for seconds, at which point it ticks once a second, firing
second-level jobs on time while every minute-level job still fires exactly once
in its minute. The release also starts honoring the schedule object's `year`
key (previously accepted but silently dropped, a behavior change for the few
configs that set it), surfaces a malformed schedule as a named `ConfigError` at
reload instead of an anonymous traceback, teaches the web dashboard to parse,
describe, and preview five-, six-, and seven-field expressions, and ships two
runnable examples (`pulse-monitor` and its clustered sibling `pulse-cluster`)
built around second-level probing. Sub-minute scheduling is entirely opt-in;
see the upgrade notes below for the one behavior change that can affect an
existing deployment.

### Second-level (sub-minute) scheduling

- **New `second` field and seven-field crontab strings.** parse-crontab reads
  extra columns from the *ends* of a crontab line, so the field count selects
  the dialect: a five-field line has an implicit second of `0` and any year, a
  six-field line adds a trailing **year** column, and a seven-field line adds a
  leading **second** column too (`second minute hour dayOfMonth month dayOfWeek
  year`). So the object `second: "*/15"` and the seven-field string
  `"*/15 * * * * * *"` both fire every 15 seconds, while a six-field string pins
  a year and stays minute-granular. The `second` field takes the same syntax as
  any other (`*`, `*/5`, `0,30`, `10-20`); `second: "*"` fires every second.
  Second-level scheduling is a YAML feature: classic crontab files stay
  five-field and minute-granular.

- **Adaptive cadence, zero cost when unused.** The scheduler ticks once a second
  only while some *enabled* job pins a second (`Cron._needs_subminute()`);
  otherwise it keeps the historical once-a-minute cadence, aligned to the top of
  each UTC minute, byte-for-byte as before. A disabled second-level job never
  forces the per-second cadence. The cadence is re-evaluated every tick, so a
  reload that adds or removes a second-level job switches modes on that same
  tick.

- **Exactly once per slot; mixed cadences.** Each pass reads the clock once and
  tests every job against a single scheduling "slot" truncated to that job's own
  resolution -- the whole second for a second-level job, the top of the minute
  otherwise. Launches are de-duplicated per slot (`_last_run_slot`), so a
  minute-level job now tested up to 60 times in its due minute still fires
  exactly once, and a second-level job fires once per matching second even if two
  ticks land in the same second. A leader-gated job is evaluated once per slot
  regardless of which node runs it. Sub-minute and per-minute jobs mix freely in
  one config; `concurrencyPolicy` still governs overlap as before.

- **Catch-up for overrun seconds, bounded.** In sub-minute mode, if a pass runs
  long -- many simultaneous launches, or the once-a-minute config reload -- and
  the clock crosses one or more whole seconds before the next pass, the skipped
  seconds are serviced after the fact, so a second-level job due in the gap still
  fires (once) rather than being silently dropped. The replay is bounded by a
  ten-second `CATCHUP_LIMIT`: a larger gap is treated as a stall, suspend, or
  clock jump and resumed past with a warning, never replayed as a burst of
  backdated launches (matching cron's no-catch-up-after-an-outage behavior).
  Minute-level jobs need no catch-up: their minute-truncated slot already
  absorbs any sub-minute overrun.

- **No spurious run at a mid-period restart.** On startup the de-dup map is
  seeded with the in-progress slot for every scheduled job, so a job whose
  minute (or second) is already under way does not fire immediately on the first
  tick; it first fires at the next matching boundary, exactly as in minute-only
  mode. Without this, merely having any second-level job present would have made
  every minute-level job fire about a second after a mid-minute restart.
  `@reboot` jobs are unaffected and still fire once at startup.

- **Concurrent launches within a slot.** When several jobs are due in the same
  slot, `spawn_jobs` now launches them concurrently instead of one at a time.
  With N jobs sharing a slot the old serial form cost N times a subprocess spawn
  -- the dominant source of same-second overrun -- which now collapses to about
  a single spawn. The single-job case (the norm) still takes a direct await and
  is byte-identical to before, and the de-dup and cluster-gate decisions are
  still made sequentially, so only the per-job "Starting"/"spawned" log lines may
  now interleave.

- **Config reload moved off the event loop.** The once-a-minute reload now runs
  its disk read and full reparse in a worker thread (`reload_config`), so a slow
  parse no longer freezes the event loop -- web API, cluster gossip, job-output
  pumping -- for its whole duration. The parsed job set is still applied on the
  loop thread and *before* jobs are serviced, so the cluster leader-gate is
  always current for the tick. Housekeeping (config reload, cluster and web
  (re)start, logging config) is gated to run at most once per wall-clock minute
  even while the loop ticks per second; in pure minute-tick mode it runs every
  iteration, exactly as before.

### The `year` schedule key is now honored

- **`year` restricts the schedule to specific years.** Earlier releases accepted
  a `year` key on the schedule object but built only a five-field crontab string
  from it, silently dropping `year` so it had no effect -- a job with an
  object-form `year` ran every year. It is now emitted as parse-crontab's
  trailing year column and honored, so `year: "2017"` really does pin the
  schedule to 2017. (String schedules were always passed to parse-crontab
  verbatim, so a six-field string already honored its year; only the object form
  changes.) This is a behavior change -- see the upgrade notes below.

- Honoring `year` changes that job's job-set fingerprint, so during a rolling
  upgrade of a cluster the old and new binaries compute different `job_set_id`s
  for the identical config and will not treat each other as agreed peers until
  every node is upgraded -- the same transient, self-healing drift as any config
  rollout, and leader election stays at-most-once throughout. Jobs that do *not*
  use object-form `year` are unaffected: their fingerprint is byte-for-byte
  identical to before.

### Schedule parsing, errors, and fingerprints

- **A malformed schedule now fails the reload with a named error.**
  parse-crontab's `ValueError` on a bad field (an out-of-range value, the wrong
  field count) is caught and re-raised as `ConfigError("invalid schedule
  '...': ...")`, naming the offending expression, so a bad schedule fails config
  load or reload cleanly with a message the reload loop can log, rather than
  surfacing as an anonymous traceback.

- **One object-to-crontab builder, shared everywhere.** A single
  `schedule_object_to_crontab` helper now renders the object form to a crontab
  line -- five fields normally, six or seven when `year`/`second` are used -- and
  is shared by parsing, the fingerprint, and the dashboard's schedule label, so
  those three can never disagree on the mapping. The object form still collapses
  to the exact five-field line as before when neither `second` nor `year` is set,
  so its fingerprint is unchanged. Whether a schedule counts as second-level is
  derived from the *actual rendered field count* (seven), not mere key presence,
  so a blank `second:` value that renders an empty column does not force the
  whole scheduler onto the per-second cadence.

### Web dashboard

- **Cron parsing, description, and preview understand five-, six-, and
  seven-field expressions.** The client-side cron engine normalizes any of the
  three widths (implicit second `0` and any year for five fields, a trailing year
  for six, a leading second for seven), computes next-fire times at second
  resolution with year restriction (and parse-crontab's 2099 year ceiling), and
  renders wall-clock times with a seconds component where the schedule has one.
  Plain-English descriptions gain "Every second", "Every N seconds", "At
  second(s) ...", and an "in {year}" clause -- and deliberately do *not* lead
  with a per-second cadence phrase when a coarser field is restricted, so a
  schedule like `* 30 * * * * *` is not described as firing every second.

- **Cron sandbox covers the new widths.** The palette's schedule sandbox
  validates 5-, 6-, and 7-field expressions (its error copy and field-breakout
  labels updated to match, labelling the leading second and trailing year
  columns correctly), and its next-fire preview shows seconds.

- **Clicking the wordmark spins the logo.** The "cronstable" wordmark now triggers
  the same mark-spin animation as clicking the mark glyph.

### Examples and documentation

- **`example/pulse-monitor`** -- a small, runnable real-time uptime / SLA monitor
  built entirely on second-level scheduling: it probes a latency-critical service
  every few seconds, heartbeats every ten, and rolls up a summary once a minute
  (which still fires exactly once per minute alongside the per-second probes). It
  watches cronstable's own `/status` endpoint, so `docker compose -f
  docker-compose-pulse.yml up` needs nothing else running.

- **`example/pulse-cluster`** -- the clustered sibling: a three-node,
  mutual-TLS, leader-electing cluster that splits the monitoring work the way a
  real fleet should -- `liveness-probe` runs on every node (independent vantage
  points catch a partition outage), while `latency-slo` and the summary run on
  the leader only. A one-shot service mints throwaway certs, and an optional
  `distribution: spread` fans the leader jobs across nodes by rendezvous hashing.
  `docker compose -f docker-compose-pulse-cluster.yml up`.

- The wiki and README are updated throughout: a new "Second-level schedules"
  reference and field-count table in Schedules and Timezones, the `year` key
  documented as honored (with an upgrade note), a Troubleshooting entry on the
  common "six fields is a year, not seconds" mistake, the Configuration Reference
  `schedule` row, and the Web Dashboard sandbox notes.

- Internal: second-level scheduling ships with a matching batch of tests
  (`test_cron.py`, `test_config.py`, `test_fingerprint.py`) covering the object
  and string spellings, the adaptive cadence and its zero-overhead minute path,
  per-slot de-duplication, bounded catch-up, the mid-period-restart seeding, the
  `year` fingerprint change, and the malformed-schedule error path.

### Upgrade notes

- **Object-form `year` is now honored (breaking).** A schedule object that sets
  `year` previously had no effect and now restricts the job to that year, so a
  past year stops the job firing. This is the only change that can affect an
  existing deployment, and only one that uses object-form `year`; to keep the old
  "runs every year" behavior, remove the `year` key. During a rolling cluster
  upgrade such a job's fingerprint changes, so mixed-version nodes will not agree
  on its `job_set_id` until all are upgraded (transient and self-healing; leader
  election stays at-most-once). All other schedules -- crontab strings, and
  object schedules without `year`/`second` -- behave and fingerprint exactly as
  before.

- **Seven-field crontab strings now fire at second granularity.** A seven-field
  string earlier fired at most once a minute, because the scheduler zeroed the
  seconds column and only woke per minute; such schedules were effectively
  meaningless. They now fire on the seconds they specify. This is unlikely to
  surprise, but audit any seven-field strings already in your configs.

## 1.2.2 (2026-07-02)

- **New webhook reporter: native Slack/Discord/Teams/ntfy notifications.** A
  fourth reporter joins sentry/mail/shell in every `report` block: `webhook`
  sends an HTTP request (POST by default) to a configured URL with a
  jinja2-templated body. The default body is a `{"text": ...}` JSON payload
  carrying the same subject-plus-body text as the default mail/sentry
  templates, JSON-encoded with jinja2's `tojson` filter so quotes, newlines,
  and non-ASCII job output always produce valid JSON -- point `url` at a
  Slack, Mattermost, or Teams incoming webhook and it works with no further
  configuration. `method`, `contentType`, `headers`, `body`, and `timeout`
  cover everything else (Discord's `{"content": ...}` shape, ntfy's
  plain-text body and header-driven priority, or your own endpoint). The URL
  resolves like the sentry DSN (`value` / `fromFile` / `fromEnvVar`) and is
  treated as a secret throughout: it is never logged, and the job-set
  fingerprint redacts the inline URL value and all header values (which
  commonly carry `Authorization` tokens). No new dependency -- outbound
  delivery rides the core aiohttp. Note: because every job's effective
  config gains the new default block, job-set ids change on upgrade;
  replicas must be on the same version to compare ids, as before.

- **Unchanged peers now answer gossip polls with a bodyless `304`.** Every
  `/peer` response carries a strong `ETag` (a content hash of the payload),
  and each polling node echoes the tag of the last full body a peer served
  it back as `If-None-Match`, so a peer whose state has not changed since
  then skips re-sending the full O(members + jobs) JSON: a converged, idle
  cluster's steady-state round costs headers rather than bodies. This is a
  transport optimization, not a protocol change. A `304` is still a fresh,
  mutually-authenticated round trip, and because the tag is content-derived,
  a match proves the peer's payload is exactly the one the poller already
  holds, so the poller replays its cached observation and every gate (mutual
  agreement, conflict detection, the `cluster.driftAfter` debounce) advances
  exactly as if the identical body had been re-sent. The one live field, a
  job's seconds-to-next-fire countdown, is hashed as the absolute next-fire
  time instead, so the tag stays stable between fires and rolls exactly when
  a schedule fires. Mixed fleets degrade safely during a rolling upgrade: an
  older peer ignores `If-None-Match` and keeps serving full bodies, a
  tagless response stops the poller from sending the header at all, an
  unsolicited `304` is recorded as a failed poll, and an over-long or
  non-printable tag is never stored or echoed.

- **Fleet-view countdowns are aged, not frozen.** With `304` rounds
  refreshing a peer's liveness without re-shipping its job summaries, a
  stored snapshot can now legitimately outlive many polling rounds, so
  `GET /fleet` re-derives each peer job's advertised `scheduled_in`
  countdown from the snapshot's age (an elapsed duration measured on the
  local clock alone, so peer clock offsets never leak in) instead of serving
  the value the snapshot arrived with, clamping at zero. The fire itself
  rolls the peer's `ETag`, so the next poll ships a full body carrying the
  real successor value.

- **`/peer` bodies that do go out are gzip-compressed** once they reach
  1 KiB (below that, the per-request CPU spend outweighs the few bytes
  saved). The polling side already advertised gzip support, and the existing
  response-size cap applies to the *decompressed* payload, so compression
  does not weaken it.

- **Dashboard: the version and job-set id header chips copy their value on
  click.** Header text is chrome and is no longer text-selectable; the two
  values worth grabbing hand themselves out instead. Clicking the version
  chip copies the version, and clicking the job-set chip copies the full
  job-set id even though the header shows only a short prefix; both
  tooltips say so. The command palette carries the same two copies, so both
  values stay reachable from the keyboard.

- **Dashboard: the quick "power-on sweep" flash between boots is gone.** The
  full POST boot screen still replays once its cooldown elapses, but the
  visits in between now start the app directly instead of playing a
  full-screen power-on animation first.

- Internal: the conditional exchange ships with a matching batch of cluster
  tests (tag stability across countdown ticks and rollover on a fire, the
  `304` replay path, unsolicited-`304` and unusable-tag rejection, countdown
  aging, and an end-to-end mutual-TLS `304`-plus-gzip round), and the wiki's
  Architecture and Internals page documents the exchange.

## 1.2.1 (2026-07-02)

This is the largest cronstable release since the fork. Its headline feature is
clustering: several replicas can now verify they hold the same job set, elect
a leader so each scheduled job runs on one node instead of every node, spread
jobs across the fleet, and fail over when a node dies, coordinating either
peer-to-peer over mutual TLS or through a Kubernetes or etcd lease. The
release also adds native Prometheus metrics, accepts classic crontab files as
configuration, and grows the web dashboard into a small operations console.
Clustering is entirely opt-in; see the upgrade notes below for the few
behavior changes that apply to existing deployments.

### Clustering and leader election

- **New optional top-level `cluster:` section.** Give every replica the same
  static peer list and a dedicated mutual-TLS listener (`cluster.listen`,
  `cluster.tls.{ca,cert,key}`, `cluster.peers`), and each node polls every
  peer once per round (`cluster.interval`, default 30 seconds), comparing
  job-set ids (see 1.1.8) to attest that all replicas hold an identical job
  set. Peers are reported as `agreed`, `syncing`, `drifted` (a mismatch that
  persists for `cluster.driftAfter` consecutive rounds, default 3),
  `unreachable`, `untrusted` (TLS verification failed), or `conflict`. On its
  own this is observe-only (every node still runs every job), which makes it
  a safe first rollout step.
- **Leader election (`cluster.electLeader: true`).** The leader is the lowest
  `cluster.nodeName` (default: the hostname) among the agreeing nodes this
  node can see, and only when they form a strict majority of the declared
  cluster size; below quorum a node stands down and runs nothing. Two
  disjoint majorities cannot exist, so a clean partition produces at most one
  leader within about one polling interval. Conflicts fail closed: a
  duplicate `nodeName`, a cluster-size disagreement (say, a rolling resize
  from 3 to 5 nodes), or a coordination-policy divergence parks `Leader` jobs
  until the fleet reconverges, and each is logged loudly and shown on the
  dashboard. A freshly started or reconfigured node holds its jobs until it
  has polled every configured peer at least once, so a blank-view node cannot
  elect itself. Two-node election is refused at config load (it is strictly
  worse than a single replica); even cluster sizes log a warning.
- **A per-job `clusterPolicy`** (also settable under `defaults:`) decides
  what election means for each job: `Leader` (the default: only the elected
  leader runs it, and it is skipped when in doubt), `PreferLeader` (never
  skip: the lowest reachable agreeing node runs it even without quorum,
  accepting a rare double-run, so reserve it for idempotent jobs), and
  `EveryNode` (all nodes run it, for node-local housekeeping). Manual runs
  via `POST /jobs/{name}/start` are never gated. Automatic retries re-check
  the gate before every relaunch and abandon a pending retry when ownership
  has demonstrably moved to another node; `@reboot` jobs under election are
  deferred until the cluster converges and then run once, on the owner.
- **Load-balanced jobs: `cluster.distribution: spread`.** Instead of one
  leader running every `Leader`/`PreferLeader` job, each such job is
  assigned an owning node by rendezvous (highest-random-weight) hashing over
  the quorate agreeing members, spreading work across the fleet. A
  membership change moves only the departing or joining node's share of
  jobs. The same quorum gating applies, and `GET /jobs` reports each job's
  current `clusterOwner`.
- **Mutual TLS is the entire trust boundary.** A peer must present a
  certificate chaining to the configured CA and matching the host it was
  reached at, so the CA should be dedicated to cronstable nodes and nothing
  else. Certificates rotated in place are detected and reloaded without a
  restart. The peer endpoint is served only on the cluster listener, never
  on the web API listener.
- **The failure semantics are documented, not hand-waved.** The built-in
  backend is best-effort by design: there are narrow, self-healing windows
  where a `Leader` job can be skipped or a `PreferLeader` job can
  double-run, and the new wiki page enumerates them. When you need fenced
  exactly-once execution, use one of the lease backends below.
- `cronstable --validate-config` validates the entire `cluster` section (peer
  list, TLS material, lease timing invariants) without starting anything.

### Kubernetes and etcd lease backends

- **`cluster.backend: gossip | kubernetes | etcd`** picks the coordination
  mechanism (default `gossip`, the peer-to-peer mode above). The lease
  backends replace the peer quorum with a fenced, expiring lease in an
  external store: exactly one node holds the lease at a time, so `Leader`
  jobs are exactly-once while the store is reachable. With a lease backend,
  election is always on, there is no peer list or cluster mTLS to manage,
  and `distribution: spread` is rejected at config load (a single lease
  cannot express per-job ownership).
- **Kubernetes** (`cluster.kubernetes.*`): replicas campaign for a
  `coordination.k8s.io/v1` Lease object using the client-go leader-election
  algorithm (`leaseName` defaults to `cronstable-leader`;
  `leaseDurationSeconds`/`renewDeadlineSeconds`/`retryPeriodSeconds` default
  to 15/10/2, with the client-go timing invariants enforced at config load).
  In-cluster ServiceAccount token, CA, namespace, and API server are
  detected automatically; a `kubeconfig` and an explicit `apiServer` (https
  only) are supported. The backend talks to the API server over the bundled
  aiohttp by default; installing the new optional extra
  (`pip install cronstable[kubernetes]`) switches to the official Kubernetes
  client (`clientLibrary: auto|http|library`). The stored holder identity
  embeds a per-process token, so two pods that accidentally share a name
  cannot both hold the lease. `example/kubernetes/` ships a ready-to-apply
  Deployment with the minimal ServiceAccount, Role, and RoleBinding.
- **etcd** (`cluster.etcd.*`): replicas campaign for a lease-bound key
  (`electionName` defaults to `cronstable/leader`) through etcd's v3 JSON/HTTP
  gRPC gateway, using a create-if-absent transaction fenced by the lease id
  (`ttl` defaults to 15 seconds, minimum 3). Multiple `endpoints` fail over
  in order; optional `username`/`password` (literal, `fromFile`, or
  `fromEnvVar`) and client TLS are supported, and credentials are refused
  unless every endpoint is `https://`. `example/etcd/` ships a compose demo
  with an etcd and two cronstable replicas.
- **Failover is fast and clock-safe on both.** All fencing runs on the
  monotonic clock with a one-second skew margin (no wall-clock or cross-node
  clock-sync assumptions): a holder whose renewals stall demotes itself
  locally before the store-side lease can expire, without a network call. A
  graceful shutdown releases the lease explicitly (Kubernetes clears
  `holderIdentity`, etcd revokes its lease) so a survivor takes over
  immediately rather than waiting out the TTL. If the store becomes
  unreachable, `Leader` jobs fail closed and `PreferLeader` jobs keep
  running. `@reboot` bookkeeping is persisted in the store, scoped to the
  job-set id, so a `Leader` `@reboot` job runs once per job configuration
  rather than once per fleet restart.
- **No new runtime dependencies.** Both lease backends are plain HTTP over
  the existing aiohttp core (no etcd or gRPC client; the Kubernetes client
  is optional), so all packaged architectures keep working.

### Prometheus metrics

- **Native Prometheus metrics at `GET /metrics`**, served by the existing
  web listener whenever the web API is enabled; there is no exporter
  sidecar and no new dependency (the exposition is generated in-process).
  Both the classic text format and OpenMetrics 1.0 are served, negotiated
  via the `Accept` header.
- Per-job series cover run outcomes (`cronstable_job_runs_total` labeled by
  `job_name` and `status`), retries, permanent failures, failures to start,
  a duration histogram with configurable buckets
  (`web.metrics.durationBuckets`), last success/failure/run timestamps and
  exit code, and live state (enabled, running, next run). Daemon series
  cover the version, start time, job-set id, job counts, and config-reload
  health. Cluster series cover size, quorum, leadership, per-peer status
  counts, conflicts, and leader/quorum transition counters; the wiki
  suggests alerting on `sum(cronstable_cluster_is_leader) > 1` and on losing
  `cronstable_cluster_quorate`. Metrics are recorded at the same point as the
  run history, so `/metrics` and `/jobs/{name}/runs` never disagree.
- `web.authToken`, when configured, protects `/metrics` like every other
  endpoint; `web.metrics.public: true` exempts just this endpoint for a
  scraper, and `web.metrics: false` removes it entirely.

### Classic crontab files

- **Classic (Vixie) crontabs are now accepted as configuration.** A file
  with a `.crontab` or `.cron` extension, or named exactly `crontab`, is
  parsed as a crontab wherever configuration is loaded: passed to `-c`,
  dropped into a config directory alongside `*.yaml` files, or pulled in
  via `include:`; a neutral-named file given to `-c` or `include:` is
  content-sniffed. Supported syntax: five-field entries (the same field
  dialect as YAML `schedule` strings), `@keywords` (including `@reboot` and
  `@midnight`), position-sensitive `VAR=value` environment lines, comments,
  and the `\%` escape. `SHELL` and `CRON_TZ` assignments are honored as the
  job's `shell` and `timezone`.
- Each entry becomes a normal cronstable job named `<file>:<line>`,
  indistinguishable downstream: it shows up on the dashboard and HTTP API,
  participates in the job-set id and clustering, and can be run or
  cancelled on demand. cronstable's defaults apply rather than cron's (UTC
  unless `CRON_TZ` says otherwise; any stderr output marks the run as
  failed). Deviations are deliberate and loud: an unescaped `%` is a
  load-time error instead of silently not feeding stdin, `MAILTO` is
  exported to the job but sends no mail, and the six-column system-crontab
  user field is not supported. Per-entry knobs (retries, reporting,
  timeouts) still require migrating that line to YAML; the new wiki page
  shows how.

### Web dashboard

- **A cluster operations view.** A cluster panel shows this node's role
  (leader, follower, or standing down and why), quorum state, and a
  per-peer table with status dots and a per-peer history timeline; lease
  backends show the lease holder and expiry instead. A page-level alert bar
  calls out a conflict or lost quorum without scrolling, and a fleet view
  (backed by the new `GET /fleet`) renders a jobs-by-nodes matrix of every
  node's last outcome per job, with a failing-only filter.
- **Incident tooling.** A verdict bar summarizes active failures and, when
  several jobs fail together, says whether they look like one cause or
  independent ones; an incident timeline (press `i`) orders every job's
  most recent run; a mitigate console bulk-starts or bulk-cancels jobs and
  copies a Markdown incident summary; and a merged multi-tail console
  streams up to four jobs' logs into one color-coded view.
- **Wallboard and zen mode.** A full-screen TV mode (press `w`, or open
  `#tv`) shows worst-first job tiles with a staleness watchdog that shows
  `NO SIGNAL` rather than a false all-green; when everything is healthy and
  idle for a while it drifts into a zen screensaver in which every job
  pulses at its real next fire time.
- **More ways to read the schedule.** An activity heatmap (a 6h/24h/7d
  punchcard per job), a cron sandbox that validates a cron expression and
  previews its next 12 fire times alongside live jobs sharing it, a column
  picker adding Owner/Policy/TZ/Next-at/Rate columns, and an opt-in,
  browser-local run ledger (IndexedDB) that keeps run history beyond the
  daemon's in-memory cap and flags unusually slow runs against each job's
  own duration baseline.
- **Finishing touches.** A fourth theme, `carolina` (a Carolina-Blue CRT
  phosphor), joins amber/green/modern; optional audible cues with a volume
  setting and an escalating failure alarm (press `a` to acknowledge); and
  an optional boot self-test splash on load.

### HTTP API

- New endpoints: `GET /cluster` (this node's cluster view: backend, quorum,
  leader, conflicts, per-peer detail) and `GET /fleet` (fleet-wide per-job
  run summaries carried on the gossip round; observability only), plus
  `GET /metrics` above. `GET /jobs` gains `clusterPolicy` and, under
  `distribution: spread`, each job's `clusterOwner`. The HTTP API wiki page
  now documents every endpoint with full response shapes.
- Configured `web.headers` are now applied to every successful response,
  including the new endpoints, and to the `409 Conflict` bodies of
  `start`/`cancel`.
- A web-section configuration error found during a reload now leaves the
  web API down with a clear log line while the rest of the reload (jobs,
  cluster, logging) still applies.

### Reliability

- **A failed job launch can no longer crash the scheduler.** Spawning a job
  now guards against any `OSError` (file-descriptor exhaustion, fork or
  memory limits, permission errors), not just a missing executable: the run
  is recorded as an ordinary start failure with exit code 127 (and counted
  in `cronstable_job_start_failures_total`) instead of the error propagating
  out of the scheduling loop and taking the daemon down.

### Upgrade notes

- `/metrics` is served by default wherever the web API is enabled. It sits
  behind `web.authToken` like every other endpoint when a token is
  configured; set `web.metrics: false` to remove it.
- The job-set id changes once on upgrade: `clusterPolicy` is now part of
  every job's fingerprint, so an unchanged configuration hashes to a
  different `v1:` id than 1.1.8 through 1.1.11 reported. Compare ids only
  between nodes running the same cronstable version; a mixed-version fleet
  reads as drift until the rollout completes.
- Config directories now load crontab-named files (`*.crontab`, `*.cron`,
  `crontab`) that earlier releases silently ignored.

### Packaging

- New `cronstable.backends` subpackage, and a new optional extra:
  `pip install cronstable[kubernetes]` installs the official Kubernetes client
  for `clientLibrary: library`. A core install gains no new runtime
  dependency and the supported Python range is unchanged. The PyPI metadata
  gains prometheus/metrics/monitoring keywords and an updated description.

### Documentation and examples

- Three new wiki pages: Clustering and Leader Election (a full operations
  guide: both backend families, every failure window, sizing, rollout, and
  troubleshooting), Metrics with Prometheus, and Classic Crontabs, plus
  major updates to the HTTP API, Web Dashboard, Production Deployment,
  Architecture and Internals, and Troubleshooting pages. The README gains
  matching sections.
- New runnable demos: `docker-compose-cluster.yml` (a three-node mutual-TLS
  cluster with scripted try-it failover scenarios),
  `docker-compose-cluster-large.yml` (ten nodes with `distribution: spread`
  and CPU-heavy jobs, for watching work fan out), `docker-compose-acme.yml`
  (a five-node simulated data platform with a mail sink, a statsd exporter,
  and deterministic scripted incidents that exercise the dashboard's
  incident tooling), `docker-compose-zen.yml` (one calm node for the zen
  screensaver), `example/etcd/` and `example/kubernetes/` for the lease
  backends, and `example/crontab/` for classic crontabs.

### Internal

- The test suite roughly doubles, with new suites for the cluster manager,
  both lease backends, the leadership abstraction, the Prometheus
  registry/exposition, crontab parsing, and backend config validation, plus
  large additions to the scheduler tests. The `dev` extra adds
  `cryptography` for the cluster mTLS tests (skipped on Windows ARM64,
  which has no wheel). A new `.gitattributes` pins `*.sh` to LF line
  endings so the bind-mounted cluster demos work from a Windows clone.

## 1.1.11 (2026-06-29)

- **Coverage is now published to [Codecov](https://codecov.io/gh/ptweezy/cronstable).**
  Every CI matrix cell uploads its own `coverage.xml` under an
  `<os>-py<version>` flag, and Codecov merges them into one combined number, so
  POSIX-only paths that Windows skips (privilege drop, `user`/`group`
  resolution) still count toward the published total instead of dragging it down
  to the lowest single row. tox now also writes the report it consumes
  (`pytest --cov-report=xml`). The hard pass/fail gate stays with tox's
  `--cov-fail-under=82` (see 1.1.10): Codecov's own project and patch status
  checks are configured as *informational* only, so they annotate pull requests
  without ever blocking them. The upload runs even on failed or cancelled jobs
  and keeps `fail_ci_if_error: false`, so a Codecov outage never reds the build,
  and flag `carryforward` keeps the combined number stable when a matrix row is
  skipped on a given run. The README gains a matching coverage badge.

## 1.1.10 (2026-06-24)

- **Numeric `user`/`group` is read as a uid/gid, not a login name.** In the
  config schema the `user`/`group` type was a `Str() | Int()` union, and
  strictyaml matched the always-accepting `Str()` first, so `user: 1000`
  arrived as the *string* `"1000"` and was looked up as a login *name*
  (`getpwnam("1000")`) rather than used as uid 1000. The union is now
  `Int() | Str()`, so a bare number is treated as the uid/gid it looks like; a
  non-numeric name (`user: www-data`) still falls through to `Str()`. (POSIX
  only; per-job `user`/`group` remains rejected with a configuration error on
  Windows.)

- **More resilient container builds.** Every image build, across the default
  Debian image and all seven distro variants (`-alpine`, `-ubuntu`, `-rhel`,
  `-fedora`, `-opensuse`, `-amazonlinux`, `-distroless`), now wraps its
  package-manager and `pip` network steps in a retry-with-backoff helper,
  alongside each manager's native knobs (`apt`'s `Acquire::Retries`, `dnf`'s
  `--setopt=retries`, an explicit `zypper refresh` retry, and a longer
  `pip --timeout`), so a transient mirror or package-index hiccup retries
  instead of failing the whole build. The build and test CI workflows get the
  same hardening via `PIP_RETRIES`/`PIP_TIMEOUT`, with `build.yml` forwarding
  them into its emulated cross-architecture binary builds via `docker run -e`.

- **The `-distroless` image now builds for `amd64`/`arm64` only.** The
  `gcr.io/distroless/python3-debian12` base publishes no `ppc64le` or `s390x`
  manifest, so requesting those arches aborted the distroless release with
  "no match for platform in manifest". The RPM-based variants (`-rhel`,
  `-fedora`, `-opensuse`) still cover the wider arch set.

- The README status badges also gain brand new colors
  (and logos on the PyPI/Python badges). yay

- Internal: branch coverage is now measured and gated in CI (tox runs
  `pytest --cov-fail-under=82`), backed by substantially expanded unit tests for
  config and user/group validation, config reload and graceful shutdown, the
  job runner, and the job-set-id fingerprint.

## 1.1.9 (2026-06-23)

- **More prebuilt container images.** Alongside the default Debian-based image,
  every release now also publishes the same build on seven more bases, each
  tagged with a `-<distro>` suffix: `-alpine`, `-ubuntu`, `-rhel` (Red Hat
  UBI 9), `-fedora`, `-opensuse` (Leap), `-amazonlinux` (2023) and
  `-distroless`, plus an explicit `-debian` alias for the default. Pick the base
  that matches your host userland or image-provenance policy; behavior is
  identical, since cronstable is a pure-Python app (Python >= 3.10) and each image
  uses its distro's native interpreter. The Debian image still owns the bare
  `latest`/`<version>` tags and the widest architecture coverage. See
  [Distro variants](README.md#distro-variants).

## 1.1.8 (2026-06-23)

- **Job-set id.** cronstable can now emit a *job-set id*: an order-independent
  hash of every job's effective configuration. Two instances deployed from the
  same configuration produce the same id, so replicas can confirm they hold an
  identical set of jobs. It is taken over the merged, effective config (so
  reordering jobs, or moving
  a setting into `defaults`, doesn't change it), normalizes equivalent schedule
  spellings, fingerprints `user`/`group` as configured rather than as a
  host-specific resolved uid/gid, and embeds no secret material (inline
  reporting secrets are redacted, and only `environment` variable names are
  hashed, not their values). Get it from
  the CLI (`cronstable --job-set-id`, prints and exits), the web API
  (`GET /job-set-id`, also `application/json`), and the dashboard header; it is
  logged once at startup and again whenever a config reload changes it. The
  scheme is versioned (a `v1:` prefix) so ids are only compared within a scheme.

## 1.1.7 (2026-06-23)

- **Windows support.** cronstable now runs natively on Windows, in addition to
  Linux and macOS. The core was made portable: the POSIX-only `grp`/`pwd`
  imports are now lazy and guarded, Ctrl-C / Ctrl-Break shutdown is wired up
  without the POSIX-only event-loop signal handlers, and subprocess argv is
  encoded per platform. `pip install cronstable` works on Windows, and every
  release now also ships self-contained binaries `cronstable-windows-amd64.exe`
  and `cronstable-windows-arm64.exe` (Python not required on the target).
  - On Windows a string `command` with no explicit `shell` runs through the
    native command processor (`%ComSpec%`, i.e. `cmd.exe`), mirroring the
    `/bin/sh` default on POSIX. Set `shell:` or pass `command` as a list for
    anything else.
  - The default config location (`-c`) is `%APPDATA%\cronstable` on Windows
    (`/etc/cronstable.d` is unchanged on POSIX).
  - Two features remain POSIX-only and are reported clearly on Windows: per-job
    `user`/`group` switching (rejected with a configuration error) and
    `unix://` web listeners (skipped with a warning; use an `http://` listener).
- CI now runs the test suite on Windows (x64 and ARM64) as well as Linux, and
  the per-commit build plus every release build the Windows binaries.
- Update the README `Platforms` badge to include Windows.

## 1.1.6 (2026-06-22)

- Add self-contained binaries for two more Linux architectures, bringing
  every release to eight Linux architectures plus macOS: 64-bit RISC-V
  (`riscv64`) in both glibc and musl flavors (`cronstable-linux-riscv64` and
  `cronstable-linux-riscv64-musl`) and 32-bit ARMv6 (`armv6`, e.g. Raspberry
  Pi Zero / Pi 1) in musl only (`cronstable-linux-armv6-musl`). As with the
  other binaries, Python is not required on the target system. Neither arch
  has a native GitHub runner, so they build inside a container via
  `docker run --platform` under QEMU emulation.
  - `armv6` is musl-only because the Debian/glibc base image ships no
    32-bit ARMv6 variant (only ARMv5/ARMv7), so there is no glibc `armv6`
    binary and the container image does not cover it.
  - Some dependencies ship no prebuilt wheel for these arches
    (`multidict`/`frozenlist`/`ruamel.yaml.clib` on `riscv64`; the entire
    C-extension stack on `armv6`), so they compile from source during the
    build.
- The published container image now also covers `linux/riscv64` (alongside
  `linux/amd64`, `linux/arm64`, `linux/386`, `linux/arm/v7`, `linux/ppc64le`
  and `linux/s390x`), and is build-checked at that full arch set on every
  commit.
- Update the README `Architectures` badge to list the new targets
  (`amd64`, `arm64`, `armv7`, `armv6`, `i686`, `ppc64le`, `s390x`,
  `riscv64`).


## 1.1.5 (2026-06-22)

This is a documentation release; there are no changes to the `cronstable`
package itself.

### Documentation

- README changes
- Add an `Architectures` badge to the README summarizing the binary and
  container targets (`amd64`, `arm64`, `i686`, `armv7`, `ppc64le`,
  `s390x`).

### Release automation

- Default the manual (`workflow_dispatch`) release to a `patch` bump and
  list `patch` first in the bump options, since patch releases are the
  common case.


## 1.1.4 (2026-06-22)

- Add self-contained binaries for two more Linux architectures to every
  release, in both glibc and musl flavors: little-endian POWER (`ppc64le`)
  and IBM Z (`s390x`) (`cronstable-linux-ppc64le`, `cronstable-linux-s390x`, and
  their `-musl` variants) alongside the existing `amd64`, `arm64`, `i686`
  and `armv7` builds. As with the other binaries, Python is not required on
  the target system. Neither arch has a native GitHub runner, so they build
  inside a container via `docker run --platform` under QEMU emulation; both
  have prebuilt manylinux and musllinux wheels for the aiohttp dependency
  stack, so nothing compiles from source.
- The published container image now covers them too: the multi-arch image
  adds `linux/ppc64le` and `linux/s390x` (to `linux/amd64`, `linux/arm64`,
  `linux/386` and `linux/arm/v7`), and is build-checked at that full arch
  coverage on every commit.


## 1.1.3 (2026-06-22)

- Add self-contained binaries for two more Linux architectures to every
  release, in both glibc and musl flavors: 32-bit x86 (`cronstable-linux-i686`
  and `cronstable-linux-i686-musl`) and 32-bit ARM (`cronstable-linux-armv7` and
  `cronstable-linux-armv7-musl`), alongside the existing 64-bit `amd64` and
  `arm64` builds. As with the other binaries, Python is not required on the
  target system. The 32-bit binaries are built inside a 32-bit container
  (`i686` natively on the x86-64 runner, `armv7` under QEMU emulation).
- The published container image now covers those architectures too: the
  multi-arch image is built for `linux/amd64`, `linux/arm64`, `linux/386`
  and `linux/arm/v7`, and is build-checked at that full arch coverage on
  every commit.


## 1.1.2 (2026-06-21)

This is a documentation release; there are no changes to the `cronstable`
package itself.

### Documentation

- Add a project wiki (under `wiki/`) covering installation, the
  configuration reference, the HTTP API, the web dashboard, schedules and
  timezones, reporting, statsd metrics, output capturing, concurrency and
  timeouts, failure detection and retries, includes and defaults, logging,
  the CLI, architecture and internals, production deployment, migration
  from yacron, contributing/releasing, and troubleshooting.
- Showcase the web dashboard near the top of the README with annotated
  screenshots of the overview, live log tail, run history, schedule
  preview, command palette, keyboard-shortcut reference, and the
  green-phosphor and flat modern themes, linking the dashboard tour in the
  wiki.
- Slim the README's web-server section to an "Enabling the web dashboard"
  pointer to that showcase and the wiki, removing the duplicated feature
  list.


## 1.1.1 (2026-06-21)

### Features

- Add a built-in web dashboard, served at the root path (`/`) of any
  `http://` listener. It shows each job's latest status with a live
  countdown to the next run and a trend sparkline, tails job logs live
  (with in-log search, ANSI-color rendering, optional timestamps, a
  line-wrap toggle, and a download button), runs or cancels jobs on
  demand, and reports each job's run history, success rate, and a
  plain-English schedule with a preview of upcoming run times. It is
  keyboard-first (`?` for shortcuts, `Ctrl-K`/`⌘K` command palette, `/`
  to filter), with configurable themes, a compact density mode, polling
  interval, and optional desktop failure notifications, all remembered
  in the browser.
- Cancel running jobs over the REST API with `POST /jobs/{name}/cancel`,
  using the same graceful SIGTERM-then-SIGKILL sequence (honoring
  `killTimeout`) as elsewhere. A cancelled run is recorded with a
  `cancelled` outcome and is neither reported nor retried; the endpoint
  returns `409 Conflict` if the job is not running and `404 Not Found`
  for an unknown job.
- `GET /jobs` now returns detailed per-job information: schedule,
  timezone, enabled/running state, time until the next run, a summary of
  the most recent finished run, and a compact recent-outcome history.
- Read a job's retained run history and aggregate statistics (success
  rate and average/min/max duration) with `GET /jobs/{name}/runs`.
- Tail a job's captured output live over Server-Sent Events with
  `GET /jobs/{name}/logs`, replaying the most recent run's buffered
  output before streaming new lines.
- Add a `web.ui` option; set `ui: false` to expose only the REST API and
  disable the dashboard.
- Keep run history and live logs in memory only, so the dashboard does
  not change cronstable's read-only-filesystem deployment story; history
  resets when cronstable restarts.
- Ship a `docker-compose.yml` and a demo crontab for trying the
  dashboard against a set of varied example jobs.

### Security

- Serve the dashboard with a strict `Content-Security-Policy` and
  additional hardening headers (`X-Content-Type-Options`,
  `X-Frame-Options`, `Referrer-Policy`); each can be overridden via
  `web.headers` while unset defaults are still applied.
- When bearer-token authentication (`web.authToken`) is enabled, the
  dashboard page loads without a token and then prompts for one, storing
  it only in that browser tab; every data request it makes is
  authenticated with that token.


## 1.0.16 (2026-06-21)

- Publish container images to Docker Hub as `docker.io/ptweezy/cronstable`
  on every release, in addition to GHCR. The two registries carry the
  same multi-arch (`linux/amd64` + `linux/arm64`) image, so you can
  pull from whichever you prefer.
- Document the Docker Hub images in the README and add a quick-start
  `docker run` example and a Docker Hub badge.
- Harden the release workflow so Docker Hub publishing is enabled only
  when both `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` are configured.


## 1.0.15 (2026-06-21)

- Lower the minimum required Python version from 3.13 to 3.10;
  cronstable now supports Python 3.10, 3.11, 3.12, 3.13, and 3.14.
- Add PyPI trove classifiers for Python 3.10, 3.11, and 3.12 so the
  expanded support is reflected on the package page.
- Expand the test matrix (`tox` and CI) to run across all five
  supported interpreters (3.10â€“3.14).
- Type-check with `mypy` against Python 3.10 so stdlib APIs that are
  unavailable on the lowest supported interpreter are caught at lint
  time rather than at runtime.


## 1.0.14 (2026-06-21)

Since 1.0.13, the net changes are entirely build/CI hardening (a new `build.yml`, an `arm64` addition to `docker.yml`). Here's the changelog body:

- Add a per-commit build-verification workflow that builds the wheel,
  `sdist`, and self-contained PyInstaller binaries for Linux (both
  glibc and musl/Alpine, on `amd64` and `arm64`) and macOS (`amd64`
  and `arm64`) on every push, without publishing, so a broken build or
  bundle is caught at commit time instead of only at release.
- Build-verify the Docker image for both `linux/amd64` and
  `linux/arm64` on every commit, catching arm64-only breakage (such as
  a dependency with no arm64 wheel) that the previous amd64-only check
  would miss.

## 1.0.13 (2026-06-20)

### Improvements

- Update the bundled Python runtime in the standalone binaries to
  `3.13.14` (from `3.13.5`), picking up the latest upstream bug and
  security fixes.
- Expand the PyPI package metadata with additional keywords, trove
  classifiers, and project links (`Documentation`, `Source`,
  `Changelog`, `Issues`, and `Container`) for easier discovery.

### Documentation

- Tidy up `README.md`, trimming redundant badges and condensing the
  macOS code-signing notes.


## 1.0.12 (2026-06-20)

- Update the GitHub Actions used to build and publish Docker images
  (`docker/metadata-action`, `docker/login-action`,
  `docker/setup-qemu-action`, `docker/setup-buildx-action`, and
  `docker/build-push-action`) to their latest major versions.
- Update the release workflow's `actions/upload-artifact`,
  `actions/download-artifact`, and `softprops/action-gh-release`
  actions to their latest major versions.


## 1.0.11 (2026-06-20)

- The macOS binaries are now Developer ID code-signed and notarized by
  Apple, so Gatekeeper accepts them and they run without first clearing
  the quarantine attribute (`xattr -d com.apple.quarantine` is no longer
  needed).


## 1.0.10 (2026-06-20)

- Release binaries now include macOS builds for both Apple Silicon
  (`cronstable-macos-arm64`) and Intel (`cronstable-macos-amd64`),
  alongside the existing Linux glibc and musl binaries. As with the
  Linux binaries, Python is not required on the target machine.
- Document clearing the macOS Gatekeeper quarantine with
  `xattr -d com.apple.quarantine` before first running the macOS
  binaries, which are unsigned and unnotarized.
- Fix a typo in the README fork attribution.


## 1.0.9 (2026-06-20)

### Documentation

- Document that the standalone binary is self-extracting: on each
  start it unpacks its embedded Python runtime into a temporary
  directory, so it requires a temp directory that is both writable
  and executable.
- Add guidance for running the binary under a read-only root
  filesystem â€” mount a small `rw,exec` tmpfs at `/tmp` (Docker's
  `--tmpfs` defaults to `noexec`, which fails), use a Kubernetes
  `emptyDir`, or point `TMPDIR` at a writable, executable directory.
- Clarify that this temp-directory requirement is unique to the
  standalone binary: the published container image and `pip`/`pipx`
  installs run cronstable as a normal Python package and need no
  writable temp directory.

### Container image

- The official multi-arch (`linux/amd64` + `linux/arm64`) container
  image is now built and published to GHCR automatically as part of
  every release, and is build-checked on every commit so a broken
  `Dockerfile` fails fast.


## 1.0.8 (2026-06-20)

- Add self-contained musl binaries to every release for Alpine and
  other musl-based systems: `cronstable-linux-amd64-musl` and
  `cronstable-linux-arm64-musl`, alongside the existing glibc
  `cronstable-linux-amd64` and `cronstable-linux-arm64` builds. Python is
  not required on the target system.
- Build the release binaries with Python 3.14.


## 1.0.7 (2026-06-20)

- GitHub Releases now use the curated `HISTORY.md` section for the
  release as the body of the release notes. The matching `## X.Y.Z`
  entry is extracted and shown above GitHub's auto-generated "What's
  Changed" list and changelog compare link, so each release page leads
  with the human-written changelog instead of only auto-generated
  notes.


## 1.0.6 (2026-06-20)

- Release binaries are now published for both `linux/amd64` and
  `linux/arm64`. Every GitHub Release attaches a self-contained
  `cronstable-linux-amd64` and `cronstable-linux-arm64` executable, each built
  natively on its target architecture (previously only a single binary
  was provided).
- The downloadable binaries embed Python, so none is required on the
  target system, and run on any Linux host with glibc 2.39 or newer
  (e.g. Ubuntu 24.04) matching the CPU architecture.
- Each binary is smoke-tested with `--version` and built before
  publishing


## 1.0.5 (2026-06-20)

- docker builds

## 1.0.4 (2026-06-19)

### Reliability fixes

- Config reload failures no longer risk crashing the scheduler: if
  re-reading the configuration fails (for example, a YAML error introduced
  while cronstable is running), the previously-loaded jobs keep running
  instead of the main loop failing on an unset `config` reference.
- A job whose command cannot be launched (for example, the executable does
  not exist) is now reported as an ordinary failure with exit code `127`,
  instead of raising `RuntimeError("process is not running")` and being
  logged as an internal "please report this as a bug" error.
- statsd reporting is now strictly best-effort: a failure to send the
  `job_started`/`job_stopped` metrics (for example, an unresolvable statsd
  host) is logged as a warning instead of propagating out of job
  start/stop.
- The mail reporter now always closes its SMTP connection, even when
  `STARTTLS`, login, or sending fails, so a misbehaving mail server can no
  longer leak one connection per report.
- Sentry and e-mail reporting no longer raise `KeyError` when the DSN or
  password is configured with `fromEnvVar` but the environment variable is
  unset; cronstable logs an error and skips that report instead.

### Configuration

- The Sentry `fingerprint` setting now replaces rather than appends when
  merging `defaults`: a job (or `defaults` block) that defines its own
  `fingerprint` overrides the default entirely, so custom Sentry issue
  grouping works as configured (previously the three default entries were
  silently prepended).
- `include` cycles are now detected and rejected with a clear `ConfigError`
  ("include cycle detected") instead of recursing until a `RecursionError`.
- Jobs loaded from a configuration directory are now processed in sorted
  filename order, so job ordering and "first config found" messages are
  deterministic rather than dependent on the filesystem's directory order.
- Environment files (`env_file`) are now read as UTF-8.

### Security

- The web API's `Authorization` check now treats the `Bearer` auth scheme
  as case-insensitive (per RFC 7235), while still comparing the token
  itself in constant time.
- The mail reporter no longer logs the name of the configured password
  environment variable.

### Internal

- Refactored `JobConfig` construction into focused helper methods and
  switched `send_to_statsd` to `asyncio.get_running_loop()`; no behavioral
  change.
- Added a `.github/CODEOWNERS` file.

## 1.0.3 (2026-06-19)

This is a tooling and documentation release; there are no changes to the
`cronstable` package itself.

### Release automation & CI

- Added an opt-in, marker-driven `release` GitHub Actions workflow: a push to
  `main` whose commit message carries a release marker on its own line
  (`[release]` / `[release:major|minor|patch]`), or a manual run, gates on
  `tox`, builds at the next version, publishes to PyPI via Trusted Publishing
  (OIDC), and only after a successful publish tags the commit and cuts a GitHub
  Release.
- Hardened the release trigger to match a whole-line marker, so a `[release]`
  mention inside prose never triggers a publish, and added a local `commit-msg`
  hook (`scripts/gen_changelog_entry.py`) that drafts a changelog entry for
  release commits.
- Set least-privilege `permissions: contents: read` defaults on the `tox` and
  `release` workflows.

### Docs

- Added `CONTRIBUTING.md` documenting the development setup, the
  test/lint/type-check workflow, and the release process, and linked it from the
  README.
- Converted the changelog from reStructuredText to Markdown (`HISTORY.rst` ->
  `HISTORY.md`) and pointed the changelog generator, the `commit-msg` hook, and
  `CONTRIBUTING.md` at the Markdown changelog.

### Packaging

- Promote the PyPI `Development Status` classifier from `4 - Beta` to
  `5 - Production/Stable` to reflect the stable 1.0 release series. No code
  changes.

## 1.0.1 (2026-06-19)

### Security & behavior fixes

- The web API now fails closed when `web.authToken` is configured but
  resolves to an empty token (an unset `fromEnvVar`, or an empty/missing
  `fromFile`): cronstable raises a `ConfigError` and refuses to start the
  HTTP server, instead of silently serving the control API without
  authentication.
- The web API now honors `enabled: false`. `POST /jobs/<name>/start`
  returns `409 Conflict` for a disabled job rather than launching it, and
  `GET /status` reports such jobs as `disabled` instead of an
  inapplicable `scheduled (in N seconds)`.
- Invalid `web.listen` URLs (an unsupported scheme, or an `http` url
  missing host/port) are now logged as a warning and skipped, instead of being
  surfaced as an internal "please report this as a bug" error; a bind failure
  (`OSError`) on one address likewise no longer aborts the whole config
  update. The "started listening" message is logged only after the bind
  actually succeeds.
- `concurrencyPolicy: Replace` no longer reports the replaced (cancelled)
  job instance as a failure and no longer schedules retries for it; the forced
  termination is treated as a replacement, not a job failure.

### Cleanups

- Removed a dead Windows event-loop branch from `main()` (cronstable is
  POSIX-only because it imports `grp`/`pwd` at load time).
- `naturaltime` no longer relies on an `assert` for control flow (which
  would be stripped under `python -O`).
- The concurrency-policy test was rewritten to be deterministic (it was
  previously an `xfail` that could never exercise a second job instance).

## 1.0.0 (2026-06-19)

### About this release

- cronstable 1.0.0 is the first release of the cronstable fork, based on
  gjcarneiro/yacron 0.19. It carries forward all of upstream yacron's
  functionality and adds modernized packaging, a Python 3.13+ runtime, new
  web-API authentication, and a set of security and correctness fixes.
- The project, package, command, config directory, and reporter environment
  variables have all been renamed from `yacron` to `cronstable` (see Breaking
  changes for migration steps).

### Breaking changes

- The installed command and PyPI distribution are renamed `yacron` ->
  `cronstable` (install with `pip install cronstable`; run `cronstable`). The
  Python import package is now `cronstable` and the entry point is
  `cronstable.__main__:main`.
- The default config directory changed from `/etc/yacron.d` to
  `/etc/cronstable.d`; operators relying on the default path must move their
  config directory.
- Minimum Python is now 3.13 (`requires-python >=3.13`); only Python 3.13 and
  3.14 are supported. Python 3.7 through 3.12 are no longer supported.
- Reporter shell environment variables were renamed `YACRON_*` ->
  `CRONSTABLE_*` (e.g. `CRONSTABLE_JOB_NAME`, `CRONSTABLE_RETCODE`). Existing
  `onFailure`/`onSuccess` shell scripts must be updated.
- mail `validate_certs` now defaults to `True`, so SMTP TLS certificate
  validation is enabled unless explicitly disabled. Delivery to servers with
  self-signed/invalid certificates that previously worked silently will now
  fail unless `validate_certs: false` is set.
- Privilege drop now drops/sets supplementary groups (`os.initgroups` /
  `os.setgroups`) before `setuid`, fixing a privilege-escalation bug where
  root's supplementary group memberships leaked into the child. A numeric
  `user` without an explicit `group` now derives its primary gid from the
  passwd database instead of silently keeping yacron's gid 0.
- `defaults.environment` now merges by key instead of concatenating: a job
  overriding a default variable yields a single entry. Configs relying on the
  old duplicate-key concatenation behave differently.
- Dependency pins changed: `crontab` jumped from `==0.22.8` to `>=1,<2`
  (major version change), `strictyaml` to `>=1.7,<2`, `aiohttp` to
  `>=3.10,<4`, `aiosmtplib` to `>=3,<6` (v2+ login API), `sentry-sdk`
  to `>=2,<3`. `pytz` and the direct `ruamel.yaml` pin were dropped;
  `tzdata>=2024.1` was added.

### Features & behavior

- New `web.authToken` option adds opt-in bearer-token authentication to the
  HTTP API (literal `value`, `fromFile`, or `fromEnvVar`); when set, an
  aiohttp middleware requires `Authorization: Bearer <token>` on every route,
  compares it in constant time (`hmac.compare_digest`), and returns 401
  otherwise.
- New `web.socketMode` option sets octal permissions on `unix://` listen
  sockets, logging a warning rather than failing on invalid values; non-unix
  schemes are ignored.
- Job stderr is now written to the process's stderr instead of stdout, so
  operators separating cronstable's own stdout/stderr streams get correctly routed
  output.
- Config now validates numeric ranges at load time and raises a clear
  `ConfigError` for invalid values (`saveLimit>=0`, `maxLineLength>0`,
  `killTimeout>=0`, `executionTimeout>0`, and `onFailure.retry`
  constraints) instead of failing obscurely at runtime.
- Multi-file config directories now aggregate jobs, defaults, and logging
  across all files instead of using only the last file's settings. Duplicate
  `web` or `logging` blocks across the directory raise a `ConfigError`,
  an empty/all-skipped directory yields an empty config (no
  `UnboundLocalError`), and a missing/unreadable single config file now
  raises a clear `ConfigError`.
- Logging configuration is now re-applied on reload when it changes and is only
  marked applied on success, so a logging section fixed after an error or
  changed at runtime is picked up without a restart.
- Scheduling a retry for a job that was removed from the configuration
  mid-retry no longer crashes; the stale retry state is cleared and the retry
  is skipped.
- Job stop metrics (statsd `job_stopped`) are now emitted exactly once per
  run; a guard makes `_on_stop` idempotent, preventing duplicate metrics when
  `cancel` races `wait` (e.g. `concurrencyPolicy=Replace`).
- Non-UTF-8 job output no longer crashes the stream reader (output is decoded
  with `errors='replace'`).
- A job with an empty environment list now gets its environment assigned
  correctly (previously left `None`).
- Email reports now set an RFC 5322 `Date` header
  (`email.utils.format_datetime`), encode HTML bodies with the correct
  charset/transfer-encoding (`set_content` subtype `html`), and call
  `smtp.login` positionally for aiosmtplib v2+ compatibility.
- The Sentry client is now initialized once per `(dsn, environment)` and
  cached instead of on every report, and uses `sentry_sdk.new_scope()`
  (replacing the deprecated `push_scope()`).
- Report templates (sentry/mail body, subject, fingerprint) are now compiled
  and cached via an `lru_cache`, and the three report blocks (`onFailure`,
  `onPermanentFailure`, `onSuccess`) deep-copy their defaults so they no
  longer alias one shared mutable object.
- The shell reporter now logs a nonzero reporter exit code via `logger.error`
  (clean message) instead of `logger.exception` (which logged a bogus
  `NoneType: None` traceback).
- statsd UDP errors are now logged with their detail (`UDP error received:
  %s`) instead of being dropped due to a missing format placeholder.

### Python & runtime

- Timezone handling migrated from third-party `pytz` to the standard-library
  `zoneinfo`; invalid timezones now raise `ConfigError`.
- Added `tzdata>=2024.1` so `zoneinfo` can resolve timezones on
  slim/minimal container images that don't ship the system tz database.
- The asyncio event loop is now created with `asyncio.new_event_loop()`
  instead of the deprecated `asyncio.get_event_loop()` (carried from
  upstream).
- Internal logger and argparse program name updated to `cronstable`; CLI
  error/version output now reads `cronstable`.

### Packaging & build

- Migrated from legacy `setup.py`/`setup.cfg` to a PEP 621
  `pyproject.toml` using the setuptools build backend (`setuptools>=77`,
  `setuptools_scm>=8`); `setup.py` and `setup.cfg` were removed.
- Versioning continues via setuptools_scm, now configured under
  `[tool.setuptools_scm]` writing `cronstable/version.py`.
- Adopted a PEP 639 SPDX license expression (`license = "MIT"`) with
  `license-files`, and updated the LICENSE with a `Copyright (c) 2026, the
  cronstable developers` line alongside the original 2019 copyright.
- Added a `[project.optional-dependencies]` `dev` extra (mypy,
  mypy-extensions, pytest, pytest-asyncio, pytest-cov, ruff, tox) and trimmed
  `requirements_dev.txt` to match (dropped flake8, types-pytz, and stale
  pins; added ruff).
- Consolidated mypy and pytest configuration into `pyproject.toml` and bumped
  the black/ruff target-version to `py313`.
- `MANIFEST.in` and packaging metadata updated for the `README.rst` ->
  `README.md` switch.

### CI & tooling

- Removed Travis CI configuration (`.travis.yml`).
- Switched linting from black + flake8 to ruff (`ruff check` + `ruff
  format`) with bugbear/mccabe/pycodestyle/pyflakes/import-sorting rules and a
  mccabe complexity limit; added a bandit config and a
  `.pre-commit-config.yaml` running bandit and ruff hooks (carried from
  upstream).
- Modernized the GitHub Actions tox workflow: bumped `actions/checkout` (v3
  -> v7) and `actions/setup-python` (v3 -> v6.2.0), renamed the lint job, and
  trimmed the test matrix to Python 3.13 and 3.14.
- Modernized `tox.ini` (envlist `py313, py314, lint, mypy`), removed the
  Travis mapping section, added `skip_install` to the lint/mypy envs, dropped
  `types-pytz` from the mypy env, and pointed lint/mypy commands at the
  `cronstable` package.
- Bumped pre-commit hook revisions (ruff-pre-commit and bandit).

### Docs & examples

- Converted the README from reStructuredText to Markdown (`README.rst` ->
  `README.md`) and rebranded it to cronstable, with a new intro noting it is a
  fork of gjcarneiro/yacron continuing from 0.19. The content is otherwise the
  same as upstream 0.19, not a rewrite; install docs now require Python >=
  3.13, the prebuilt binary targets glibc 2.39 / Ubuntu 24.04, and releases
  come from github.com/ptweezy/cronstable.
- `HISTORY.rst` gained a fork-attribution preamble; older entries are
  retained as upstream yacron history.
- Modernized the Docker example: base image `python:3.14-slim` with `pip
  install cronstable` (replacing ubuntu:xenial + virtualenv), config copied into
  `/etc/cronstable.d`, and `ENTRYPOINT ['cronstable']`.
- Updated the Kubernetes example to the `apps/v1` Deployment API with the
  now-required selector, rebranded `yacrondemo` -> `cronstabledemo`.
- Rebranded the ad-hoc example config directory, example tab file, PyInstaller
  spec/launcher, and listen socket paths (`/tmp/yacron.sock` ->
  `/tmp/cronstable.sock`) to cronstable.

### Credits (trailing upstream changes)

- `web.headers` option to control HTTP response headers on all web
  endpoints, by Gustavo Carneiro (gjcarneiro), commit bde0f0b; merged upstream
  but never released in yacron 0.19.0.
- Python 3.14 compatibility, including `asyncio.new_event_loop()` and
  modern-Python lint/format fixes, by Gustavo J. A. M. Carneiro (gjcarneiro),
  commit 27a32bc (#100).
- Switch from black/flake8 to ruff, plus bandit and pre-commit configuration,
  by Gustavo Carneiro (gjcarneiro), commits c656fa6 and 4f7936a.
- Removal of Travis CI and modernization of the Python/PyInstaller version
  matrices, by upstream yacron (gjcarneiro), commits d9b1ca6, 8d28816, 4e6892a,
  2941dcf.
- README logging example fix adding `datefmt: '%Y-%m-%d %H:%M:%S'` to the
  custom-logging formatter, by andreas-wittig, commit 931b186.

## 0.19.0 (2023-03-11)

- Add ability to configure yacron's own logging (#81 #82 #83, gjcarneiro, bdamian)
- Add config value for SMTP(validate_certs=False) (David Batley)

## 0.18.0 (2023-01-01)

- fixes "Job is always executed immediately on yacron start" (#67)
- add an `enabled` option in jobs (#73)
- give a better error message when no configuration file is provided or exists (#72)

## 0.17.0 (2022-06-26)

- Support Additional Shell Report Vars (RJ Garcia)
- Shell reporter: handle long lines truncatation (Hannes Hergeth)
- exe: undo pyinstaller LD_LIBRARY_PATH changes in subprocesses (#68, Gustavo Carneiro)

## 0.16.0 (2021-12-05)

- make the capture max line length configurable and change the default
  from 64K to 16M (#56)
- Add config option to change prefix of subprocess stream lines (#58, eelkeh)

## 0.15.1 (2021-11-19)

- Fix a bug in the --validate option (#57, Leonid Repin)

## 0.15.0 (2021-11-10)

- Allow emails to be html formatted
- Fix an error when reading cmd output with huge lines (#56)

## 0.14.0 (2021-10-04)

- Sentry: increase the size of messages before getting truncated #54
- Sentry: allow specifying the environment option #53
- Minor fixes

## 0.13.1 (2021-08-10)

- unicode fixes for the exe binary version

## 0.13.0 (2021-06-28)

- Add ability for one config file to include another one #38
- Add shell command reporting ability (Hannes Hergeth, #50)

## 0.12.2 (2021-05-31)

- constrain ruamel.yaml to version 0.17.4 or below, later versions are buggy

## 0.12.1 (2021-05-30)

- blacklist ruamel.yaml version 0.17.5 in requirements #47

## 0.12.0 (2021-04-22)

- web: don't crash when receiving a web request without Accept header (#45)
- add env_file configuration option (Alessandro Romani, #43)
- email: add missing Date header (#39)

## 0.11.2 (2020-11-29)

- Add back a self contained binary, this time based on PyInstaller

## 0.11.1 (2020-07-29)

- Fix email reporting when multiple recipients given

## 0.11.0 (2020-07-20)

- reporting: add a failure reason line at the top of sentry/email (#36)
- mail: new tls, startls, username, and password options (#21)
- allow jobs to run as a different user (#18)
- Support timezone schedule (#26)

## 0.10.1 (2020-06-02)

- Minor bugfixes

## 0.10.0 (2019-11-03)

- HTTP remote interface, allowing to get job status and start jobs on demand
- Simple Linux binary including all dependencies (built using PyOxidizer)

## 0.10.0b2 (2019-10-26)

- Build Linux binary inside Docker Ubuntu 16.04, so that it is compatible with
  older glibc systems

## 0.10.0b1 (2019-10-13)

- Build a standalone Linux binary, using PyOxidizer
- Switch from raven to sentry-sdk

## 0.9.0 (2019-04-03)

- Added an option to just check if the yaml file is valid without running the scheduler.
- Fix missing `body` in the schema for sentry config

## 0.8.1 (2018-10-16)

- Fix a bug handling `@reboot` in schedule (#22)

## 0.8.0 (2018-05-14)

- Sentry: add new `extra` and `level` options.

## 0.7.0 (2018-03-21)

- Added the `utc` option and document that times are utc by default (#17);
- If an email body is empty, skip sending it;
- Added docker and k8s example.

## 0.6.0 (2017-11-24)

- Add custom Sentry fingerprint support
- Ability to send job metrics to statsd (thanks bofm)
- `always` flag to consider any cron job that exits to be failed
  (thanks evanjardineskinner)
- `maximumRetries` can now be `-1` to never stop retrying (evanjardineskinner)
- `schedule` can be the string `@reboot` to always run that cron job on startup
  (evanjardineskinner)
- `saveLimit` can be set to zero (evanjardineskinner)

## 0.5.0

- Templating support for reports
- Remove deprecated smtp_host/smtp_port

## 0.4.3 (2017-09-13)

- Bug fixes

## 0.4.2 (2017-09-07)

- Bug fixes

## 0.4.1 (2017-08-03)

- More polished handling of configuration errors;
- Unit tests;
- Bug fixes.

## 0.4.0 (2017-07-24)

- New option `executionTimeout`, to terminate jobs that get stuck;
- If a job doesn't terminate gracefully kill it.  New option `killTimeout`
  controls how much time to wait for graceful termination before killing it;
- Switch parsing to strictyaml, for more user friendly parsing validation error
  messages.

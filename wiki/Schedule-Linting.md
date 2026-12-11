# Schedule linting

cronstable lints every cron schedule at load time. After the parser accepts an expression, the linter flags likely mistakes and behavior to check, including schedules that can never run again.

Config loading, the HTTP API, the [terminal dashboard](Terminal-Dashboard), and the `cronstable explain` command share the rules in `cronstable/croninfo.py` (`lint_schedule`).

## Findings

Each finding has a stable `code`, a `level`, and a one-line `message`. A `warning` marks a probable mistake; a `note` explains behavior that may be intentional.

| Code | Level | What it means |
|------|-------|---------------|
| `never-fires` | warning | The schedule has no future occurrence: a fixed year in the past, or a date that never exists (`0 0 30 2 *`). The job stays loaded but never runs. |
| `day-fields-both-restricted` | warning | Day-of-month and day-of-week are both restricted. In cronstable, a day must satisfy **both** (`0 0 13 * 5` is Friday the 13th). Classic Vixie cron instead fires when *either* matches, so a schedule imported from a system crontab fires less often here than it did there. See [Schedules and Timezones](Schedules-and-Timezones). |
| `uneven-step` | warning | A `*/n` or `H/n` step where `n` does not divide the field's span. `*/7` in the minute field fires at :56 and then :00 four minutes later, because star steps restart at the wrap. |
| `uneven-step` (day-of-month) | note | Any `*/n` day-of-month step: values restart at day 1 every month and month lengths differ, so `*/2` is not "every 48 hours". |
| `skipped-months` | warning | The smallest selected day of month never occurs in one of the selected months (`0 0 31 1,4 *` never fires in April), so that month is skipped entirely. |
| `leap-day-only` | note | February runs can only match day 29, which exists only in leap years. |
| `dst-skipped-time` | note | The scheduled wall time falls in a spring-forward gap of the job's time zone (with the actual date, such as `2027-03-14` for `America/New_York`). The run is *not* lost: it fires at the shifted wall time. |
| `dst-repeated-time` | note | The scheduled wall time occurs twice on a fall-back date. The run fires on the first occurrence only. |
| `hashed-slot` | note | The schedule uses the [`H` hash form](Hashed-Schedules). The note names the exact expression it resolved to for this job, and states that renaming the job re-hashes the slot. |

The DST rules run in the job's frame: its explicit `timezone:`, or the host's local clock for a `utc: false` job without one, where the notes name the host's own transitions and so depend on the machine running the lint. A fixed-offset frame like UTC never transitions. The rules are also skipped for schedules with unrestricted hours, which fire straight through a transition with nothing to call out.

## Where findings appear

- **Config load.** Every finding is logged when the job parses (`warning` findings at `WARNING`, `note` findings at `INFO`), so the load or reload that introduces a risky schedule says so immediately:

  ```
  WARNING:cronstable.config:job 'parked': schedule '0 0 1 1 * 2020': [never-fires] no future runs: the last year in this schedule is 2020
  ```

- **The HTTP API.** `GET /jobs` carries each job's findings verbatim (`schedule_findings`, a list of `{code, level, message}`) plus a computed `never_fires` boolean. `GET /status` marks dead schedules with `never_fires: true` (and says `no future runs (check the schedule)` in the plain-text form). `GET /schedule/preview` lints arbitrary expressions before they become jobs. See [HTTP API](HTTP-API).
- **The terminal dashboard.** The schedule preview (`x`) lints as you type, and a job's schedule drawer shows findings in the job's own time zone, so DST notes carry real dates. See the [terminal dashboard](Terminal-Dashboard).
- **The command line.** `cronstable explain` prints the findings for one expression, with no daemon running. See the [`explain` subcommand](CLI-Reference#the-explain-subcommand).

## Schedules that never run

A `never-fires` finding does not reject the configuration: existing configs may use a past year (`schedule: "0 0 1 1 * 2020"`) to disable a job. Besides the load-time warning, the scheduler logs once per load or reload when it removes such a schedule from its fire index:

```
WARNING:cronstable:job 'parked': schedule '0 0 1 1 * 2020' has no future runs; update the schedule or disable the job (status: never_fires)
```

Status responses report `never_fires` until the schedule changes. To disable a job explicitly, use `enabled: false`.

## Linting expressions before they become jobs

`cronstable explain` parses, describes, previews, and lints any expression from a shell. It runs the scheduler's engine itself, so it needs no running daemon and no configuration file:

```shell
$ cronstable explain '30 2 * * *' --tz America/New_York -n 2
Expression:  30 2 * * *
Description: At 02:30, every day

Lint:
  note    [dst-skipped-time] on 2027-03-14, clocks move forward past 02:30 in America/New_York. Cronstable moves this run forward by the clock change instead of skipping it

Next runs (America/New_York):
  2026-12-11T02:30:00-05:00  Fri
  2026-12-12T02:30:00-05:00  Sat
```

Findings leave the command's exit status at `0`. The status is `1` when cronstable rejects the expression. See the [`explain` subcommand](CLI-Reference#the-explain-subcommand) for every option.

Against a running daemon, `GET /schedule/preview?expr=<expression>&tz=<zone>&count=<n>` does the same with the daemon's own engine, the same engine the sandboxes use. See [HTTP API](HTTP-API) for the full response shape, which `cronstable explain --json` prints too. AI agents get the same payload through the `cron_validate_schedule` and `cron_explain_schedule` [MCP tools](MCP).

## Explaining one instant instead of a whole schedule

The linter judges a schedule in the abstract. `GET /schedule/why` judges it against one concrete timestamp, decomposing the match test field by field ("day-of-week Tuesday is not in Monday and Friday") with notes for the AND day rule and DST effects at that instant. See [Why Didn't It Run?](Why-No-Run).

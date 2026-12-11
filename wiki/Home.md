# the cronstable™ wiki

cronstable is an asyncio-based job scheduler for Linux, macOS, and Windows. Define jobs in YAML or load [classic Vixie crontabs](Classic-Crontabs). It supports failure notifications, retries with exponential backoff, statsd and Prometheus metrics, and an optional HTTP control API with a [web dashboard](Web-Dashboard) to monitor and control jobs. To try the dashboard without installing anything, open the [live demo](https://demo.cronstable.com).

An optional [durable state store](Durable-State) preserves run history across restarts and enables missed-run catch-up, job state, and [DAG workflows](Orchestration-and-DAGs). The [MCP server](MCP) lets AI agents inspect the daemon and, with control enabled, act on jobs and DAGs.

When one instance is not enough, opt-in [clustering and leader election](Clustering-and-Leader-Election) coordinates which replicas run scheduled jobs. Choose mTLS gossip or a lease backed by Kubernetes, etcd, or a shared filesystem. Execution guarantees depend on the backend and each job's cluster policy.

The daemon runs in the foreground, logs to stdout/stderr, and supports arbitrary time zones, which suits Docker, Kubernetes, and 12-factor deployments.

cronstable is a fork of [gjcarneiro/yacron](https://github.com/gjcarneiro/yacron) (by Gustavo Carneiro), continuing development from version 0.19.

## Contents

Use the sidebar for the full index, or browse these sections:

- **Getting Started**: [Installation](Installation) · [Command-Line Reference](CLI-Reference) · [Running on Windows](Running-on-Windows) · [Windows Service](Windows-Service) · [Windows MSI](Windows-MSI) · [Importing from Task Scheduler](Importing-Task-Scheduler) · [Production and Container Deployment](Production-Deployment)
- **Configuration**: [Configuration Reference](Configuration-Reference) · [Classic Crontabs](Classic-Crontabs) · [Schedules and Timezones](Schedules-and-Timezones) · [Business-Day Schedules](Business-Day-Schedules) · [Schedule Linting](Schedule-Linting) · [Hashed Schedules (H)](Hashed-Schedules) · [Commands and Environment](Commands-and-Environment) · [Environment-Variable Interpolation](Environment-Variable-Interpolation) · [Output Capturing](Output-Capturing) · [Includes, Defaults, and Multi-File Config](Includes-and-Defaults) · [Logging Configuration](Logging-Configuration)
- **Job Behavior**: [Concurrency and Timeouts](Concurrency-and-Timeouts) · [Resource Pools](Resource-Pools) · [Result Verification](Result-Verification) · [Failure Detection and Retries](Failure-Detection-and-Retries) · [Pausing Jobs](Pausing-Jobs) · [Late-Run Detection (SLA)](Late-Run-Detection) · [Resource Monitoring](Resource-Monitoring) · [Resource Limits](Resource-Limits) · [Durable State](Durable-State) · [Orchestration and DAGs](Orchestration-and-DAGs) · [Workflow Recovery](Workflow-Recovery) · [Clustering and Leader Election](Clustering-and-Leader-Election) · [Job-Set ID](Job-Set-ID)
- **Integrations**: [Reporting (Mail, Sentry, Shell, Webhook, Push, Event Log)](Reporting) · [Push Notifications](Push-Notifications) · [Pairing from the Terminal](Terminal-Pairing) · [Windows Event Log](Windows-Event-Log) · [Metrics with Prometheus](Metrics-with-Prometheus) · [Metrics with statsd](Metrics-with-Statsd) · [HTTP Control API](HTTP-API) · [LAN Discovery (Bonjour/mDNS)](LAN-Discovery) · [Listener TLS](Listener-TLS) · [Cryptographic Profiles](Cryptographic-Profiles) · [Calendar Export (iCal)](Calendar-Export) · [Status Badges](Status-Badges) · [Schedule Pressure](Schedule-Pressure) · [Duplicate Schedule Detection](Duplicate-Schedule-Detection) · [Suggest a Slot](Suggest-a-Slot) · [Why Didn't It Run?](Why-No-Run) · [Web Dashboard](Web-Dashboard) · [Terminal Dashboard](Terminal-Dashboard) · [MCP Server (Model Context Protocol)](MCP)
- **Reference and Development**: [Architecture and Internals](Architecture-and-Internals) · [MCP Server Design](MCP-Server-Design) · [Release Pipeline](Release-Pipeline) · [Cryptographic Inventory](Cryptographic-Inventory) · [Performance Benchmarks](Performance-Benchmarks) · [Troubleshooting and FAQ](Troubleshooting)

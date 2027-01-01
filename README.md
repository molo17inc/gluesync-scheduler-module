# Gluesync Chronos module (Chronos)

A scheduling module for Gluesync pipelines, allowing automated execution of pipeline operations based on cron schedules. (aka Chronos)

![Version](https://img.shields.io/badge/version-1.0.0-blue)
![License](https://img.shields.io/badge/license-Dual-green)

A backend service that provides a set of REST APIs for scheduling and managing cron jobs to automate Gluesync tasks, including starting/stopping entities and pipelines, as well as running snapshots.

## Versioning

The project follows [Semantic Versioning](https://semver.org/) (SemVer) for version numbering. The version is automatically managed during the CI/CD build process and is included in the application's output at startup.

### How Versioning Works

1. **Build Process**:
   - The version is extracted from the Git tag during the CI/CD build process
   - A `VERSION` file is created with the version string
   - The file is included in the Docker image at `/app/VERSION`

2. **Runtime**:
   - The application reads the version from the `VERSION` file at startup
   - If the file doesn't exist, it defaults to `0.0.0-dev`
   - The version is displayed in the application logs at startup

3. **Version Display**:

   ```text
   ================================================================================
   Gluesync Chronos module v1.2.3
   ================================================================================
   ```

### Version File Location

- **Linux Containers**: `/app/VERSION`
- **Windows Containers**: `C:\app\VERSION`

## Features

- **Comprehensive REST API**: Full CRUD operations for scheduled jobs
- **Flexible Job Scheduling**: Choose between user-friendly schedule format or standard cron expressions
- **In-Memory Job Scheduling**: Uses APScheduler for reliable job execution in containerized environments
- **Configurable Settings**: Store and retrieve application settings via API, including timezone configuration
- **Multiple Task Types**:
  - Start/stop entities
  - Start/stop entire pipelines
  - Start/stop entity groups
  - Schedule snapshots for entities, pipelines, or groups
  - Run a Query Studio SQL query (`query_studio`) on schedule, platform event, or webhook
  - Validate entities with the CoreHub Validator (`entity_validate`), optionally reconciling the target
  - Rebuild the Enterprise brain schema graph (`brain_reindex`)
  - Back up Core Hub to Gluesync Connect (`corehub_backup`)
  - Start or stop the transactions audit of a pipeline or of groups (`pipeline_audit_start`, `pipeline_audit_stop`, `pipeline_audit_group_start`, `pipeline_audit_group_stop`)
  - Purge old transactions audit rows (`pipeline_audit_purge`)
  - More task types can be easily added
- **Job Management**: View, create, update, disable/enable, and delete scheduled jobs
- **Containerized Deployment**: Docker support for easy deployment
- **CoreHub Integration**: Direct SDK integration with Gluesync CoreHub for secure authentication and communication

## Prerequisites

- Python 3.8+
- Gluesync Core Hub instance

## Job Scheduling Architecture

The module uses APScheduler for reliable in-memory job scheduling, which is particularly well-suited for containerized environments:

- **In-Memory Scheduler**: Jobs are stored and executed in memory, eliminating the need for system crontab access
- **Persistent Storage**: Job definitions are stored in the database for persistence across restarts
- **Automatic Recovery**: On application startup, all enabled jobs are automatically loaded from the database into the scheduler
- **Timezone Support**: Each job runs in its own IANA timezone (`timezone_name`); jobs created without one use the configured `timezone` setting
- **Detailed Logging**: Each job execution is logged with timestamps and results

This architecture ensures that jobs continue to run reliably even in containerized environments where traditional cron services may not be available or may lose state between container restarts.

## Project Structure

The project follows a standard Python package structure:

```python
gluesync-scheduler-module/
├── gluesync_scheduler/         # Main package directory
│   ├── api/                   # API endpoints and routers
│   ├── cli/                   # Command-line interfaces
│   ├── config/                # Configuration settings
│   ├── core/                  # Core application logic
│   ├── db/                    # Database models and connections
│   ├── models/                # Data models and schemas
│   ├── services/              # Business logic services
│   └── utils/                 # Utility functions
├── tests/                     # Test directory
├── data/                      # Data storage directory
├── logs/                      # Log files directory
├── main.py                    # Main entry point
├── run_scheduler.py           # Script to run the scheduler
├── setup.py                   # Package setup file
└── requirements.txt           # Dependencies
```

## Installation

### Local Development

1. Clone the repository:

   ```bash
   git clone https://gitlab.com/molo17-public/gluesync/gluesync-scheduler-module.git
   cd gluesync-scheduler-module
   ```

2. Create a virtual environment and activate it:

   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows, use `venv\Scripts\activate`
   ```

3. Install the package in development mode:

   ```bash
   pip3 install -e .
   ```

4. Run the application:

   ```bash
   python3 run_scheduler.py
   ```

### Docker Deployment

1. Build the Docker image:

   ```bash
   docker build -t gluesync-scheduler-module:latest .
   ```

2. Run the container:

   ```bash
   docker run -p 1717:1717 -e GLUESYNC_HOST=http://your-core-hub:1717 gluesync-scheduler-module:latest
   ```

## Verifying an image

The GA images released after 0.3.9 and the beta images after 0.1.79 are signed: the Linux, the Debian and the Windows
ones. Check one with [cosign](https://docs.sigstore.dev/cosign/) 3 and the public key in this repository,
[`cosign.pub`](cosign.pub):

```bash
cosign verify --key cosign.pub molo17/gluesync-chronos:<version>
```

With cosign 2.6, add `--new-bundle-format`. The command fails when the image has no signature or was not signed by
MOLO17's key. Alpha images are not signed.

## Configuration

Configure the application using environment variables:

| Variable                                | Description                                                                                                                                                                                          | Default                    |
| --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------- |
| `GLUESYNC_HOST`                         | URL of the Gluesync Core Hub (dynamically updated from SDK discovery if available)                                                                                                                   | `http://localhost:1717`    |
| `HOST`                                  | Host to bind the API server                                                                                                                                                                          | `0.0.0.0`                  |
| `PORT`                                  | Port to bind the API server                                                                                                                                                                          | `1717`                     |
| `DEBUG`                                 | Enable debug mode for Uvicorn server logs                                                                                                                                                            | `False`                    |
| `LOG_LEVEL`                             | Application logging level (DEBUG, INFO, WARNING, ERROR)                                                                                                                                              | `INFO`                     |
| `DB_URL`                                | Database connection URL                                                                                                                                                                              | `sqlite:///./scheduler.db` |
| `DATA_DIR`                              | Directory for storing application data                                                                                                                                                               | `/app/data`                |
| `ENTITY_START_TIMEOUT`                  | Timeout in seconds for entity start operations                                                                                                                                                       | `2`                        |
| `ALLOWED_ORIGINS`                       | CORS allowed origins (comma-separated)                                                                                                                                                               | `*`                        |
| `CRONTAB_USER`                          | User for crontab operations (None for current user)                                                                                                                                                  | `None`                     |
| `CHRONOS_SDK_TOKEN_REFRESH_ON_401`      | Whether to automatically refresh the SDK token on 401 Unauthorized and retry outbound CoreHub calls exactly once. When `False`, a run without a token still asks for a login, but is not sent again | `True`                     |
| `CHRONOS_COREHUB_TIMEOUT`               | Seconds Chronos waits for Core Hub to answer a request that sets no timeout of its own (pipeline commands)                                                                                           | `300`                      |
| `CHRONOS_COREHUB_RETRIES`               | How many times a command Core Hub answered with 502 or 503 is sent again (after 1 s, 2 s, ...)                                                                                                       | `2`                        |
| `SCHEDULER_INTERNAL_HTTP_TIMEOUT`       | Seconds a job waits for Chronos's own internal route; keep it above `CHRONOS_COREHUB_TIMEOUT`. A redo waits `CHRONOS_REDO_PAUSE_TIMEOUT` longer for each entity or group                                                                                                        | `900`                      |
| `CHRONOS_INTERNAL_TOKEN`                | Token on Chronos's calls to its internal `/api/pipelines/*` API; unset: generated in `<DATA_DIR>/.internal-token`                                                                                    | `_(generated)_`            |
| `CHRONOS_REDO_PAUSE_TIMEOUT`            | Maximum seconds, from the stop, to read the entities and wait for them to leave the Active state (Hold, Error, or Warning accepted) before issuing a redo command. See [Pause before redo](#pause-before-redo).                        | `60`                       |
| `CHRONOS_REDO_POLL_INTERVAL`            | Seconds between CoreHub reads (the entity list until it answers, then `entities-status`) while polling for entities to leave the Active state (Hold, Error, or Warning accepted) before a redo. See [Pause before redo](#pause-before-redo). | `5`                        |
| `CHRONOS_HEALTH_CHECK_ENABLED`          | Whether the periodic CoreHub connection health check is enabled. See [Connection health check](#connection-health-check).                                                                            | `true`                     |
| `CHRONOS_HEALTH_CHECK_INTERVAL_SECONDS` | Seconds between CoreHub health check calls (`GET /authentication/me`). See [Connection health check](#connection-health-check).                                                                      | `300`                      |
| `CHRONOS_HEALTH_CHECK_TIMEOUT_SECONDS`  | HTTP timeout in seconds for each health check call.                                                                                                                                                  | `10`                       |
| `CHRONOS_RUN_AS`                        | Container user: `root` or `gluesync` (uid/gid 1017). Unset = automatic, see [Container user](#container-user). Not read by the app, only by `entrypoint.sh`. | automatic |
| `TZ`                                    | Preferred timezone environment variable for job scheduling. If set, it takes precedence over `TIMEZONE`.                                                                                             | `UTC`                      |
| `TIMEZONE`                              | Deprecated timezone environment variable for job scheduling. Used only as fallback when `TZ` is not set.                                                                                             | `UTC`                      |
| `CHRONOS_RUN_EVENTS_ENABLED`            | Report runs to Core Hub as run events (`gluesync.chronos.run.*`). See [Run events and initiator](#run-events-and-initiator-core-hub-234-gs-1495). | `true` |
| `CHRONOS_RUN_EVENTS_TIMEOUT`            | Seconds Chronos waits for Core Hub to accept one run event | `5` |
| `CHRONOS_RUN_EVENTS_RETRY_AFTER`        | Seconds before Chronos tries again a Core Hub without the run-events endpoint (404, 405, 501), that refused the token role (403) or answered 2xx without a run-events reply | `600` |
| `CHRONOS_RUN_EVENTS_AUTH_RETRY_AFTER`   | Seconds before Chronos tries again after a 401 when the module token has not changed (a changed token is retried at once) | `60` |

### Container user

The image starts as root and `entrypoint.sh` decides who runs Chronos. New installs run as `gluesync` (uid/gid 1017, the same user as the Core Hub image, so the files of volumes shared between the two have one owner). Existing installs keep running as root, because their data directory (the `./data/chronos` bind mount) and logs are root-owned and Chronos could not write to them after a privilege drop.

Decision order:

1. Not started as root (Podman rootless with `userns_mode: keep-id:uid=1017,gid=1017`, Kubernetes `runAsUser`, `docker run --user`): Chronos runs as that user and nothing is chowned.
2. `CHRONOS_RUN_AS=root` or `CHRONOS_RUN_AS=gluesync`. `gluesync` migrates a root install: it chowns the data and log directories to 1017 and drops privileges. Any other value is ignored with a warning.
3. The marker file `/app/data/.chronos-run-as` (`root` or `gluesync`), written by an earlier start. For `gluesync`, entries that are not owned by 1017 yet are chowned again at each start.
4. No marker: a data directory with any content (besides `lost+found`) is an existing install and runs as root; an empty one is a new install and runs as `gluesync`. The decision is written to the marker, so a restart never changes it.

The start never fails because of this. A failed chown or a read-only data volume only logs a warning, and when uid 1017 would not be able to write the data and log directories, or cannot read a file of `/opt/gluesync/shared` (license, security config, certificate; for example a root-owned `0600` key placed before Core Hub's first chown), Chronos runs as root for that start and says so. The marker is kept, so the next start drops to 1017 once the problem is gone. With `CHRONOS_RUN_AS=gluesync` an unreadable shared file is only a warning.

Chronos writes only to `DATA_DIR` (SQLite files), `LOG_DIR`/`CRON_LOG_DIR` (logs) and `/tmp`; everything else in the image is read-only for uid 1017. To go back to root, set `CHRONOS_RUN_AS=root` (the marker is updated).

### Gluesync SDK Configuration

Additional environment variables for the Gluesync SDK integration:

| Variable                     | Description                               | Default                                   |
| ---------------------------- | ----------------------------------------- | ----------------------------------------- |
| `GLUESYNC_LICENSE_FILE`      | Path to the Gluesync license file         | `gs-license.dat`                          |
| `SSL_ENABLED`                | Whether to use SSL for CoreHub connection | `False`                                   |
| `SSL_SKIP_VERIFY`            | Skip SSL certificate verification         | `True`                                    |
| `GLUESYNC_SECURITY_CONFIG`   | Path to security configuration file       | `/opt/gluesync/data/security-config.json` |
| `GLUESYNC_KEYSTORE_PATH`     | Path to JKS keystore file for SSL         | `None`                                    |
| `GLUESYNC_KEYSTORE_PASSWORD` | Password for JKS keystore                 | `None`                                    |

> **Note**: The module identifier (`GLUESYNC_MODULE_TAG`) is hardcoded as `chronos` and cannot be changed externally.

### Authorization / user role enforcement

Chronos protects its `/api/jobs/*`, `/api/triggers/*` management routes and
`/api/settings/*` endpoints by
resolving the caller's identity via CoreHub's `GET /auth/me` on each
request (with a short-lived cache) and rejecting requests that do not
carry a valid `gs-auth` session cookie or `Authorization: Bearer` JWT.
See [`docs/auth-plan.md`](docs/auth-plan.md) for the full design.

Browsers reach chronos through the same origin as CoreHub (Traefik),
so the `gs-auth` cookie set at login is forwarded automatically.
CLI / script callers must send `Authorization: Bearer <jwt>` themselves.

| Variable                       | Description                                                                                                                         | Default   |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------- | --------- |
| `CHRONOS_AUTH_CACHE_TTL`       | TTL (seconds) for cached `/auth/me` lookups. Revoke-latency ≤ this value.                                                           | `30`      |
| `CHRONOS_AUTH_TIMEOUT_MS`      | httpx timeout for outbound `/auth/me` calls.                                                                                        | `5000`    |
| `CHRONOS_COREHUB_URL_OVERRIDE` | Force the base URL used for `/auth/me` instead of relying on SDK discovery.                                                         | _(unset)_ |
| `CHRONOS_AUTH_FAIL_OPEN`       | **DEBUG ONLY.** When `true`, every request is accepted as SUPER_ADMIN. Logs a warning on every request. Never enable in production. | `false`   |

Permission matrix (mirrors CoreHub `UserRole` + gluesync-nodejs-monorepo UI):

| Guard                                               | SUPER_ADMIN | MANAGER | MONITOR | VIEWER | EXTERNAL_MODULE |
| --------------------------------------------------- | ----------- | ------- | ------- | ------ | --------------- |
| Read jobs / read settings (`current_user`)          | ✅          | ✅      | ✅      | ✅     | ✅              |
| Run / enable / disable schedule (`require_control`) | ✅          | ✅      | ✅      | ❌     | ❌              |
| Create / edit / delete schedule (`require_manage`)  | ✅          | ✅      | ❌      | ❌     | ❌              |
| Change chronos configuration (`require_config`)     | ✅          | ✅      | ❌      | ❌     | ❌              |

The legacy `/api/pipelines/*` routes are chronos-internal (invoked by
the scheduler, chained events and the CLI job runner). They are not
protected by user roles but by `verify_localhost`: the caller must be on a
private network **and** send `X-Chronos-Internal-Token`, a per-installation
token (`CHRONOS_INTERNAL_TOKEN`, or generated in `<DATA_DIR>/.internal-token`).
Set `CHRONOS_INTERNAL_TOKEN` when `SCHEDULER_INTERNAL_HOST` points at another
container. Core Hub callbacks to `/api/webhooks/platform-event` carry
`X-Chronos-Webhook-Secret`, derived from the trigger flow's secret token, and
are refused without it.

You can set these in a `.env` file in the project root.

## Running Locally and Testing with Postman

To run the Gluesync Chronos module (aka Chronos) locally and test the API with Postman, follow these steps:

### Setup Prerequisites

- Ensure Docker is installed on your machine.
- Ensure Python is installed on your machine.

### Environment Setup

1. **Set Up Environment Variables**:

   Create a `.env` file in the root of your project directory with the following content:

   ```text
   GLUESYNC_LICENSE_FILE=gs-license.dat
   GLUESYNC_MODULE_TAG=chronos
   SSL_ENABLED=False
   GLUESYNC_SECURITY_CONFIG=/path/to/security-config.json
   DB_URL=sqlite:///./data/test_scheduler.db
   DEBUG=True
   GLUESYNC_HOST=http://localhost:8080
   CRONTAB_USER=$USER
   HOST=0.0.0.0
   FIRE_ONCE=False
   ```

   **Note**: Set `FIRE_ONCE=True` to have jobs automatically disabled after their first execution. The scheduler will retry connecting to CoreHub indefinitely until successful, with waits that grow to 20 seconds and are partly random.

### Running the Application

1. **Build and Run the Docker Container**:

   Use Docker to build and run the project with the following commands:

   ```bash
   docker build -t gluesync-scheduler-module .
   docker run -p 8080:8080 --env-file .env gluesync-scheduler-module
   ```

   This will start the application, and it should be accessible on `http://localhost:8080`.

### Database Migrations

The Gluesync Chronos module automatically runs database migrations during startup, so you don't need to run them manually when starting the application. However, if you're upgrading an existing installation or need to run migrations separately, the project includes migration scripts for all schema changes.

#### Running Migrations Manually

```bash
# Run all migrations
./migrations/run_migrations.sh

# Specify a custom database URL
./migrations/run_migrations.sh --db-url sqlite:///path/to/your/database.db
```

#### Running Migrations in Docker

```bash
# Run all migrations inside the container
docker exec [container_name] ./migrations/run_migrations.sh
```

Current migrations:

- `migrate_add_settings_table.py`: Adds the settings table for configuration storage

### Testing the API with Postman

1. **Test with Postman**:

   Open Postman and create a new request.

   Set the request URL to `http://localhost:8080/your-endpoint`.

   Choose the appropriate HTTP method (GET, POST, etc.) and set any required headers or body data.

   Send the request and observe the response.

2. **Verify Logs and Outputs**:

   Check the terminal for logs to ensure the application is running correctly.

   If there are any issues, verify the Docker logs for more details.

## Settings Management

The module includes a settings management system that allows you to configure application settings through the API. Settings are stored in the database and persist across application restarts.

### Available Settings

| Setting Key | Description                       | Default                                                   |
| ----------- | --------------------------------- | --------------------------------------------------------- |
| `timezone`  | Timezone used for scheduling jobs | Value from `TZ` env var, or `TIMEZONE` if `TZ` is not set |

### Settings API Endpoints

#### Get All Settings

```http
GET /api/settings/
```

Returns a list of all configured settings.

#### Get a Specific Setting

```http
GET /api/settings/{key}
```

Retrieve a specific setting by its key.

#### Update a Setting

```http
PUT /api/settings/{key}
```

Update the value of a specific setting.

**Request Body**:

```json
{
  "value": "America/New_York",
  "description": "Updated timezone description" // Optional
}
```

#### Create a New Setting

```http
POST /api/settings/
```

Create a new custom setting.

**Request Body**:

```json
{
  "key": "custom_setting",
  "value": "custom_value",
  "description": "A custom application setting" // Optional
}
```

### Environment Variable Override

If no `timezone` setting exists in the database, the initial value is taken from environment variables (with `TZ` preferred and `TIMEZONE` used only as a deprecated fallback). Subsequent changes to the `timezone` setting via the API are persisted in the database and are not automatically overridden by environment variables on restart.

By following these steps, you should be able to run the project locally and test the API using Postman. If you encounter any issues, feel free to ask for further assistance!

## API Documentation

Once the application is running, you can access the Swagger UI documentation at:

```plaintext
http://localhost:1717/docs
```

Or ReDoc at:

```plaintext
http://localhost:1717/redoc
```

### API Endpoints

| Endpoint                    | Method   | Description                                             |
| --------------------------- | -------- | ------------------------------------------------------- |
| `/api/jobs`                 | `GET`    | List all scheduled jobs                                 |
| `/api/jobs/{job_id}`        | `GET`    | Get a specific job                                      |
| `/api/jobs`                 | `POST`   | Create a new scheduled job                              |
| `/api/jobs/{job_id}`        | `PUT`    | Update an existing job                                  |
| `/api/jobs/{job_id}`        | `DELETE` | Delete a job                                            |
| `/api/jobs/{job_id}/run`    | `POST`   | Manually trigger a job                                  |
| `/api/jobs/{job_id}/status` | `PATCH`  | Enable/disable a job                                    |
| `/api/settings`             | `GET`    | List all settings                                       |
| `/api/settings/{key}`       | `GET`    | Get a specific setting                                  |
| `/api/settings`             | `POST`   | Create a new setting                                    |
| `/api/settings/{key}`       | `PUT`    | Update a setting                                        |
| `/api/query-studio/agents`  | `GET`    | List Query Studio agents from CoreHub (UI agent picker) |

## Query Studio on event (`query_studio`)

Chronos can run a Query Studio SQL query when a scheduled job (cron), a platform-event trigger flow, or an incoming webhook trigger flow fires.

Stored fields:

- `pipeline_id` — pipeline that hosts the target agent
- `agent_id` — Query Studio agent to execute against
- `query_sql` — SQL text (do **not** put SQL on the crontab command line). Required for a **custom query**. For a **saved query** this is a snapshot of the SQL at save time (the UI always sends it).
- `saved_query_id` — optional CoreHub saved-query id. When set, Chronos targets that saved query rather than custom SQL only.
- `query_read_only` — default `true`. Query Studio is read-only (SELECT) unless the user opts into writes. `false` allows UPDATE/INSERT/DELETE via Hub SafetyGate; the UI **must** require an explicit acknowledgment of harm before sending `query_read_only: false`.

A Query Studio task can target either:

- **Custom SQL**: `saved_query_id` null, `query_sql` required
- **Saved query**: `saved_query_id` set; `query_sql` is stored as a snapshot. If Hub is reachable, Chronos executes the live SQL from `GET {corehub}/query-studio/saved-queries/{id}` (and Hub `agentId` when present). On 404/403/failure it falls back to the stored snapshot. If both the live query and the snapshot are missing, the job fails.

On fire, Chronos calls CoreHub:

```http
POST {corehub}/query-studio/pipelines/{pipelineId}/agents/{agentId}/execute
Authorization: Bearer <SDK JWT>
Content-Type: application/json

{"sql": "<query text>", "options": {"readOnly": <query_read_only>}}
```

`readOnly: true` (the default) is SELECT-only. `readOnly: false` is writable DML and must be user-commanded with UI harm acknowledgment — Chronos does not always send writable.

HTTP 2xx with Hub `status` `ERROR` (failed query) is treated as a Chronos job failure. The Hub call uses a 120 second timeout.

The Control Plane Scheduler UI should bind:

- an **agent picker** to `agent_id` (Chronos `GET /api/query-studio/agents` proxies CoreHub `GET /query-studio/agents`)
- a **saved-query picker** to `saved_query_id` (optional; omit for custom SQL)
- a **SQL code editor** to `query_sql` (custom SQL, or snapshot when targeting a saved query)
- a **read-only toggle** to `query_read_only` (default on; turning it off requires harm acknowledgment)

## Entity validation (`entity_validate`)

Chronos can ask the CoreHub Validator (data comparison) to compare one or more entities between source and target, on schedule, on a platform event, or from a webhook trigger flow.

Stored fields:

- `pipeline_id` — pipeline the entities belong to
- `entity_ids` — one or more entities to validate (required); each entity is validated sequentially
- `validation_reconcile` — default `false`. When `true`, every difference found is written back to the target (`reconcileAll`). When `false`, a run that finds differences **fails the job** and the difference breakdown becomes the job's `last_error_message`.
- `validation_mode` — default `full` (what every job did before the field existed; existing jobs, chained events and trigger flow events read `full` after the upgrade). One of:
  - `full` — compare every row, as described below.
  - `count_only` — only count the rows of source and target, without reading them (the Validator's *Count only*). The job **fails when the counts differ**, with both counts and Core Hub's explanation in `last_error_message` (for example when a target filter or a UDF keeps rows off the target: Core Hub's `COUNT_NOT_PREDICTABLE`). Cannot be combined with `validation_reconcile: true` (rejected with 422/400).
  - `saved_settings` — run with the Validator settings saved for each entity (key, columns, mapping, options, WHERE conditions), read from `GET {corehub}/data-comparison/settings?pipelineId=&entityId=` at every run, so editing them in the Validator changes what the next scheduled run compares. A saved WHERE condition left null is the entity's own filter: Chronos sends the one from `defaults` in its place, and a blank one stays blank (no filter). An entity with no saved settings gets a plain `full` run (not `defaults`) and the job message says so. When the saved options are *Count only*, the run is judged as `count_only` and `validation_reconcile` is skipped, with a note in the message. Chained entities are not supported: Chronos sends no `tableId`.

On fire, Chronos calls CoreHub:

```http
POST {corehub}/data-comparison/runs
{"pipelineId": "<pipeline>", "entityId": "<entity>"}
```

`count_only` adds `"options": {"countOnly": true}`; `saved_settings` adds the saved fields with `"saveSettings": false`, so an automated run never overwrites them.

CoreHub resolves the source/target agents and the primary-key comparison key from the entity definition. Chronos then polls `GET {corehub}/data-comparison/runs/{jobId}` until the run is terminal:

- a count-only run (`countOnly` in the run summary) → success when `rowCountDifference` is `0`, else failure with both counts; never reconciled
- `COMPLETED` (no differences) → success
- `COMPLETED_WITH_WARNINGS` and `validation_reconcile: true` → `POST {corehub}/data-comparison/runs/{jobId}/reconciliation` with `{"reconcileAll": true}`; success only when nothing is skipped and there are no schema differences
- `COMPLETED_WITH_WARNINGS` and `validation_reconcile: false` → failure with the counts (`N only in source, N only in target, N mismatching rows, N schema differences`)
- `FAILED` / `CANCELLED` / timeout → failure

CoreHub emits `DATA_VALIDATION_STARTED`, `DATA_VALIDATION_COMPLETED`, `DATA_VALIDATION_DIFFERENCES_FOUND` (WARNING), `DATA_VALIDATION_FAILED` (CRITICAL) and `DATA_VALIDATION_RECONCILED` platform events for every run, so CoreHub webhooks / e-mail and Chronos platform-event trigger flows can react to drift.

Tuning: `SCHEDULER_VALIDATION_TIMEOUT_SECONDS` (default `3600`, per entity) and `SCHEDULER_VALIDATION_POLL_SECONDS` (default `2`). The internal HTTP call is extended automatically so the scheduler outlives the poll deadline.

## Enterprise brain reindex (`brain_reindex`)

Chronos can rebuild the Enterprise brain schema graph on a schedule, on a platform event, or from a webhook trigger flow. The task is global: it does not take a pipeline, group, or entity. CoreHub walks every SQL-capable agent.

On fire, Chronos calls CoreHub:

```http
POST {corehub}/api/ai/v1/brain/job
```

CoreHub accepts the trigger immediately (`CREATING`) and indexes in the background. Chronos polls `GET {corehub}/api/ai/v1/brain/job` until the singleton job settles:

- `READY` → success, with the table and edge counts
- `FAILED` → the job fails and the brain `message` becomes `last_error_message`, so webhook and e-mail notifications carry it
- timeout → failure

A rebuild that is already `CREATING` is waited on instead of started twice. A `READY` or `FAILED` row left by a previous build is not reported as this run's result.

Tuning: `SCHEDULER_BRAIN_REINDEX_TIMEOUT_SECONDS` (default `3600`) and `SCHEDULER_BRAIN_REINDEX_POLL_SECONDS` (default `2`). The caller needs the same permission CoreHub requires to publish the brain (`requireBrainPublisher`).

## Core Hub backup (`corehub_backup`)

Core Hub keeps its backup schedule in Chronos: one `corehub_backup` job per Core Hub, created and edited by Core Hub itself (Core Hub > Settings > Backup). The task is global: `pipeline_id` is optional.

```json
POST /api/jobs/

{
  "name": "Gluesync backup to Connect",
  "description": "Created by Core Hub: change the time in Core Hub > Settings > Backup.",
  "task_type": "corehub_backup",
  "pipeline_id": "",
  "is_cron_expression": true,
  "cron_expression": "30 2 * * *",
  "timezone_name": "Europe/Rome",
  "enabled": true
}
```

When the job fires, Chronos calls Core Hub with the chronos module JWT (re-authenticating once on 401):

```http
POST {corehub}/backup/scheduled-run
Authorization: Bearer <chronos module JWT>
X-Chronos-Job-Id: 12

{"jobId": 12, "firedAt": "2026-10-26T02:30:00Z", "manual": false}
```

`manual` is `true` when the run comes from `POST /api/jobs/{id}/run` ("Backup now"). Outcome:

- `200` is a successful run, whether or not Core Hub started the backup. The answer's `reason` (`started`, `too_soon`, `already_running`, `disabled`, `not_ready`) is the run message, also returned as `message` by `POST /api/jobs/{id}/run`.
- `5xx` and network errors are retried 3 times (backoff factor 1); if they keep failing the run fails.
- Any `4xx` fails the run: `last_error_message` is `Core Hub answered HTTP <status>: <body excerpt>`. The job stays enabled, so an older Core Hub without the route picks the schedule up once it is updated.

## Transactions audit (`pipeline_audit_start`, `pipeline_audit_stop`, `pipeline_audit_group_start`, `pipeline_audit_group_stop`, `pipeline_audit_purge`)

Schedule the start and the stop of a pipeline's transactions audit, for example to record only during a business window. `pipeline_id` is required; `entity_ids` is optional (empty means the configured scope for a start, every entity for a stop).

```json
POST /api/jobs/

{
  "name": "Audit on during the day",
  "task_type": "pipeline_audit_start",
  "pipeline_id": "pipeline-123",
  "entity_ids": [],
  "is_cron_expression": true,
  "cron_expression": "0 8 * * 1-5",
  "enabled": true
}
```

When the job fires, Chronos calls Core Hub with the chronos module JWT (re-authenticating once on 401):

```http
POST {corehub}/pipelines/pipeline-123/transactions-audit/start
{"entityIds": [], "confirmStatements": true}

POST {corehub}/pipelines/pipeline-123/transactions-audit/stop
{"entityIds": []}
```

The audit must already be configured in Core Hub (`PUT /pipelines/{id}/transactions-audit`). `confirmStatements` is always `true`: whoever creates the schedule confirms the statements Core Hub shows in its preflight. Both calls are idempotent. Outcome:

- `200` and `202` are a successful run; the message is built from Core Hub's answer (for example `Audit started, state RECORDING, 3 of 3 entities recording`).
- `5xx` and network errors are retried twice (backoff factor 1, 30 s per attempt).
- Any `4xx` fails the run: `last_error_message` is `Core Hub answered HTTP <status>: <message> (<code>)`, for example `409 ... (NOT_CONFIGURED)`. The job stays enabled.
- Chained events complete on this answer; no webhook is awaited.

### Groups (`pipeline_audit_group_start`, `pipeline_audit_group_stop`)

`pipeline_id` and `group_ids` are required. Chronos makes one Core Hub call per group, `POST .../transactions-audit/groups/{groupId}/start` with `{"confirmStatements": true}` and `.../stop` with an empty body. Every group is attempted; the run fails if any group failed (for example `404 ... (GROUP_NOT_FOUND)`), and the message lists each group. Entities of a group that cannot record are skipped by Core Hub and counted in the message.

### Retention purge (`pipeline_audit_purge`)

`pipeline_id` is required. `audit_older_than_days` (1 to 36500) is optional: without it Core Hub applies the `retentionDays` of the audit configuration (`409 ... (RETENTION_NOT_SET)` when neither is set). `entity_ids` is optional: empty purges the whole pipeline ledger. The Core Hub role must be Super admin or Manager.

```http
POST {corehub}/pipelines/pipeline-123/transactions-audit/purge
{"olderThanDays": 30, "entityIds": []}
```

Core Hub ends a call at its row or time budget and answers `complete: false`. Chronos then calls again within the same run and logs each round, until `complete: true` or one of the caps is hit: at most **10 rounds** and **45 minutes** (`PURGE_MAX_ROUNDS`, `PURGE_DEADLINE_SECONDS` in `gluesync_scheduler/models/transactions_audit.py`), and a round that deletes nothing without finishing also ends the run. A run that hits a cap is a success (rows were deleted) whose message says the purge is incomplete; the next scheduled run goes on. A failed round fails the run and reports the rows deleted before it. `5xx` and network errors are retried once per round (330 s per call); any `4xx` (`PURGE_IN_PROGRESS`, `NO_LEDGER`, ...) fails the run and leaves the job enabled. The internal HTTP timeout of a purge run is raised above the 45 minutes automatically.

## Scheduling Options

### Job timezone (`timezone_name`)

`POST /api/jobs/` and `PUT /api/jobs/{id}` accept an optional `timezone_name`, an IANA name such as `Europe/Rome`. The cron expression is evaluated in that timezone and the job response returns it. An unknown name is rejected with `422`.

- Create without `timezone_name`: the job uses the global `timezone` setting.
- Update with `timezone_name`: the job moves to that timezone. `null` resets it to the global `timezone` setting.
- Update without `timezone_name`: the timezone is kept, except that a new `cron_expression`, `schedule` or `day_or` adopts the global `timezone` setting (as before per-job timezones). Send `timezone_name` together with a new time to keep a specific timezone.

### User-Friendly Schedule Format

The scheduler supports a user-friendly schedule format that doesn't require knowledge of cron expressions:

```json
{
  "schedule": {
    "days_of_week": ["monday", "wednesday", "friday"],
    "hour": 8,
    "minute": 30
  }
}
```

Parameters:

- `days_of_week`: Array of days when the job should run. Valid values are: "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday". An empty array means every day.
- `hour`: Hour of the day (0-23)
- `minute`: Minute of the hour (0-59)

Examples:

- Every day at 8:30 AM: `{"days_of_week": [], "hour": 8, "minute": 30}`
- Every Monday, Wednesday, and Friday at 8:30 AM: `{"days_of_week": ["monday", "wednesday", "friday"], "hour": 8, "minute": 30}`
- Every weekend at midnight: `{"days_of_week": ["saturday", "sunday"], "hour": 0, "minute": 0}`

### Multi-Entity and Group Support

The scheduler supports operating on multiple entities or groups with a single job:

#### Entity Operations

Instead of creating separate jobs for each entity that follows the same schedule, you can specify an array of entity IDs:

```json
"entity_ids": ["entity-456", "entity-789", "entity-101"]
```

#### Group Operations

For group-level operations, you can specify an array of group IDs:

```json
"group_ids": ["group-critical", "group-analytics", "group-reporting"]
```

This is particularly useful for:

- Creating snapshots of multiple related entities or entire groups at the same time
- Starting or stopping groups of entities together
- Ensuring operations across multiple entities/groups are performed in a consistent timeframe
- Managing data synchronization at the group level for better organization

#### Available Task Types

The scheduler supports the following task types for job creation:

**Entity-Level Operations:**

- `entity_start` - Start synchronization for specific entities within a pipeline
- `entity_stop` - Stop synchronization for specific entities within a pipeline
- `entity_snapshot` - Create a snapshot (one-time synchronization) for specific entities

**Pipeline-Level Operations:**

- `pipeline_start` - Start synchronization for an entire pipeline
- `pipeline_stop` - Stop synchronization for an entire pipeline
- `pipeline_snapshot` - Create a snapshot (one-time synchronization) for an entire pipeline

**Group-Level Operations:**

- `group_start` - Start synchronization for specific groups within a pipeline
- `group_stop` - Stop synchronization for specific groups within a pipeline
- `group_snapshot` - Create a snapshot (one-time synchronization) for specific groups

**Operation Parameters:**

- For entity operations: Requires `entity_ids` array
- For group operations: Requires `group_ids` array
- For pipeline operations: No additional IDs needed (operates on entire pipeline)
- Snapshot operations support `with_snapshot` (boolean) and `snapshot_write_method` ("UPSERT" or "INSERT")
- `group_redo` runs a snapshot only when `with_snapshot` is `true` (the default is `false`), in jobs, chained events and trigger flows alike; `entity_redo` and `pipeline_redo` always run one. Chained events and trigger flows used to run it regardless of the flag: the first start after the upgrade sets `with_snapshot` on the `group_redo` events already stored, so they keep their snapshot. A client that creates `group_redo` events, or sends existing ones again in an update, must now send `with_snapshot: true` to get a snapshot: without one, changes made while the group is stopped are not copied
- A chained event with `execution_mode: "sync"` runs when the step before it is over: after a one-time snapshot, when the last of its entities is done; after a start or redo, when their CDC also runs (an entity that does not run CDC, unless registered for snapshot only, is waited for up to 60 s); after an exit from maintenance, when Core Hub reports its end. After a pipeline or entity step it used to run on the first entity's event. `webhook_timeout_seconds` (default 3600) therefore covers the whole step: raise it on existing chains whose snapshot takes longer, or the event does not run and the chain stops with an error. After a start, snapshot or redo this needs Core Hub 2.2.9 or later: an older one has no `entities-status`, so the sync event fails instead of running too early.

#### Example Job Creation Requests

**Entity-Level Job:**

```json
POST /api/jobs

{
  "name": "Monday-Wednesday-Friday Entity Job",
  "description": "Runs entity snapshots on specific days at 8:30 AM",
  "task_type": "entity_snapshot",
  "schedule": {
    "days_of_week": ["monday", "wednesday", "friday"],
    "hour": 8,
    "minute": 30
  },
  "pipeline_id": "pipeline-123",
  "entity_ids": ["entity-456", "entity-789"],
  "with_snapshot": true,
  "snapshot_write_method": "UPSERT",
  "enabled": true
}
```

**Group-Level Job:**

```json
POST /api/jobs

{
  "name": "Weekly Group Synchronization",
  "description": "Start synchronization for critical data groups every Monday",
  "task_type": "group_start",
  "schedule": {
    "days_of_week": ["monday"],
    "hour": 9,
    "minute": 0
  },
  "pipeline_id": "pipeline-123",
  "group_ids": ["group-critical", "group-analytics"],
  "with_snapshot": true,
  "snapshot_write_method": "UPSERT",
  "enabled": true
}
```

This will automatically be converted to the cron expression `30 8 * * 1,3,5` internally.

### Cron Expression Format

The scheduler also supports standard cron expressions for more advanced scheduling needs:

```plaintext
┌───────────── minute (0 - 59)
│ ┌───────────── hour (0 - 23)
│ │ ┌───────────── day of the month (1 - 31)
│ │ │ ┌───────────── month (1 - 12)
│ │ │ │ ┌───────────── day of the week (0 - 7, 0 and 7 are Sunday, or sun - sat)
│ │ │ │ │
│ │ │ │ │
* * * * *
```

Examples:

- `0 * * * *` - Run once every hour
- `0 0 * * *` - Run once a day at midnight
- `0 0 * * 0` - Run once a week on Sunday at midnight
- `0 0 1 * *` - Run once a month on the 1st at midnight

#### Day of Week Mapping

In cron expressions, days of the week are represented as numbers:

| Day       | Number |
| --------- | ------ |
| Sunday    | 0      |
| Monday    | 1      |
| Tuesday   | 2      |
| Wednesday | 3      |
| Thursday  | 4      |
| Friday    | 5      |
| Saturday  | 6      |

#### Scheduling for Specific Days

To schedule jobs for specific days of the week, you can use comma-separated values in the day of week field:

- `0 8 * * 1,3,5` - Run at 8:00 AM on Monday, Wednesday, and Friday
- `30 18 * * 1-5` - Run at 6:30 PM on weekdays (Monday through Friday)
- `0 12 * * 0,6` - Run at 12:00 PM on weekends (Saturday and Sunday)
- `0 22 * * 5-7` - Run at 10:00 PM from Friday to Sunday (`7` is Sunday too)
- `0 6 * * */2` - Run at 6:00 AM on Sunday, Tuesday, Thursday and Saturday (every second day, counted from Sunday)
- `0 8 * * mon-fri` - Run at 8:00 AM on weekdays, with names

The nth weekday of the month is not supported: `5#2` is refused, and `fri#2` runs every Friday, as before. For the second Friday, use `0 9 8-14 * 5` with `"day_or": false` (see below).

Versions before this one fired ranges and steps of numbers one day late: `1-5` ran Tuesday to Saturday. Jobs with such a schedule fire on the days above from the first start of this version on, which logs each of them with its old and new days. Four kinds of job need a look before the update:

- a range shifted on purpose to make up for this, such as `0-4` to run Monday to Friday: write `1-5` instead, or it runs Sunday to Thursday
- a job that never ran because its weekdays were refused (`7`, `5-7`, `mon-fri`, `1-5/2`, saved by editing a job): it runs from the update on, unless it is disabled
- a name with a step, such as `mon/2`: it ran on Mondays only, and now runs on Monday, Wednesday, Friday and Sunday, as `1/2` does
- two jobs that work as a pair, such as an enter and an exit maintenance: update before the first one is due or after the second one has run, not in between. The second one moves to its new days too, so an exit due on the next morning can wait for days, while an enter missed during the update is still replayed. Run the exit by hand in that case

A run missed while Chronos was down for the update is replayed by the days the job had before, within the usual limits: at most one hour late, an exit from maintenance whatever its age. This holds for the first update to this version, from a version that already has `day_or`. After going back to an older version, or when updating from one without `day_or`, check by hand whether such a job missed a run.

#### Day-of-month and day-of-week (`day_or`)

When both the day-of-month and the day-of-week fields are restricted (neither is `*`), standard cron fires the job when **either** field matches. Chronos does the same by default (`"day_or": true`): `0 16 21 8 0` runs on August 21st **and** on every Sunday in August.

Set `"day_or": false` to require **both** fields to match (AND). For example, to run on the first Saturday of every month at 9:00 (a Saturday that falls on days 1-7):

```json
{
  "cron_expression": "0 9 1-7 * 6",
  "day_or": false
}
```

`day_or` has no effect when either field is `*`. It can be changed on an existing job with a job update. Jobs that existed before this version are migrated to `day_or: false`, so they keep firing exactly as they did before; only jobs created afterwards default to `true`.

#### Weekend Scheduling

To schedule a job to run only on weekends, you can use either of these approaches:

**Using Cron Expression:**

```plaintext
0 HH MM * * 0,6
```

Where `HH` is the hour (0-23) and `MM` is the minute (0-59).

For example, to run a job every Saturday and Sunday at 8:30 AM:

```plaintext
30 8 * * 0,6
```

**Using User-Friendly Schedule:**

```json
{
  "schedule": {
    "days_of_week": ["saturday", "sunday"],
    "hour": 8,
    "minute": 30
  }
}
```

The system will automatically convert this to the correct cron expression (`30 8 * * 0,6`).

## Run events and initiator (Core Hub 2.3.4+, GS-1495)

Core Hub can tell a Chronos action from a manual one, and say which schedule or trigger ran it.

- **Initiator headers.** Every Core Hub command Chronos sends during a run (schedule, Fire now, a trigger flow fired by its URL or by a platform event, and the chained events that follow) carries:

  | Header | Value |
  |---|---|
  | `X-Gluesync-Initiator-Type` | `chronos` |
  | `X-Gluesync-Chronos-Trigger-Kind` | `schedule`, `manual`, `webhook`, `platform_event` or `chain` |
  | `X-Gluesync-Chronos-Schedule-Id`, `X-Gluesync-Chronos-Schedule-Name` | the schedule (job) that ran |
  | `X-Gluesync-Chronos-Trigger-Id`, `X-Gluesync-Chronos-Trigger-Name` | the trigger flow that ran |
  | `X-Gluesync-Chronos-Run-Id` | the run (a UUID) |

  The names are percent-encoded UTF-8 (RFC 3986), so non-ASCII names (Japanese, for instance) survive. A header with no value is left out. Core Hub reads them only from the module (`EXTERNAL_MODULE`) and puts them in the `initiator` of its events; an older Core Hub ignores them.
- **Run events.** Chronos posts each run's `started`, `completed`, `failed` and `missed` to `POST <Core Hub>/api/modules/chronos/run-events` with the module JWT; Core Hub sends them to webhooks and email as `gluesync.chronos.run.*`. Delivery runs on a background thread with a short timeout: it never fails or delays a run. A Core Hub without the endpoint (404, 405 or 501) is logged once at INFO and not asked again for `CHRONOS_RUN_EVENTS_RETRY_AFTER` seconds; a 403 or a 2xx that is not a run-events reply (a UI catch-all) is a WARNING with the same back-off. A 401 makes Chronos re-read the module token and retry once when it changed, otherwise it backs off `CHRONOS_RUN_EVENTS_AUTH_RETRY_AFTER` seconds. Without a token or Core Hub URL the event is dropped, with one WARNING per window. Error text sent in `error` and `coreHubReason` is shortened and masked (passwords, tokens, API keys, Basic and Bearer values, credentials in URLs and `user/pass@db`). A chained event or trigger action started asynchronously counts toward the run outcome: a snapshot followed by an async CDC start that fails reports `failed`.
- **CLI runs.** `python3 -m gluesync_scheduler.cli.job_runner` (and `run_job.sh`) is a manual and debugging path: production schedules run in the in-memory scheduler of the server, which reports run events. A CLI run sends the initiator headers but no run events.
- **Missed.** A missed fire replayed at start-up (within the one-hour catch-up window) is reported `missed` with `catchUp: true`, then `started` and `completed` or `failed` under the same run id. A miss older than the window, or a fire APScheduler skipped over an hour late while Chronos ran, is reported `missed` with `catchUp: false` and `ranAt: null`, and so is a missed run that is not replayed because a later run of the opposite task, or a later snapshot, redo or start that was killed, took its place (see "Stopping Chronos"). A job sent again after an older replay did not miss its run: its second run is reported as a run of its own, without `missed`. A missed run dropped because someone edited, disabled, enabled again or deleted its job is not reported. A run that had just started when Chronos was stopped, and did not get to run, is reported `failed` with `mayStillApply: false`; its replay at the next start is a run of its own. A run killed before its result was recorded, and not sent again, is reported `failed` with `mayStillApply: true` at the next start, under its own run id.
- **Loop guard.** A trigger flow cannot use a Chronos event (`gluesync.chronos.*`, or Core Hub's `CHRONOS_*` name) as its platform event: create and update answer 422. A platform event that still arrives is ignored when it is a Chronos event, or when its `initiator.via.triggerId` is the flow itself, or when it would be hop 4 or deeper of a chain of flows: a platform-event run starts at depth 1 and each run it causes is one deeper, the same numbering and cap of 3 as Core Hub, so both stop at hop 4. A skipped fire answers status `skipped` to `wait=true` and writes an execution-log row with status `skipped` and the reason.

| Variable | Description | Default |
|---|---|---|
| `CHRONOS_RUN_EVENTS_ENABLED` | Report runs to Core Hub as run events. The initiator headers are sent either way | `true` |
| `CHRONOS_RUN_EVENTS_TIMEOUT` | Seconds Chronos waits for Core Hub to accept one run event | `5` |
| `CHRONOS_RUN_EVENTS_RETRY_AFTER` | Seconds before Chronos tries again a Core Hub that answered the run-events endpoint with 404, 405, 501, 403 or a 2xx that is not a run-events reply | `600` |
| `CHRONOS_RUN_EVENTS_AUTH_RETRY_AFTER` | Seconds before Chronos tries again after a 401 with an unchanged module token (a changed token is retried at once) | `60` |

## License

This project is dual-licensed under the following licenses:

1. **GNU Affero General Public License (AGPL) v3**
   - This is a free, copyleft license that allows you to use, modify, and distribute this software.
   - If you choose this option, any derivative works must also be licensed under AGPL v3.
   - See the [LICENSE-GPL](LICENSE-GPL) file for details.

2. **MOLO17 Commercial License**
   - For those who want to use this software in proprietary applications without the copyleft requirements of AGPL.
   - This option includes a warranty and permits proprietary use.
   - Contact MOLO17 at [info@molo17.com](mailto:info@molo17.com) for licensing terms and conditions.

You must choose one of these licenses to use this software. Using this software implies acceptance of one of these licenses.

## Metrics (Prometheus)

`GET /metrics` serves Prometheus metrics. Like `/health` it sits at the root of the app, needs no authentication and is never published by the reverse proxy (which only routes `/chronos/` and `/api/`): Prometheus scrapes it on the internal network at `gluesync-chronos:1717`, with the scheme set by `SSL_ENABLED`. The Grafana dashboard **Chronos** in the `molo17/grafana` image reads these series.

Event metrics start at zero when Chronos starts; read them with `rate()` / `increase()`:

| Metric | Labels | Meaning |
|---|---|---|
| `chronos_job_runs_total` | `task_type`, `trigger` (`schedule`, `manual`), `outcome` (`success`, `failure`, `error`) | Schedule runs. `failure`: Core Hub refused or answered an error; `error`: Chronos raised before getting an answer. Missed runs replayed at start-up count as `schedule`. |
| `chronos_job_run_duration_seconds` | `task_type`, `outcome` | Histogram of the run, from start to Core Hub's answer. Chained events are not included. |
| `chronos_missed_runs_replayed_total` | – | Runs that fell due while Chronos was down and were replayed at start-up. |
| `chronos_chain_runs_total` | `outcome` | Chains executed after a successful parent run. |
| `chronos_chain_steps_total` | `task_type`, `mode` (`sync`, `async`), `outcome` | Chained events. |
| `chronos_chain_sync_wait_timeouts_total` | – | Sync steps that gave up waiting for the previous step to end (`webhook_timeout_seconds`). |
| `chronos_trigger_flow_fires_total`, `chronos_trigger_flow_duration_seconds` | `source`, `outcome` | Trigger flows fired and how long they took. |
| `chronos_corehub_requests_total` | `method`, `status` (`2xx`, `4xx`, `5xx`, `timeout`, `error`) | HTTP requests to Core Hub; retries count as separate requests. |
| `chronos_corehub_request_duration_seconds` | `method` | Core Hub response time seen by Chronos. |
| `chronos_corehub_retries_total` | `reason` (`unavailable`, `unauthorized`) | Requests sent again after a 502/503, or after a 401 and a token refresh. |

State metrics are computed at scrape time from the scheduler and the database, so they survive a restart:

| Metric | Labels | Meaning |
|---|---|---|
| `chronos_scheduler_running` | – | 1 while the scheduler loop runs. 0 means nothing will fire. |
| `chronos_scheduler_registered_jobs` | – | Cron triggers registered (enabled schedules). |
| `chronos_corehub_connected` | – | 1 while the SDK session to Core Hub is up. |
| `chronos_schedule_enabled` | `schedule_id`, `schedule_name`, `task_type`, `pipeline_id` | One series per schedule: 1 enabled, 0 disabled. |
| `chronos_schedule_last_run_timestamp_seconds`, `chronos_schedule_last_success_timestamp_seconds`, `chronos_schedule_next_run_timestamp_seconds` | same | Unix times. No next run for disabled schedules. |
| `chronos_schedule_last_run_failed` | same | 1 when the latest outcome on record (the run or one of its chained events) is a failure. |
| `chronos_trigger_flow_enabled`, `chronos_trigger_flow_last_fired_timestamp_seconds`, `chronos_trigger_flow_last_fire_failed` | `flow_id`, `flow_name`, `platform_event` (`http` for HTTP-only flows) | Same, per trigger flow. |
| `chronos_build_info`, `chronos_start_time_seconds` | `version` | Version and process start time. |

## CoreHub Integration

This module now integrates directly with the Gluesync CoreHub using the official `gluesync_sdk`. The SDK provides:

- Secure WebSocket connection to the CoreHub
- Automatic handshake and authentication
- JWT token management for API calls
- Proper error handling for connection issues

The integration uses only the SDK-provided authentication token for all CoreHub API calls. Manual authentication with username/password is completely removed, making the module more secure and streamlined.

The module automatically retrieves the CoreHub URL from the SDK after discovery, ensuring that the correct URL is used even when the CoreHub is discovered dynamically through UDP broadcast.

During the `/ext-module` handshake Chronos also advertises its REST API
`Module-Port` (from `PORT`) and `Module-Scheme` (from `SSL_ENABLED`). CoreHub
uses these values for direct module calls and `{{chronos_address}}` webhook
resolution.

**Connection Behavior**: Whether using `GLUESYNC_HOST` for direct connection or UDP discovery, the scheduler will retry connecting to CoreHub indefinitely until successful, with waits that grow to 20 seconds and are partly random. This ensures reliable operation in containerized environments where services may start in different orders.

### Pause before redo

All redo operations (`entity_redo`, `pipeline_redo`, `group_redo`) now pause their target objects **before** sending the redo command to CoreHub, so the target is fully stopped before the redo is applied. Instead of waiting a fixed number of seconds, Chronos polls CoreHub for the runtime status of the affected entities and only proceeds once every target entity is no longer **Active** — i.e. it reports either **Hold** (paused), **Error**, or **Warning**. Those states are acceptable to move forward with the redo; only an entity that is still **Active** (syncing or snapshotting, with no error/warning) keeps the poller waiting.

For a pipeline or a group, the entities come from `GET /pipelines/{pipeline_id}/entities-summary` (from `/entities` before CoreHub 2.3.3.1). The polling uses CoreHub's `GET /pipelines/{pipeline_id}/entities-status` endpoint, which returns the same runtime status the MPP UI uses to render Active / Hold / Error / Warning. An entity is considered settled (ready to proceed) when it reports Hold, Error, or Warning. Hub !2219 puts Warning on `errorState.severity` (`WARNING` vs `ERROR`). Warning and Error remain settled even if `isSyncActive` / `isMigrationActive` are still true — an entity can keep running while Warning, same as Error.

| Redo operation  | Pause target                                   | What is polled                                                               |
| --------------- | ---------------------------------------------- | ---------------------------------------------------------------------------- |
| `entity_redo`   | The single entity (`stop` with `entity` param) | That entity leaving Active (Hold, Error, or Warning)                         |
| `pipeline_redo` | The whole pipeline (`stop`)                    | All entities in the pipeline leaving Active (Hold, Error, or Warning)        |
| `group_redo`    | The group (`stop-group`)                       | All entities belonging to the group leaving Active (Hold, Error, or Warning) |

If the pause call itself fails, the redo is aborted. If polling times out before every target entity leaves the Active state, the redo is also aborted and an error is logged. An aborted redo starts nothing again: the entities the pause has stopped stay stopped until they are started or a later redo succeeds. The job error then names the entities still active. A read of the entities or of their status that fails is tried again until the timeout, and the redo is aborted if it never succeeds. An entity that was never started has no status in CoreHub and is not waited for. When CoreHub refuses the entity list (a 4xx), the group or pipeline has no entities, or CoreHub is older than 2.2.9 and has no `entities-status`, Chronos proceeds with the redo and logs a warning rather than blocking indefinitely.

The polling behavior is configurable through two environment variables. A value that is not a positive number counts as unset:

| Variable                     | Default | Description                                                                                 |
| ---------------------------- | ------- | ------------------------------------------------------------------------------------------- |
| `CHRONOS_REDO_PAUSE_TIMEOUT` | `60`    | Maximum seconds, from the stop, to read the target entities and wait for all of them to leave the Active state before giving up. |
| `CHRONOS_REDO_POLL_INTERVAL` | `5`     | Seconds between reads of the entity list or of the status while polling. |

### Connection health check

Chronos runs a background task that periodically calls CoreHub's
`GET /authentication/me` using the SDK client's JWT token. This
proactively detects stale connections — for example when CoreHub
has been restarted or a network blip invalidated the WebSocket
session — before a scheduled job fails.

When the health check receives a 401 (token rejected) or cannot
reach CoreHub at all, it automatically triggers a forced login of the
SDK client (`initialize(force_reconnect=True)`), which disconnects
the old WebSocket, creates a fresh client, and performs a new login
handshake. This is the same mechanism used by the 401-retry path in
outbound CoreHub API calls.

A 5xx response from CoreHub is treated as a transient server-side
issue and does **not** trigger a login — the token is likely
still valid and CoreHub will recover on its own.

Chronos has one connection to CoreHub and one login at a time. Until
an attempt succeeds, Chronos tries again after a wait that grows to 20
seconds (10 with UDP discovery), partly random, whatever made the
attempt fail: CoreHub not reachable, a licence that is expired or
missing, a keystore that cannot be read. Each attempt reads the licence, the security config
and the certificates again. Job runs and health checks that need a
login while one is in progress wait for it (25 seconds at most)
instead of starting another one, and a run that was refused with a
token that has been replaced since uses the new token.

A connection that is lost is restored by the SDK. If that takes more
than 30 seconds, the SDK client is replaced with a new one by the next
health check, or by the next job run that has no token or that CoreHub
answers with a 401.

At startup the jobs are loaded after the first login, so none runs on
schedule while CoreHub cannot be reached or refuses the licence. When
Chronos cannot even try, because the licence is missing or the keystore
cannot be read, the jobs are loaded without a login: their runs fail,
and say so, until the login succeeds.

The health check starts when the jobs are loaded, in the background of
the FastAPI startup, and stops cleanly during shutdown.
While a login or a reconnection is in progress it skips the tick. If
Chronos is not logged in and nothing is reconnecting, it logs in
again.

| Variable                                | Default | Description                                                |
| --------------------------------------- | ------- | ---------------------------------------------------------- |
| `CHRONOS_HEALTH_CHECK_ENABLED`          | `true`  | Set to `false` to disable the health check entirely.       |
| `CHRONOS_HEALTH_CHECK_INTERVAL_SECONDS` | `300`   | Seconds between health check calls (5 minutes by default). |
| `CHRONOS_HEALTH_CHECK_TIMEOUT_SECONDS`  | `10`    | HTTP timeout for each `GET /authentication/me` call.       |

### Stopping Chronos

On a stop of the Linux images (`docker stop`, SIGTERM) Chronos starts no
more scheduled runs, from the signal on. It closes its port and waits for
the HTTP requests in progress, with no time limit of its own. Most job
runs are such a request, from Chronos to its own API. Then it stops the
scheduler and the health check, waits up to 5 seconds for the runs still
in progress and up to 1 second for their run events to reach CoreHub, and
disconnects from CoreHub, waiting up to 3 seconds for the answer. When a
run is still in progress after those 5 seconds, the
connection stays open for it until the process ends.

A job that comes due after the signal does not run. The next start
replays it as a missed run, when it is at most one hour late (an exit
from maintenance whatever its age). A job that comes due while its own
previous scheduled run is still in progress skips that fire, as it does
when Chronos is not stopping.

There is no time limit on the requests because cutting one off does not
take back the command it already sent to CoreHub: Chronos would not know
how the run ended, as when it is killed (see below).

Docker kills the container when all this takes longer than its grace
period (10 seconds by default). What the next start does with a scheduled
run killed before its result is recorded depends on its task:

- An enter or exit maintenance, a stop, a start without a snapshot, and a
  start or stop of the audit do no harm when CoreHub gets them twice. The
  run counts as missed and is replayed, within the same limits.
- Any other task (a snapshot, a redo, a start with a snapshot, a backup, a
  query, an AI agent run, a validation, an audit purge and so on) is not
  sent again. The job shows the run as failed with an unknown outcome:
  check in CoreHub whether it took place. A snapshot or a redo stops its
  target first, so the kill can leave it stopped. The chained events of the
  run do not take place either. A stop that was due before a killed
  snapshot, redo or start, and still waited, is dropped when the killed run
  covers all that it stops; so is a snapshot due before a killed redo or
  start. One with chained events that change a pipeline is still replayed,
  and so is one that stops more: they can leave stopped what the killed run
  had started again.

For long runs, give the container a longer grace period
(`stop_grace_period` in Compose, `docker stop -t`). The chained events of
a run that already ended are not replayed.

A stop can also come while Chronos replays the runs it missed while it
was down. The replay in progress ends like any other run. The ones not
started wait for the next start, which replays them within the same
limits.

A missed run is not replayed once its job is disabled, deleted or given a
new schedule or time zone, even while Chronos is loading its jobs or
replaying the others.
Saving a job with the schedule it already has keeps its missed run. A job
that is enabled again starts from that moment: the times that passed
while it was disabled are not replayed.

A missed run is not replayed either once a later scheduled run of its job
has succeeded. A run by hand does not count: the missed one is still
replayed, and follows the older ones. The run by hand takes its place only
when another run that waits is due after the missed one and may undo the
run by hand, which is then sent again last, as described below.

Of an enter and an exit from maintenance of the same pipeline, the one
that was due last wins: when it succeeds, on schedule, replayed or by
hand, it drops the older waiting replays of the other one, with their
chained events. The same goes for a stop and a start of the same pipeline,
entities or groups. The log names each replay that is dropped. A task that
runs as a chained event or in a trigger flow drops nothing. All this also
holds for the replays that wait for their turn while Chronos catches up.

Between a start and the moment Chronos loads its jobs, which waits for
Core Hub, a run with the `job_runner` command follows another rule: it
takes the place of the run that its own job missed since the previous
start, even when it fails, unless that job has been run by hand, or on
schedule without success, before it.

A replay, and those after it, waits for the runs in progress of its job
and of the jobs that change the state of the same pipeline, themselves or
through their chained events, and for the chained events of those runs.
Such a change is a start, a stop, a snapshot, a redo, an audit start or
stop, or an enter or exit from maintenance. A synchronous chained event
can make a replay wait for as long as its webhook timeout, one hour by
default. A stop of Chronos ends the wait, and runs that begin during it
are not waited for.

A job can be sent twice for that. When it runs, on schedule or by hand,
and succeeds while a missed run that changes the same pipeline still
waits, and that one is not dropped as above, the missed run is replayed
after it and may undo what it did, such as a stop after a redo. Two jobs
on different entities, or on different groups, do not count: neither
undoes the other. Chronos does not look at what else the two do, so a
redo is also sent again after an older start. The job is then sent again,
chained events included, so that it stays the last one, also when Chronos
stops in between. For a redo or a snapshot this means a second full
snapshot. It is also sent again when the replay failed, since the
command may have been applied all the same. When the missed run is not
replayed after all, for example because its job was disabled, nothing is
sent again. A new name or schedule of the job does not change this.
Disabling the job does, and so does an edit of what it does (its task,
pipeline, entities, groups, options or chained events), since the new
action was not due: the pipeline then stays as the missed run left it.
When an enter has run with chained events that change a pipeline and its
exit follows, both are sent again, in that order.

Limits: a replay does not wait for a run started with the `job_runner`
command. Such a run drops no waiting replay of the opposite task, and is
not sent again after an older replay. A run that starts while a replay waits or is being sent runs
beside it. One that starts while the replay is being sent is the last one
sent, so it is not sent again, unless another job is to be sent again
after that replay. A run that is due just before the jobs are loaded,
while all the threads of Chronos are busy, is not seen and may be sent
twice. A job
that `FIRE_ONCE` disabled after its run is not sent again, and neither is
a run by hand of a disabled job. After a stop, a job is only sent again
when it ran at most one hour before the next start (an exit from
maintenance always is). A job that was sent again, and runs once more
while Chronos sends other jobs again, is not sent again after those.

## Disaster recovery

When Core Hub runs as a disaster-recovery pair (active and standby site), Core Hub on the active site replicates Chronos's SQLite database (`<DATA_DIR>/scheduler.db`) and, on promotion, installs the replicated copy into Chronos's data directory. Chronos therefore keeps its database open only while its own Core Hub is the serving active node. The guard is opt-in: without `GS_DR_CONTROL_URL` Chronos behaves as usual.

| Variable            | Description                                                                                                                       | Default |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ------- |
| `GS_DR_CONTROL_URL` | Base URL (http or https) of the Core Hub control port, for example `http://<core-hub-host>:<control-port>`. Chronos polls `GET {GS_DR_CONTROL_URL}/health`. The certificate of an https URL is verified unless `SSL_SKIP_VERIFY` is true, like every other call to Core Hub. | unset   |

- **Startup gate**: before anything opens, creates or migrates the database (the migrations in `entrypoint.sh`, the server, the job runner), Chronos waits until `/health` reports `"serving": true` (older Core Hubs without that field: `"role": "ACTIVE"`), polling every second. An unreachable Core Hub counts as not serving. A cron-launched `job_runner` does not wait: it exits with code 75 without opening the database.
- **Standby marker**: while the startup gate is closed Chronos touches `<DATA_DIR>/.dr-chronos-standby` on every poll and removes it when the gate opens. No HTTP server is listening during that time, so the container healthcheck (`healthcheck.py`, `healthcheck.ps1`) reports healthy (note on stderr: `standby: waiting for Core Hub to serve`) when its own probe fails, `GS_DR_CONTROL_URL` is set and the marker is younger than 15 seconds. This keeps an orchestrator such as Docker Swarm from restarting a standby Chronos in a loop.
- **Heartbeat**: while Chronos holds the database it touches `<DATA_DIR>/.dr-chronos-heartbeat` every second and deletes it on an orderly stop. Core Hub treats the database as held while the file is younger than 5 seconds.
- **Runtime watch**: when Core Hub is not serving (or unreachable) on two consecutive polls, Chronos removes the heartbeat file and exits immediately with code 75, so that the standby can take over the database. The container restart policy (`unless-stopped`) restarts it and the startup gate holds it until its Core Hub serves again.

## Testing

The module includes comprehensive tests to ensure functionality and reliability. Tests are organized into three categories:

1. **Cron Job Tests**: Tests the creation, updating, and execution of cron jobs through the scheduler module.
2. **CoreHub Integration Tests**: Tests the integration with the CoreHub API through the SDK.
3. **API Tests**: Tests the REST API endpoints for managing scheduled jobs.

### Running a Job Manually

You can manually trigger a job using the API:

```bash
curl -X POST "http://localhost:1717/api/jobs/{job_id}/run"
```

Or using the CLI module directly:

```bash
python3 -m gluesync_scheduler.cli.job_runner <job_identifier>
```

### Running Tests Locally

To run the tests locally:

```bash
./tests/run_tests.sh
```

Or to run a specific test file:

```bash
./tests/run_tests.sh tests/test_cron_jobs.py
```

### Running Tests in Docker

To run tests in a Docker environment that simulates the CI environment:

```bash
./run_tests.sh --docker
```

### CI/CD Pipeline

The jobs, what each one runs and what it fails on are listed in [Quality gates](AGENTS.md#quality-gates). See [CI_SETUP.md](CI_SETUP.md) for the GitLab CI/CD variables.

## Contributing

How code is written, reviewed and proposed here (coding rules, review rules, the self-review before a merge request, opening a merge request) is in [AGENTS.md](AGENTS.md).

## Authors

- **MOLO17** - Initial work
- **Daniele Angeli** - Project author

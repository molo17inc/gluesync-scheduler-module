# AGENTS.md

**Shared entrypoint for every AI coding agent and every reviewer of this repository**, people included.

This file is the one home of the rules: how code is written here, what a review checks, the self-review before a merge
request, and the gates. Other files point here and keep only what is specific to them:
[`CLAUDE.md`](CLAUDE.md) holds the release procedure, [`README.md`](README.md) what Chronos does and every environment
variable, [`sandbox/README.md`](sandbox/README.md) how to run the sandbox, and [`docs/auth-plan.md`](docs/auth-plan.md)
how a request is authenticated.

The rules follow those of `gluesync-kotlin`, written for Python: where a rule there has no counterpart here it is left
out, and where Chronos has its own risks (fire times, time zones, the SQLite file every release must read, the Windows
build) they are added. References such as `!48` are merge requests of this project.

---

## Conventions

- **Language**: everything committed is English: code, comments, documentation, commit messages, merge request
  descriptions and review comments.
- **Python 3.12 and 3.13.** CI runs the tests on 3.12 (`python:3.12-slim`); the images run 3.13 (Wolfi in
  `Dockerfile`, `python:3.13-slim-trixie` in `Dockerfile.debian`, Python 3.13 under PyInstaller in
  `Dockerfile.windows`). Code runs on both. The `requires-python = ">=3.8"` in `pyproject.toml` is out of date; it is not
  a target.
- **Dependencies are pinned in `requirements.txt`**, installed from the Nexus `pypi-all` index. A new dependency needs a
  wheel for linux/amd64, linux/arm64 (the GA and beta images are multi-arch) and Windows, or a build step in all three
  Dockerfiles.
- **Settings come from environment variables** with a default in the code, read once where they are used
  (`os.getenv("CHRONOS_…", "<default>")`). A new variable, or a changed default, goes in the README table of its section
  in the same merge request; the release adds it to `chronos-intro.adoc` in the docs (see [`CLAUDE.md`](CLAUDE.md)).
- **A new behaviour that changes what an existing installation does comes off by default, or behind its own setting**,
  and the merge request says which: existing jobs keep firing as before (`day_or` is `false` for jobs created before
  !36), `GS_DR_CONTROL_URL` unset leaves Chronos as it was (!51).
- **Comments say why**, only where the code does not show it. A module or class docstring says what it is for.
- **Commit messages and merge request titles follow Conventional Commits** (`fix(scheduler): …`, `feat: …`,
  `ci: …`, `docs: …`), with the ticket key in the title or the description when there is one (`GSSD-1457`, `GS-1495`).

## Python coding rules

No linter runs in CI. Sonar checks part of these on new code (see [Quality gates](#quality-gates)); the review checks the
rest. Apply them to every line you add or change, not only where a tool points.

| Rule | Instead of | Write | Checked by |
|---|---|---|---|
| Time zones through `core/timezone_utils.py`, never `pytz` | `pytz.timezone(name)`, `ZoneInfo(name)` on a name a user typed | `get_zone(name)` (case-insensitive, like the stored names), `is_valid_timezone`, `as_utc`, `next_cron_fire` (!60) | Sonar `python:S6890`, review |
| Aware datetimes, UTC inside | `datetime.now()`, `datetime.utcnow()`, a naive value compared with an aware one | `datetime.now(timezone.utc)`; a value read from SQLite is UTC (`_as_utc`) | review |
| A stored instant is a `UTCDateTime` column | a new `DateTime` column holding a local wall time | `Column(UTCDateTime, …)` (`models/utc_datetime.py`): SQLite drops the offset (!48) | review |
| Every datetime the API returns carries its offset | a bare `isoformat()` of a naive value, `"2026-11-28T00:32:21"` | the serializers that convert to the scheduler `TIMEZONE` with its offset: `serialize_datetime` of `Job` in `models/schemas.py`, `_in_scheduler_timezone` in `models/trigger_schemas.py` (!64) | review |
| FastAPI parameters with `Annotated` | `user: CurrentUser = Depends(require_manage)` in new code | `user: Annotated[CurrentUser, Depends(require_manage)]` (!59) | Sonar, review |
| Log errors with their stack trace | `logger.error(f"… {e}")` inside `except` | `logger.exception("… %s", job_id)` | Sonar, review |
| Log with placeholders in new lines | `logger.info(f"Job {job_id} ran")` | `logger.info("Job %s ran", job_id)` | review |
| Keep a reference to a started task | `asyncio.create_task(work())` on its own | keep it (a module-level variable, a set) and cancel it on shutdown, as `_catchup_task` in `core/app.py` | Sonar, review |
| No silent `except` | `except Exception: pass`, `except Exception: return None` | the failure is logged, re-raised with its cause (`raise … from e`), or turned into a result the caller sees; dropped on purpose only with a comment that says why | review |
| An `HTTPException` reaches the client as it is | `except Exception` around a route body that turns a 400 into a 500 | let `HTTPException` through (`except HTTPException: raise`) (!63 `create-job-client-errors-answer-500`) | review |
| One constant per magic value | the same header name, setting key or route segment written in two places | one module-level constant, imported (`INTERNAL_TOKEN_HEADER`, `QUERY_STUDIO_SQL`) | review |
| Paths with `os.path` / `pathlib` | `"./data/" + name`, a `/` joined by hand | `os.path.join(os.getenv("DATA_DIR", "./data"), name)`: the same code runs on `C:\app` (`WINDOWS_COMPATIBILITY.md`) | review |
| Readable names | `j`, `r`, `tmp` for a value that lives more than three lines | `job`, `response`, `fire_time`; `e` in an `except` is fine | review |

## Review rules

These rules apply to every review, human or AI, of the merge request and of the lines it adds. The
[Python coding rules](#python-coding-rules) apply too. How a review is run is in
[Reviewing a merge request](#reviewing-a-merge-request).

- **A fire runs once, at its time, in its time zone.** A job fires in its `timezone_name`; the global `timezone` setting
  is stored there when a job is created without one, and a row that has none fires in the zone of the environment
  (`firing_timezone_name`). Look at the two DST nights for every change to triggers, `next_run` or the catch-up: the
  skipped wall time (spring forward) fires once at the shifted instant, the repeated one (fall back) fires once, and a
  `*/15` job keeps running through the repeated hour. croniter 2.0.1 is not fold-aware, so it runs on naive wall time
  and `next_cron_fire` resolves the instant (!60); APScheduler is the engine that fires, and its fire time is stored in
  `next_run`; croniter only computes it where the job is not scheduled. A cron with both day fields restricted is OR-ed
  unless the job has `day_or = false` (!36).
- **A restart neither loses a run nor runs one twice.** Jobs live in a `MemoryJobStore`; at startup they are re-created
  from the database and the latest missed fire per job is replayed once (`plan_missed_runs`), within
  `MISFIRE_GRACE_SECONDS` (one hour) except for `pipeline_exit_maintenance`, whose miss is replayed whatever its age
  (!46, !48). A change to `next_run`, `last_run`, the job load or the catch-up keeps that: the persisted `next_run` is
  the evidence that a fire was due, `missed_run_at` takes over from the job load, or from an earlier run by hand or
  scheduled run that fails, until the replay has run (such a run does not clear it, except one by hand that a later
  waiting replay may undo), and replays run in fire-time order so an enter precedes its exit.
  One exception runs a job twice on purpose: a run, by hand or not, that a waiting replay may undo is noted
  (`missed_run_succeeded`) and sent again after that replay, so that a pipeline does not end as the older action left it.
  Another leaves a run out on purpose: a scheduled run killed before its outcome was stored is not replayed, unless its
  command does no harm twice (`may_repeat` in `services/killed_runs.py`). `begun_runs` is the evidence that it began,
  and the next start shows it as failed with an unknown outcome.
- **The scheduler ids stay `job_<id>` with `replace_existing`.** Startup loads jobs in a background task after the Core
  Hub link (!57), so a job created or updated in that window must not be scheduled twice; `max_instances=1` and
  `coalesce=True` stay on every job.
- **A new task type is wired everywhere task types are listed, in one merge request**: `TaskType` in
  `models/models.py` (and `STATE_TASK_TYPES` there when it changes the state of a pipeline), `_REPEATABLE` in
  `services/killed_runs.py` when its command does no harm twice, the validation and
  descriptions in `models/schemas.py` (jobs and chained events) and
  `models/trigger_schemas.py` (trigger flows), `_SINGLE_TASK_ACTIONS` and the run path in `services/job_service.py`, the action maps and the run path in
  `services/chain_execution_service.py`, `_RAW_PIPELINE_ACTIONS` / `_PATH_ID_ACTIONS` in `cli/job_runner.py`, its
  internal route in `api/pipeline_router.py`, `_USER_INPUT_FIELDS` in `models/models.py` when its body
  carries a user's text, the Core Hub call in `core/play_pause.py`, the `task-types` sandbox scenario and the README. Core Hub's MCP task list (`ChronosTools.kt`) and the UI schedule form are in other
  repositories: the description names them as follow-ups (!55, !56).
- **The schema of every released database reaches the models in one start.** A new column comes with a migration in
  `migrations/`, registered in `MIGRATIONS` (`gluesync_scheduler/db/migrate.py`) after the migration that creates its
  table; that list is the only order (`run_migrations.sh` calls it). A migration checks before it alters (table and
  column present), runs on every start without changing anything the second time, and a data conversion records that
  it ran (`next_run_stored_utc`, !48). A new column on an existing table is nullable or has a server default, and the
  value existing rows get keeps their behaviour (!36). `tests/test_schema_upgrade.py` runs every baseline in
  `tests/data/schemas/`; a release that changes the schema adds its baseline. Startup differs per platform: on Linux
  `entrypoint.sh` runs `create_all` then the migrations; on Windows and pip installs `prepare_database()` does, from
  the app (!32, !33). A migration failure is only logged, so a test must prove it works.
- **A value stored by a released version is still read.** A `TaskType` member is stored by name (`Enum(TaskType)`): it is
  never renamed or removed. A JSON field (`entity_ids`, `group_ids`, `agent_input`, `visualize_parameters`), a settings
  key or a marker file under `DATA_DIR` changed by the merge request reads what the previous release left, or migrates
  it.
- **The Core Hub contract.** Chronos calls Core Hub through `fetch_core_hub` (`core/play_pause.py`) with the module JWT
  from the SDK, re-logs in on a 401 on the loop the SDK was initialised on (!63), sends 502/503 again
  (`CHRONOS_COREHUB_RETRIES`) and times out after `CHRONOS_COREHUB_TIMEOUT`. A new call states what Core Hub answers
  and how each answer ends the run: 2xx succeeds, a 4xx fails the run with Core Hub's message and code
  (`Core Hub answered HTTP 409: …`) and leaves the job enabled unless the task type says otherwise, 5xx and network
  errors are retried a bounded number of times (!40, !55). A run is never reported failed while Core Hub may still
  apply the command (the internal route timeout stays above the Core Hub timeout, !63). Read the route on the matching
  branch of `gluesync-kotlin` (see [Set up](#1-set-up)); a route only on its `master` needs Chronos to behave on the
  current Core Hub GA, which does not have it.
- **The Chronos API is a contract too.** The UI (`gluesync-nodejs-monorepo`) calls `/api/jobs`, `/api/settings`,
  `/api/trigger-flows`; Core Hub calls `/api/webhooks/*`, lists `corehub_backup` jobs and resolves
  `{{chronos_address}}` from the `Module-Port` / `Module-Scheme` the handshake advertises. A field removed or renamed, a
  status code changed, a 422 turned into a 500 (!40) breaks them. The OpenAPI schema must still build
  (`tests/test_openapi_schema.py`, !39).
- **Every route has its guard.** Browser routes take `current_user` (read), `require_control` (run now,
  enable/disable), `require_manage` (create, edit, delete) or `require_config` (settings), as `docs/auth-plan.md` says;
  `tests/security/test_router_guards.py` checks the guards of the job and settings routers. `/api/pipelines/*` needs a private client address **and**
  `X-Chronos-Internal-Token`; `/api/webhooks/*` and platform-event flows check `X-Chronos-Webhook-Secret`; HTTP-fired
  flows check `X-Trigger-Token` with `secrets.compare_digest` (!63). A new route without a guard, or a guard weaker
  than the routes next to it, is a finding. `CHRONOS_AUTH_FAIL_OPEN` stays a debug switch that is off unless set.
- **A secret never leaves where it is kept.** No JWT, cookie, trigger token, webhook secret, internal token, licence or
  keystore password in a log line, an exception message, a job's `last_error_message`, an API answer other than the
  one that creates it, or a file that is not mode 0600 (`core/internal_auth.py`). Not even a prefix, nor a mask that
  shows its length. A database URL is logged through `db_url_for_logs` (`db/url.py`). A user's SQL or AI agent input is
  logged only truncated: `preview_query_sql` for a text, `payload_for_logs` for a request body (`models/models.py`).
- **Threads and the event loop.** APScheduler runs `_execute_job` in a worker thread; chains and flows run on the loop
  or in threads; FastAPI serves requests in parallel with both. Look for a SQLAlchemy session shared across threads
  (each run opens its own through `get_db`), an `asyncio.run` inside code that may already be on a loop, a blocking
  call (`requests`, `time.sleep`) on the event loop, and a run-now that races a scheduled fire of the same job.
- **Linux and Windows are both shipped.** Windows runs `GluesyncScheduler.exe` (PyInstaller, `Dockerfile.windows`) with
  no `entrypoint.sh`, `C:\app` paths, `SSL_ENABLED=true` by default and `healthcheck.ps1`. A change to
  `entrypoint.sh`, `healthcheck.py`, a Dockerfile or a data file the code reads says what the Windows side does:
  `healthcheck.ps1` follows `healthcheck.py`, a new package or data file reaches the exe (`--collect-all`,
  `--add-data`), and a new image change is made in `Dockerfile` and `Dockerfile.debian` alike. A change to the run-as
  logic of `entrypoint.sh` keeps an existing root install as root (!49, !50) and updates
  `tests/entrypoint/test-run-as.sh`.
- **The disaster-recovery guard comes first.** Nothing opens, creates or migrates `scheduler.db` before
  `dr_guard.activate()` (server, migrations, the CLI job runner), and exit code 75 keeps meaning "not the serving node"
  (!51).
- **`/health` answers while Core Hub is away.** Startup returns before the Core Hub link completes; the link and the job
  load run in a background task (!57). A new startup step that waits on Core Hub goes into that task.
- **The SDK moves in two places.** `gluesync-sdk==<version>` in `requirements.txt` (Linux images, CI) and the
  `gluesync-sdk` submodule (copied into the Windows build) point at the same release (`d04cfac`). The tests stub the
  SDK (`tests/conftest.py`); CI only checks that the pinned version can be downloaded.
- **No real service in a test.** A test uses a fake Core Hub or a mock of `fetch_core_hub` / the SDK client, a temporary
  SQLite file, and a `now` passed in (`plan_missed_runs(jobs, now)`), never a sleep on the wall clock or the network. A
  new test file runs in the CI selection: it is not added to the `--ignore` list of the `test` job.
- **A fix comes with the test that reproduces the bug.** The merge request of a fix adds a test that fails without the
  fix and passes with it; a scheduling or Core Hub behaviour that a unit test cannot reach gets a sandbox scenario or
  check. When neither can reproduce it, the description says so and how the fix was verified (a lab run, a portal
  integration test).
- **The README stays true.** A merge request that changes a behaviour, a task type, an environment variable or a default
  that the README describes changes that text in the same change.

## Self-review before a merge request

**An adversarial self-review comes before every merge request**, as in `gluesync-kotlin`. This is the rule;
[Self-review procedure](#self-review-procedure) says how to run it.

- **When.** Before a merge request is opened, and before it is marked ready when commits were added since. Not on later
  pushes.
- **What.** Sections 1 to 4 of [Reviewing a merge request](#reviewing-a-merge-request) on the whole branch against its
  merge base, with every rule in this file.
- **Cold.** A fresh AI agent (a new session, never a fork of the session that did the work) or a colleague reviews the
  branch as someone who did not write it and tries to refute it. It gets only the fixed brief of the procedure, nothing
  from the work on the branch (the session, its plan, a summary of the change, earlier rounds' findings, the author's
  notes, memories or replies), and finds the rest itself. A choice that only those explain is a finding.
- **Fixed, not posted.** Every finding the branch introduces is fixed on the branch, nits included, test first for a
  bug, at its cause and everywhere the same problem occurs, not only at the line reported. A plausible finding is
  settled, reproduced or ruled out. Nothing is posted on the merge request.
- **Rounds.** After the fixes, a new cold reviewer reviews the whole branch again the same way, until a round finds
  nothing above a nit that the branch introduced; those nits are fixed too. Three rounds at most: when the third still
  finds more than nits, its findings are fixed and the author stops and asks the owner of the branch whether to run
  another round.
- **Left out.** Only what the branch did not introduce: a pre-existing problem, or a fix that a rule sends to a change of
  its own. The merge request description says so.

## Opening a merge request

**Every merge request is opened the same way**: a Conventional Commits title, target `main` (a hotfix cut from a
`release-*` tag is merged back into `main` afterwards, as `!65` did), the author as
assignee, `daniele.angeli` as reviewer, and an English description with: what changes, why, how it was tested (the test command as CI runs it and its
count; the sandbox; a lab or portal run when the change is in a Dockerfile, `entrypoint.sh` or the Windows build), the
setting and its default for a new behaviour, and the ticket. A change that needs a step outside this repository (Core
Hub in `gluesync-kotlin`, the UI in `gluesync-nodejs-monorepo`, the docs changelog, a kit in `gluesync-demo-kits` or the
trial assembler) names it, with the merge request there when it exists and the order to merge in. No customer data,
logs or names go into the code, the tests or the sandbox scenarios. Releasing is a separate step, in
[`CLAUDE.md`](CLAUDE.md).

## Quality gates

| Job (`.gitlab-ci.yml`) | When | What runs | Fails on |
|---|---|---|---|
| `test` | merge requests, `main` | `sh tests/entrypoint/test-run-as.sh`, then `pytest tests/` without the seven files in its `--ignore` list, with coverage; first, `pip download` of the pinned `gluesync-sdk` | a failing test or entrypoint check; a `gluesync-sdk` pin that cannot be downloaded. Coverage is reported, not enforced |
| `build-sonar` | merge requests, `main` | SonarQube on `gluesync_scheduler/`, waiting for the quality gate | any new issue on new code, or more than 3% duplicated new lines (no coverage threshold). The job has `allow_failure: true`: the pipeline stays green, but a release needs it green ([`CLAUDE.md`](CLAUDE.md)) |
| `sandbox_image`, `sandbox` (4 shards) | merge requests | the real Chronos against the fake Core Hub (`ci/sandbox-job.sh`, `sandbox/lib/gate.mjs`) | any check that fails beyond `sandbox/known-findings.json` (empty today), or a listed finding that no longer occurs |
| `deploy-linux`, `deploy-windows-nanoserver`, `update_budibase_version` | tags only (`tag-v*`, `beta-v*`, `release-*`) | image builds, Trivy (`--exit-code 0`, it never fails), FTP upload, the catalog version | a build or push error, or no digest for the pushed image |
| `sign-images` | `release-*` and `beta-v*` tags, after the images | signs the four Docker Hub images by digest with cosign 3 and a key in AWS KMS, then verifies each with `cosign.pub`, up to 6 times, 10 s apart: Docker Hub can take some seconds to list a new signature | GitHub, AWS, Docker Hub or the Sigstore log refusing or not answering: the images are out, unsigned, and the catalog is not updated; run the job again. A signature not listed after the last check: run the job again too. A failed deploy job has the same effect, since the signing waits for all of them: run it again and the signing follows, or cut a new tag. Running a deploy job that had succeeded again publishes a new, unsigned image: run `sign-images` again after it. A missing `SIGNING_AWS_ROLE_ARN`: set it, then run the job again. A wrong cosign checksum, or a `cosign.pub` that is not the KMS key: both are in the tagged commit, so fix them on `main` and cut a new tag. An alpha tests the digests the deploy jobs write; the signing itself first runs on a beta |

- No merge request job builds an image: a change to a Dockerfile, `entrypoint.sh` (beyond the run-as script),
  `healthcheck.ps1` or the Windows build is checked first on an alpha tag. The review reads those files with care.
- No linter and no formatter run: the coding rules are checked by the review and, in part, by Sonar.
- Locally: the CI command of the `test` job in a 3.12 venv (`pip install pytest pytest-cov pytest-asyncio` and
  `requirements.txt` without `gluesync-sdk` and `pyjks`); the sandbox as [`sandbox/README.md`](sandbox/README.md) says
  (rebuild the image first: `node run.mjs build --rebuild`).
- GitLab does not require a green pipeline to merge here: the gates hold because nobody merges a red one.

## Reviewing a merge request

A review answers one question: what goes wrong, for whom, when this merge request is merged as it is. Each finding is a
concrete scenario, checked against the code before it is reported.

### 1. Set up

1. **Read the context.** The description, the ticket it links (GSSD, GS, GSPRJ), the target branch, and the earlier
   threads when this is not the first round.
2. **Write down the head SHA, the target and the merge base.** The review covers that head.
3. **Read the diff against the merge base**, the list of files first. Leave out `debug-container/` binaries and PDFs.
4. **Read the pipeline of the head**: the job names and their status, not the logs. A red job is named in the summary.
5. **Read each changed file whole, with what it calls and what calls it**: the route behind a service call, the
   `fetch_core_hub` call behind a task, the model and migration behind a column, the scheduler path and the CLI path
   (`cli/job_runner.py`) of the same task.
6. **Read the other side of a contract** when the merge request calls or changes one. In `gluesync-kotlin`, read the
   route on `master` (the next Core Hub) and on the `release/<version>` branch of the Core Hub GA that Chronos `main`
   is tested against (the GA and the one before it, as the end-to-end step of [`CLAUDE.md`](CLAUDE.md) runs). In
   `gluesync-nodejs-monorepo`, read the caller on `main`. A part that could not be read makes a finding `plausible`,
   not `confirmed`.

### 2. Review by area

A small merge request is one area. A large one is split by area so that each is read in full with the code around it.

| Area | What goes wrong here | Seen in this repository |
|---|---|---|
| Scheduling and time (`services/scheduler_service.py`, `core/timezone_utils.py`) | a fire missed or doubled on a DST night; `next_run` shown an hour off; a cron read differently by APScheduler and croniter; day-of-month and day-of-week AND-ed | GSSD-1457 (!46, !48, `dst-*` scenarios); GSSD-311 (!36); croniter off by an hour with ZoneInfo (!60) |
| Restart and catch-up | a run lost while Chronos was down; a replay outside its window; an exit-maintenance never replayed; a job scheduled twice while the Core Hub link starts | !46, !48, !57 |
| Database and migrations (`models/`, `migrations/`, `db/migrate.py`) | a column missing on one platform or one starting release; a migration that runs before its table exists; a conversion that runs twice; a stored value an older release wrote and the new code cannot read | !32, !33 ("the fourth time a schema has gone out of sync"), !48 |
| Task types and Core Hub calls (`services/job_service.py`, `core/play_pause.py`, `api/pipeline_router.py`) | a type missing from one of the maps; a wrong route or body; a 4xx retried or a 5xx not; a run reported failed while Core Hub still applies it; a resumed snapshot where a fresh one was meant | GSSD-1346 `fromScratch` (!30); !55, !56; `slow-corehub-false-failure` (!63) |
| Chains and trigger flows (`services/chain_execution_service.py`, `services/trigger_flow_service.py`) | an async event cancelled at the end of the chain; a group action applied to the whole pipeline; a webhook left registered or never re-registered; a sync event that never times out | `trailing-async-chained-event-dropped`, `group-chained-events-act-on-whole-pipeline` (!63) |
| Security (`security/`, `core/internal_auth.py`, routers) | a route without its role guard; the internal API open to the Docker network; a webhook accepted without its secret; a token in a log | `internal-pipeline-api-open-to-private-ranges`, `platform-event-endpoint-unauthenticated` (!63); Podman networks (!49) |
| API and serialization (`api/`, `models/schemas.py`, `core/app.py`) | a datetime without offset; a validation error answered 500; a recursion in the encoder; a field the UI or Core Hub reads removed | GS-1495 (!64); the 422 → 500 encoder loop (!40); OpenAPI recursion (!39) |
| Startup, health and DR (`core/app.py`, `core/health*.py`, `dr_guard.py`, `healthcheck.*`) | `/health` silent while Core Hub is away; the database opened before the DR gate; a standby restart-looped | !57, !51 |
| Images and platforms (Dockerfiles, `entrypoint.sh`, `ci/`) | a Windows build that skips a step (cmd `if/else` chains); a package missing from the exe; an existing root install moved to uid 1017; a base image that moves under a pinned Python | !39, !49, !50, the Python pin note in `Dockerfile` |
| Tests and sandbox | a fix with no test that fails without it; a new test in an ignored file; real time or network in a test; a sandbox scenario that counts from the wrong moment | the sandbox race in !48 |

Every review, whatever its size, also makes these passes over the lines the merge request adds:

- **The rules.** Each coding rule and each review rule, including those no gate checks. A rule comment applies to every
  occurrence in the merge request, not only to the line where it is posted.
- **Time.** Both DST nights, a job outside UTC, a restart across a fire time.
- **Upgrade.** A database from each baseline in `tests/data/schemas/`, an existing root install, an older Core Hub on
  the other side.
- **Security.** Guards, tokens, secrets in logs and answers.
- **Both platforms.** What the change does on Windows (`GluesyncScheduler.exe`, `C:\app`) as well as on Linux.

The failures that matter most in Chronos, in order:

- a scheduled action run twice, run at the wrong time, or never run: a pipeline left in maintenance, a snapshot missed,
  a stop that never came;
- a schema or a stored value that a released version wrote and this one cannot read, on one platform or one starting
  release;
- an action run without the right to run it: a guard missing, the internal API reachable, a secret exposed;
- the Chronos API or the Core Hub calls disagreeing with the other side;
- a run reported failed while it worked, or reported fine while it failed, so nobody looks;
- a container that is unhealthy, restart-loops or does not start on one platform.

### 3. Verify every finding

A finding is reported only after trying to refute it: read again the code paths it names and look for what would make
it false (a guard in a caller, a check in the migration, a retry in `fetch_core_hub`, a test that covers it). What is
the same at the merge base is `pre-existing`, not introduced by the merge request. The verdict goes with the finding:

| Verdict | Meaning |
|---|---|
| confirmed | traced end to end through the code (the route, the service, the Core Hub call or the migration), or reproduced by a test or a sandbox run |
| plausible | holds if an assumption is true, and the report names it (how Core Hub answers, a state that could not be produced, a repository that was not read) |
| refuted | dropped from the report; the report says how many were dropped |

A reviewer that cannot run code says which files and lines it traced for each finding. A person reproduces a serious or
disputed finding with a test on the branch that fails, and runs the same on the merge base. Write down what was checked
and found right as well, so that the next round does not redo it.

### 4. Severity

| Severity | When |
|---|---|
| blocker | a scheduled action run twice, at the wrong time, or lost; an upgrade that breaks on an existing database; a route reachable without its guard or a secret exposed; a container that does not start or restart-loops; a broken build or tag pipeline |
| major | wrong behaviour in a realistic case that fails loudly or has a workaround; a broken contract with Core Hub or the UI; a run that waits forever or retries without a bound |
| minor | an edge case; a misleading message, log or `last_error_message`; a missing validation; a cost with a bounded effect |
| nit | readability, duplication and style |

Severity measures the effect, not the rule. A breach of a rule in this file names the rule and is fixed before merging,
even when it is a nit.

### 5. What is not reported

- **A failing test or sandbox check**: the red job is named once in the summary, with the test's name, not reported as
  findings.
- **An issue SonarQube has posted on the merge request**: it comments each one, and the `build-sonar` gate fails on any
  of them. A red `build-sonar` is named once in the summary; since the job may fail without stopping the pipeline, the
  summary says it has to be green before a release.
- **A preference** no rule states: a different name, another way to write the same thing.
- **A problem in another repository** (Core Hub, the UI, the docs, a kit) is not a finding on this merge request: it
  goes in a general thread, marked as a follow-up there, with what was read.

Style is not on this list: no tool checks it here, so a breach of a coding rule is reported. Neither is a missing test:
coverage is not enforced.

### 6. The report and the threads

The report stays out of the merge request branch. It holds the merge request, the head SHA, the target and the merge
base, the pipeline status, the areas, what was not covered, and how many findings were refuted; a summary table, most
severe first (`# | severity | verdict | area | finding | file:line`); and for each finding its `path:line` at the head,
**Scenario** (the state or input, the steps, the wrong outcome), **Evidence** (the lines that make it happen),
**Suggestion** (the fix, when it is clear) and **Verification** (what was traced, or the test that reproduces it).

On the merge request, everything is in English and short: one summary note (the head reviewed, what was found right,
what was not covered, the list of threads) and one thread per finding, on its line at the head, starting with its kind:
**Bug**, **Risk**, **Test**, **Design**, **Question**, or **Rule** (naming the rule). A finding with no single line goes
in a general thread. On the next round, each open thread is checked against the new head: resolved when fixed,
answered when not.

### Self-review procedure

The rule is in [Self-review before a merge request](#self-review-before-a-merge-request). It runs sections 1 to 4 with
these differences:

- **Setup.** The reviewer works on its own worktree of the head (`git worktree add --detach <path> <branch>`), never on
  the author's checkout. Before the merge request is opened there are no threads; before marking it ready, it reads the
  threads others left (Sonar, colleagues), not the author's replies. When `main` has moved on, the author rebases first.
- **The reviewer** gets this fixed brief and nothing else, filled in by the author:

  ```
  Cold self-review of a gluesync-scheduler-module (Chronos) branch, as AGENTS.md says.
  Worktree: <absolute path of the worktree of the head>
  Branch: <branch>
  Target: <target branch>
  Merge base: <sha>
  Head: <sha>
  Merge request: !<iid>, or none yet
  Ticket: <GSSD-NNNN, GS-NNNN or other key>, or none
  ```

  No summary of the change, no area to look at, no finding or fix of an earlier round. It reads the merge request
  description, the ticket and the threads others left itself, reads no note or memory about the branch, merge request
  or ticket and ignores any already in its context, covers the whole diff, says which areas and claims it checked,
  verifies every finding, and returns each with severity, verdict, `file:line`, scenario, evidence, suggestion and how
  it was verified. It edits and posts nothing.
- **After each round** the author fixes what the rule says, commits, and starts a new reviewer with the same brief at
  the new head, on the whole branch. Sections 5 and 6 do not apply.

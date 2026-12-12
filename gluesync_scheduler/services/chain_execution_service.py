[... earlier output omitted: 370 lines, 15454 characters dropped from the start ...]
    # Active listening window: correlation keys for which a chain is currently
    # executing and expecting a callback.  Callbacks for keys NOT in this set
    # are rejected by notify_webhook_received so that stale events (e.g. a
    # manual pipeline action that fires the same webhook outside the
    # scheduled window) are not consumed by the next chain run.
    _active_listeners: Set[str] = set()

    # Serializes all CoreHub webhook-list mutations (GET-then-PUT) to prevent
    # concurrent register/delete operations from overwriting each other.
    # Created lazily per-event-loop because the chain runs in a separate thread.
    _webhook_list_lock: Optional[asyncio.Lock] = None

    # Strong refs for fire-and-forget asyncio tasks (prevent GC before completion).
    _background_tasks: Set[asyncio.Task] = set()

    def _get_webhook_list_lock(self) -> asyncio.Lock:
        """Get or create the asyncio.Lock for the current event loop."""
        if self._webhook_list_lock is None:
            self._webhook_list_lock = asyncio.Lock()
        return self._webhook_list_lock

    # ---------------------------------------------------------------------------
    # Public entry points
    # ---------------------------------------------------------------------------

    def _open_sync_listening_window(self, events: List[ChainedJobEvent], job: ScheduledJob) -> Set[str]:
        """Register SYNC event keys so callbacks are accepted during this chain run."""
        sync_event_keys: Set[str] = set()
        for event in events:
            if event.execution_mode == ExecutionMode.SYNC:
                key = str(event.id)
                sync_event_keys.add(key)
                # Clean up any stale pre-arrival buffer from a previous run
                self._pre_arrival.pop(key, None)

        self._active_listeners.update(sync_event_keys)
        logger.info(
            "Active listening window opened for job %d: %d sync event(s) %s",
            job.id, len(sync_event_keys), sorted(sync_event_keys) if sync_event_keys else "[]",
        )
        return sync_event_keys

    def _close_sync_listening_window(self, sync_event_keys: Set[str], job_id: int) -> None:
        """Close the listening window and clear pre-arrival buffers for these keys."""
        self._active_listeners.difference_update(sync_event_keys)
        for key in sync_event_keys:
            self._pre_arrival.pop(key, None)
        logger.info("Active listening window closed for job %d", job_id)

    def _sync_event_failure_message(self, event: ChainedJobEvent) -> str:
        webhook_detail = getattr(self, '_last_webhook_error', None)
        if webhook_detail:
            return (
                f"Chained event pos={event.position} "
                f"({event.task_type}) failed: {webhook_detail}"
            )
        return (
            f"Chained event pos={event.position} "
            f"({event.task_type}) failed or timed out"
        )

    async def _run_chained_events(
        self, job: ScheduledJob, events: List[ChainedJobEvent], db: Session, errors: list
    ) -> None:
        """Execute chained events sequentially; append to errors and stop on SYNC failure."""
        pending: List[asyncio.Task] = []
        try:
            for index, event in enumerate(events):
                logger.info(
                    "Chained event pos=%d type=%s mode=%s pipeline=%s",
                    event.position, event.task_type, event.execution_mode, event.pipeline_id,
                )
                if event.execution_mode == ExecutionMode.ASYNC:
                    # Not awaited before the next step, but finished before the chain returns.
                    pending.append(self._start_async(self._measured_async_step(event, db)))
                    continue

                # Sync: wait for preceding step's callback, then fire the event.
                # QUERY_STUDIO has no Hub completion webhook — skip wait and use HTTP.
                preceding = job.task_type if index == 0 else events[index - 1].task_type
                success = await self._execute_sync_event(event, db, preceding)
                chronos_metrics.record_chain_step(event.task_type, ExecutionMode.SYNC, success)
                if not success:
                    err_msg = self._sync_event_failure_message(event)
                    logger.error(err_msg)
                    errors.append(err_msg)
                    break
        finally:
            await self._finish_async(pending)

    async def _measured_async_step(self, event: ChainedJobEvent, db: Session) -> bool:
        success = False
        try:
            success = bool(await self._execute_chained_event(event, db))
            return success
        finally:
            chronos_metrics.record_chain_step(event.task_type, ExecutionMode.ASYNC, success)

    def _start_async(self, coro) -> "asyncio.Task":
        task = asyncio.create_task(coro)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    @staticmethod
    async def _finish_async(pending: List["asyncio.Task"]) -> None:
        """Wait for the async events a chain started.

        Scheduled jobs run their chain with asyncio.run() on a worker thread, which cancels every
        task still pending when the chain returns: an async event with nothing awaited after it
        was cancelled before it sent its request (sandbox finding trailing-async-chained-event-dropped).
        """
        if not pending:
            return
        for result in await asyncio.gather(*pending, return_exceptions=True):
            if isinstance(result, BaseException):
                logger.error("Async chained event failed: %s", result)

    def _persist_chain_errors(self, job: ScheduledJob, db: Session, errors: list) -> None:
        """Persist chain errors onto the parent job so the UI can surface them."""
        if not errors:
            return
        try:
            parent = db.query(ScheduledJob).filter(
                ScheduledJob.id == job.id
            ).first()
            if parent:
                parent.last_error_message = "; ".join(errors)
                parent.last_run_error_time = datetime.now(timezone.utc)
                db.commit()
        except Exception:
            logger.exception("Failed to persist chain error to DB")

    async def execute_chain(self, job: ScheduledJob, db: Session) -> dict:
        """Called after the parent job executes successfully.

        Returns a dict with keys:
          - started: bool — whether any chained events exist
          - success: bool — whether all events completed without error
          - errors: list[str] — human-readable error messages
        """
        events: List[ChainedJobEvent] = (
            db.query(ChainedJobEvent)
            .filter(ChainedJobEvent.parent_job_id == job.id)
            .order_by(ChainedJobEvent.position)
            .all()
        )
        if not events:
            return {"started": False, "success": True, "errors": []}

        logger.info(
            "Executing chained events for job %d (%s): %d event(s)",
            job.id, job.name, len(events)
        )

        sync_event_keys = self._open_sync_listening_window(events, job)
        errors: list[str] = []

        try:
            await self._run_chained_events(job, events, db, errors)
        finally:
            self._close_sync_listening_window(sync_event_keys, job.id)

        chain_success = len(errors) == 0
        chronos_metrics.record_chain_run(chain_success)
        self._persist_chain_errors(job, db, errors)
        return {"started": True, "success": chain_success, "errors": errors}

    async def execute_trigger_flow(
        self,
        flow_id: int,
        events: list,
        source: str = "manual",
        event_payload: Optional[Dict[str, Any]] = None,
    ) -> bool:
        """Execute a list of TriggerFlowEvent ORM objects as an ExecutableEvent chain.

        Returns True when the chain completed without stopping early, False otherwise.
        Imports TriggerFlowEvent lazily to avoid circular imports.
        """
        if not events:
            logger.info("TriggerFlow %d has no events — nothing to execute", flow_id)
            return True

        logger.info("Executing TriggerFlow %d: %d event(s)", flow_id, len(events))

        executables = []
        for event in events:
            executable = ExecutableEvent.from_trigger(event)
            if executable.task_type == TaskType.AI_AGENT_RUN:
                guard = loop_guard_error(
                    executable.task_type,
                    source,
                    event_payload,
                    executable.allow_ai_run_loop,
                )
                if guard:
                    logger.error("TriggerFlow %d event %d: %s", flow_id, event.id, guard)
                    return False
                executable.event_payload = event_payload
                executable.resolved_input = build_run_input(
                    executable.prompt_template,
                    executable.payload_allow_list,
                    parse_json_object(executable.agent_input),
                    event_payload,
                )
                executable.resolved_idempotency_key = interpolate_idempotency_key(
                    executable.idempotency_key,
                    executable.payload_allow_list,
                    event_payload,
                )
                executable.correlation_id = chronos_correlation_id(
                    flow_id,
                    event.id,
                    source_run_or_fire_id(event_payload, f"fire-{flow_id}"),
                )
            executables.append(executable)
        return await self._run_executable_list(executables)

    async def _run_executable_list(self, events: List[ExecutableEvent]) -> bool:
        """Core sequential executor for any list of ExecutableEvent items.

        ASYNC events are fire-and-forget; SYNC events are fired sequentially
        and the chain stops on the first failure.  Note: SYNC events here do
        NOT use the persistent-webhook-wait mechanism (that path is exclusive
        to scheduled chained events via execute_chain).  TriggerFlow sync
        events fire one at a time and check the HTTP response only.
        """
        pending: List[asyncio.Task] = []
        try:
            for event in events:
                logger.info(
                    "Executing event pos=%d type=%s mode=%s pipeline=%s",
                    event.position, event.task_type, event.execution_mode, event.pipeline_id,
                )
                if event.execution_mode == ExecutionMode.ASYNC:
                    pending.append(self._start_async(self._execute_event(event)))
                    continue
                success = await self._execute_event(event)
                if not success:
                    logger.error(
                        "Sync event pos=%d failed — stopping chain",
                        event.position,
                    )
                    return False
            return True
        finally:
            await self._finish_async(pending)

    def sync_register_webhooks_for_events(
        self, events: List[ChainedJobEvent], main_job_task_type: TaskType
    ) -> None:
        """Sync wrapper to register persistent webhooks for SYNC chained events.

        Called from JobService.create_job / update_job (sync context).
        ASYNC events are skipped (they don't use webhooks).
        ``main_job_task_type`` is the parent job's task type — used to determine
        which completion event the first SYNC event should listen for.
        ``events`` is the full list of chained events (both SYNC and ASYNC)
        so that the preceding step's task type can be resolved correctly even
        when the preceding event is ASYNC.
        """
        sync_events = [e for e in events if e.execution_mode == ExecutionMode.SYNC]
        if not sync_events:
            return
        try:
            _run_coroutine_blocking(
                lambda: self._register_webhooks_batch(events, main_job_task_type),
                "Failed to register webhooks in thread",
            )
        except Exception as exc:
            logger.exception("Failed to register webhooks for events: %s", exc)

    def sync_delete_webhooks_for_events(self, event_ids: List[int]) -> None:
        """Sync wrapper to delete persistent webhooks for the given event IDs.

        Called from JobService.update_job / delete_job (sync context).
        """
        if not event_ids:
            return
        webhook_ids = [f"{_CHRONOS_WEBHOOK_PREFIX}{eid}" for eid in event_ids]
        try:
            _run_coroutine_blocking(
                lambda: self._delete_webhooks_batch(webhook_ids),
                "Failed to delete webhooks in thread",
            )
        except Exception as exc:
            logger.exception("Failed to delete webhooks for events %s: %s", event_ids, exc)

    def sync_delete_webhooks_for_job(self, job_id: int) -> None:
        """Sync wrapper to delete all persistent webhooks for a job's chained events.

        Called from JobService.delete_job (sync context).
        """
        try:
            from gluesync_scheduler.db.database import SessionLocal
            db = SessionLocal()
            try:
                events = db.query(ChainedJobEvent).filter(
                    ChainedJobEvent.parent_job_id == job_id
                ).all()
                event_ids = [e.id for e in events]
            finally:
                db.close()
            self.sync_delete_webhooks_for_events(event_ids)
        except Exception as exc:
            logger.exception("Failed to delete webhooks for job %d: %s", job_id, exc)

    # ------------------------------------------------------------------
    # Platform event trigger flow webhook management
    # ------------------------------------------------------------------

    def sync_register_platform_event_webhook(
        self, flow_id: int, platform_event: str
    ) -> None:
        """Register a persistent webhook in CoreHub for a platform event trigger flow.

        When the specified platform event fires in CoreHub, the webhook callback
        triggers Chronos to execute the flow's chained actions.
        """
        if not platform_event:
            return
        try:
            _run_coroutine_blocking(
                lambda: self._register_platform_event_webhook(flow_id, platform_event),
                "Failed to register platform event webhook in thread",
            )
        except Exception as exc:
            logger.exception("Failed to register platform event webhook for flow %d: %s", flow_id, exc)

    def sync_delete_platform_event_webhook(self, flow_id: int) -> None:
        """Delete the persistent webhook from CoreHub for a platform event trigger flow."""
        webhook_id = f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{flow_id}"
        try:
            _run_coroutine_blocking(
                lambda: self._delete_webhooks_batch([webhook_id]),
                "Failed to delete platform event webhook in thread",
            )
        except Exception as exc:
            logger.exception("Failed to delete platform event webhook for flow %d: %s", flow_id, exc)

    async def reregister_platform_event_webhooks(self) -> int:
        """Register again the webhook of every platform-event trigger flow (called at startup).

        Upserts by id, so it is idempotent; it brings webhooks registered by older versions
        (without the secret header, which callbacks now need) up to date.
        """
        from gluesync_scheduler.db.database import SessionLocal
        from gluesync_scheduler.models.models import TriggerFlow
        db = SessionLocal()
        try:
            flows = [(f.id, f.platform_event) for f in db.query(TriggerFlow).filter(TriggerFlow.platform_event.isnot(None)).all()]
        finally:
            db.close()
        done = 0
        for flow_id, platform_event in flows:
            if platform_event and await self._register_platform_event_webhook(flow_id, platform_event):
                done += 1
        return done

    async def _register_platform_event_webhook(
        self, flow_id: int, platform_event: str
    ) -> Optional[str]:
        """Register a persistent webhook in CoreHub that listens for a platform event.

        When the event fires, CoreHub calls back to Chronos which then executes
        the trigger flow's chained actions.
        """
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.error("Cannot register platform event webhook — corehub URL unknown")
                return None

            # CoreHub expands {{chronos_address}} to the connected Chronos module.
            callback_url = _corehub_chronos_webhook_url("/api/webhooks/platform-event")
            webhook_id = f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{flow_id}"
            webhook_secret = _flow_webhook_secret(flow_id)
            if not webhook_secret:
                logger.error("Cannot register platform event webhook — flow %d not found", flow_id)
                return None

            new_webhook = {
                "id": webhook_id,
                "name": f"chronos-platform-event-{flow_id}",
                "webhookUrl": callback_url,
                "enabled": True,
                "enabledEvents": [platform_event],
                "pipelineFilter": [],
                "entityFilter": [],
                "groupFilter": [],
                "customHeaders": {
                    "X-Trigger-Flow-ID": str(flow_id),
                    "EXT_MODULE": "chronos",
                    PLATFORM_WEBHOOK_SECRET_HEADER: webhook_secret,
                },
                "skipTlsVerification": True,
                "retryConfig": {
                    "maxRetries": 0,
                    "initialDelayMs": 0,
                    "backoffMultiplier": 1.0,
                    "maxDelayMs": 0,
                },
            }

            def _on_failure(attempt: int, max_attempts: int, put_resp: requests.Response) -> None:
                logger.error(
                    "Failed to register platform event webhook (attempt %d/%d): HTTP %d — response: %s",
                    attempt, max_attempts, put_resp.status_code, put_resp.text[:300],
                )

            if await self._upsert_webhook_with_retry(new_webhook, corehub_url, _on_failure):
                logger.info("Registered platform event webhook %s for flow %d (event=%s)", webhook_id, flow_id, platform_event)
                return webhook_id
            return None
        except Exception as exc:
            logger.exception("Exception registering platform event webhook: %s", exc)
            return None

    async def _upsert_webhook_with_retry(self, new_webhook: dict, corehub_url: str, on_failure) -> bool:
        """Upsert ``new_webhook`` into CoreHub's webhook list (GET, replace by id, PUT).

        Tries up to 3 times under ``_webhook_list_lock``, calling
        ``on_failure(attempt, max_attempts, put_resp)`` after each rejected PUT.
        Returns True once a PUT succeeds.
        """
        config_endpoint = f"{corehub_url}/global-config/webhooks"
        auth_headers = _get_corehub_auth_headers()
        ssl_verify = _get_corehub_ssl_verify()
        webhook_id = new_webhook["id"]

        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            async with self._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                existing = (_json_list(get_resp) if get_resp.status_code == 200 else None) or []

                # Remove any existing webhook with the same id (idempotent upsert)
                updated = [w for w in existing if w.get("id") != webhook_id] + [new_webhook]
                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    return True
                on_failure(attempt, max_attempts, put_resp)

            if attempt < max_attempts:
                await asyncio.sleep(0.5 * attempt)

        return False

    async def _register_webhooks_batch(
        self, events: List[ChainedJobEvent], main_job_task_type: TaskType
    ) -> None:
        """Register persistent webhooks for multiple events sequentially.

        For each SYNC event, the webhook listens for the **preceding** step's
        completion event(s) — that's the signal that tells Chronos to proceed.
        ``events`` is the full list of chained events (both SYNC and ASYNC)
        so the preceding step's task type can be resolved even when it is ASYNC.
        """
        # Build a lookup of ALL events by position to find preceding siblings.
        # This must include ASYNC events so that a SYNC event whose preceding
        # sibling is ASYNC resolves the correct task type instead of falling
        # back to the parent job's task type.
        all_events_by_pos = {e.position: e for e in events}
        sync_events = [e for e in events if e.execution_mode == ExecutionMode.SYNC]
        for event in sync_events:
            if event.position == 0:
                preceding_task_type = main_job_task_type
            else:
                prev = all_events_by_pos.get(event.position - 1)
                preceding_task_type = prev.task_type if prev else main_job_task_type
            if not _task_type_to_webhook_events(preceding_task_type):
                logger.info(
                    "Skipping webhook registration for event %d — preceding task %s has no Hub completion webhook",
                    event.id, preceding_task_type,
                )
                continue
            webhook_id = await self._register_corehub_webhook(event, preceding_task_type)
            if not webhook_id:
                detail = getattr(self, '_last_webhook_error', 'unknown error')
                logger.error(
                    "Could not register persistent webhook for event %d: %s",
                    event.id, detail,
                )

    async def _delete_webhooks_batch(self, webhook_ids: List[str]) -> None:
        """Delete multiple webhooks from CoreHub in a single GET-then-PUT cycle."""
        if not webhook_ids:
            return
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.warning("Cannot delete webhooks — corehub URL unknown")
                return

            config_endpoint = f"{corehub_url}/global-config/webhooks"
            auth_headers = _get_corehub_auth_headers()
            ssl_verify = _get_corehub_ssl_verify()

            ids_to_remove = set(webhook_ids)

            async with self._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                if get_resp.status_code != 200:
                    logger.warning("Cannot fetch webhook list for batch delete: HTTP %d", get_resp.status_code)
                    return

                existing = _json_list(get_resp)
                if existing is None:
                    return

                updated = [w for w in existing if w.get("id") not in ids_to_remove]
                if len(updated) == len(existing):
                    # Nothing to delete
                    return

                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    removed = len(existing) - len(updated)
                    logger.info("Batch deleted %d webhook(s) from corehub", removed)
                else:
                    logger.error(
                        "Failed to batch delete webhooks: HTTP %d — response: %s",
                        put_resp.status_code, put_resp.text[:300],
                    )
        except Exception as exc:
            logger.warning("Exception during batch webhook delete: %s", exc)

    def notify_webhook_received(self, correlation_key: str) -> bool:
        """Called by the webhook receiver endpoint.

        Returns True when the key was pending or buffered, False when unknown.
        Callbacks are only accepted when the correlation key is in the
        ``_active_listeners`` set — i.e. when a chain is actively executing
        and expecting this callback.  Callbacks outside the active window
        are rejected so that stale events (e.g. manual pipeline actions)
        are not consumed by the next scheduled chain run.
        """
        if correlation_key not in self._active_listeners:
            logger.info(
                "notify_webhook_received: rejected key %s — not in active listening window",
                correlation_key,
            )
            return False

        event = self._pending.get(correlation_key)
        if event is not None:
            event.set()
            logger.info("notify_webhook_received: signalled key %s", correlation_key)
            return True
        # Buffer for a waiter that hasn't started yet (within the active window)
        self._pre_arrival[correlation_key] = True
        logger.info("notify_webhook_received: buffered key %s (no waiter yet)", correlation_key)
        return True

    # ---------------------------------------------------------------------------
    # Internal helpers
    # ---------------------------------------------------------------------------

    async def _execute_event(self, event: ExecutableEvent) -> bool:
        """Execute a single ExecutableEvent by calling the Chronos internal pipeline API.

        Returns True on HTTP 2xx, False otherwise.
        """
        try:
            ssl_enabled = os.getenv("SSL_ENABLED", "False").lower() in ("true", "1", "t")
            proto = "https" if ssl_enabled else "http"
            host = os.getenv("SCHEDULER_INTERNAL_HOST", "localhost")
            port = int(os.getenv("PORT", "8000"))
            base_url = f"{proto}://{host}:{port}/api"

            action = _task_type_to_action(event.task_type)
            if action is None:
                logger.error("Unknown task_type %s for event id=%d", event.task_type, event.id)
                return False

            endpoint = f"{base_url}/pipelines/{pipeline_path_id(event.pipeline_id)}/{action}"
            payload = _event_payload(event)

            timeout = internal_http_timeout_seconds()
            if event.task_type == TaskType.PIPELINE_AUDIT_PURGE:
                from gluesync_scheduler.models.transactions_audit import purge_http_timeout_seconds
                timeout = max(timeout, purge_http_timeout_seconds())
            if event.task_type == TaskType.ENTITY_VALIDATE:
                timeout = max(
                    timeout,
                    validation_http_timeout_seconds(len(_parse_json_list(event.entity_ids))),
                )
            if event.task_type == TaskType.BRAIN_REINDEX:
                from gluesync_scheduler.models.brain_reindex import (
                    brain_reindex_http_timeout_seconds,
                )
                timeout = max(timeout, brain_reindex_http_timeout_seconds())
            ssl_skip = os.getenv("SSL_SKIP_VERIFY", "False").lower() in ("true", "1", "t")
            verify = not ssl_skip if ssl_enabled else True

            response = await asyncio.to_thread(
                requests.post,
                endpoint,
                json=payload,
                headers=internal_headers(),
                timeout=timeout,
                verify=verify,
            )
            if response.status_code in (200, 201, 202):
                logger.info("Event id=%d executed OK (HTTP %d)", event.id, response.status_code)
                return True
            else:
                body_preview = response.text[:200] if response.text else ""
                logger.error(
                    "Chained event %d failed: HTTP %d — response: %s",
                    event.id, response.status_code, body_preview,
                )
                return False
        except Exception as exc:
            logger.exception("Event id=%d raised exception: %s", event.id, exc)
            return False

    async def _execute_sync_event(
        self, event: ChainedJobEvent, db: Session, preceding_task_type: Optional[TaskType] = None
    ) -> bool:
        """Wait for the preceding step's completion callback, then fire the event.

        The webhook is persistent (registered at job create/update time) and
        listens for the **preceding** step's completion event(s).  Here we
        wait for that callback, then fire the actual operation.
        The active listening window is managed by ``execute_chain``.

        QUERY_STUDIO has no CoreHub completion webhook; when it is the
        preceding step, skip the wait and treat the HTTP execute as done.
        """
        correlation_key = str(event.id)
        try:
            if preceding_task_type is not None and not _task_type_to_webhook_events(preceding_task_type):
                logger.info(
                    "Skipping webhook wait for event %d — preceding task %s completes via HTTP",
                    event.id, preceding_task_type,
                )
            else:
                timeout = event.webhook_timeout_seconds if event.webhook_timeout_seconds else 3600
                completed = await self._wait_for_webhook(correlation_key, timeout_seconds=timeout)
                if not completed:
                    chronos_metrics.record_chain_sync_wait_timeout()
                    logger.warning(
                        "Timed out waiting for preceding step callback for sync event %d",
                        event.id,
                    )
                    return False

            # Preceding step completed — now fire the actual task
            ok = await self._execute_chained_event(event, db)
            if not ok:
                return False

            return True
        finally:
            self._pending.pop(correlation_key, None)
            self._pre_arrival.pop(correlation_key, None)

    async def _register_corehub_webhook(
        self, event: ChainedJobEvent, preceding_task_type: TaskType
    ) -> Optional[str]:
        """Register a persistent webhook configuration in the corehub.

        The webhook is keyed by the chained event's database ID and stays
        in CoreHub until the event is deleted or updated.
        ``preceding_task_type`` determines which completion event(s) the webhook
        listens for — this is the **preceding** step's task type, so the
        callback signals that the preceding step is done and this event
        can proceed.
        Returns the webhook id on success, or None on failure.
        """
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                self._last_webhook_error = "CoreHub URL unknown"
                logger.error("Cannot register webhook — corehub URL unknown")
                return None

            # CoreHub expands {{chronos_address}} to the connected Chronos module.
            # Never use localhost here — that makes CoreHub POST to itself.
            callback_url = _corehub_chronos_webhook_url("/api/webhooks/notify")
            correlation_key = str(event.id)
            webhook_id = f"{_CHRONOS_WEBHOOK_PREFIX}{correlation_key}"

            # Map the **preceding** step's task type to the webhook event(s)
            # that signal its completion.  This is what tells Chronos that
            # the preceding step is done and this event can fire.
            enabled_events = _task_type_to_webhook_events(preceding_task_type)

            # Build filters so the webhook only fires for the specific
            # pipeline / entity / group being targeted.
            entity_ids = _parse_json_list(event.entity_ids)
            group_ids = _parse_json_list(event.group_ids)

            new_webhook = {
                "id": webhook_id,
                "name": f"chronos-event-{event.id}",
                "webhookUrl": callback_url,
                "enabled": True,
                "enabledEvents": enabled_events,
                "pipelineFilter": [event.pipeline_id] if event.pipeline_id else [],
                "entityFilter": entity_ids if entity_ids else [],
                "groupFilter": group_ids if group_ids else [],
                "customHeaders": {
                    "X-Event-ID": correlation_key,
                    "EXT_MODULE": "chronos",
                },
                "skipTlsVerification": True,
                "retryConfig": {
                    "maxRetries": 0,
                    "initialDelayMs": 0,
                    "backoffMultiplier": 1.0,
                    "maxDelayMs": 0,
                },
            }

            def _on_failure(attempt: int, max_attempts: int, put_resp: requests.Response) -> None:
                self._last_webhook_error = (
                    f"HTTP {put_resp.status_code}: {put_resp.text[:200]}"
                )
                logger.error(
                    "Failed to register corehub webhook (attempt %d/%d): HTTP %d — response: %s",
                    attempt, max_attempts, put_resp.status_code, put_resp.text[:300]
                )

            if await self._upsert_webhook_with_retry(new_webhook, corehub_url, _on_failure):
                logger.info("Registered corehub webhook %s for event %d", webhook_id, event.id)
                return webhook_id
            return None
        except Exception as exc:
            self._last_webhook_error = str(exc)
            logger.exception("Exception registering corehub webhook: %s", exc)
            return None

    async def _delete_corehub_webhook(self, webhook_config_id: str) -> None:
        """Remove the one-shot webhook from the corehub by rebuilding the list without it.

        Retried up to 3 times with exponential backoff to handle transient
        failures.  The GET-then-PUT cycle is protected by
        ``_webhook_list_lock`` to prevent concurrent mutations.
        """
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                corehub_url = _get_corehub_base()
                if not corehub_url:
                    return

                config_endpoint = f"{corehub_url}/global-config/webhooks"
                auth_headers = _get_corehub_auth_headers()
                ssl_verify = _get_corehub_ssl_verify()

                async with self._get_webhook_list_lock():
                    get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                    if get_resp.status_code != 200:
                        logger.warning(
                            "Cannot fetch webhook list for deletion (attempt %d/%d): HTTP %d",
                            attempt, max_attempts, get_resp.status_code,
                        )
                        if attempt < max_attempts:
                            await asyncio.sleep(0.5 * attempt)
                        continue

                    existing = _json_list(get_resp) or []
                    updated = [w for w in existing if w.get("id") != webhook_config_id]
                    put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                    if put_resp.status_code in _WEBHOOK_PUT_OK:
                        logger.info("Deleted corehub webhook %s", webhook_config_id)
                        return

                    logger.warning(
                        "Failed to delete corehub webhook %s (attempt %d/%d): HTTP %d",
                        webhook_config_id, attempt, max_attempts, put_resp.status_code,
                    )

            except Exception as exc:
                logger.warning(
                    "Exception deleting corehub webhook %s (attempt %d/%d): %s",
                    webhook_config_id, attempt, max_attempts, exc,
                )

            if attempt < max_attempts:
                await asyncio.sleep(0.5 * attempt)

        logger.error(
            "Could not delete corehub webhook %s after %d attempts — it may need manual cleanup",
            webhook_config_id, max_attempts,
        )

    @classmethod
    async def cleanup_stale_webhooks(cls) -> int:
        """Remove orphaned ``chronos-sync-*`` webhooks from CoreHub.

        Called at startup.  Compares the webhooks in CoreHub against the
        ChainedJobEvent table:
          - Webhooks whose event ID no longer exists in DB are removed (orphans).
          - Webhooks whose event still exists are left in place (persistent).
        Returns the number of orphaned webhooks removed.
        """
        removed = 0
        try:
            corehub_url = _get_corehub_base()
            if not corehub_url:
                logger.warning("Cannot cleanup stale webhooks — corehub URL unknown")
                return 0

            # Fetch all SYNC event IDs from the DB
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.models.models import TriggerFlow
            db = SessionLocal()
            try:
                valid_events = db.query(ChainedJobEvent).filter(
                    ChainedJobEvent.execution_mode == ExecutionMode.SYNC
                ).all()
                valid_ids = {f"{_CHRONOS_WEBHOOK_PREFIX}{e.id}" for e in valid_events}

                # Also collect valid platform event webhook IDs
                valid_flows = db.query(TriggerFlow).filter(
                    TriggerFlow.platform_event.isnot(None)
                ).all()
                valid_ids.update(
                    {f"{_CHRONOS_PLATFORM_WEBHOOK_PREFIX}{f.id}" for f in valid_flows}
                )
            finally:
                db.close()

            config_endpoint = f"{corehub_url}/global-config/webhooks"
            auth_headers = _get_corehub_auth_headers()
            ssl_verify = _get_corehub_ssl_verify()

            async with chain_execution_service._get_webhook_list_lock():
                get_resp = await _get_webhook_list(config_endpoint, auth_headers, ssl_verify)
                if get_resp.status_code != 200:
                    logger.warning("Cannot fetch webhook list for cleanup: HTTP %d", get_resp.status_code)
                    return 0

                existing = _json_list(get_resp)
                if existing is None:
                    return 0

                # Find chronos webhooks that are orphans (event/flow no longer in DB)
                chronos_prefixes = (_CHRONOS_WEBHOOK_PREFIX, _CHRONOS_PLATFORM_WEBHOOK_PREFIX)
                chronos_webhooks = [
                    w for w in existing
                    if str(w.get("id", "")).startswith(chronos_prefixes)
                ]
                orphans = [w for w in chronos_webhooks if w.get("id") not in valid_ids]

                if not orphans:
                    logger.info("No orphaned chronos webhooks found in corehub (%d valid)", len(chronos_webhooks))
                    return 0

                orphan_ids = {w.get("id") for w in orphans}
                updated = [w for w in existing if w.get("id") not in orphan_ids]
                put_resp = await _put_webhook_list(config_endpoint, updated, auth_headers, ssl_verify)
                if put_resp.status_code in _WEBHOOK_PUT_OK:
                    removed = len(orphans)
                    logger.info("Cleaned up %d orphaned chronos webhook(s) from corehub", removed)
                else:
                    logger.error(
                        "Failed to cleanup orphaned webhooks: HTTP %d — response: %s",
                        put_resp.status_code, put_resp.text[:300],
                    )
        except Exception as exc:
            logger.warning("Exception during stale webhook cleanup: %s", exc)

        return removed

    async def _wait_for_webhook(self, correlation_key: str, timeout_seconds: int = 3600) -> bool:
        """Block until ``notify_webhook_received`` signals this key, or timeout.

        Checks the pre-arrival buffer first — if the callback already arrived
        before this wait started, returns immediately.
        Uses threading.Event because the chain runs in a separate thread with
        its own event loop, while notify_webhook_received is called from the
        main FastAPI event loop.
        """
        # Check pre-arrival buffer first
        if self._pre_arrival.pop(correlation_key, False):
            logger.info("_wait_for_webhook: consumed pre-arrival callback for key %s", correlation_key)
            return True

        ev = threading.Event()
        self._pending[correlation_key] = ev
        try:
            # Poll the threading.Event in a non-blocking way via run_in_executor
            loop = asyncio.get_event_loop()
            result = await loop.run_in_executor(
                None,
                lambda: ev.wait(timeout=float(timeout_seconds)),
            )
            if result:
                logger.info("_wait_for_webhook: received signal for key %s", correlation_key)
                return True
            else:
                logger.warning("_wait_for_webhook: timed out waiting for key %s", correlation_key)
                return False
        finally:
            self._pending.pop(correlation_key, None)


    # Backward-compat alias used by existing tests and any callers that
    # reference the old name directly.
    async def _execute_chained_event(self, event, db=None) -> bool:  # type: ignore[override]
        """Deprecated alias for _execute_event; db parameter is ignored."""
        if isinstance(event, ExecutableEvent):
            return await self._execute_event(event)
        return await self._execute_event(ExecutableEvent.from_chained(event))


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

chain_execution_service = ChainExecutionService()


# ---------------------------------------------------------------------------
# Private utilities
# ---------------------------------------------------------------------------

def _task_type_to_action(task_type: TaskType) -> Optional[str]:
    """Map a TaskType to the Chronos internal pipeline-API action path segment."""
    mapping = {
        TaskType.ENTITY_START: "play",
        TaskType.PIPELINE_START: "play",
        TaskType.GROUP_START: "start-group",
        TaskType.ENTITY_STOP: "pause",
        TaskType.PIPELINE_STOP: "pause",
        TaskType.GROUP_STOP: "stop-group",
        TaskType.ENTITY_SNAPSHOT: "one-time-snapshot",
        TaskType.PIPELINE_SNAPSHOT: "one-time-snapshot",
        TaskType.GROUP_SNAPSHOT: "one-time-snapshot-group",
        TaskType.ENTITY_REDO: "redo",
        TaskType.PIPELINE_REDO: "redo",
        TaskType.GROUP_REDO: "redo-group",
        TaskType.PIPELINE_ENTER_MAINTENANCE: "enter-maintenance",
        TaskType.PIPELINE_EXIT_MAINTENANCE: "exit-maintenance",
        TaskType.QUERY_STUDIO: "query-studio",
        TaskType.AI_AGENT_RUN: "ai-agent-run",
        TaskType.ENTITY_VALIDATE: "validate",
        TaskType.BRAIN_REINDEX: "brain-reindex",
        TaskType.VISUALIZE_REFRESH: "visualize-refresh",
        TaskType.CORE_HUB_BACKUP: "corehub-backup",
        TaskType.PIPELINE_AUDIT_START: "audit-start",
        TaskType.PIPELINE_AUDIT_STOP: "audit-stop",
        TaskType.PIPELINE_AUDIT_GROUP_START: "audit-group-start",
        TaskType.PIPELINE_AUDIT_GROUP_STOP: "audit-group-stop",
        TaskType.PIPELINE_AUDIT_PURGE: "audit-purge",
    }
    return mapping.get(task_type)


def _event_payload(event: ExecutableEvent) -> dict:
    from gluesync_scheduler.models.transactions_audit import audit_purge_internal_payload

    """Build the Chronos internal pipeline-API payload for an executable event."""
    if event.task_type == TaskType.QUERY_STUDIO:
        return query_studio_http_payload(event)
    if event.task_type == TaskType.AI_AGENT_RUN:
        wait = event.execution_mode == ExecutionMode.SYNC
        return ai_agent_run_http_payload(event, wait=wait)
    if event.task_type == TaskType.ENTITY_VALIDATE:
        return entity_validation_http_payload(event, _parse_json_list(event.entity_ids))
    if event.task_type == TaskType.VISUALIZE_REFRESH:
        return visualize_internal_payload(event)
    if event.task_type == TaskType.CORE_HUB_BACKUP:
        return corehub_backup_chain_payload(event)
    if event.task_type == TaskType.PIPELINE_AUDIT_PURGE:
        return audit_purge_internal_payload(event.audit_older_than_days, _parse_json_list(event.entity_ids))
    payload: dict = {}
    entity_ids = _parse_json_list(event.entity_ids)
    group_ids = _parse_json_list(event.group_ids)
    if entity_ids:
        payload["entity_ids"] = entity_ids
    if group_ids and event.task_type in (
        TaskType.GROUP_REDO, TaskType.GROUP_START,
        TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT,
        TaskType.PIPELINE_AUDIT_GROUP_START, TaskType.PIPELINE_AUDIT_GROUP_STOP,
    ):
        payload["group_ids"] = group_ids
    if event.with_snapshot:
        payload["with_snapshot"] = True
    if event.snapshot_write_method:
        payload["snapshot_write_method"] = event.snapshot_write_method
    return payload


def _parse_json_list(value) -> list:
    if not value:
        return []
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    except (json.JSONDecodeError, TypeError):
        return []

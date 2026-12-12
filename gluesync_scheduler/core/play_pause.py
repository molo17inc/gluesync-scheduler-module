[... earlier output omitted: 1529 lines, 68087 characters dropped from the start ...]
    AI_AGENT_RUN_POLL_SECONDS = 1
    AI_AGENT_SUCCESS_STATUSES = {"SUCCEEDED"}
    AI_AGENT_FAILURE_STATUSES = {"FAILED", "CANCELLED", "AMBIGUOUS"}

    def execute_ai_agent_run(
        self,
        agent_alias: str,
        run_input: dict,
        agent_version: int = None,
        idempotency_key: str = None,
        correlation_id: str = None,
        wait: bool = True,
    ) -> bool:
        """POST a published agent run to CoreHub and optionally poll until terminal."""
        from urllib.parse import quote

        slug = (agent_alias or "").strip()
        if not slug:
            logger.error("ai_agent_run missing agent_alias")
            return False

        body = {"input": run_input or {}}
        if agent_version is not None:
            body["agentVersion"] = agent_version
        if idempotency_key:
            body["idempotencyKey"] = idempotency_key
        if correlation_id:
            body["correlationId"] = correlation_id

        path = f"/api/ai/v1/agents/{quote(slug, safe='')}/runs"
        response = self.fetch_core_hub(
            path,
            method="POST",
            body=body,
            timeout=self.AI_AGENT_RUN_TIMEOUT_SECONDS,
            raw=True,
        )
        if not response or response.get("status") == "error":
            logger.error("ai_agent_run POST failed for %s: %s", slug, response)
            return False
        run_id = response.get("id")
        if not run_id:
            logger.error("ai_agent_run POST succeeded without run id: %s", response)
            return False
        if not wait:
            return True
        return self._poll_ai_agent_run(run_id)

    def _poll_ai_agent_run(self, run_id: str) -> bool:
        deadline = time.time() + self.AI_AGENT_RUN_TIMEOUT_SECONDS
        path = f"/api/ai/v1/runs/{run_id}"
        while time.time() < deadline:
            response = self.fetch_core_hub(path, method="GET", raw=True, timeout=15)
            if not response or response.get("status") == "error":
                time.sleep(self.AI_AGENT_RUN_POLL_SECONDS)
                continue
            status_name = str(response.get("status") or "").upper()
            if status_name in self.AI_AGENT_SUCCESS_STATUSES:
                return True
            if status_name in self.AI_AGENT_FAILURE_STATUSES:
                logger.error("ai_agent_run %s ended with status %s", run_id, status_name)
                return False
            if status_name == "WAITING_APPROVAL":
                logger.info(
                    "ai_agent_run %s is waiting for a human approval; Chronos will not resolve it",
                    run_id,
                )
            time.sleep(self.AI_AGENT_RUN_POLL_SECONDS)
        logger.error("ai_agent_run %s timed out waiting for a terminal status", run_id)
        return False

    def execute_visualize_refresh(self, viz_id: str, parameters=None, schedule_id=None) -> dict:
        """POST /visualize/refresh with the module JWT. See visualize_refresh.py."""
        from gluesync_scheduler.models.visualize_refresh import post_visualize_refresh

        def _post(path, body):
            # post_visualize_refresh has its own retry policy.
            return self.fetch_core_hub(path, method="POST", body=body, retry_unavailable=False)

        return post_visualize_refresh(_post, viz_id, parameters, schedule_id)

    def execute_corehub_backup(self, job_id, fired_at=None, manual: bool = False) -> dict:
        """POST /backup/scheduled-run with the module JWT. See corehub_backup.py."""
        from gluesync_scheduler.models.corehub_backup import (
            CORE_HUB_BACKUP_TIMEOUT_SECONDS,
            post_corehub_backup,
        )

        def _post(path, body, headers):
            return self.fetch_core_hub(
                path, method="POST", body=body, raw=True, headers=headers,
                timeout=CORE_HUB_BACKUP_TIMEOUT_SECONDS,
            )

        return post_corehub_backup(_post, job_id, fired_at, manual)

    def execute_audit_action(self, action: str, pipeline_id: str, entity_ids=None) -> dict:
        """POST the transactions audit start or stop with the module JWT. See transactions_audit.py."""
        from gluesync_scheduler.models.transactions_audit import (
            CORE_HUB_AUDIT_TIMEOUT_SECONDS,
            post_audit_action,
        )

        def _post(path, body):
            return self.fetch_core_hub(
                path, method="POST", body=body, raw=True, timeout=CORE_HUB_AUDIT_TIMEOUT_SECONDS,
            )

        return post_audit_action(_post, action, pipeline_id, entity_ids)

    def execute_audit_group_action(self, action: str, pipeline_id: str, group_ids=None) -> dict:
        """POST the transactions audit start or stop of each group. See transactions_audit.py."""
        from gluesync_scheduler.models.transactions_audit import (
            CORE_HUB_AUDIT_TIMEOUT_SECONDS,
            post_audit_group_action,
        )

        def _post(path, body):
            return self.fetch_core_hub(
                path, method="POST", body=body, raw=True, timeout=CORE_HUB_AUDIT_TIMEOUT_SECONDS,
            )

        return post_audit_group_action(_post, action, pipeline_id, group_ids)

    def execute_audit_purge(self, pipeline_id: str, older_than_days=None, entity_ids=None) -> dict:
        """Purge the transactions audit ledger, repeating until complete or capped. See transactions_audit.py."""
        from gluesync_scheduler.models.transactions_audit import (
            CORE_HUB_PURGE_TIMEOUT_SECONDS,
            post_audit_purge,
        )

        def _post(path, body):
            return self.fetch_core_hub(
                path, method="POST", body=body, raw=True, timeout=CORE_HUB_PURGE_TIMEOUT_SECONDS,
            )

        return post_audit_purge(_post, pipeline_id, older_than_days, entity_ids)

    # ------------------------------------------------------------------
    # Enterprise brain reindex
    # ------------------------------------------------------------------

    def execute_brain_reindex(self) -> tuple:
        """Start an Enterprise brain rebuild and wait until it settles.

        Returns ``(success, message, details)``. CoreHub accepts the trigger
        immediately and walks every SQL-capable agent in the background, so
        Chronos polls ``GET /api/ai/v1/brain/job``. A rebuild that was already
        CREATING is waited on; a READY/FAILED row from a previous build is not
        treated as this trigger's result. FAILED (and timeout) fail the job
        with the brain message, which is what webhooks and e-mail forward.
        """
        from gluesync_scheduler.models.brain_reindex import (
            BRAIN_JOB_PATH,
            STATUS_CREATING,
            brain_job_status,
        )

        before = self._read_brain_job()
        before_known = _hub_result_ok(before)
        before_generation = before.get("generation") if before_known else None
        saw_creating = before_known and brain_job_status(before) == STATUS_CREATING

        started = self.fetch_core_hub(
            BRAIN_JOB_PATH,
            method="POST",
            body={},
            timeout=60,
            raw=True,
        )
        if not _hub_result_ok(started):
            reason = started.get("message") if isinstance(started, dict) else started
            return False, f"Enterprise brain reindex could not be started: {reason}", {}

        return self._wait_for_brain_rebuild(started, saw_creating, before_generation, before_known)

    def _wait_for_brain_rebuild(self, started, saw_creating, before_generation, before_known) -> tuple:
        """Poll the brain job until this trigger's rebuild settles or times out."""
        from gluesync_scheduler.models.brain_reindex import (
            STATUS_CREATING,
            STATUS_FAILED,
            brain_job_message,
            brain_job_status,
            brain_rebuild_settled,
            brain_reindex_poll_seconds,
            brain_reindex_timeout_seconds,
        )

        deadline = time.time() + brain_reindex_timeout_seconds()
        last = started
        while time.time() < deadline:
            current = self._read_brain_job()
            if _hub_result_ok(current):
                last = current
                if brain_job_status(current) == STATUS_CREATING:
                    saw_creating = True
                if brain_rebuild_settled(current, saw_creating, before_generation, before_known):
                    succeeded = brain_job_status(current) != STATUS_FAILED
                    return succeeded, brain_job_message(current), current
            time.sleep(brain_reindex_poll_seconds())

        message = (
            f"Enterprise brain reindex timed out after {brain_reindex_timeout_seconds()}s. "
            f"Last status: {brain_job_message(last) if isinstance(last, dict) else last}"
        )
        return False, message, last if isinstance(last, dict) else {}

    def _read_brain_job(self):
        from gluesync_scheduler.models.brain_reindex import BRAIN_JOB_PATH

        return self.fetch_core_hub(BRAIN_JOB_PATH, method="GET", raw=True, timeout=30)

    # ------------------------------------------------------------------
    # Validator (data comparison)
    # ------------------------------------------------------------------

    DATA_VALIDATION_TRIGGER_TIMEOUT_SECONDS = 60
    DATA_VALIDATION_RECONCILE_TIMEOUT_SECONDS = 3600

    def execute_entity_validation(
        self,
        pipeline_id: str,
        entity_id: str,
        reconcile: bool = False,
    ) -> tuple:
        """Run a Validator comparison for one entity and wait for its outcome.

        Returns ``(success, message, details)``. The message carries the full
        difference breakdown so it can be stored as the job error and shipped
        through webhooks / e-mail by whoever consumes the job result.

        * no differences → success
        * differences and ``reconcile`` → reconcile everything, success when
          nothing is left behind
        * differences and not ``reconcile`` → failure with the breakdown
        * FAILED / CANCELLED / timeout → failure
        """
        from gluesync_scheduler.models.entity_validation import (
            VALIDATION_FAILURE_STATUSES,
            describe_differences,
            total_differences,
            validation_run_summary,
        )

        entity = (entity_id or "").strip()
        if not entity:
            return False, "entity_validate requires a non-empty entity id", {}

        trigger = self.fetch_core_hub(
            "/data-comparison/runs",
            method="POST",
            body={"pipelineId": pipeline_id, "entityId": entity},
            timeout=self.DATA_VALIDATION_TRIGGER_TIMEOUT_SECONDS,
            raw=True,
        )
        if not isinstance(trigger, dict) or trigger.get("status") == "error":
            reason = trigger.get("message") if isinstance(trigger, dict) else trigger
            message = f"Validation of entity {entity} could not be started: {reason}"
            logger.error(message)
            return False, message, {"entityId": entity}
        job_id = trigger.get("jobId")
        if not job_id:
            message = f"Validation of entity {entity} was accepted without a job id: {trigger}"
            logger.error(message)
            return False, message, {"entityId": entity}

        run = self._poll_data_validation(job_id)
        if run is None:
            message = f"Validation of entity {entity} (run {job_id}) did not finish in time"
            logger.error(message)
            return False, message, {"entityId": entity, "jobId": job_id}

        details = {"entityId": entity, **validation_run_summary(run)}
        status_name = str(run.get("status") or "").upper()
        if status_name in VALIDATION_FAILURE_STATUSES:
            reason = run.get("errorMessage") or status_name.lower()
            message = f"Validation of entity {entity} {status_name.lower()}: {reason}"
            logger.error(message)
            return False, message, details

        differences = total_differences(run)
        if differences == 0:
            message = (
                f"Validation of entity {entity} completed: source and target match "
                f"({details['sourceRowsScanned']} source rows, {details['targetRowsScanned']} target rows)"
            )
            logger.info(message)
            return True, message, details

        breakdown = describe_differences(run)
        if not reconcile:
            message = (
                f"Validation of entity {entity} found {differences} difference(s): {breakdown}. "
                "Reconciliation is disabled for this job."
            )
            logger.error(message)
            return False, message, details

        return self._reconcile_validation(entity, job_id, differences, breakdown, details)

    def _reconcile_validation(self, entity, job_id, differences, breakdown, details) -> tuple:
        """Reconcile every difference of a finished Validator run and report the outcome."""
        reconciliation = self.fetch_core_hub(
            f"/data-comparison/runs/{job_id}/reconciliation",
            method="POST",
            body={"reconcileAll": True},
            timeout=self.DATA_VALIDATION_RECONCILE_TIMEOUT_SECONDS,
            raw=True,
        )
        if not _hub_result_ok(reconciliation):
            reason = reconciliation.get("message") if isinstance(reconciliation, dict) else reconciliation
            message = (
                f"Validation of entity {entity} found {differences} difference(s): {breakdown}. "
                f"Reconciliation failed: {reason}"
            )
            logger.error(message)
            return False, message, details

        applied = {
            key: int(reconciliation.get(key) or 0)
            for key in ("insertedCount", "deletedCount", "updatedCount", "skippedCount")
        }
        details["reconciliation"] = applied
        schema_differences = int(details.get("schemaDifferencesCount") or 0)
        left_behind = applied["skippedCount"] + schema_differences
        applied_total = applied["insertedCount"] + applied["deletedCount"] + applied["updatedCount"]
        summary = (
            f"{applied['insertedCount']} inserted, {applied['deletedCount']} deleted, "
            f"{applied['updatedCount']} updated"
        )
        if left_behind > 0:
            message = (
                f"Validation of entity {entity} found {differences} difference(s): {breakdown}. "
                f"Reconciled {applied_total} ({summary}) but {left_behind} could not be fixed "
                f"({applied['skippedCount']} skipped, {schema_differences} schema differences)"
            )
            logger.error(message)
            return False, message, details

        message = (
            f"Validation of entity {entity} found {differences} difference(s): {breakdown}. "
            f"Reconciled all of them ({summary})"
        )
        logger.info(message)
        return True, message, details

    def _poll_data_validation(self, job_id: str):
        from gluesync_scheduler.models.entity_validation import (
            VALIDATION_TERMINAL_STATUSES,
            validation_poll_seconds,
            validation_timeout_seconds,
        )

        deadline = time.time() + validation_timeout_seconds()
        poll = validation_poll_seconds()
        path = f"/data-comparison/runs/{job_id}"
        while time.time() < deadline:
            run = self.fetch_core_hub(path, method="GET", raw=True, timeout=15)
            if isinstance(run, dict) and run.get("status") != "error":
                status_name = str(run.get("status") or "").upper()
                if status_name in VALIDATION_TERMINAL_STATUSES:
                    return run
            time.sleep(poll)
        return None


class PipelineManager:
    """Manager for pipeline operations"""
    
    def __init__(self):
        """Initialize the pipeline manager"""
        self.client = CoreHubClient()
        self.job_identifier = None  # Will be set from the API request
    
    async def update_job_status(self, success: bool, error_message: Optional[str] = None):
        """
        Update the job's execution status in the database.
        
        Args:
            success: Whether the job execution was successful
            error_message: Error message if the job failed (None if successful)
        """
        if not self.job_identifier:
            logger.warning("No job identifier set, cannot update job status")
            return
        
        try:
            from gluesync_scheduler.cli.job_runner import update_job_status
            update_job_status(self.job_identifier, success, error_message)
            logger.info(f"Updated job status for {self.job_identifier}: success={success}")
        except Exception as e:
            logger.error(f"Error updating job status: {str(e)}")
    
    async def execute(self, action: str, pipeline_id: Optional[str] = None, 
               entity_ids: Optional[List[str]] = None, with_snapshot: bool = False,
               snapshot_write_method: str = 'UPSERT') -> bool:
        """Execute a pipeline action
        
        Args:
            action: Action to perform (list, play, pause, resync)
            pipeline_id: ID of the pipeline
            entity_ids: List of entity IDs
            with_snapshot: Whether to include snapshot
            snapshot_write_method: Write method for the snapshot (default: UPSERT)
        """
        try:
            if action == 'list':
                return await self._handle_list_action(pipeline_id)
            elif action == 'resync':
                return await self._handle_resync_action(pipeline_id, entity_ids, snapshot_write_method)
            elif action in ['play', 'pause']:
                return await self._handle_play_pause_action(action, pipeline_id, entity_ids, with_snapshot)
            else:
                logger.error(f"Unknown action: {action}")
                return False
        except Exception as e:
            logger.error(f"Error executing action {action}: {str(e)}")
            return False
    
    async def play_pipeline(self, pipeline_id: str, with_snapshot: bool = False) -> bool:
        """Start all entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            with_snapshot: Start entities with snapshot
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        logger.info(f"Starting pipeline {pipeline_id} (with_snapshot={with_snapshot})")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.start_pipeline, pipeline_id, with_snapshot
        )
    
    async def play_entities(self, pipeline_id: str, entity_ids: List[str], with_snapshot: bool = False) -> bool:
        """Start specific entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            entity_ids: List of entity IDs to start
            with_snapshot: Start entities with snapshot
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        logger.info(f"Starting entities {entity_ids} in pipeline {pipeline_id} (with_snapshot={with_snapshot})")
        loop = asyncio.get_running_loop()
        success = True
        
        for entity_id in entity_ids:
            logger.info(f"Starting entity {entity_id}")
            result = await _in_executor(loop, self.client.start_entity, pipeline_id, entity_id, with_snapshot
            )
            if not result:
                logger.error(f"Failed to start entity {entity_id}")
                success = False
            
            # Wait a short time between entity operations to avoid overwhelming the Core Hub
            await asyncio.sleep(self.client.entity_start_timeout)
        
        return success

    async def start_groups(self, pipeline_id: str, group_ids: List[str], with_snapshot: bool = False,
                           snapshot_write_method: str = 'UPSERT') -> bool:
        """Start each group with Core Hub's start-group command, as scheduled group jobs do."""
        loop = asyncio.get_running_loop()
        success = True
        for group_id in group_ids:
            logger.info(f"Starting group {group_id} in pipeline {pipeline_id} (with_snapshot={with_snapshot})")
            if not await _in_executor(loop, self.client.start_group, pipeline_id, group_id, with_snapshot, snapshot_write_method
            ):
                logger.error(f"Failed to start group {group_id}")
                success = False
        return success

    async def stop_groups(self, pipeline_id: str, group_ids: List[str]) -> bool:
        """Stop each group with Core Hub's stop-group command, as scheduled group jobs do."""
        loop = asyncio.get_running_loop()
        success = True
        for group_id in group_ids:
            logger.info(f"Stopping group {group_id} in pipeline {pipeline_id}")
            if not await _in_executor(loop, self.client.stop_group, pipeline_id, group_id):
                logger.error(f"Failed to stop group {group_id}")
                success = False
        return success

    async def redo_group(self, pipeline_id: str, group_id: str, with_snapshot: bool = False,
                         snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo for all entities in a specific group"""
        logger.info(
            f"Redo group {group_id} in pipeline {pipeline_id} (with_snapshot={with_snapshot}, snapshot_write_method={snapshot_write_method})"
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.redo_group, pipeline_id, group_id, with_snapshot, snapshot_write_method
        )

    async def redo_groups(self, pipeline_id: str, group_ids: List[str], with_snapshot: bool = False,
                          snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo for multiple groups in a pipeline"""
        success = True

        for group_id in group_ids:
            logger.info(f"Redoing group {group_id}")
            result = await self.redo_group(pipeline_id, group_id, with_snapshot, snapshot_write_method)
            if not result:
                logger.error(f"Failed to redo group {group_id}")
                success = False

            await asyncio.sleep(self.client.entity_start_timeout)

        return success

    async def redo_pipeline(self, pipeline_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo for all entities in a pipeline"""
        logger.info(
            f"Redo pipeline {pipeline_id} (with_snapshot={with_snapshot}, snapshot_write_method={snapshot_write_method})"
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.redo_pipeline, pipeline_id, with_snapshot, snapshot_write_method
        )

    async def redo_entities(self, pipeline_id: str, entity_ids: List[str], with_snapshot: bool = False,
                            snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo for specific entities in a pipeline"""
        logger.info(
            f"Redo entities {entity_ids} in pipeline {pipeline_id} (with_snapshot={with_snapshot}, snapshot_write_method={snapshot_write_method})"
        )
        loop = asyncio.get_running_loop()
        success = True

        for entity_id in entity_ids:
            logger.info(f"Redoing entity {entity_id}")
            result = await _in_executor(loop, self.client.redo_entity, pipeline_id, entity_id, with_snapshot, snapshot_write_method
            )
            if not result:
                logger.error(f"Failed to redo entity {entity_id}")
                success = False

            await asyncio.sleep(self.client.entity_start_timeout)

        return success
    
    async def pause_pipeline(self, pipeline_id: str) -> bool:
        """Stop all entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        logger.info(f"Stopping pipeline {pipeline_id}")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.stop_pipeline, pipeline_id)
    
    async def pause_entities(self, pipeline_id: str, entity_ids: List[str]) -> bool:
        """Stop specific entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            entity_ids: List of entity IDs to stop
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        logger.info(f"Stopping entities {entity_ids} in pipeline {pipeline_id}")
        loop = asyncio.get_running_loop()
        success = True
        
        for entity_id in entity_ids:
            logger.info(f"Stopping entity {entity_id}")
            result = await _in_executor(loop, self.client.stop_entity, pipeline_id, entity_id
            )
            if not result:
                logger.error(f"Failed to stop entity {entity_id}")
                success = False
            
            # Wait a short time between entity operations to avoid overwhelming the Core Hub
            await asyncio.sleep(self.client.entity_start_timeout)
        
        return success
    
    async def resync_pipeline(self, pipeline_id: str, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for all entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            snapshot_write_method: Write method for the snapshot (default: UPSERT)
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        logger.info(f"Resyncing pipeline {pipeline_id} (snapshot_write_method={snapshot_write_method})")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.resync_pipeline, pipeline_id, snapshot_write_method
        )
    
    async def resync_entities(self, pipeline_id: str, entity_ids: List[str], snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for specific entities in a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            entity_ids: List of entity IDs to resync
            snapshot_write_method: Write method for the snapshot (default: UPSERT)
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        logger.info(f"Resyncing entities {entity_ids} in pipeline {pipeline_id} (snapshot_write_method={snapshot_write_method})")
        loop = asyncio.get_running_loop()
        success = True
        
        for entity_id in entity_ids:
            logger.info(f"Resyncing entity {entity_id}")
            result = await _in_executor(loop, self.client.resync_entity, pipeline_id, entity_id, snapshot_write_method
            )
            if not result:
                logger.error(f"Failed to resync entity {entity_id}")
                success = False
            
            # Wait a short time between entity operations to avoid overwhelming the Core Hub
            await asyncio.sleep(self.client.entity_start_timeout)
        
        return success
    
    async def _handle_list_action(self, pipeline_id: Optional[str]) -> bool:
        """Handle the list action
        
        Args:
            pipeline_id: Optional ID of the pipeline
        """
        if pipeline_id:
            # List entities in the pipeline
            entities = self.client.get_pipeline_entities(pipeline_id)
            if entities:
                logger.info(f"Entities in pipeline {pipeline_id}:")
                for entity in entities:
                    logger.info(f"  {entity.get('id')}: {entity.get('name')}")
                return True
            else:
                logger.error(f"Failed to get entities for pipeline {pipeline_id}")
                return False
        else:
            # List all pipelines
            pipelines = self.client.get_pipelines()
            if pipelines:
                logger.info("Available pipelines:")
                for pipeline in pipelines:
                    logger.info(f"  {pipeline.get('id')}: {pipeline.get('name')}")
                return True
            else:
                logger.error("Failed to get pipelines")
                return False
    
    async def _handle_resync_action(self, pipeline_id: Optional[str], entity_ids: Optional[List[str]], 
                             snapshot_write_method: str = 'UPSERT') -> bool:
        """Handle the resync action
        
        Args:
            pipeline_id: ID of the pipeline
            entity_ids: Optional list of entity IDs
            snapshot_write_method: Write method for the snapshot (default: UPSERT)
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        if not pipeline_id:
            logger.error("Pipeline ID is required for resync action")
            return False
        
        if entity_ids:
            # Resync specific entities
            return await self.resync_entities(pipeline_id, entity_ids, snapshot_write_method)
        else:
            # Resync entire pipeline
            return await self.resync_pipeline(pipeline_id, snapshot_write_method)
    
    async def _handle_play_pause_action(self, action: str, pipeline_id: Optional[str], 
                                 entity_ids: Optional[List[str]], with_snapshot: bool) -> bool:
        """Handle the play or pause action
        
        Args:
            action: 'play' or 'pause'
            pipeline_id: ID of the pipeline
            entity_ids: Optional list of entity IDs
            with_snapshot: Whether to include snapshot
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        if not pipeline_id:
            logger.error("Pipeline ID is required for play/pause action")
            return False
        
        if action == 'play':
            if entity_ids:
                # Start specific entities
                return await self.play_entities(pipeline_id, entity_ids, with_snapshot)
            else:
                # Start entire pipeline
                return await self.play_pipeline(pipeline_id, with_snapshot)
        elif action == 'pause':
            if entity_ids:
                # Stop specific entities
                return await self.pause_entities(pipeline_id, entity_ids)
            else:
                # Stop entire pipeline
                return await self.pause_pipeline(pipeline_id)
        else:
            logger.error(f"Unknown action: {action}")
            return False
    
    async def play_groups(self, pipeline_id: str, group_ids: List[str], with_snapshot: bool = False) -> bool:
        """Start all entities in specific groups within a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            group_ids: List of group IDs to start
            with_snapshot: Start entities with snapshot
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        try:
            logger.info(f"Starting groups {group_ids} in pipeline {pipeline_id} (with_snapshot={with_snapshot})")
            
            # Get all entity IDs for the specified groups
            entity_ids = await group_service.get_multiple_groups_entities(pipeline_id, group_ids)
            
            if not entity_ids:
                logger.warning(f"No entities found in groups {group_ids} for pipeline {pipeline_id}")
                return True  # Consider this successful since there's nothing to start
            
            logger.info(f"Found {len(entity_ids)} entities in groups {group_ids}: {entity_ids}")
            
            # Start the entities using existing entity-level functionality
            return await self.play_entities(pipeline_id, entity_ids, with_snapshot)
            
        except Exception as e:
            logger.error(f"Error starting groups {group_ids} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    async def pause_groups(self, pipeline_id: str, group_ids: List[str]) -> bool:
        """Stop all entities in specific groups within a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            group_ids: List of group IDs to stop
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        try:
            logger.info(f"Stopping groups {group_ids} in pipeline {pipeline_id}")
            
            # Get all entity IDs for the specified groups
            entity_ids = await group_service.get_multiple_groups_entities(pipeline_id, group_ids)
            
            if not entity_ids:
                logger.warning(f"No entities found in groups {group_ids} for pipeline {pipeline_id}")
                return True  # Consider this successful since there's nothing to stop
            
            logger.info(f"Found {len(entity_ids)} entities in groups {group_ids}: {entity_ids}")
            
            # Stop the entities using existing entity-level functionality
            return await self.pause_entities(pipeline_id, entity_ids)
            
        except Exception as e:
            logger.error(f"Error stopping groups {group_ids} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    async def resync_groups(self, pipeline_id: str, group_ids: List[str], snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for all entities in specific groups within a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            group_ids: List of group IDs to resync
            snapshot_write_method: Write method for the snapshot (default: UPSERT)
            
        Returns:
            bool: True if all operations were successful, False otherwise
        """
        try:
            logger.info(f"Resyncing groups {group_ids} in pipeline {pipeline_id} (method={snapshot_write_method})")
            
            # Get all entity IDs for the specified groups
            entity_ids = await group_service.get_multiple_groups_entities(pipeline_id, group_ids)
            
            if not entity_ids:
                logger.warning(f"No entities found in groups {group_ids} for pipeline {pipeline_id}")
                return True  # Consider this successful since there's nothing to resync
            
            logger.info(f"Found {len(entity_ids)} entities in groups {group_ids}: {entity_ids}")
            
            # Resync the entities using existing entity-level functionality
            return await self.resync_entities(pipeline_id, entity_ids, snapshot_write_method)
            
        except Exception as e:
            logger.error(f"Error resyncing groups {group_ids} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    async def enter_maintenance_mode(self, pipeline_id: str) -> bool:
        """Enter maintenance mode for a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        logger.info(f"Entering maintenance mode for pipeline {pipeline_id}")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.enter_maintenance_mode, pipeline_id)
    
    async def exit_maintenance_mode(self, pipeline_id: str) -> bool:
        """Exit maintenance mode for a pipeline
        
        Args:
            pipeline_id: Pipeline ID
            
        Returns:
            bool: True if operation was successful, False otherwise
        """
        logger.info(f"Exiting maintenance mode for pipeline {pipeline_id}")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.exit_maintenance_mode, pipeline_id)

    async def execute_query_studio(self, pipeline_id: str, agent_id: str, query_sql: str, saved_query_id: str = None, query_read_only: bool = True) -> bool:
        """Execute a Query Studio SQL query via CoreHub."""
        logger.info(
            "Query Studio execute pipeline=%s agent=%s saved_query_id=%s readOnly=%s",
            pipeline_id, agent_id, saved_query_id, query_read_only,
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_query_studio, pipeline_id, agent_id, query_sql, saved_query_id, query_read_only
        )

    async def execute_ai_agent_run(
        self,
        agent_alias: str,
        run_input: dict,
        agent_version: int = None,
        idempotency_key: str = None,
        correlation_id: str = None,
        wait: bool = True,
    ) -> bool:
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_ai_agent_run,
            agent_alias,
            run_input,
            agent_version,
            idempotency_key,
            correlation_id,
            wait,
        )

    async def execute_visualize_refresh(self, viz_id: str, parameters=None, schedule_id=None) -> dict:
        """POST a Visualize refresh to Core Hub; see CoreHubClient."""
        logger.info("Visualize refresh requested viz_id=%s schedule_id=%s", viz_id, schedule_id)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_visualize_refresh, viz_id, parameters, schedule_id,
        )

    async def execute_corehub_backup(self, job_id, fired_at=None, manual: bool = False) -> dict:
        """POST a scheduled Core Hub backup run; see CoreHubClient."""
        logger.info("Core Hub backup requested job_id=%s manual=%s", job_id, manual)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_corehub_backup, job_id, fired_at, manual,
        )

    async def execute_audit_action(self, action: str, pipeline_id: str, entity_ids=None) -> dict:
        """Start or stop a transactions audit; see CoreHubClient."""
        logger.info("Transactions audit %s requested pipeline=%s entities=%s", action, pipeline_id, entity_ids)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_action, action, pipeline_id, entity_ids,
        )

    async def execute_audit_group_action(self, action: str, pipeline_id: str, group_ids=None) -> dict:
        """Start or stop the transactions audit of groups; see CoreHubClient."""
        logger.info("Transactions audit group %s requested pipeline=%s groups=%s", action, pipeline_id, group_ids)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_group_action, action, pipeline_id, group_ids,
        )

    async def execute_audit_purge(self, pipeline_id: str, older_than_days=None, entity_ids=None) -> dict:
        """Purge the transactions audit ledger; see CoreHubClient."""
        logger.info(
            "Transactions audit purge requested pipeline=%s older_than_days=%s entities=%s",
            pipeline_id, older_than_days, entity_ids,
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_purge, pipeline_id, older_than_days, entity_ids,
        )

    async def execute_brain_reindex(self) -> tuple:
        """Rebuild the Enterprise brain and wait; see CoreHubClient."""
        logger.info("Enterprise brain reindex requested")
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_brain_reindex)

    async def execute_entity_validation(
        self,
        pipeline_id: str,
        entity_id: str,
        reconcile: bool = False,
    ) -> tuple:
        """Validate one entity through the CoreHub Validator; see CoreHubClient."""
        logger.info(
            "Validator execute pipeline=%s entity=%s reconcile=%s",
            pipeline_id, entity_id, reconcile,
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_entity_validation,
            pipeline_id,
            entity_id,
            reconcile,
        )


async def main_async():
    """Async main entry point for the script"""
    parser = argparse.ArgumentParser(description="Control Gluesync pipelines and entities")
    parser.add_argument("action", choices=["play", "pause", "resync", "list"], help="Action to perform")
    parser.add_argument("--pipeline", help="Pipeline ID")
    parser.add_argument("--entity", help="Entity ID(s), comma-separated for multiple entities")
    parser.add_argument("--snapshot", action="store_true", help="Create snapshot when starting entities")
    parser.add_argument("--snapshot-write-method", default="UPSERT", help="Write method for snapshot (default: UPSERT)")
    parser.add_argument("--job-id", help="Job identifier for updating job status")
    
    args = parser.parse_args()
    
    # Configure logging
    log_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "logs")
    os.makedirs(log_dir, exist_ok=True)
    
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(os.path.join(log_dir, "play_pause.log"))
        ]
    )
    
    # Parse entity IDs if provided
    entity_ids = None
    if args.entity:
        entity_ids = [e.strip() for e in args.entity.split(",")]
    
    # Initialize pipeline manager
    pipeline_manager = PipelineManager()
    
    # Set job identifier if provided
    if args.job_id:
        pipeline_manager.job_identifier = args.job_id
    
    try:
        # Execute the requested action
        success = await pipeline_manager.execute(
            action=args.action,
            pipeline_id=args.pipeline,
            entity_ids=entity_ids,
            with_snapshot=args.snapshot,
            snapshot_write_method=args.snapshot_write_method
        )
        
        # Update job status if job ID is provided
        if args.job_id:
            await pipeline_manager.update_job_status(success, None if success else "Action failed")
        
        # Exit with appropriate status code
        return 0 if success else 1
    except Exception as e:
        logger.error(f"Error executing action: {str(e)}")
        
        # Update job status if job ID is provided
        if args.job_id:
            await pipeline_manager.update_job_status(False, str(e))
        
        return 1

def main():
    """Main entry point for the script
    
    This function is called when the script is executed directly from the command line.
    It parses command-line arguments and executes the appropriate pipeline action.
    
    The script is used by the scheduler module to execute cron jobs for scheduled tasks.
    
    Example usage:
        python3 play_pause.py play --pipeline pipeline-123 --entity entity-456 --snapshot
        python3 play_pause.py pause --pipeline pipeline-123 --entity entity-456
        python3 play_pause.py resync --pipeline pipeline-123
    """
    # Run the async main function
    return asyncio.run(main_async())

if __name__ == "__main__":
    sys.exit(main())

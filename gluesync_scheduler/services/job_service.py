[... earlier output omitted: 723 lines, 29601 characters dropped from the start ...]
            logger.exception("Error creating job")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error creating job: {str(e)}"
            )

    def _normalize_update_json_fields(self, update_data: dict) -> None:
        if "entity_ids" in update_data:
            update_data["entity_ids"] = json.dumps(update_data["entity_ids"]) if update_data["entity_ids"] else None
        if "group_ids" in update_data:
            update_data["group_ids"] = json.dumps(update_data["group_ids"]) if update_data["group_ids"] else None
        if "agent_input" in update_data:
            update_data["agent_input"] = json.dumps(update_data["agent_input"]) if update_data["agent_input"] else None
        if "payload_allow_list" in update_data:
            update_data["payload_allow_list"] = json.dumps(update_data["payload_allow_list"]) if update_data["payload_allow_list"] else None
        _store_optional_json(update_data, "visualize_parameters")
        if "snapshot_write_method" in update_data and update_data["snapshot_write_method"] is None:
            update_data["snapshot_write_method"] = 'UPSERT'
        if update_data.get("day_or", True) is None:
            del update_data["day_or"]

    def _validate_group_ids_for_update(self, final_task_type, final_group_ids) -> None:
        if final_task_type not in _GROUP_TASK_TYPES and final_task_type not in _AUDIT_GROUP_TASK_TYPES:
            return
        if isinstance(final_group_ids, str) and final_group_ids:
            try:
                parsed_group_ids = json.loads(final_group_ids)
                if not parsed_group_ids or len(parsed_group_ids) == 0:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail=f"Task type {final_task_type} requires group_ids to be provided"
                    )
            except json.JSONDecodeError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Invalid group_ids format - must be valid JSON array"
                )
        elif not final_group_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Task type {final_task_type} requires group_ids to be provided"
            )

    def _extract_schedule_parts(self, schedule):
        """Return (minute, hour, days_of_week) from a ScheduleConfig or dict."""
        if isinstance(schedule, dict):
            try:
                schedule_obj = ScheduleConfig(**schedule)
                return schedule_obj.minute, schedule_obj.hour, schedule_obj.days_of_week
            except Exception as e:
                logger.error(f"Error converting schedule dict to ScheduleConfig: {e}")
                minute = schedule.get('minute', 0) if 'minute' in schedule else 0
                hour = schedule.get('hour', 0) if 'hour' in schedule else 0
                days_of_week = schedule.get('days_of_week', []) if 'days_of_week' in schedule else []
                return minute, hour, days_of_week
        return schedule.minute, schedule.hour, schedule.days_of_week

    def _cron_dow_to_day_names(self, dow_string: str) -> list:
        return [_REVERSE_DOW_MAP[part] for part in dow_string.split(',') if part in _REVERSE_DOW_MAP]

    def _append_missing_dow_values(self, missing_days, dow_values) -> str:
        logger.error(f"Days missing in cron expression: {missing_days}")
        for day in missing_days:
            if day in _DOW_MAP:
                dow_values.append(str(_DOW_MAP[day]))
        return ','.join(dow_values)

    def _validate_and_fix_cron_dow(self, days_of_week, dow_values, dow_string: str) -> str:
        """Validate DOW round-trip and append any missing days; return final dow_string."""
        for day in days_of_week:
            day_str = _day_to_str(day)
            if day_str in _DOW_MAP and str(_DOW_MAP[day_str]) not in dow_string:
                logger.error(f"Day validation failed: {day_str} should be in cron expression but isn't")

        test_days = self._cron_dow_to_day_names(dow_string)
        expected_days = [_day_to_str(day) for day in days_of_week]
        logger.info(f"Day validation - expected: {expected_days}, extracted: {test_days}")

        missing_days = [day for day in expected_days if day not in test_days]
        if missing_days:
            dow_string = self._append_missing_dow_values(missing_days, dow_values)
        return dow_string

    def _map_update_days_to_cron(self, days_of_week) -> tuple:
        """Map schedule days to cron DOW values; return (dow_values, dow_string)."""
        logger.info(f"Converting days of week: {days_of_week} to cron format")
        if not days_of_week:
            return ["*"], "*"
        dow_values = []
        for day in days_of_week:
            day_str = _day_to_str(day)
            if day_str in _DOW_MAP:
                dow_values.append(str(_DOW_MAP[day_str]))
                logger.info(f"Day {day_str} mapped to cron value {_DOW_MAP[day_str]}")
            else:
                logger.warning(f"Unknown day of week: {day}")
        return dow_values, ",".join(dow_values)

    def _convert_update_schedule(self, update_data: dict) -> None:
        """Convert update_data['schedule'] into cron_expression (mutates update_data)."""
        logger.info(f"Update includes schedule: {update_data['schedule']}")
        minute, hour, days_of_week = self._extract_schedule_parts(update_data['schedule'])
        if minute is None or hour is None:
            raise ValueError("Schedule must include both hour and minute")
        logger.info(f"Schedule components in update: hour={hour}, minute={minute}, days={days_of_week}")
        dow_values, dow_string = self._map_update_days_to_cron(days_of_week)
        cron_expression = f"{minute} {hour} * * {dow_string}"
        update_data["cron_expression"] = cron_expression
        update_data["is_cron_expression"] = False
        logger.info(f"Generated cron expression from update schedule: {cron_expression}")
        # Original behavior: validate/fix dow_string for logging; cron_expression
        # was already set above and is not rewritten after missing-day repairs.
        self._validate_and_fix_cron_dow(days_of_week, dow_values, dow_string)

    def _apply_schedule_to_update_data(self, update_data: dict) -> bool:
        """Convert schedule/cron fields in update_data. Returns whether cron was updated."""
        if "schedule" in update_data and update_data["schedule"]:
            try:
                self._convert_update_schedule(update_data)
                return True
            except Exception as e:
                logger.error(f"Failed to convert schedule to cron expression in update: {e}")
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Failed to convert schedule to cron expression: {str(e)}"
                )
        if "cron_expression" in update_data:
            update_data["is_cron_expression"] = True
            return True
        return "day_or" in update_data

    def _log_schedule_original_days(self, value) -> None:
        if isinstance(value, dict):
            days_of_week = value.get('days_of_week', [])
        else:
            days_of_week = value.days_of_week if hasattr(value, 'days_of_week') else []
        original_days = [_day_to_str(d) for d in days_of_week] if days_of_week else []
        logger.info(f"Setting schedule with original days: {original_days}")

    def _apply_update_fields_to_job(self, db_job: ScheduledJob, update_data: dict) -> None:
        for key, value in update_data.items():
            if key == "chained_events":
                continue
            if key == "schedule" and value is not None:
                self._log_schedule_original_days(value)
            setattr(db_job, key, value)
        db_job.updated_at = datetime.now(timezone.utc)

    def _expand_cron_dow_part(self, part: str) -> list:
        """Expand a single cron DOW token (N or N-M) into day names."""
        days = []
        if "-" in part:
            start, end = part.split("-")
            for d in range(int(start), int(end) + 1):
                if str(d) in _REVERSE_DOW_MAP:
                    days.append(_REVERSE_DOW_MAP[str(d)])
            return days
        if part in _REVERSE_DOW_MAP:
            days.append(_REVERSE_DOW_MAP[part])
        return days

    def _log_cron_actual_days(self, cron_expression: str) -> None:
        cron_parts = cron_expression.split()
        if len(cron_parts) != 5:
            return
        dow_part = cron_parts[4]
        logger.info(f"Cron day of week part: {dow_part}")
        actual_days = []
        if dow_part != "*":
            for part in dow_part.split(','):
                actual_days.extend(self._expand_cron_dow_part(part))
        logger.info(f"Actual days job will run based on cron: {actual_days}")

    def _recalculate_job_next_run(self, db_job: ScheduledJob, job_id: int, timezone_name: Optional[str] = None) -> None:
        if not db_job.cron_expression:
            if timezone_name:
                db_job.timezone_name = timezone_name
            return
        try:
            current_timezone = timezone_name or self._get_configured_timezone()
            tz = get_zone(current_timezone)
            logger.info(f"Using timezone for calculation: {current_timezone}")
            self._log_cron_actual_days(db_job.cron_expression)
            next_run_datetime = next_cron_fire(
                db_job.cron_expression, datetime.now(tz), tz, day_or=db_job.day_or is not False,
            )
            weekday_name = next_run_datetime.strftime("%A").lower()
            logger.info(f"Next run calculated for: {next_run_datetime}, which is a {weekday_name}")
            db_job.start_time = next_run_datetime.strftime(_ISO_DATETIME_FORMAT)
            db_job.next_run = next_run_datetime
            db_job.timezone_name = current_timezone
            logger.info(
                f"Recalculated next run time for job {job_id}: {db_job.start_time} "
                f"in timezone {db_job.timezone_name}"
            )
        except Exception as e:
            logger.error(f"Error recalculating next run time: {e}")

    def _sync_scheduler_after_job_update(self, db_job: ScheduledJob) -> None:
        if db_job.enabled:
            scheduled_id = self.scheduler_service.update_job(db_job)
            db_job.command = f"Scheduled job ID: {scheduled_id}"
            self.db.commit()
            self.db.refresh(db_job)
            return
        self.scheduler_service.remove_job(db_job.id)
        if db_job.command is None:
            db_job.command = "disabled"
            self.db.commit()
            self.db.refresh(db_job)

    def _replace_chained_events(self, db_job: ScheduledJob, chained_events) -> None:
        old_events = self.db.query(ChainedJobEvent).filter(
            ChainedJobEvent.parent_job_id == db_job.id
        ).all()
        old_event_ids = [e.id for e in old_events]
        if old_event_ids:
            from gluesync_scheduler.services.chain_execution_service import chain_execution_service
            chain_execution_service.sync_delete_webhooks_for_events(old_event_ids)

        self.db.query(ChainedJobEvent).filter(
            ChainedJobEvent.parent_job_id == db_job.id
        ).delete()
        self.db.commit()
        if not chained_events:
            return
        for pos, ce in enumerate(chained_events):
            self.db.add(_chained_event_orm(db_job.id, pos, ce))
        self.db.commit()
        new_events = (
            self.db.query(ChainedJobEvent)
            .filter(ChainedJobEvent.parent_job_id == db_job.id)
            .order_by(ChainedJobEvent.position)
            .all()
        )
        from gluesync_scheduler.services.chain_execution_service import chain_execution_service
        chain_execution_service.sync_register_webhooks_for_events(new_events, db_job.task_type)

    def _pop_update_timezone(self, update_data: dict):
        """Take timezone_name out of the update: (given, timezone to use, or None).

        An explicit null resets the job to the global timezone setting.
        """
        if "timezone_name" not in update_data:
            return False, None
        return True, update_data.pop("timezone_name") or self._get_configured_timezone()

    def update_job(self, job_id: int, job_data: JobUpdate) -> Job:
        """
        Update an existing job
        
        Args:
            job_id: The ID of the job to update
            job_data: The job data to update
            
        Returns:
            The updated job
            
        Raises:
            HTTPException: If job not found or error updating
        """
        db_job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not db_job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )

        try:
            update_data = job_data.dict(exclude_unset=True)
            self._normalize_update_json_fields(update_data)

            final_task_type = update_data.get("task_type", db_job.task_type)
            final_group_ids = update_data.get("group_ids", db_job.group_ids)
            self._validate_group_ids_for_update(final_task_type, final_group_ids)

            final_agent_id = update_data.get(QUERY_STUDIO_AGENT_ID, db_job.agent_id)
            final_query_sql = update_data.get(QUERY_STUDIO_SQL, db_job.query_sql)
            final_saved_query_id = update_data.get(QUERY_STUDIO_SAVED_ID, db_job.saved_query_id)
            _validate_query_studio_chain(
                final_task_type, final_agent_id, final_query_sql,
                final_saved_query_id, job_data.chained_events,
            )
            require_ai_agent_run_fields(
                final_task_type,
                update_data.get("agent_alias", db_job.agent_alias),
                update_data.get("prompt_template", db_job.prompt_template),
                update_data.get("payload_allow_list", db_job.payload_allow_list),
                update_data.get("agent_input", db_job.agent_input),
                update_data.get("idempotency_key", db_job.idempotency_key),
            )
            if job_data.chained_events:
                for ce in job_data.chained_events:
                    require_ai_agent_run_fields(
                        ce.task_type,
                        getattr(ce, "agent_alias", None),
                        getattr(ce, "prompt_template", None),
                        getattr(ce, "payload_allow_list", None),
                        getattr(ce, "agent_input", None),
                        getattr(ce, "idempotency_key", None),
                    )
            _validate_entity_validation_chain(
                final_task_type,
                update_data.get("entity_ids", db_job.entity_ids),
                job_data.chained_events,
            )
            require_visualize_refresh_fields(
                final_task_type, update_data.get("viz_id", db_job.viz_id),
            )
            if job_data.chained_events:
                for ce in job_data.chained_events:
                    require_visualize_refresh_fields(ce.task_type, ce.viz_id)

            timezone_given, new_timezone = self._pop_update_timezone(update_data)

            cron_updated = self._apply_schedule_to_update_data(update_data)
            self._apply_update_fields_to_job(db_job, update_data)

            if cron_updated or timezone_given:
                # Without an explicit timezone_name a schedule change adopts the
                # global timezone setting (behaviour before per-job timezones).
                self._recalculate_job_next_run(db_job, job_id, new_timezone)

            self.db.commit()
            self.db.refresh(db_job)
            self._sync_scheduler_after_job_update(db_job)

            if "chained_events" in job_data.dict(exclude_unset=True):
                self._replace_chained_events(db_job, job_data.chained_events)

            result = Job.from_orm(db_job)
            result.chained_events = _load_chained_events(self.db, db_job.id)
            return result

        except HTTPException:
            self.db.rollback()
            raise
        except ValueError as e:
            self.db.rollback()
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
        except Exception as e:
            self.db.rollback()
            logger.exception("Error updating job")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error updating job: {str(e)}"
            )

    def toggle_job_status(self, job_id: int, enabled: bool) -> Job:
        """
        Enable or disable a job
        
        Args:
            job_id: The ID of the job to update
            enabled: True to enable, False to disable
            
        Returns:
            The updated job
            
        Raises:
            HTTPException: If job not found or error updating
        """
        job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        try:
            # Update the job status
            job.enabled = enabled
            
            # If enabling, create the cron job
            if enabled:
                # Log detailed cron expression to help with debugging
                logger.info(f"Enabling job {job_id} with cron expression: {job.cron_expression}")
                if hasattr(job, 'timezone_name') and job.timezone_name:
                    logger.info(f"Job timezone: {job.timezone_name}")
                
                scheduler_job_id = self.scheduler_service.create_job(job)
                job.command = f"Scheduled job ID: {scheduler_job_id}"
                logger.info(f"Job enabled with scheduler ID: {scheduler_job_id}")
            # If disabling, delete the scheduled job
            else:
                logger.info(f"Disabling job {job_id}")
                self.scheduler_service.remove_job(job.id)
                # Ensure command is not NULL when disabling
                if not job.command:
                    job.command = "disabled"
            
            job.updated_at = datetime.utcnow()
            self.db.commit()
            self.db.refresh(job)
            
            return Job.from_orm(job)
        except Exception as e:
            self.db.rollback()
            logger.error(f"Error updating job status: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error updating job status: {str(e)}"
            )

    def run_job(self, job_id: int, manual: bool = False) -> dict:
        """
        Run a job immediately
        
        Args:
            job_id: The ID of the job to run
            manual: True when the run comes from ``POST /api/jobs/{id}/run``
                rather than the schedule (reported to Core Hub by corehub_backup)
            
        Returns:
            A dictionary with execution results
            
        Raises:
            HTTPException: If job not found or error running job
        """
        # Get the job from the database
        job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        ctx = run_events.context_for_job_run(job, manual)
        with run_context.use(ctx):
            return self._run_reported_job(job, job_id, manual, ctx)

    def _run_reported_job(self, job: ScheduledJob, job_id: int, manual: bool, ctx) -> dict:
        """Run the job as run ctx, reporting it to Core Hub (GS-1495); reporting never changes the result."""
        timer = run_events.RunTimer()
        if ctx.catch_up_due_at is not None:
            run_events.report_missed(ctx, ctx.catch_up_due_at, datetime.now(timezone.utc), True)
        run_events.report_started(ctx)
        try:
            result = self._run_loaded_job(job, job_id, manual)
        except HTTPException as e:
            run_events.report_finished(ctx, False, timer.elapsed_ms(), str(e.detail))
            raise
        success = bool(result.get("success"))
        reason = None
        if not success:
            from gluesync_scheduler.core.play_pause import recent_core_hub_error
            reason = recent_core_hub_error(job.pipeline_id, timer.wall)
        run_events.report_finished(ctx, success, timer.elapsed_ms(), result.get("message"), reason)
        return result

    def _run_loaded_job(self, job: ScheduledJob, job_id: int, manual: bool) -> dict:
        """Run a job read from the database and record its outcome on it."""
        # Log complete job details from database for debugging
        logger.info(f"=== JOB EXECUTION DEBUG FOR JOB {job_id} ===")
        logger.info(f"Job name: {job.name}")
        logger.info(f"Task type: {job.task_type}")
        logger.info(f"Pipeline ID: {job.pipeline_id}")
        logger.info(f"Entity IDs (raw): {repr(job.entity_ids)}")
        logger.info(f"Group IDs (raw): {repr(job.group_ids)}")
        logger.info(f"With snapshot: {job.with_snapshot}")
        logger.info(f"Snapshot write method: {getattr(job, 'snapshot_write_method', 'N/A')}")
        logger.info(f"=== END JOB DEBUG ===")
        
        # Check for group task types without group_ids
        if job.task_type in [TaskType.GROUP_START, TaskType.GROUP_STOP, TaskType.GROUP_SNAPSHOT]:
            if not job.group_ids or job.group_ids == 'null' or job.group_ids == '[]':
                error_msg = f"Job {job_id} is configured as {job.task_type} but has no group_ids. Raw value: {repr(job.group_ids)}"
                logger.error(error_msg)
                chronos_metrics.record_job_run(job.task_type, manual, chronos_metrics.OUTCOME_FAILURE, 0.0)
                return {
                    "success": False,
                    "message": error_msg,
                    "job_id": job_id,
                    "task_type": str(job.task_type),
                    "group_ids_raw": job.group_ids
                }
        
        try:
            # Update last run time
            now = datetime.now(timezone.utc)
            job.last_run = now
            
            # Log job execution
            logger.info(f"Running job {job_id}: {job.name}")
            
            # Execute the job logic
            started = time.time()
            try:
                success, message, _ = self._execute_job_logic(job, manual=manual, fired_at=now)
            except Exception:
                chronos_metrics.record_job_run(
                    job.task_type, manual, chronos_metrics.OUTCOME_ERROR, time.time() - started
                )
                raise
            chronos_metrics.record_job_run(
                job.task_type,
                manual,
                chronos_metrics.OUTCOME_SUCCESS if success else chronos_metrics.OUTCOME_FAILURE,
                time.time() - started,
            )
            if not success:
                message = _with_core_hub_reason(message, job.pipeline_id, started)
            
            # Update job status based on execution result
            if success:
                job.last_successful_run = now
                job.last_error_message = None
                job.last_run_error_time = None
                logger.info(f"Job {job_id} executed successfully: {message}")
            else:
                job.last_error_message = message
                job.last_run_error_time = now
                logger.error(f"Job {job_id} execution failed: {message}")
            
            # Save the updated job status
            self.db.commit()

            # Fire chained events in the background (non-blocking)
            if success:
                import threading
                import asyncio as _asyncio
                from gluesync_scheduler.services.chain_execution_service import chain_execution_service
                from gluesync_scheduler.db.database import SessionLocal

                def _run_chain(parent_job_id: int):
                    chain_db = SessionLocal()
                    try:
                        parent = chain_db.query(ScheduledJob).filter(
                            ScheduledJob.id == parent_job_id
                        ).first()
                        if parent:
                            _asyncio.run(chain_execution_service.execute_chain(parent, chain_db))
                    finally:
                        chain_db.close()

                # The chained events are part of the same run, fired by its chain (GS-1495)
                parent_run = run_context.current()
                t = threading.Thread(
                    target=run_context.run_with,
                    args=(parent_run.as_chain() if parent_run else None, _run_chain, job_id),
                    daemon=True,
                )
                t.start()

            # Return an extremely minimal response structure to avoid any possible recursion
            # Only use primitive types (strings, numbers, booleans)
            return {
                "success": success,
                "message": message,
                "job_id": job_id,
                "chain_started": success,
                "chain_status": "running" if success else "not_started",
                "timestamp": str(datetime.now(timezone.utc))
            }
        except Exception as e:
            self.db.rollback()
            logger.error(f"Error running job: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error running job: {str(e)}"
            )
    
    def _safe_response(self, response_text: str) -> dict:
        """
        Safely handle API response to avoid recursion issues
        
        Args:
            response_text: The response text from the API
            
        Returns:
            A simplified dictionary with only primitive types
        """
        try:
            # Try to parse as JSON
            import json
            data = json.loads(response_text)
            return {
                "status": "success",
                "message": str(data.get("message", "Operation completed"))[:200],
                "timestamp": datetime.now().isoformat()
            }
        except json.JSONDecodeError:
            return {
                "status": "success", 
                "message": str(response_text)[:200],
                "timestamp": datetime.now().isoformat()
            }
        except Exception as e:
            return {
                "status": "error",
                "message": str(e)[:200],
                "timestamp": datetime.now().isoformat()
            }

    def _internal_api_base_url(self) -> tuple:
        """Return (base_url, protocol, ssl_enabled) for internal scheduler API calls."""
        ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
        protocol = "https" if ssl_enabled else "http"
        internal_host = os.getenv('SCHEDULER_INTERNAL_HOST', 'localhost')
        default_internal_port = os.getenv('SCHEDULER_INTERNAL_PORT')
        if default_internal_port is None:
            default_internal_port = os.getenv('PORT', '8000')
        internal_port = int(default_internal_port)
        base_url = f"{protocol}://{internal_host}:{internal_port}/api"
        logger.info(f"Using internal API URL: {base_url} (SSL: {ssl_enabled})")
        return base_url, protocol, ssl_enabled

    def _build_execute_payload(self, job, entity_ids: list, group_ids: list, manual: bool = False, fired_at=None) -> dict:
        json_data = {}
        if job.task_type == TaskType.QUERY_STUDIO:
            json_data = query_studio_http_payload(job)
        if job.task_type == TaskType.AI_AGENT_RUN:
            json_data = ai_agent_run_http_payload(job, wait=True)
        if job.task_type == TaskType.ENTITY_VALIDATE:
            json_data = entity_validation_http_payload(job, entity_ids)
        if job.task_type == TaskType.VISUALIZE_REFRESH:
            json_data = visualize_internal_payload(job)
        if job.task_type == TaskType.CORE_HUB_BACKUP:
            json_data = corehub_backup_internal_payload(job, manual=manual, fired_at=fired_at)
        if job.task_type == TaskType.PIPELINE_AUDIT_PURGE:
            json_data = audit_purge_internal_payload(job.audit_older_than_days, entity_ids)

        if job.task_type not in (
            TaskType.QUERY_STUDIO,
            TaskType.AI_AGENT_RUN,
            TaskType.ENTITY_VALIDATE,
            TaskType.BRAIN_REINDEX,
            TaskType.VISUALIZE_REFRESH,
            TaskType.CORE_HUB_BACKUP,
            TaskType.PIPELINE_AUDIT_PURGE,
        ) and entity_ids:
            json_data["entity_ids"] = entity_ids

        if group_ids and (job.task_type == TaskType.GROUP_REDO or job.task_type in _AUDIT_GROUP_TASK_TYPES):
            json_data["group_ids"] = group_ids

        if job.with_snapshot and job.task_type in _SNAPSHOT_FLAG_TASKS:
            json_data["with_snapshot"] = True

        if job.snapshot_write_method and job.task_type in _SNAPSHOT_WRITE_METHOD_TASKS:
            json_data["snapshot_write_method"] = job.snapshot_write_method

        return json_data

    def _http_ssl_options(self, protocol: str):
        """Return (verify, cert) for requests."""
        if protocol != "https":
            return True, None
        ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
        verify = not ssl_skip_verify
        logger.info(f"Using HTTPS with SSL verification: {verify}")
        cert = None
        cert_file = os.environ.get('SSL_CERT_FILE')
        key_file = os.environ.get('SSL_KEY_FILE')
        if cert_file and os.path.exists(cert_file) and key_file and os.path.exists(key_file):
            cert = (cert_file, key_file)
            logger.info(f"Using certificate files for HTTPS request: {cert_file} and {key_file}")
        return verify, cert

    def _interpret_execute_response(self, response, task_type=None) -> tuple:
        if task_type == TaskType.CORE_HUB_BACKUP:
            return self._interpret_corehub_backup_response(response)
        if response.status_code in [200, 201, 202]:
            success_msg = f"Job executed successfully with status code {response.status_code}"
            logger.info(success_msg)
            result = {
                "status": "success",
                "code": str(response.status_code),
                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            }
            return True, success_msg, result

        truncated_response = response.text[:100] + '...' if len(response.text) > 100 else response.text
        error_msg = f"Job execution failed with status {response.status_code}"
        # The internal router puts the human-readable reason (e.g. the Validator
        # difference breakdown) in `detail`; surface it in last_error_message so
        # the UI and any notification built from it explain what went wrong.
        detail = _response_detail(response)
        if detail:
            error_msg = f"{error_msg}: {detail}"
        logger.error(f"{error_msg}: {truncated_response}")
        result = {
            "status_code": response.status_code,
            "success": False,
            "error": truncated_response,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        return False, error_msg, result

    def _interpret_corehub_backup_response(self, response) -> tuple:
        """The run message is Core Hub's reason on success, its status + body excerpt on failure."""
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            body = {}
        if response.status_code in [200, 201, 202]:
            data = body.get("data") if isinstance(body.get("data"), dict) else {}
            message = str(body.get("message") or "started")
            logger.info(f"Core Hub backup run recorded as successful: {message}")
            details = {
                "status": "success",
                "code": str(response.status_code),
                "started": data.get("started"),
                "reason": data.get("reason"),
                "next_allowed_at": data.get("next_allowed_at"),
            }
            return True, message, details
        message = _response_detail(response) or f"Core Hub backup failed with status {response.status_code}"
        logger.error(f"Core Hub backup run failed: {message}")
        return False, message, {"status_code": response.status_code, "success": False}

    def _parse_job_entity_and_group_ids(self, job) -> tuple:
        entity_ids = []
        if job.entity_ids:
            try:
                entity_ids = json.loads(job.entity_ids)
                logger.info(f"Parsed entity_ids: {entity_ids}")
            except json.JSONDecodeError:
                logger.warning(f"Could not parse entity_ids JSON: {job.entity_ids}")

        group_ids = []
        logger.info(f"Raw job.group_ids from database: {repr(job.group_ids)} (type: {type(job.group_ids)})")
        if job.group_ids:
            try:
                group_ids = json.loads(job.group_ids)
                logger.info(f"Successfully parsed group_ids: {group_ids} (count: {len(group_ids)})")
            except json.JSONDecodeError as e:
                logger.warning(f"Could not parse group_ids JSON: {job.group_ids}, error: {e}")
        else:
            logger.info("No group_ids found in job - job.group_ids is None or empty")
        return entity_ids, group_ids

    def _execute_job_logic(self, job, manual: bool = False, fired_at=None) -> tuple:
        """
        Execute the job logic and return results
        
        Returns:
            Tuple of (success, message, details)
        """
        try:
            logger.info(f"Starting execution of job {job.id}: {job.name} (type: {job.task_type})")
            entity_ids, group_ids = self._parse_job_entity_and_group_ids(job)
            base_url, protocol, _ssl_enabled = self._internal_api_base_url()

            method = "POST"
            action = _task_type_to_action(job.task_type)
            if action is None:
                error_msg = f"Unknown task type: {job.task_type}"
                logger.error(error_msg)
                return False, error_msg, {}

            if job.task_type in _GROUP_TASK_TYPES:
                return self._execute_group_operation(job, group_ids, action)

            endpoint = f"{base_url}/pipelines/{pipeline_path_id(job.pipeline_id)}/{action}"
            json_data = self._build_execute_payload(job, entity_ids, group_ids, manual=manual, fired_at=fired_at)

            logger.info(f"Endpoint: {method} {endpoint}")
            log_payload = json_data
            if job.task_type == TaskType.QUERY_STUDIO:
                log_payload = query_studio_http_payload(job, preview=True)
            logger.info(f"JSON Payload: {log_payload}")

            try:
                verify, cert = self._http_ssl_options(protocol)
                internal_http_timeout = internal_http_timeout_seconds()
                if job.task_type == TaskType.ENTITY_VALIDATE:
                    # The validate route blocks until CoreHub finishes the
                    # comparison (and the optional reconciliation).
                    internal_http_timeout = max(
                        internal_http_timeout,
                        validation_http_timeout_seconds(len(entity_ids)),
                    )
                if job.task_type == TaskType.PIPELINE_AUDIT_PURGE:
                    internal_http_timeout = max(internal_http_timeout, purge_http_timeout_seconds())
                if job.task_type == TaskType.BRAIN_REINDEX:
                    from gluesync_scheduler.models.brain_reindex import (
                        brain_reindex_http_timeout_seconds,
                    )
                    internal_http_timeout = max(
                        internal_http_timeout,
                        brain_reindex_http_timeout_seconds(),
                    )
                response = requests.request(
                    method=method,
                    url=endpoint,
                    json=json_data,
                    headers=internal_headers(),
                    timeout=internal_http_timeout,
                    verify=verify,
                    cert=cert
                )
                logger.info(f"Response status code: {response.status_code}")
                logger.info(f"Response headers: {response.headers}")
                response_preview = response.text[:100] + '...' if len(response.text) > 100 else response.text
                logger.info(f"Response preview: {response_preview}")
            except requests.exceptions.RequestException as e:
                logger.error(f"HTTP request failed: {str(e)}")
                return False, f"HTTP request failed: {str(e)}", {}

            return self._interpret_execute_response(response, job.task_type)

        except Exception as e:
            error_msg = f"Error executing job: {str(e)}"
            logger.error(error_msg)
            return False, error_msg, {"exception": str(e)}

    def _execute_group_operation(self, job: ScheduledJob, group_ids: list, action: str) -> tuple[bool, str, dict]:
        """Execute group operations using CoreHub client directly"""
        from ..core.play_pause import CoreHubClient
        
        try:
            # Get CoreHub client instance
            corehub_client = CoreHubClient()
            
            # Determine snapshot write method from job parameters
            snapshot_write_method = getattr(job, 'snapshot_write_method', 'UPSERT')
            
            # Log and validate group_ids
            logger.info(f"Group operation requested: action={action}, pipeline_id={job.pipeline_id}")
            logger.info(f"Received group_ids parameter: {repr(group_ids)} (type: {type(group_ids)}, length: {len(group_ids) if group_ids else 'N/A'})")
            logger.info(f"Job database group_ids field: {repr(job.group_ids)} (type: {type(job.group_ids)})")
            
            if not group_ids:
                warn_msg = f"No group_ids provided for group {action} operation; aborting. Check if job was created with group_ids."
                logger.warning(warn_msg)
                details = {
                    "total_groups": 0,
                    "successful_groups": 0,
                    "failed_groups": 0,
                    "results": [],
                    "action": action,
                    "pipeline_id": job.pipeline_id,
                    "timestamp": datetime.now().isoformat()
                }
                return False, warn_msg, details
            
            success_count = 0
            total_groups = len(group_ids)
            results = []
            
            # Execute operation for each group (CoreHub only supports one group per call)
            for group_id in group_ids:
                try:
                    if action == "play":
                        # For start operations, check if with_snapshot is enabled
                        with_snapshot = getattr(job, 'with_snapshot', False)
                        result = corehub_client.start_group(
                            job.pipeline_id, 
                            group_id, 
                            with_snapshot=with_snapshot,
                            snapshot_write_method=snapshot_write_method
                        )
                    elif action == "pause":
                        result = corehub_client.stop_group(job.pipeline_id, group_id)
                    elif action == "resync" or action == "one-time-snapshot-group":
                        result = corehub_client.resync_group(
                            job.pipeline_id,
                            group_id,
                            snapshot_write_method=snapshot_write_method
                        )
                    elif action == "redo-group":
                        with_snapshot = getattr(job, 'with_snapshot', False)
                        result = corehub_client.redo_group(
                            job.pipeline_id,
                            group_id,
                            with_snapshot=with_snapshot,
                            snapshot_write_method=snapshot_write_method
                        )
                    else:
                        logger.error(f"Unknown action for group operation: {action}")
                        result = False
                    
                    if result:
                        success_count += 1
                        results.append({"group_id": group_id, "status": "success"})
                        logger.info(f"Successfully executed {action} for group {group_id}")
                    else:
                        results.append({"group_id": group_id, "status": "failed"})
                        logger.error(f"Failed to execute {action} for group {group_id}")
                        
                except Exception as e:
                    results.append({"group_id": group_id, "status": "error", "error": str(e)})
                    logger.error(f"Error executing {action} for group {group_id}: {str(e)}")
            
            # Determine overall success
            overall_success = success_count == total_groups
            
            if overall_success:
                message = f"Successfully executed {action} for all {total_groups} groups"
            else:
                message = f"Executed {action} for {success_count}/{total_groups} groups successfully"
            
            details = {
                "total_groups": total_groups,
                "successful_groups": success_count,
                "failed_groups": total_groups - success_count,
                "results": results,
                "action": action,
                "pipeline_id": job.pipeline_id,
                "timestamp": datetime.now().isoformat()
            }
            
            return overall_success, message, details
            
        except Exception as e:
            error_msg = f"Error executing group {action} operation: {str(e)}"
            logger.error(error_msg)
            return False, error_msg, {"error": str(e), "timestamp": datetime.now().isoformat()}

    def delete_job(self, job_id: int) -> None:
        """
        Delete a job
        
        Args:
            job_id: The ID of the job to delete
            
        Raises:
            HTTPException: If job not found or error deleting
        """
        # Get the existing job
        db_job = self.db.query(ScheduledJob).filter(ScheduledJob.id == job_id).first()
        if not db_job:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Job with ID {job_id} not found"
            )
        
        try:
            # Delete persistent webhooks from CoreHub before DB cascade
            from gluesync_scheduler.services.chain_execution_service import chain_execution_service
            chain_execution_service.sync_delete_webhooks_for_job(db_job.id)

            # Delete the scheduled job first
            self.scheduler_service.remove_job(db_job.id)
            
            # Then delete from database (chained events cascade-delete via FK)
            self.db.delete(db_job)
            self.db.commit()
        except Exception as e:
            self.db.rollback()
            logger.error(f"Error deleting job: {str(e)}")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=f"Error deleting job: {str(e)}"
            )


# ---------------------------------------------------------------------------
# Module-level helper (not a method — avoids duplication across get_* methods)
# ---------------------------------------------------------------------------

def _rows_to_chained_responses(rows: list) -> list:
    """Convert ChainedJobEvent ORM rows to ChainedEventResponse objects."""
    result = []
    for row in rows:
        resp = ChainedEventResponse(
            id=row.id,
            position=row.position,
            parent_job_id=row.parent_job_id,
            task_type=row.task_type,
            pipeline_id=row.pipeline_id,
            entity_ids=json.loads(row.entity_ids) if row.entity_ids else None,
            group_ids=json.loads(row.group_ids) if row.group_ids else None,
            with_snapshot=row.with_snapshot,
            snapshot_write_method=row.snapshot_write_method,
            agent_id=row.agent_id,
            query_sql=row.query_sql,
            saved_query_id=row.saved_query_id,
            query_read_only=query_read_only_of(row),
            execution_mode=row.execution_mode.value,
            agent_alias=row.agent_alias,
            agent_version=row.agent_version,
            agent_input=row.agent_input,
            prompt_template=row.prompt_template,
            payload_allow_list=row.payload_allow_list,
            idempotency_key=row.idempotency_key,
            allow_ai_run_loop=bool(getattr(row, "allow_ai_run_loop", False)),
            validation_reconcile=bool(getattr(row, "validation_reconcile", False)),
            audit_older_than_days=getattr(row, "audit_older_than_days", None),
        )
        result.append(resp)
    return result


def _load_chained_events(db, parent_job_id: int) -> list:
    """Query and return ChainedEventResponse objects for a given job."""
    rows = (
        db.query(ChainedJobEvent)
        .filter(ChainedJobEvent.parent_job_id == parent_job_id)
        .order_by(ChainedJobEvent.position)
        .all()
    )
    return _rows_to_chained_responses(rows)

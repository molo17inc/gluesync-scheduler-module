[... earlier output omitted: 684 lines, 30036 characters dropped from the start ...]
    except Exception as e:
        logger.error(f"Error stopping pipeline: {str(e)}")
        
        # Update job status to failed if cron_job_identifier is provided
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error stopping pipeline: {str(e)}"
        )

@router.post("/{pipeline_id}/one-time-snapshot", response_model=OperationResponse, summary="Create a data snapshot for a pipeline or entities")
async def resync_pipeline(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to resync"),
    entity_ids: Optional[List[str]] = Query(None, description="Optional list of entity IDs to resync. If not provided, all entities in the pipeline will be resynced."),
    snapshot_write_method: str = Query("UPSERT", description="The write method for the snapshot, default is UPSERT."),
    body: dict = Body(default=None)
):
    """
    Create a data snapshot for a pipeline or specific entities within a pipeline.
    
    **INTERNAL USE ONLY**: This endpoint is exclusively for internal system use by the scheduler module's cron jobs.
    It is not intended for external API consumption and is restricted to localhost access only.
    
    ## Parameters
    - **pipeline_id**: The ID of the pipeline to resync
    - **entity_ids**: Optional list of entity IDs to resync. If not provided, all entities in the pipeline will be resynced.
    - **snapshot_write_method**: The write method for the snapshot, default is UPSERT.
    
    ## Returns
    A JSON object containing:
    - **success**: Whether the operation was successful
    - **message**: A message describing the result
    - **details**: Additional details about the operation (if any)
    
    ## Example Response
    ```json
    {
      "success": true,
      "message": "Pipeline one-time snapshot triggered successfully",
      "details": {
        "pipeline_id": "pipeline-123",
        "entities_resynced": ["entity-456", "entity-789"],
        "snapshot_write_method": "UPSERT"
      }
    }
    ```
    
    ## Errors
    - **400**: Invalid request parameters
    - **500**: Internal server error during operation
    - **403**: Forbidden if accessed from non-localhost source
    """
    # Get cron_job_identifier from request state
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)
    
    # Extract entity_ids from body if provided
    if body and 'entity_ids' in body and body['entity_ids']:
        entity_ids = body['entity_ids']
    
    # Extract snapshot_write_method from body if provided
    if body and 'snapshot_write_method' in body:
        snapshot_write_method = body['snapshot_write_method']
    
    logger.info(f"Received resync request for pipeline {pipeline_id}")
    if entity_ids:
        logger.info(f"Entity IDs: {entity_ids}")
    logger.info(f"Snapshot write method: {snapshot_write_method}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")
    
    try:
        # Initialize pipeline manager
        pipeline_manager = PipelineManager()
        
        # Resync pipeline or entities
        if entity_ids:
            # Resync specific entities
            result = await pipeline_manager.resync_entities(pipeline_id, entity_ids, snapshot_write_method)
            message = f"One-time snapshot triggered successfully for entities in pipeline {pipeline_id}" if result else f"Failed to resync entities in pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "entities_resynced": entity_ids,
                "snapshot_write_method": snapshot_write_method
            }
        else:
            # Resync entire pipeline
            result = await pipeline_manager.resync_pipeline(pipeline_id, snapshot_write_method)
            message = f"One-time snapshot triggered successfully for pipeline {pipeline_id}" if result else f"Failed to resync pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "snapshot_write_method": snapshot_write_method
            }
        
        # Check if the operation was successful
        if not result:
            # Update job status to failed if cron_job_identifier is provided
            if cron_job_identifier:
                from gluesync_scheduler.db.database import SessionLocal
                from gluesync_scheduler.cli.job_runner import update_job_status
                
                try:
                    update_job_status(cron_job_identifier, False, message)
                    logger.info(f"Updated job status to failed for {cron_job_identifier}")
                except Exception as update_error:
                    logger.error(f"Error updating job status to failed: {str(update_error)}")
            
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=message
            )
        
        # Update job status to success if cron_job_identifier is provided
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, True)
                logger.info(f"Updated job status for {cron_job_identifier}")
            except Exception as e:
                logger.error(f"Error updating job status: {str(e)}")
        
        # Return a simplified response to avoid recursion issues
        return {
            "success": True,
            "message": message,
            "data": None  # Use None instead of complex details object
        }
    except Exception as e:
        logger.error(f"Error resyncing pipeline: {str(e)}")
        
        # Update job status to failed if cron_job_identifier is provided
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error resyncing pipeline: {str(e)}"
        )


@router.post(
    "/{pipeline_id}/one-time-snapshot-group",
    response_model=OperationResponse,
    summary="Create a data snapshot for specific groups",
)
async def resync_groups(
    request: Request,
    pipeline_id: str = Path(..., description=_GROUP_PIPELINE_ID_DESCRIPTION),
    group_ids: Optional[List[str]] = Query(None, description="Group IDs to snapshot"),
    snapshot_write_method: str = Query("UPSERT", description="Snapshot write method"),
    body: dict = Body(default=None),
):
    """Internal endpoint used by scheduled and trigger-flow group snapshot events."""
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)
    if body and body.get('group_ids'):
        group_ids = body['group_ids']
    if body and body.get('snapshot_write_method'):
        snapshot_write_method = body['snapshot_write_method']
    if not group_ids:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="group_ids must be provided for group snapshot operations",
        )

    try:
        result = await PipelineManager().resync_groups(
            pipeline_id,
            group_ids,
            snapshot_write_method,
        )
        if not result:
            _handle_operation_failure(
                f"Failed to snapshot groups in pipeline {pipeline_id}",
                cron_job_identifier,
            )
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": f"Snapshot triggered successfully for groups in pipeline {pipeline_id}",
            "data": {
                "pipeline_id": pipeline_id,
                "groups": group_ids,
                "snapshot_write_method": snapshot_write_method,
            },
        }
    except HTTPException:
        raise
    except Exception as exc:
        message = f"Error snapshotting groups in pipeline {pipeline_id}: {exc}"
        logger.exception(message)
        _handle_operation_failure(message, cron_job_identifier)


@router.post("/{pipeline_id}/enter-maintenance", response_model=OperationResponse, summary="Enter maintenance mode for a pipeline")
async def enter_maintenance_mode(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to enter maintenance mode")
):
    """
    Enter maintenance mode for a pipeline.
    
    **INTERNAL USE ONLY**: This endpoint is exclusively for internal system use by the scheduler module's cron jobs.
    It is not intended for external API consumption and is restricted to localhost access only.
    
    ## Parameters
    - **pipeline_id**: The ID of the pipeline to enter maintenance mode
    
    ## Returns
    A JSON object containing:
    - **success**: Whether the operation was successful
    - **message**: A message describing the result
    - **details**: Additional details about the operation (if any)
    
    ## Example Response
    ```json
    {
      "success": true,
      "message": "Pipeline entered maintenance mode successfully",
      "details": {
        "pipeline_id": "pipeline-123"
      }
    }
    ```
    
    ## Errors
    - **400**: Invalid request parameters
    - **500**: Internal server error during operation
    - **403**: Forbidden if accessed from non-localhost source
    """
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)
    
    logger.info(f"Received enter maintenance mode request for pipeline {pipeline_id}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")
    
    try:
        pipeline_manager = PipelineManager()
        
        result = await pipeline_manager.enter_maintenance_mode(pipeline_id)
        message = f"Pipeline {pipeline_id} entered maintenance mode successfully" if result else f"Failed to enter maintenance mode for pipeline {pipeline_id}"
        details = {
            "pipeline_id": pipeline_id
        }
        
        if not result:
            if cron_job_identifier:
                from gluesync_scheduler.db.database import SessionLocal
                from gluesync_scheduler.cli.job_runner import update_job_status
                
                try:
                    update_job_status(cron_job_identifier, False, message)
                    logger.info(f"Updated job status to failed for {cron_job_identifier}")
                except Exception as update_error:
                    logger.error(f"Error updating job status to failed: {str(update_error)}")
            
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=message
            )
        
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, True)
                logger.info(f"Updated job status for {cron_job_identifier}")
            except Exception as e:
                logger.error(f"Error updating job status: {str(e)}")
        
        return {
            "success": True,
            "message": message,
            "data": None
        }
    except Exception as e:
        logger.error(f"Error entering maintenance mode for pipeline: {str(e)}")
        
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error entering maintenance mode: {str(e)}"
        )

@router.post("/{pipeline_id}/exit-maintenance", response_model=OperationResponse, summary="Exit maintenance mode for a pipeline")
async def exit_maintenance_mode(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to exit maintenance mode")
):
    """
    Exit maintenance mode for a pipeline.
    
    **INTERNAL USE ONLY**: This endpoint is exclusively for internal system use by the scheduler module's cron jobs.
    It is not intended for external API consumption and is restricted to localhost access only.
    
    ## Parameters
    - **pipeline_id**: The ID of the pipeline to exit maintenance mode
    
    ## Returns
    A JSON object containing:
    - **success**: Whether the operation was successful
    - **message**: A message describing the result
    - **details**: Additional details about the operation (if any)
    
    ## Example Response
    ```json
    {
      "success": true,
      "message": "Pipeline exited maintenance mode successfully",
      "details": {
        "pipeline_id": "pipeline-123"
      }
    }
    ```
    
    ## Errors
    - **400**: Invalid request parameters
    - **500**: Internal server error during operation
    - **403**: Forbidden if accessed from non-localhost source
    """
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)
    
    logger.info(f"Received exit maintenance mode request for pipeline {pipeline_id}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")
    
    try:
        pipeline_manager = PipelineManager()
        
        result = await pipeline_manager.exit_maintenance_mode(pipeline_id)
        message = f"Pipeline {pipeline_id} exited maintenance mode successfully" if result else f"Failed to exit maintenance mode for pipeline {pipeline_id}"
        details = {
            "pipeline_id": pipeline_id
        }
        
        if not result:
            if cron_job_identifier:
                from gluesync_scheduler.db.database import SessionLocal
                from gluesync_scheduler.cli.job_runner import update_job_status
                
                try:
                    update_job_status(cron_job_identifier, False, message)
                    logger.info(f"Updated job status to failed for {cron_job_identifier}")
                except Exception as update_error:
                    logger.error(f"Error updating job status to failed: {str(update_error)}")
            
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=message
            )
        
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, True)
                logger.info(f"Updated job status for {cron_job_identifier}")
            except Exception as e:
                logger.error(f"Error updating job status: {str(e)}")
        
        return {
            "success": True,
            "message": message,
            "data": None
        }
    except Exception as e:
        logger.error(f"Error exiting maintenance mode for pipeline: {str(e)}")
        
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error exiting maintenance mode: {str(e)}"
        )


@router.post("/{pipeline_id}/query-studio", response_model=OperationResponse, summary="Execute a Query Studio SQL query")
async def execute_query_studio(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline hosting the agent"),
    body: dict = Body(default=None),
):
    """Execute a Query Studio SQL query against a pipeline agent via CoreHub.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains).
    Body: ``{"agent_id": "...", "query_sql": "...", "saved_query_id": "...", "query_read_only": true}``.
    ``saved_query_id`` is optional; when set, live Hub SQL is preferred over the snapshot.
    ``query_read_only`` defaults true (SELECT-only). False opts into writable DML.
    """
    from gluesync_scheduler.models.models import preview_query_sql

    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    agent_id, query_sql, saved_query_id, query_read_only = _parse_query_studio_body(body)
    logger.info(
        "Received Query Studio request for pipeline %s agent %s saved_query_id=%s readOnly=%s: %s",
        pipeline_id, agent_id, saved_query_id, query_read_only, preview_query_sql(query_sql),
    )
    if cron_job_identifier:
        logger.info("Cron job identifier: %s", cron_job_identifier)

    try:
        pipeline_manager = PipelineManager()
        result = await pipeline_manager.execute_query_studio(
            pipeline_id, agent_id, query_sql, saved_query_id, query_read_only
        )
        message = (
            f"Query Studio query executed successfully on pipeline {pipeline_id}"
            if result else f"Query Studio query failed on pipeline {pipeline_id}"
        )
        if not result:
            _handle_operation_failure(message, cron_job_identifier)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": message,
            "data": {"pipeline_id": pipeline_id, "agent_id": agent_id},
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing Query Studio query")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing Query Studio query: {str(e)}",
        )


def _parse_ai_agent_run_body(body: Optional[dict]):
    from gluesync_scheduler.models.ai_agent_run import build_run_input, parse_json_list, parse_json_object
    from gluesync_scheduler.models.models import stripped_or_none

    body = body or {}
    agent_alias = stripped_or_none(body.get("agent_alias"))
    if not agent_alias:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="ai_agent_run requires a non-empty agent_alias",
        )
    run_input = body.get("input")
    if not isinstance(run_input, dict):
        run_input = build_run_input(
            body.get("prompt_template"),
            parse_json_list(body.get("payload_allow_list")),
            parse_json_object(body.get("agent_input")),
            body.get("event_payload") if isinstance(body.get("event_payload"), dict) else None,
        )
    wait = body.get("wait")
    if wait is None:
        wait = True
    return {
        "agent_alias": agent_alias,
        "run_input": run_input,
        "agent_version": body.get("agent_version"),
        "idempotency_key": stripped_or_none(body.get("idempotency_key")),
        "correlation_id": stripped_or_none(body.get("correlation_id")),
        "wait": bool(wait),
    }


@router.post("/{pipeline_id}/ai-agent-run", response_model=OperationResponse, summary="Execute a published AI agent run")
async def execute_ai_agent_run(
    request: Request,
    pipeline_id: str = Path(..., description="Optional pipeline placeholder; unused by CoreHub"),
    body: dict = Body(default=None),
):
    """Execute a published AI agent via CoreHub.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    parsed = _parse_ai_agent_run_body(body)
    logger.info(
        "Received AI agent run request pipeline=%s agent=%s wait=%s",
        pipeline_id, parsed["agent_alias"], parsed["wait"],
    )
    try:
        pipeline_manager = PipelineManager()
        result = await pipeline_manager.execute_ai_agent_run(
            parsed["agent_alias"],
            parsed["run_input"],
            parsed["agent_version"],
            parsed["idempotency_key"],
            parsed["correlation_id"],
            parsed["wait"],
        )
        message = (
            f"AI agent run executed successfully for {parsed['agent_alias']}"
            if result else f"AI agent run failed for {parsed['agent_alias']}"
        )
        if not result:
            _handle_operation_failure(message, cron_job_identifier)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": message,
            "data": {"agent_alias": parsed["agent_alias"], "pipeline_id": pipeline_id},
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing AI agent run")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing AI agent run: {str(e)}",
        )


@router.post(
    "/{pipeline_id}/brain-reindex",
    response_model=OperationResponse,
    summary="Rebuild the Enterprise brain schema graph",
)
async def execute_brain_reindex(
    request: Request,
    pipeline_id: str = Path(..., description="Unused placeholder; the brain walks every pipeline"),
):
    """Start an Enterprise brain rebuild via CoreHub and block until it settles.

    A failed or timed-out rebuild is a job failure whose ``detail`` is the brain
    status message, so scheduled jobs record it and notifications can forward it.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    logger.info("Received Enterprise brain reindex request pipeline=%s", pipeline_id)
    try:
        pipeline_manager = PipelineManager()
        success, message, details = await pipeline_manager.execute_brain_reindex()
        if not success:
            _handle_operation_failure(message, cron_job_identifier)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": message,
            "data": {"pipeline_id": pipeline_id, "job": details or {}},
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error rebuilding the Enterprise brain")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error rebuilding the Enterprise brain: {str(e)}",
        )


def _parse_visualize_refresh_body(body: Optional[dict]) -> dict:
    body = body or {}
    viz_id = str(body.get("viz_id") or body.get("vizId") or "").strip()
    if not viz_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="visualize_refresh requires a non-empty viz_id",
        )
    parameters = body.get("parameters")
    if parameters is None:
        parameters = body.get("visualize_parameters")
    schedule_id = body.get("schedule_id", body.get("scheduleId"))
    if schedule_id == "":
        schedule_id = None
    return {"viz_id": viz_id, "parameters": parameters, "schedule_id": schedule_id}


@router.post(
    "/{pipeline_id}/visualize-refresh",
    response_model=OperationResponse,
    summary="Refresh a visualization on its schedule",
)
async def execute_visualize_refresh(
    request: Request,
    pipeline_id: str = Path(..., description="Unused placeholder; Visualize is not pipeline-scoped"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/visualize/refresh`` as the chronos module.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    parsed = _parse_visualize_refresh_body(body)
    logger.info(
        "Received visualize refresh pipeline=%s viz_id=%s schedule_id=%s",
        pipeline_id, parsed["viz_id"], parsed["schedule_id"],
    )
    try:
        pipeline_manager = PipelineManager()
        result = await pipeline_manager.execute_visualize_refresh(
            parsed["viz_id"], parsed["parameters"], parsed["schedule_id"],
        )
        if not result.get("success"):
            message = result.get("message") or "Visualize refresh failed"
            _mark_job_failed(cron_job_identifier, message)
            # 4xx from Hub is terminal. 5xx was already retried inside the client.
            http_status = status.HTTP_400_BAD_REQUEST
            if result.get("retryable"):
                http_status = status.HTTP_502_BAD_GATEWAY
            elif result.get("disable_schedule"):
                http_status = status.HTTP_404_NOT_FOUND
            raise HTTPException(status_code=http_status, detail=message)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": result.get("message") or "Visualize refresh accepted",
            "data": {
                "pipeline_id": pipeline_id,
                "viz_id": parsed["viz_id"],
                "schedule_id": parsed["schedule_id"],
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing visualize refresh")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing visualize refresh: {str(e)}",
        )


async def _run_audit_action(action: str, request: Request, pipeline_id: str, body: Optional[dict]):
    """Shared body of the internal audit-start and audit-stop routes."""
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    entity_ids = [str(e) for e in ((body or {}).get("entity_ids") or [])]
    logger.info("Received transactions audit %s pipeline=%s entities=%s", action, pipeline_id, entity_ids)
    try:
        result = await PipelineManager().execute_audit_action(action, pipeline_id, entity_ids)
        if not result.get("success"):
            message = result.get("message") or f"Transactions audit {action} failed"
            _mark_job_failed(cron_job_identifier, message)
            http_status = status.HTTP_502_BAD_GATEWAY if result.get("retryable") else status.HTTP_400_BAD_REQUEST
            raise HTTPException(status_code=http_status, detail=message)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": result.get("message"),
            "data": {"pipeline_id": pipeline_id, "entities": entity_ids, "state": result.get("state")},
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing transactions audit %s", action)
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing transactions audit {action}: {str(e)}",
        )


@router.post(
    "/{pipeline_id}/audit-start",
    response_model=OperationResponse,
    summary="Start the transactions audit of a pipeline",
)
async def execute_audit_start(
    request: Request,
    pipeline_id: str = Path(..., description="The pipeline whose transactions audit is started"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/pipelines/{id}/transactions-audit/start`` as the chronos module.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).

    Optional ``entity_ids`` in the body; empty means the configured scope. The statements are
    confirmed (``confirmStatements: true``). 4xx answers 400, 5xx/network (already retried) 502.
    """
    return await _run_audit_action("start", request, pipeline_id, body)


@router.post(
    "/{pipeline_id}/audit-stop",
    response_model=OperationResponse,
    summary="Stop the transactions audit of a pipeline",
)
async def execute_audit_stop(
    request: Request,
    pipeline_id: str = Path(..., description="The pipeline whose transactions audit is stopped"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/pipelines/{id}/transactions-audit/stop`` as the chronos module.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).

    Optional ``entity_ids`` in the body; empty means every entity of the audit.
    """
    return await _run_audit_action("stop", request, pipeline_id, body)


def _fail_audit_route(cron_job_identifier, result, what: str):
    message = result.get("message") or f"{what} failed"
    _mark_job_failed(cron_job_identifier, message)
    http_status = status.HTTP_502_BAD_GATEWAY if result.get("retryable") else status.HTTP_400_BAD_REQUEST
    raise HTTPException(status_code=http_status, detail=message)


@router.post(
    "/{pipeline_id}/audit-group-start",
    response_model=OperationResponse,
    summary="Start the transactions audit of groups of a pipeline",
)
async def execute_audit_group_start(
    request: Request,
    pipeline_id: str = Path(..., description="The pipeline whose group audit is started"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/pipelines/{id}/transactions-audit/groups/{groupId}/start`` once per ``group_ids`` entry.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers. The statements are confirmed.
    """
    return await _run_audit_group_action("group-start", request, pipeline_id, body)


@router.post(
    "/{pipeline_id}/audit-group-stop",
    response_model=OperationResponse,
    summary="Stop the transactions audit of groups of a pipeline",
)
async def execute_audit_group_stop(
    request: Request,
    pipeline_id: str = Path(..., description="The pipeline whose group audit is stopped"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/pipelines/{id}/transactions-audit/groups/{groupId}/stop`` once per ``group_ids`` entry.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers.
    """
    return await _run_audit_group_action("group-stop", request, pipeline_id, body)


async def _run_audit_group_action(action: str, request: Request, pipeline_id: str, body: Optional[dict]):
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    group_ids = [str(g) for g in ((body or {}).get("group_ids") or [])]
    logger.info("Received transactions audit %s pipeline=%s groups=%s", action, pipeline_id, group_ids)
    try:
        result = await PipelineManager().execute_audit_group_action(action, pipeline_id, group_ids)
        if not result.get("success"):
            _fail_audit_route(cron_job_identifier, result, f"Transactions audit {action}")
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": result.get("message"),
            "data": {"pipeline_id": pipeline_id, "groups": group_ids, "state": result.get("state")},
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing transactions audit %s", action)
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing transactions audit {action}: {str(e)}",
        )


@router.post(
    "/{pipeline_id}/audit-purge",
    response_model=OperationResponse,
    summary="Purge old transactions audit ledger rows of a pipeline",
)
async def execute_audit_purge(
    request: Request,
    pipeline_id: str = Path(..., description="The pipeline whose ledger is purged"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/pipelines/{id}/transactions-audit/purge`` until it answers ``complete``.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers.

    Optional ``audit_older_than_days`` (empty: the configured retention) and ``entity_ids``.
    Core Hub ends a call at its row or time budget; this route calls again, at most
    ``PURGE_MAX_ROUNDS`` rounds and ``PURGE_DEADLINE_SECONDS`` seconds, and logs each round.
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    body = body or {}
    older_than_days = body.get("audit_older_than_days")
    entity_ids = [str(e) for e in (body.get("entity_ids") or [])]
    logger.info("Received transactions audit purge pipeline=%s days=%s entities=%s", pipeline_id, older_than_days, entity_ids)
    try:
        result = await PipelineManager().execute_audit_purge(pipeline_id, older_than_days, entity_ids)
        if not result.get("success"):
            _fail_audit_route(cron_job_identifier, result, "Transactions audit purge")
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": result.get("message"),
            "data": {
                "pipeline_id": pipeline_id,
                "entities": entity_ids,
                "rows_deleted": result.get("rows_deleted"),
                "rounds": result.get("rounds"),
                "complete": result.get("complete"),
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing transactions audit purge")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing transactions audit purge: {str(e)}",
        )


def _parse_corehub_backup_body(body: Optional[dict]) -> dict:
    from gluesync_scheduler.models.corehub_backup import FIRED_AT, JOB_ID, MANUAL

    body = body or {}
    job_id = body.get(JOB_ID, body.get("jobId"))
    if job_id == "":
        job_id = None
    if job_id is not None:
        try:
            job_id = int(job_id)
        except (TypeError, ValueError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="corehub_backup job_id must be an integer",
            )
    fired_at = body.get(FIRED_AT, body.get("firedAt")) or None
    manual = bool(body.get(MANUAL, False))
    return {JOB_ID: job_id, FIRED_AT: fired_at, MANUAL: manual}


@router.post(
    "/{pipeline_id}/corehub-backup",
    response_model=OperationResponse,
    summary="Ask Core Hub to back up to Gluesync Connect",
)
async def execute_corehub_backup(
    request: Request,
    pipeline_id: str = Path(..., description="Unused placeholder; backups are not pipeline-scoped"),
    body: dict = Body(default=None),
):
    """POST Core Hub ``/backup/scheduled-run`` as the chronos module.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).

    200 from Core Hub is success whether or not it started the backup; the
    reason (``started``, ``too_soon``, ...) is the message. 4xx answers 400
    and 5xx/network (already retried) answers 502, with the Core Hub status
    and a body excerpt as ``detail``. The schedule is never disabled here.
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    parsed = _parse_corehub_backup_body(body)
    logger.info(
        "Received Core Hub backup job_id=%s manual=%s fired_at=%s",
        parsed["job_id"], parsed["manual"], parsed["fired_at"],
    )
    try:
        pipeline_manager = PipelineManager()
        result = await pipeline_manager.execute_corehub_backup(
            parsed["job_id"], parsed["fired_at"], parsed["manual"],
        )
        if not result.get("success"):
            message = result.get("message") or "Core Hub backup failed"
            _mark_job_failed(cron_job_identifier, message)
            http_status = status.HTTP_400_BAD_REQUEST
            if result.get("retryable"):
                http_status = status.HTTP_502_BAD_GATEWAY
            raise HTTPException(status_code=http_status, detail=message)
        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": result.get("message") or "started",
            "data": {
                "job_id": parsed["job_id"],
                "manual": parsed["manual"],
                "started": result.get("started"),
                "reason": result.get("reason"),
                "next_allowed_at": result.get("next_allowed_at"),
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing Core Hub backup")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing Core Hub backup: {str(e)}",
        )


def _parse_entity_validation_body(body: Optional[dict]) -> dict:
    from gluesync_scheduler.models.entity_validation import VALIDATION_RECONCILE

    body = body or {}
    raw_ids = body.get("entity_ids")
    if isinstance(raw_ids, str):
        raw_ids = [raw_ids]
    entity_ids = [str(item).strip() for item in (raw_ids or []) if str(item).strip()]
    if not entity_ids:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="entity_validate requires at least one entity_id",
        )
    return {
        "entity_ids": entity_ids,
        "reconcile": bool(body.get(VALIDATION_RECONCILE, False)),
    }


@router.post(
    "/{pipeline_id}/validate",
    response_model=OperationResponse,
    summary="Validate entities with the CoreHub Validator (data comparison)",
)
async def execute_entity_validation(
    request: Request,
    pipeline_id: str = Path(..., description="Pipeline the entities belong to"),
    body: dict = Body(default=None),
):
    """Compare source and target rows of the given entities via CoreHub.

    Blocks until every comparison (and the optional reconciliation) has finished.
    Without ``validation_reconcile`` any difference is reported as a failure whose
    ``detail`` carries the breakdown, so the scheduled job records it as its error.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    parsed = _parse_entity_validation_body(body)
    logger.info(
        "Received entity validation request pipeline=%s entities=%s reconcile=%s",
        pipeline_id, parsed["entity_ids"], parsed["reconcile"],
    )
    try:
        pipeline_manager = PipelineManager()
        outcomes = []
        for entity_id in parsed["entity_ids"]:
            success, message, details = await pipeline_manager.execute_entity_validation(
                pipeline_id, entity_id, parsed["reconcile"],
            )
            outcomes.append({"entity_id": entity_id, "success": success, "message": message, **(details or {})})

        failures = [o for o in outcomes if not o["success"]]
        if failures:
            message = " | ".join(o["message"] for o in failures)
            _handle_operation_failure(message, cron_job_identifier)

        _mark_job_succeeded(cron_job_identifier)
        return {
            "success": True,
            "message": " | ".join(o["message"] for o in outcomes),
            "data": {
                "pipeline_id": pipeline_id,
                "reconcile": parsed["reconcile"],
                "entities": outcomes,
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Error executing entity validation")
        _mark_job_failed(cron_job_identifier, str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error executing entity validation: {str(e)}",
        )


#!/usr/bin/env python3
"""
 * This file is part of Gluesync Scheduler Module (aka Chronos).
 *
 * Gluesync Scheduler Module (aka Chronos) is dual-licensed under the following licenses:
 *
 * 1. GNU General Public License (GPL) Version 3
 *    You may use, modify, and distribute this software under the terms of the GPL v3.
 *    See the LICENSE-GPL file or <http://www.gnu.org/licenses/gpl-3.0.html> for details.
 *    This option is available at no cost, but any derivative works must also be licensed under GPL v3.
 *
 * 2. MOLO17 Commercial License
 *    Alternatively, you may use this software under the MOLO17 Commercial License,
 *    which includes a warranty and permits proprietary use. Contact MOLO17 at info@molo17.com
 *    for licensing terms and conditions.
 *
 * You must choose one of these licenses to use this software. Using this software implies
 * acceptance of one of these licenses. See the accompanying LICENSE files or contact
 * MOLO17 for more information.
 *
 * Copyright (C) 2025 MOLO17. All rights reserved.
"""

from typing import List, Optional
from fastapi import APIRouter, HTTPException, status, Query, Path, Request, Depends, Body
from pydantic import BaseModel
import ipaddress
import logging
from sqlalchemy.orm import Session

from gluesync_scheduler.core import run_context
from gluesync_scheduler.core.internal_auth import INTERNAL_TOKEN_HEADER, is_internal_token
from gluesync_scheduler.db.database import get_db
from gluesync_scheduler.core.play_pause import PipelineManager
from gluesync_scheduler.models.schemas import ErrorResponse, OperationResponse
from gluesync_scheduler.config.settings import settings

# Configure logging
logger = logging.getLogger(__name__)

_GROUP_PIPELINE_ID_DESCRIPTION = "The ID of the pipeline containing the groups"


_AUTH_ERROR_MARKERS = ("Authentication failed", "Invalid authorization token", "CoreHub rejected")


def _is_auth_error(message: Optional[str]) -> bool:
    """Detect whether a PipelineManager failure message stems from a CoreHub 401."""
    if not message:
        return False
    return any(marker in message for marker in _AUTH_ERROR_MARKERS)


def _mark_job_failed(cron_job_identifier: Optional[str], message: str) -> None:
    """Best-effort update of the cron job row to failed. Never raises."""
    if not cron_job_identifier:
        return
    try:
        from gluesync_scheduler.cli.job_runner import update_job_status
        update_job_status(cron_job_identifier, False, message)
        logger.info(f"Updated job status to failed for {cron_job_identifier}")
    except Exception:
        logger.exception("Error updating job status to failed")


def _handle_operation_failure(message: str, cron_job_identifier: Optional[str]) -> None:
    """Raise the correct HTTPException for a PipelineManager failure.

    Auth failures propagate as 401 with a clear message; anything else stays 500.
    Also flags the associated cron job row (when provided) as failed.
    """
    if _is_auth_error(message):
        _mark_job_failed(cron_job_identifier, message)
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=(
                "CoreHub rejected the token even after refresh; "
                "check chronos credentials and CoreHub session TTL"
            ),
        )

    _mark_job_failed(cron_job_identifier, message)
    raise HTTPException(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail=message,
    )


def _mark_job_succeeded(cron_job_identifier: Optional[str]) -> None:
    """Best-effort update of the cron job row to success. Never raises."""
    if not cron_job_identifier:
        return
    try:
        from gluesync_scheduler.cli.job_runner import update_job_status
        update_job_status(cron_job_identifier, True)
        logger.info("Updated job status for %s", cron_job_identifier)
    except Exception:
        logger.exception("Error updating job status")


def _parse_query_studio_body(body: Optional[dict]):
    """Validate the internal Query Studio execute body and return its fields."""
    from gluesync_scheduler.models.models import (
        QUERY_STUDIO_AGENT_ID,
        QUERY_STUDIO_READ_ONLY,
        QUERY_STUDIO_SAVED_ID,
        QUERY_STUDIO_SQL,
        coerce_query_read_only,
        stripped_or_none,
    )
    body = body or {}
    agent_id = body.get(QUERY_STUDIO_AGENT_ID)
    query_sql = body.get(QUERY_STUDIO_SQL)
    saved_query_id = body.get(QUERY_STUDIO_SAVED_ID)
    query_read_only = coerce_query_read_only(body.get(QUERY_STUDIO_READ_ONLY, True))
    if not stripped_or_none(agent_id) or not (
        stripped_or_none(query_sql) or stripped_or_none(saved_query_id)
    ):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="query_studio requires non-empty agent_id and query_sql or saved_query_id",
        )
    return agent_id, query_sql, saved_query_id, query_read_only


def is_private_network_host(client_host: Optional[str]) -> bool:
    """
    True when the caller is the local machine or sits on a private network
    (loopback, RFC1918, link-local, IPv6 unique-local and the other
    non-routable ranges of ipaddress' is_private), which covers the Docker and
    Podman bridge networks. IPv4-mapped IPv6 addresses are judged as IPv4.
    Anything that does not parse as an IP address is rejected.
    """
    if not client_host:
        return False
    if client_host == 'localhost':
        return True
    try:
        address = ipaddress.ip_address(client_host.split('%', 1)[0])
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return address.is_private


# Security dependency to ensure requests only come from localhost
async def verify_localhost(request: Request):
    """
    Dependency to verify that the request is coming from localhost.
    This ensures that the pipeline endpoints can only be called from the local machine,
    which is important for security as these endpoints are used by cron jobs.
    
    Args:
        request: The FastAPI request object
        
    Raises:
        HTTPException: If the request is not from localhost
    """
    client_host = request.client.host if request.client else None

    if not is_private_network_host(client_host):
        logger.warning(f"Unauthorized access attempt from {client_host}")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This endpoint can only be accessed from localhost"
        )
    # A private address is not enough (any container on the Docker network, any LAN host):
    # only Chronos itself knows the internal token (core/internal_auth.py).
    if not is_internal_token(request.headers.get(INTERNAL_TOKEN_HEADER)):
        logger.warning(f"Internal API call from {client_host} without a valid {INTERNAL_TOKEN_HEADER}")
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This endpoint is internal to Chronos"
        )
    # Only Chronos holds the internal token: the run it names becomes the initiator of the Core Hub
    # commands this request sends (GS-1495)
    run_context.set_current(run_context.context_from_headers(request.headers))

    # Extract cron_job_identifier from headers or query parameters if present
    cron_job_identifier = request.headers.get('X-Cron-Job-Identifier')
    if not cron_job_identifier:
        # Try to get from query parameters
        cron_job_identifier = request.query_params.get('cron_job_identifier')
    
    # Add to request state for use in endpoint handlers
    request.state.cron_job_identifier = cron_job_identifier

# Create router
router = APIRouter(
    prefix="/pipelines",
    tags=["pipelines"],
    dependencies=[Depends(verify_localhost)],
    responses={
        status.HTTP_403_FORBIDDEN: {
            "model": ErrorResponse,
            "description": "Forbidden: This endpoint can only be accessed from localhost"
        },
        status.HTTP_400_BAD_REQUEST: {
            "model": ErrorResponse,
            "description": "Invalid request data"
        },
        status.HTTP_500_INTERNAL_SERVER_ERROR: {
            "model": ErrorResponse,
            "description": "Server error"
        }
    }
)

@router.post("/{pipeline_id}/play", response_model=OperationResponse, summary="Start a pipeline or entities")
async def play_pipeline(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to start"),
    entity_ids: Optional[List[str]] = Query(None, description="Optional list of entity IDs to start. If not provided, all entities in the pipeline will be started."),
    with_snapshot: bool = Query(False, description="Whether to start with snapshot"),
    body: dict = Body(default=None)
):
    """
    Start a pipeline or specific entities within a pipeline.
    
    **INTERNAL USE ONLY**: This endpoint is exclusively for internal system use by the scheduler module's cron jobs.
    It is not intended for external API consumption and is restricted to localhost access only.
    
    ## Parameters
    - **pipeline_id**: The ID of the pipeline to start
    - **entity_ids**: Optional list of entity IDs to start. If not provided, all entities in the pipeline will be started.
    - **with_snapshot**: Whether to start with snapshot
    
    ## Returns
    A JSON object containing:
    - **success**: Whether the operation was successful
    - **message**: A message describing the result
    - **details**: Additional details about the operation (if any)
    
    ## Example Response
    ```json
    {
      "success": true,
      "message": "Pipeline started successfully",
      "details": {
        "pipeline_id": "pipeline-123",
        "entities_started": ["entity-456", "entity-789"]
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
    
    # Extract with_snapshot from body if provided
    if body and 'with_snapshot' in body:
        with_snapshot = body['with_snapshot']
    
    logger.info(f"Received play request for pipeline {pipeline_id}")
    if entity_ids:
        logger.info(f"Entity IDs: {entity_ids}")
    logger.info(f"With snapshot: {with_snapshot}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")
    
    try:
        # Initialize pipeline manager
        pipeline_manager = PipelineManager()
        
        # Start pipeline or entities
        if entity_ids:
            # Start specific entities
            result = await pipeline_manager.play_entities(pipeline_id, entity_ids, with_snapshot)
            message = f"Entities started successfully in pipeline {pipeline_id}" if result else f"Failed to start entities in pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "entities_started": entity_ids,
                "with_snapshot": with_snapshot
            }
        else:
            # Start entire pipeline
            result = await pipeline_manager.play_pipeline(pipeline_id, with_snapshot)
            message = f"Pipeline {pipeline_id} started successfully" if result else f"Failed to start pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "with_snapshot": with_snapshot
            }
        
        # Check if the operation was successful
        if not result:
            _handle_operation_failure(message, cron_job_identifier)

        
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
        logger.error(f"Error starting pipeline: {str(e)}")
        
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
            detail=f"Error starting pipeline: {str(e)}"
        )

@router.post("/{pipeline_id}/redo", response_model=OperationResponse, summary="Trigger redo (snapshot + CDC restart) for a pipeline or specific entities")
async def redo_pipeline(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to redo"),
    entity_ids: Optional[List[str]] = Query(None, description="Optional list of entity IDs to redo. If not provided, all entities in the pipeline will be included."),
    with_snapshot: bool = Query(False, description="Whether to run snapshot before restarting CDC"),
    snapshot_write_method: str = Query("UPSERT", description="Write method for snapshot: UPSERT or INSERT."),
    body: dict = Body(default=None)
):
    """Trigger CoreHub redo command, optionally scoped to specific entities."""
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)

    if body and 'entity_ids' in body and body['entity_ids']:
        entity_ids = body['entity_ids']
    if body and 'with_snapshot' in body:
        with_snapshot = body['with_snapshot']
    if body and 'snapshot_write_method' in body:
        snapshot_write_method = body['snapshot_write_method']

    # Force snapshot stage for every redo invocation, regardless of caller payload
    if not with_snapshot:
        logger.info("Overriding with_snapshot to True for redo operation")
        with_snapshot = True

    logger.info(f"Received redo request for pipeline {pipeline_id}")
    if entity_ids:
        logger.info(f"Entity IDs: {entity_ids}")
    logger.info(f"With snapshot: {with_snapshot} | snapshot_write_method={snapshot_write_method}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")

    try:
        pipeline_manager = PipelineManager()

        if entity_ids:
            result = await pipeline_manager.redo_entities(pipeline_id, entity_ids, with_snapshot, snapshot_write_method)
            message = f"Redo triggered successfully for entities in pipeline {pipeline_id}" if result else f"Failed to redo entities in pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "entities": entity_ids,
                "with_snapshot": with_snapshot,
                "snapshot_write_method": snapshot_write_method
            }
        else:
            result = await pipeline_manager.redo_pipeline(pipeline_id, with_snapshot, snapshot_write_method)
            message = f"Redo triggered successfully for pipeline {pipeline_id}" if result else f"Failed to redo pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "with_snapshot": with_snapshot,
                "snapshot_write_method": snapshot_write_method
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
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=message)

        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            try:
                update_job_status(cron_job_identifier, True)
                logger.info(f"Updated job status for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status: {str(update_error)}")

        return {
            "success": True,
            "message": message,
            "data": details
        }
    except Exception as e:
        logger.error(f"Error triggering redo: {str(e)}")
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error triggering redo: {str(e)}")


@router.post(
    "/{pipeline_id}/redo-group",
    response_model=OperationResponse,
    summary="Trigger redo (CDC restart, after a snapshot when with_snapshot is true) for specific groups"
)
async def redo_groups(
    request: Request,
    pipeline_id: str = Path(..., description=_GROUP_PIPELINE_ID_DESCRIPTION),
    group_ids: Optional[List[str]] = Query(None, description="List of group IDs to redo"),
    with_snapshot: bool = Query(False, description="Whether to perform a snapshot before restarting CDC"),
    snapshot_write_method: str = Query("UPSERT", description="Write method for snapshot: UPSERT or INSERT."),
    body: dict = Body(default=None)
):
    """Trigger redo for specific groups within a pipeline. The snapshot runs only when with_snapshot is
    set, as in scheduled group_redo jobs (/redo always runs it)."""
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)

    if body and 'group_ids' in body and body['group_ids']:
        group_ids = body['group_ids']
    if body and 'with_snapshot' in body:
        with_snapshot = body['with_snapshot']
    if body and 'snapshot_write_method' in body:
        snapshot_write_method = body['snapshot_write_method']

    if not group_ids:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="group_ids must be provided for group redo operations"
        )

    if not with_snapshot:
        logger.warning(
            "group_redo of groups %s in pipeline %s runs without a snapshot (with_snapshot is off): "
            "changes made while the groups are stopped are not copied", group_ids, pipeline_id,
        )

    logger.info(f"Received group redo request for pipeline {pipeline_id} | groups={group_ids}")
    logger.info(f"With snapshot: {with_snapshot} | snapshot_write_method={snapshot_write_method}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")

    try:
        pipeline_manager = PipelineManager()

        if len(group_ids) == 1:
            result = await pipeline_manager.redo_group(pipeline_id, group_ids[0], with_snapshot, snapshot_write_method)
        else:
            result = await pipeline_manager.redo_groups(pipeline_id, group_ids, with_snapshot, snapshot_write_method)

        message = (
            f"Redo triggered successfully for groups in pipeline {pipeline_id}"
            if result else f"Failed to redo groups in pipeline {pipeline_id}"
        )
        details = {
            "pipeline_id": pipeline_id,
            "groups": group_ids,
            "with_snapshot": with_snapshot,
            "snapshot_write_method": snapshot_write_method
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
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=message)

        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            try:
                update_job_status(cron_job_identifier, True)
                logger.info(f"Updated job status for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status: {str(update_error)}")

        return {
            "success": True,
            "message": message,
            "data": details
        }
    except Exception as e:
        logger.error(f"Error triggering group redo: {str(e)}")
        if cron_job_identifier:
            from gluesync_scheduler.db.database import SessionLocal
            from gluesync_scheduler.cli.job_runner import update_job_status
            try:
                update_job_status(cron_job_identifier, False, str(e))
                logger.info(f"Updated job status to failed for {cron_job_identifier}")
            except Exception as update_error:
                logger.error(f"Error updating job status to failed: {str(update_error)}")
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"Error triggering group redo: {str(e)}")

def _record_cron_job_status(cron_job_identifier: Optional[str], ok: bool, message: Optional[str] = None) -> None:
    if not cron_job_identifier:
        return
    from gluesync_scheduler.cli.job_runner import update_job_status
    try:
        update_job_status(cron_job_identifier, ok, message)
    except Exception:
        logger.exception(f"Error updating job status for {cron_job_identifier}")


async def _group_start_stop(request: Request, pipeline_id: str, body: Optional[dict], start: bool) -> dict:
    body = body or {}
    group_ids = body.get("group_ids") or []
    if not group_ids:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="group_ids must be provided for group operations")
    cron_job_identifier = getattr(request.state, 'cron_job_identifier', None)
    verb = "start" if start else "stop"
    manager = PipelineManager()
    if start:
        ok = await manager.start_groups(
            pipeline_id, group_ids, bool(body.get("with_snapshot", False)), body.get("snapshot_write_method") or "UPSERT",
        )
    else:
        ok = await manager.stop_groups(pipeline_id, group_ids)
    if ok:
        message = f"Groups {group_ids} {'started' if start else 'stopped'} in pipeline {pipeline_id}"
    else:
        message = f"Failed to {verb} groups {group_ids} in pipeline {pipeline_id}"
    _record_cron_job_status(cron_job_identifier, ok, None if ok else message)
    if not ok:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=message)
    return {"success": True, "message": message, "data": {"pipeline_id": pipeline_id, "groups": group_ids}}


@router.post("/{pipeline_id}/start-group", response_model=OperationResponse, summary="Start the entities of specific groups")
async def start_groups(
    request: Request,
    pipeline_id: str = Path(..., description=_GROUP_PIPELINE_ID_DESCRIPTION),
    body: dict = Body(default=None),
):
    """Start groups with Core Hub's start-group command, one call per group (chained events,
    trigger flows and the command line runner; scheduled group jobs call Core Hub directly).
    Body: group_ids, with_snapshot, snapshot_write_method. **INTERNAL USE ONLY**."""
    return await _group_start_stop(request, pipeline_id, body, start=True)


@router.post("/{pipeline_id}/stop-group", response_model=OperationResponse, summary="Stop the entities of specific groups")
async def stop_groups(
    request: Request,
    pipeline_id: str = Path(..., description=_GROUP_PIPELINE_ID_DESCRIPTION),
    body: dict = Body(default=None),
):
    """Stop groups with Core Hub's stop-group command, one call per group. Body: group_ids.
    **INTERNAL USE ONLY**."""
    return await _group_start_stop(request, pipeline_id, body, start=False)


@router.post("/{pipeline_id}/pause", response_model=OperationResponse, summary="Stop a pipeline or entities")
async def pause_pipeline(
    request: Request,
    pipeline_id: str = Path(..., description="The ID of the pipeline to stop"),
    entity_ids: Optional[List[str]] = Query(None, description="Optional list of entity IDs to stop. If not provided, all entities in the pipeline will be stopped."),
    body: dict = Body(default=None)
):
    """
    Stop a pipeline or specific entities within a pipeline.
    
    **INTERNAL USE ONLY**: This endpoint is exclusively for internal system use by the scheduler module's cron jobs.
    It is not intended for external API consumption and is restricted to localhost access only.
    
    ## Parameters
    - **pipeline_id**: The ID of the pipeline to stop
    - **entity_ids**: Optional list of entity IDs to stop. If not provided, all entities in the pipeline will be stopped.
    
    ## Returns
    A JSON object containing:
    - **success**: Whether the operation was successful
    - **message**: A message describing the result
    - **details**: Additional details about the operation (if any)
    
    ## Example Response
    ```json
    {
      "success": true,
      "message": "Pipeline stopped successfully",
      "details": {
        "pipeline_id": "pipeline-123",
        "entities_stopped": ["entity-456", "entity-789"]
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
    
    logger.info(f"Received pause request for pipeline {pipeline_id}")
    if entity_ids:
        logger.info(f"Entity IDs: {entity_ids}")
    if cron_job_identifier:
        logger.info(f"Cron job identifier: {cron_job_identifier}")
    
    try:
        # Initialize pipeline manager
        pipeline_manager = PipelineManager()
        
        # Stop pipeline or entities
        if entity_ids:
            # Stop specific entities
            result = await pipeline_manager.pause_entities(pipeline_id, entity_ids)
            message = f"Entities stopped successfully in pipeline {pipeline_id}" if result else f"Failed to stop entities in pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id,
                "entities_stopped": entity_ids
            }
        else:
            # Stop entire pipeline
            result = await pipeline_manager.pause_pipeline(pipeline_id)
            message = f"Pipeline {pipeline_id} stopped successfully" if result else f"Failed to stop pipeline {pipeline_id}"
            details = {
                "pipeline_id": pipeline_id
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
    """Snapshot groups with Core Hub's one-time-snapshot-group command, one call per group (chained
    events, trigger flows and the command line runner; scheduled group jobs call Core Hub directly)."""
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
    from gluesync_scheduler.models.entity_validation import (
        VALIDATION_MODE,
        VALIDATION_RECONCILE,
        coerce_validation_mode,
    )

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
    try:
        mode = coerce_validation_mode(body.get(VALIDATION_MODE))
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e
    return {
        "entity_ids": entity_ids,
        "reconcile": bool(body.get(VALIDATION_RECONCILE, False)),
        "mode": mode,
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
    ``validation_mode`` (``full``, ``count_only``, ``saved_settings``) picks what is compared;
    a count-only run fails when the row counts differ.

    **INTERNAL USE ONLY**: localhost / scheduler-internal callers (cron, chains, trigger flows).
    """
    cron_job_identifier = getattr(request.state, "cron_job_identifier", None)
    parsed = _parse_entity_validation_body(body)
    logger.info(
        "Received entity validation request pipeline=%s entities=%s reconcile=%s mode=%s",
        pipeline_id, parsed["entity_ids"], parsed["reconcile"], parsed["mode"],
    )
    try:
        pipeline_manager = PipelineManager()
        outcomes = []
        for entity_id in parsed["entity_ids"]:
            success, message, details = await pipeline_manager.execute_entity_validation(
                pipeline_id, entity_id, parsed["reconcile"], parsed["mode"],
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
                "mode": parsed["mode"],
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


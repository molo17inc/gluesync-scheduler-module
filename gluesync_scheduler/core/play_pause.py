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

import os
import json
import re
import sys
import threading
import time
import argparse
import logging
import logging.handlers
import asyncio
from typing import Dict, List, Optional, Any, Set, Tuple, Union
from datetime import datetime, timezone

import requests
from urllib.parse import quote_plus, urlparse, urljoin
import uuid

from gluesync_scheduler.core import metrics as chronos_metrics
from gluesync_scheduler.core import run_context
from gluesync_scheduler.core.gluesync_sdk_client import gluesync_sdk_client
from gluesync_scheduler.models.entity_validation import VALIDATION_MODE_FULL
from gluesync_scheduler.services.group_service import group_service


_SUCCESS_JSON_FIELDS = ("id", "name", "message")



def _hub_result_ok(result) -> bool:
    """True when a raw ``fetch_core_hub`` result is a dict that is not an error."""
    return isinstance(result, dict) and result.get("status") != "error"


def _copy_success_payload_fields(safe, json_data):
    """Copy known scalar fields and list payloads onto the sanitized success dict."""
    for key in _SUCCESS_JSON_FIELDS:
        if key in json_data:
            safe[key] = json_data[key]
    if "status" in json_data:
        safe["operation_status"] = json_data["status"]
    for key in ("entities", "statuses", "data", "items"):
        if isinstance(json_data.get(key), list):
            safe[key] = json_data[key]


def _raw_success_payload(response):
    """Return the Hub JSON body as-is (lists/dicts/empty)."""
    if not response.text:
        return None
    try:
        return response.json()
    except json.JSONDecodeError:
        logger.warning("Raw Hub response is not valid JSON: %s...", response.text[:100])
        return response.text


def _build_success_response(response):
    """Build the safe success dict returned to callers of ``fetch_core_hub``.

    Kept as a module-level helper so both the initial and retry code paths
    can share it without inflating the caller's cognitive complexity.
    """
    if not response.text:
        return {"status": "success", "status_code": response.status_code}

    try:
        json_data = response.json()
    except json.JSONDecodeError:
        logger.warning(f"Response is not valid JSON: {response.text[:100]}...")
        return {
            "status": "success",
            "text": response.text[:100],
            "status_code": response.status_code,
        }
    except RecursionError:
        logger.exception("Recursion error while processing response")
        return {
            "status": "success",
            "error": "Response too complex to process",
            "status_code": response.status_code,
        }

    safe = {"status": "success", "status_code": response.status_code}
    if isinstance(json_data, list):
        # Preserve list payloads (entities-status, config/entities). Command
        # callers still get status/status_code; GET unwrap code reads entities.
        safe["entities"] = json_data
        return safe
    if isinstance(json_data, dict):
        _copy_success_payload_fields(safe, json_data)
    return safe


# Default client timeout towards Core Hub when a caller gives none (pipeline commands). Requests
# used to wait forever while the scheduled job gave up on its own internal call after 120 s, so a
# command Core Hub answered later was applied although the job was reported failed (sandbox
# finding slow-corehub-false-failure). The internal call now waits longer than this (job_service).
def corehub_timeout_seconds() -> float:
    try:
        return max(1.0, float(os.getenv("CHRONOS_COREHUB_TIMEOUT", "300")))
    except ValueError:
        return 300.0


# 502/503 mean Core Hub did not process the request: plain commands are sent again, so one
# transient 5xx does not lose a scheduled run (sandbox finding no-retry-on-corehub-5xx). Callers
# with raw=True (backup, audit, Visualize, ...) keep their own retry policies.
_UNAVAILABLE_STATUSES = (502, 503)


def corehub_retry_delays() -> List[float]:
    try:
        retries = max(0, int(os.getenv("CHRONOS_COREHUB_RETRIES", "2")))
    except ValueError:
        retries = 2
    return [float(2 ** i) for i in range(retries)]  # 1 s, 2 s, ...


# The last error Core Hub answered for each pipeline (time.time(), "Core Hub answered <status>: <reason>").
# JobService.run_job adds it to the job error, so the user sees why Core Hub refused a command
# (406 "pipeline in maintenance", ...) instead of only a generic "Failed to ...".
_recent_hub_errors: Dict[str, tuple] = {}
_recent_hub_errors_lock = threading.Lock()


def _in_executor(loop, func, *args):
    """loop.run_in_executor that keeps the caller's context: the run initiator of GS-1495 rides on it."""
    return loop.run_in_executor(None, run_context.bound(func, *args))


_PIPELINE_IN_PATH = re.compile(r"/pipelines/([^/?]+)/")


def _remember_hub_error(url: str, status_code: int, reason: str) -> None:
    match = _PIPELINE_IN_PATH.search(urlparse(url).path or "")
    if not match:
        return
    text = f"Core Hub answered {status_code}: {str(reason).strip()[:300]}"
    with _recent_hub_errors_lock:
        _recent_hub_errors[match.group(1)] = (time.time(), text, status_code)


def recent_core_hub_error(pipeline_id: Optional[str], since: float) -> Optional[str]:
    """The last Core Hub error for ``pipeline_id`` recorded at or after ``since`` (time.time())."""
    if not pipeline_id:
        return None
    with _recent_hub_errors_lock:
        entry = _recent_hub_errors.get(str(pipeline_id))
    if entry and entry[0] >= since:
        return entry[1]
    return None


def recent_core_hub_failure(pipeline_id: Optional[str], since: float) -> Tuple[Optional[str], Optional[int]]:
    """The last Core Hub error for pipeline_id at or after since, as (reason, HTTP status); (None, None) if none."""
    if not pipeline_id:
        return None, None
    with _recent_hub_errors_lock:
        entry = _recent_hub_errors.get(str(pipeline_id))
    if entry and entry[0] >= since:
        return entry[1], entry[2]
    return None, None


def _run_event_answer(outcome: str, status_code=None, message: str = "", **extra) -> Dict[str, Any]:
    return {"outcome": outcome, "status_code": status_code, "message": message, **extra}


_OUTCOME_EXCEPTION = "exception"


def _is_run_event_reply(response) -> bool:
    """A JSON answer with accepted, duplicate or suppressed: a Core Hub that knows run events (not a UI catch-all)."""
    headers = getattr(response, "headers", None) or {}
    if "json" not in str(headers.get("Content-Type") or headers.get("content-type") or "").lower():
        return False
    try:
        data = response.json()
    except Exception:
        logger.debug("The answer to a run event is not readable JSON", exc_info=True)
        return False
    return isinstance(data, dict) and any(key in data for key in ("accepted", "duplicate", "suppressed"))


def _extract_error_message(response, default):
    """Best-effort extraction of ``message`` from a JSON error response."""
    try:
        data = response.json()
    except Exception:
        return default
    if isinstance(data, dict) and "message" in data:
        return data["message"]
    return default

# Configure logging
# Ensure timestamps are always included in logs, even when run as a standalone script
log_level = getattr(logging, os.getenv('LOG_LEVEL', 'INFO'), logging.INFO)
log_dir = os.getenv('LOG_DIR', './logs')
logging.basicConfig(
    level=log_level,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.handlers.RotatingFileHandler(
            filename=os.path.join(log_dir, "play_pause.log"),
            maxBytes=100 * 1024 * 1024,  # 100MB per file
            backupCount=9  # 9 backup files + current = 10 files total (1GB max)
        )
    ],
    force=True  # Apply even if the root logger is already configured
)
logger = logging.getLogger(__name__)


def _first_nonempty_field(data, keys):
    """Return the first non-empty string field from data, or None."""
    for key in keys:
        val = data.get(key)
        if val and str(val).strip():
            return str(val)
    return None


def _extract_saved_query_fields(payload):
    """Return (sql, agent_id) from a CoreHub saved-query payload, or (None, None)."""
    if not isinstance(payload, dict) or payload.get("status") == "error":
        return None, None
    data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
    if not isinstance(data, dict):
        return None, None
    sql = _first_nonempty_field(data, ("sql", "querySql", "query_sql", "query"))
    if not sql:
        return None, None
    agent = _first_nonempty_field(data, ("agentId", "agent_id", "agent"))
    return sql, agent


def _query_studio_execute_succeeded(response, pipeline_id, agent_id) -> bool:
    """Log Hub execute outcome and return True only for a successful query."""
    if not response:
        logger.error(
            "Query Studio execute returned no response for pipeline %s agent %s",
            pipeline_id, agent_id,
        )
        return False
    if isinstance(response, dict) and response.get("status") == "error":
        logger.error(
            "Query Studio execute failed for pipeline %s agent %s: %s",
            pipeline_id, agent_id, response.get("message"),
        )
        return False
    op_status = response.get("operation_status") if isinstance(response, dict) else None
    if isinstance(op_status, str) and op_status.lower() in ("error", "failed", "fail"):
        logger.error(
            "Query Studio reported failed query for pipeline %s agent %s: %s",
            pipeline_id, agent_id, op_status,
        )
        return False
    logger.info(
        "Query Studio execute succeeded for pipeline %s agent %s",
        pipeline_id, agent_id,
    )
    return True



class CoreHubRejected(Exception):
    """Core Hub refused a request with a 4xx: asking again gives the same answer."""

    def __init__(self, status_code: int, body: Any):
        try:
            message = json.loads(body)["message"]
        except (TypeError, ValueError, KeyError):
            message = body
        super().__init__(f"Core Hub answered {status_code}: {str(message)[:200]}")
        self.status_code = status_code


_ENTITY_READ_TIMEOUT_SECONDS = 30
# Entities asked for in one request: their IDs go in the URL.
_SNAPSHOT_STATUS_BATCH_SIZE = 100


def _raise_when_rejected(response: Dict[str, Any]) -> None:
    code = response.get('status_code')
    if isinstance(code, int) and 400 <= code < 500 and code not in _TRANSIENT_4XX:
        raise CoreHubRejected(code, response.get('message'))


# 4xx answers that may change when asked again. A 401 left after the token refresh is one: the SDK gets a new token
# when it connects again.
_TRANSIENT_4XX = (401, 408, 425, 429)


class CoreHubClient:
    """Client for interacting with the Gluesync Core Hub API"""
    
    # Singleton instance
    _instance = None
    
    # Shared discovered URL to persist across method calls
    _discovered_url = None
    
    def __new__(cls):
        """Implement singleton pattern"""
        if cls._instance is None:
            logger.info("Creating new CoreHubClient singleton instance")
            cls._instance = super(CoreHubClient, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance
    
    def __init__(self, provided_url=None):
        """Initialize the Core Hub client with configuration from settings
        
        Args:
            provided_url: Optional explicitly provided URL that takes highest priority
        """
        # Skip initialization if already done (singleton pattern)
        if getattr(self, '_initialized', False):
            # If a URL is provided to an already initialized instance, update it
            if provided_url is not None:
                self.base_url = provided_url
                CoreHubClient._discovered_url = provided_url
                logger.debug(f"Updating singleton base URL to: {provided_url}")
            return
        
        logger.info("Initializing CoreHubClient")
        
        # Initialize core properties
        self.base_url = provided_url  # Use provided URL if available
        self.token = None
        self.entity_start_timeout = int(os.getenv('ENTITY_START_TIMEOUT', '2'))
        
        # If no URL was explicitly provided, try discovery options
        if self.base_url is None:
            self._initialize_corehub_url()
        else:
            # Store explicitly provided URL in class variable
            CoreHubClient._discovered_url = self.base_url
            logger.info(f"Using provided CoreHub URL: {self.base_url}")
        
        # Get the token once we have a valid base URL
        if self.base_url:
            self._initialize_token()
        
        # Mark as initialized to avoid duplicate initialization
        self._initialized = True
        
    def _initialize_corehub_url(self):
        """Initialize the CoreHub URL for API requests
        
        The URL is determined using the following priority order:
        1. settings.GLUESYNC_HOST
        2. Previously discovered URL
        3. URL from SDK client 
        4. Default URL (localhost:1717)
        """
        # Priority 1: Use the URL from settings
        gluesync_host = os.getenv('GLUESYNC_HOST', '')
        if gluesync_host:
            self.base_url = gluesync_host
            # Ensure the URL has the correct protocol based on SSL settings
            ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
            if not self.base_url.startswith(('http://', 'https://')):
                protocol = 'https' if ssl_enabled else 'http'
                self.base_url = f"{protocol}://{self.base_url}"
            # Store in class variable for future use
            CoreHubClient._discovered_url = self.base_url
            logger.info(f"Using CoreHub URL from settings: {self.base_url}")
            return
        
        # Priority 2: Use the previously discovered URL
        if CoreHubClient._discovered_url is not None:
            self.base_url = CoreHubClient._discovered_url
            logger.debug(f"Using previously discovered CoreHub URL: {self.base_url}")
            return
            
        # Priority 3: Try to get URL from SDK client
        try:
            if gluesync_sdk_client and gluesync_sdk_client.is_initialized and gluesync_sdk_client.corehub_url:
                self.base_url = gluesync_sdk_client.corehub_url
                # Ensure the URL has the correct protocol based on SSL settings
                ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
                if not self.base_url.startswith(('http://', 'https://')):
                    protocol = 'https' if ssl_enabled else 'http'
                    self.base_url = f"{protocol}://{self.base_url}"
                CoreHubClient._discovered_url = self.base_url
                logger.info(f"Using CoreHub URL from SDK client: {self.base_url}")
                return
        except Exception as e:
            logger.debug(f"Could not get URL from SDK client: {e}")
        
        # Priority 4: Use default URL for localhost
        # This is a fallback to ensure requests can still work within the same container
        ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
        protocol = "https" if ssl_enabled else "http"
        default_url = f"{protocol}://localhost:1717"
        self.base_url = default_url
        CoreHubClient._discovered_url = self.base_url
        logger.info(f"Using default CoreHub URL: {self.base_url}")
        
        # Log SSL settings for debugging
        logger.info(f"SSL is {'enabled' if ssl_enabled else 'disabled'}")
        logger.info(f"SSL_SKIP_VERIFY: {os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')}")
    
    def _initialize_token(self):
        """Initialize the token for API authentication"""
        try:
            from gluesync_scheduler.core.gluesync_sdk_client import gluesync_sdk_client
            if hasattr(gluesync_sdk_client, 'token') and gluesync_sdk_client.token:
                self.token = gluesync_sdk_client.token
                logger.info("Using authentication token from SDK client")
                return True
        except Exception as e:
            logger.warning(f"Could not get token from SDK client: {str(e)}")
        
        logger.warning("No authentication token available - API calls may fail")
        return False
        
    async def _initialize_sdk(self):
        """Initialize the SDK client if not already initialized"""
        try:
            logger.info("Initializing Gluesync SDK client...")
            await gluesync_sdk_client.initialize()
            logger.info("Gluesync SDK client initialized successfully")
        except Exception as e:
            logger.error(f"Failed to initialize Gluesync SDK client: {e}")
            logger.warning("Will attempt to continue without SDK initialization")
    
    # These methods are replaced by _initialize_corehub_url
        
    # This method is replaced by _initialize_token
            
    def _get_current_corehub_url(self):
        """Get the current CoreHub URL dynamically from the SDK or fallback to stored URL"""
        try:
            if gluesync_sdk_client and gluesync_sdk_client.is_initialized and gluesync_sdk_client.corehub_url:
                return gluesync_sdk_client.corehub_url
        except Exception as e:
            logger.debug(f"Could not get URL from SDK client: {e}")
        
        # Fallback to stored URL if SDK client is not available
        return self.base_url
    
    def _get_current_token(self):
        """Get the current authentication token dynamically from the SDK or fallback to stored token"""
        try:
            if gluesync_sdk_client:
                logger.info(f"SDK client available: {gluesync_sdk_client is not None}")
                logger.info(f"SDK client initialized: {gluesync_sdk_client.is_initialized if gluesync_sdk_client else 'N/A'}")
                
                if gluesync_sdk_client.is_initialized:
                    has_token_attr = hasattr(gluesync_sdk_client, 'token')
                    logger.info(f"SDK client has token attribute: {has_token_attr}")
                    
                    if has_token_attr:
                        current_token = gluesync_sdk_client.token
                        logger.info(f"SDK token available: {current_token is not None}")
                        if current_token:
                            logger.info("Successfully retrieved token from SDK")
                            return current_token, True  # Return tuple: (token, from_sdk)
                        else:
                            logger.warning("SDK client token is None")
                    else:
                        logger.warning("SDK client does not have token attribute")
                else:
                    logger.warning("SDK client is not initialized")
            else:
                logger.warning("SDK client is not available")
        except Exception as e:
            logger.error(f"Error getting token from SDK client: {e}")
        
        # No fallback - if SDK is not properly connected, we should not use any token
        logger.error("SDK client not available or not initialized - no valid token available")
        logger.error("API requests will fail until SDK reconnects successfully")
        logger.error("Token retrieval result: FAILED (no token available)")
        return None, False  # Return tuple: (token, from_sdk)
    
    def fetch_core_hub(self, path: str, method: str = 'GET', body: Optional[Dict] = None, params: Optional[Dict] = None, timeout=None, raw: bool = False, headers: Optional[Dict[str, str]] = None,
                       retry_unavailable: Optional[bool] = None):
        """
        Make an HTTP request to the CoreHub API.

        Args:
            path: API endpoint path (e.g., '/pipelines')
            method: HTTP method (GET, POST, PUT, DELETE)
            body: Request body as dictionary
            params: URL parameters as dictionary
            timeout: Optional request timeout in seconds
            raw: When True, return the Hub JSON payload as-is on HTTP 2xx
            headers: Optional extra request headers (kept on the 401 retry)
            retry_unavailable: Send again after a 502/503 (CHRONOS_COREHUB_RETRIES); defaults to
                ``not raw``. Pass False when the caller has its own retry policy.

        Returns:
            Response data as dictionary or None if request failed
        """
        prepared = self._prepare_request(path, method, body, params)
        if prepared is None:
            return None
        url, request_headers, verify = prepared
        # The initiator of the Chronos run in progress (GS-1495); older Core Hubs ignore the headers
        extra_headers = {**run_context.initiator_headers(), **(headers or {})}
        if extra_headers:
            request_headers = {**extra_headers, **request_headers}
        ctx = {
            "method": method,
            "url": url,
            "headers": request_headers,
            "body": body,
            "params": params,
            "verify": verify,
            "timeout": timeout,
            "raw": raw,
        }

        if timeout is None:
            timeout = corehub_timeout_seconds()
            ctx["timeout"] = timeout
        if retry_unavailable is None:
            retry_unavailable = not raw
        delays = corehub_retry_delays() if retry_unavailable else []
        try:
            response = self._do_request(method, url, request_headers, body, params, verify, timeout=timeout)
            for delay in delays:
                if response is None or response.status_code not in _UNAVAILABLE_STATUSES:
                    break
                logger.warning(f"Core Hub answered {response.status_code} to {method} {path}; retrying in {delay:.0f} s")
                chronos_metrics.record_corehub_retry("unavailable")
                time.sleep(delay)
                response = self._do_request(method, url, request_headers, body, params, verify, timeout=timeout)
            if response is None:
                return None
            return self._interpret_response(response, ctx)
        except requests.exceptions.Timeout:
            message = (
                f"Core Hub did not answer {method} {path} within {timeout:.0f} s "
                "(timed out); the command may still be applied by Core Hub"
            )
            logger.error(message)
            _remember_hub_error(url, 504, message)
            return {"status": "error", "status_code": 504, "error": "timeout", "message": message}
        except Exception as e:
            logger.exception("Request failed with exception")
            return {
                "status": "error",
                "status_code": 500,
                "error": "exception",
                "message": str(e),
            }

    @staticmethod
    def _peek_token():
        """The SDK token as it is now: no log line above debug, no reinitialisation, no event loop."""
        try:
            if gluesync_sdk_client and gluesync_sdk_client.is_initialized:
                return getattr(gluesync_sdk_client, "token", None) or None
        except Exception:
            logger.debug("Could not read the SDK token for a run event", exc_info=True)
            return None
        return None

    def post_run_event(self, path: str, body: Dict, timeout: float) -> Dict[str, Any]:
        """POST one run event (GS-1495) without the command machinery: no retry, no error log, no SDK reinit.

        Returns {"outcome": "no_url" | "no_token" | "answered" | "timeout" | "exception", "status_code",
        "message"}; the run event reporter decides what each answer means and how loud to be about it.
        A 401 is sent once more when the SDK token changed meanwhile.
        """
        base_url = self._get_current_corehub_url()
        if not base_url:
            return _run_event_answer("no_url", message="Core Hub URL unknown")
        token = self._peek_token()
        if not token:
            return _run_event_answer("no_token", message="no module token available yet")
        url = f"{base_url}{path}"
        verify = self._resolve_verify(url)
        result = self._post_run_event_once(url, token, body, verify, timeout)
        if result.get("status_code") == 401:
            fresh = self._peek_token()
            if fresh and fresh != token:
                result = self._post_run_event_once(url, fresh, body, verify, timeout)
        return result

    def _post_run_event_once(self, url: str, token: str, body: Dict, verify, timeout: float) -> Dict[str, Any]:
        headers = self._auth_headers(token)
        try:
            response = self._do_request("POST", url, headers, body, None, verify, timeout=timeout)
        except requests.exceptions.Timeout:
            return _run_event_answer("timeout", message=f"no answer within {timeout:.0f} s")
        except Exception as exc:
            return _run_event_answer(_OUTCOME_EXCEPTION, message=str(exc)[:300])
        if response is None:
            return _run_event_answer(_OUTCOME_EXCEPTION, message="no response")
        text = getattr(response, "text", "") or ""
        return _run_event_answer(
            "answered",
            response.status_code,
            str(_extract_error_message(response, text))[:300],
            recognised=_is_run_event_reply(response),
        )

    @staticmethod
    def _auth_headers(token) -> Dict[str, Any]:
        return {'Authorization': f'Bearer {token}' if token else None, 'Content-Type': 'application/json'}

    def _prepare_request(self, path, method, body, params):
        """Resolve URL, token, headers, SSL verify. Return (url, headers, verify) or None on fatal setup."""
        current_url = self._get_current_corehub_url()
        if not current_url:
            logger.error("CoreHub URL not available - API request cannot proceed")
            logger.error("Please ensure CoreHub URL is configured before making API calls")
            return None

        current_token = self._acquire_token()
        url = f"{current_url}{path}"
        headers = self._auth_headers(current_token)

        self._log_debug_request(url, method, headers, body, params)
        verify = self._resolve_verify(url)
        return url, headers, verify

    def _acquire_token(self):
        """Pull a token from the SDK, log its provenance, and attempt one reinit if missing."""
        current_token, from_sdk = self._get_current_token()
        if from_sdk:
            logger.info("Token retrieval result: SUCCESS (from SDK)")
        elif current_token:
            logger.warning("Token retrieval result: FALLBACK (using cached token - may be outdated)")
        else:
            logger.error("Token retrieval result: FAILED (no token available)")

        if current_token:
            return current_token

        logger.warning("No authentication token available - proceeding with unauthenticated request")
        if gluesync_sdk_client and not gluesync_sdk_client.is_initialized:
            current_token = self._try_reinit_and_reacquire_token()
        return current_token

    @staticmethod
    def _try_reinit_and_reacquire_token():
        """Best-effort SDK reinit + token re-fetch. Returns the fresh token or None."""
        logger.info("Attempting to reinitialize SDK client...")
        try:
            import asyncio
            loop = asyncio.get_event_loop()
            if loop.is_running():
                asyncio.create_task(gluesync_sdk_client.initialize())
                logger.info("SDK reinitialization scheduled")
                return None
            loop.run_until_complete(gluesync_sdk_client.initialize())
            logger.info("SDK reinitialization completed")
        except Exception:
            logger.exception("Failed to reinitialize SDK")
            return None

        # Cannot call self._get_current_token from a staticmethod; caller retries via CoreHubClient path.
        # Return None here so the caller falls back to unauthenticated; subsequent 401 will trigger the
        # full refresh_and_retry flow.
        return None

    @staticmethod
    def _log_debug_request(url, method, headers, body, params):
        if os.getenv('DEBUG', 'False').lower() not in ('true', '1', 't'):
            return
        logger.debug(f"Sending request to: {url}")
        logger.debug(f"Method: {method}")
        logged_headers = dict(headers)
        if logged_headers.get('Authorization'):
            logged_headers['Authorization'] = '<redacted>'
        logger.debug("Headers: %s", logged_headers)
        from gluesync_scheduler.models.models import payload_for_logs
        logger.debug("Body: %s", payload_for_logs(body))
        logger.debug(f"Params: {params}")

    @staticmethod
    def _resolve_verify(url):
        """Return the ``verify`` value for `requests`, honouring SSL_SKIP_VERIFY on https URLs."""
        if not url.startswith('https://'):
            return True
        ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
        if ssl_skip_verify:
            logger.info(f"SSL verification disabled for request to {url}")
            import urllib3
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
            return False
        return True

    def _interpret_response(self, response, ctx):
        """Turn a raw ``requests.Response`` into the standard result dict."""
        if response.status_code in (200, 201, 202, 204):
            if ctx.get("raw"):
                return _raw_success_payload(response)
            return _build_success_response(response)
        if response.status_code == 401:
            return self._handle_unauthorized(response, ctx)
        logger.error(
            f"Request failed with status code {response.status_code}: {response.text}"
        )
        _remember_hub_error(ctx.get("url") or "", response.status_code, _extract_error_message(response, response.text))
        return {
            "status": "error",
            "status_code": response.status_code,
            "error": "request_failed",
            "message": response.text,
        }

    @staticmethod
    def _do_request(method, url, headers, body, params, verify, timeout=None):
        """Dispatch a single HTTP call using `requests` and record it in the Chronos metrics."""
        started = time.monotonic()
        try:
            response = CoreHubClient._send(method, url, headers, body, params, verify, timeout=timeout)
        except requests.exceptions.Timeout:
            chronos_metrics.record_corehub_request(method, "timeout", time.monotonic() - started)
            raise
        except Exception:
            chronos_metrics.record_corehub_request(method, "error", time.monotonic() - started)
            raise
        if response is not None:
            chronos_metrics.record_corehub_request(
                method, chronos_metrics.status_class(getattr(response, "status_code", None)), time.monotonic() - started
            )
        return response

    @staticmethod
    def _send(method, url, headers, body, params, verify, timeout=None):
        """Dispatch a single HTTP call using `requests`. Returns None on unsupported method."""
        method = method.upper()
        kwargs = {"headers": headers, "params": params, "verify": verify}
        if timeout is not None:
            kwargs["timeout"] = timeout
        if method == 'GET':
            return requests.get(url, **kwargs)
        if method == 'POST':
            return requests.post(url, json=body, **kwargs)
        if method == 'PUT':
            return requests.put(url, json=body, **kwargs)
        if method == 'DELETE':
            return requests.delete(url, json=body, **kwargs)
        logger.error(f"Unsupported HTTP method: {method}")
        return None

    def _handle_unauthorized(self, response, ctx):
        """Handle a 401 from CoreHub: optionally refresh the SDK token and retry once."""
        self._last_status_code = 401
        error_message = _extract_error_message(
            response, default="Authentication failed: Invalid or expired token",
        )
        logger.error(f"Authentication error (401): {error_message}")

        refresh_enabled = os.getenv(
            'CHRONOS_SDK_TOKEN_REFRESH_ON_401', 'True',
        ).lower() in ('true', '1', 't')

        if refresh_enabled:
            retry_result = self._refresh_and_retry(ctx)
            if retry_result is not None:
                return retry_result

        # Reset token and let the SDK reconnect on next call.
        self.token = None
        logger.info("Authentication failed - SDK will handle reconnection automatically")
        return {
            "status": "error",
            "status_code": 401,
            "error": "authentication_failed",
            "message": error_message,
        }

    def _refresh_and_retry(self, ctx):
        """Force an SDK re-login and retry the original request exactly once.

        Returns the retry result dict, or None if refresh/retry was not attempted
        (in which case the caller should fall through to the standard 401 response).
        """
        logger.info(
            "CHRONOS_SDK_TOKEN_REFRESH_ON_401 is enabled. "
            "Triggering SDK token refresh and single retry..."
        )
        try:
            old_token = (ctx["headers"].get('Authorization') or '').replace('Bearer ', '')
            self._reinitialize_sdk_client()
            new_token, _from_sdk = self._get_current_token()
            if not new_token:
                logger.error("Failed to retrieve a fresh token after SDK client reinitialization")
                return None

            if new_token == old_token:
                logger.warning(
                    "Token after reinitialization is identical to the rejected token "
                    "— reinitialization may not have taken effect"
                )
            else:
                logger.info("Successfully refreshed SDK token after 401. Retrying request...")

            retry_headers = ctx["headers"].copy()
            retry_headers['Authorization'] = f'Bearer {new_token}'
            chronos_metrics.record_corehub_retry("unauthorized")
            retry_response = self._do_request(
                ctx["method"], ctx["url"], retry_headers, ctx["body"], ctx["params"],
                ctx["verify"], timeout=ctx.get("timeout"),
            )
            if retry_response is None:
                return None
            return self._process_retry_response(retry_response, ctx.get("raw", False))
        except Exception:
            logger.exception("Error during SDK token refresh or retry")
            return None

    @staticmethod
    def _reinitialize_sdk_client():
        """Reset the shared SDK client so the next call performs a fresh login handshake.

        Uses ``force_reconnect=True`` so :meth:`initialize` disconnects and discards the old
        client instead of reusing a stale token. The reconnect must run on the loop the SDK lives
        on (the app's main loop): the new WebSocket and its ping task belong to whichever loop
        runs it, and a throw-away loop (asyncio.run from a worker thread) closes as soon as the
        call returns, so Core Hub saw Chronos disconnect right after the retried call (sandbox
        finding sdk-relogin-on-throwaway-event-loop).
        """
        import asyncio

        home = gluesync_sdk_client.home_loop
        if home is not None and home.is_running():
            try:
                on_home = asyncio.get_running_loop() is home
            except RuntimeError:
                on_home = False
            if on_home:
                # Called synchronously on the loop itself: blocking here would deadlock it.
                home.create_task(gluesync_sdk_client.initialize(force_reconnect=True))
                return
            asyncio.run_coroutine_threadsafe(
                gluesync_sdk_client.initialize(force_reconnect=True), home,
            ).result(timeout=30)
            return
        # No SDK loop running (CLI job runner, tests): a private loop is all there is.
        asyncio.run(gluesync_sdk_client.initialize(force_reconnect=True))

    def _process_retry_response(self, retry_response, raw=False):
        """Convert a retry response into the standard result dict."""
        if retry_response.status_code in (200, 201, 202, 204):
            logger.info("Retry successful after token refresh!")
            if raw:
                return _raw_success_payload(retry_response)
            return _build_success_response(retry_response)

        if retry_response.status_code == 401:
            self._last_status_code = 401
            detail = _extract_error_message(
                retry_response,
                default="Authentication failed again on retry with refreshed token",
            )
            logger.error(f"Authentication error (401) on retry: {detail}")
            return {
                "status": "error",
                "status_code": 401,
                "error": "authentication_failed",
                "message": (
                    "CoreHub rejected the refreshed token; check chronos credentials "
                    f"/ CoreHub session TTL. Details: {detail}"
                ),
            }

        logger.error(
            f"Retry request failed with status code {retry_response.status_code}: "
            f"{retry_response.text}"
        )
        return {
            "status": "error",
            "status_code": retry_response.status_code,
            "error": "request_failed",
            "message": retry_response.text,
        }
    
    def get_pipelines(self) -> List[Dict[str, Any]]:
        """Get a list of all pipelines"""
        response = self.fetch_core_hub('/pipelines')
        if response:
            return response.get('pipelines', [])
        return []
    
    def get_pipeline(self, pipeline_id: str) -> Optional[Dict[str, Any]]:
        """Get details of a specific pipeline"""
        response = self.fetch_core_hub(f'/pipelines/{pipeline_id}')
        if response:
            return response
        return None
    
    def get_pipeline_entities(self, pipeline_id: str) -> List[Dict[str, Any]]:
        """Get a list of all entities in a pipeline"""
        response = self.fetch_core_hub(f'/pipelines/{pipeline_id}/entities')
        if response:
            return response.get('entities', [])
        return []
    
    def get_entity(self, pipeline_id: str, entity_id: str) -> Optional[Dict[str, Any]]:
        """Get details of a specific entity in a pipeline"""
        response = self.fetch_core_hub(f'/pipelines/{pipeline_id}/entities/{entity_id}')
        if response:
            return response
        return None

    def get_pipeline_entities_status(self, pipeline_id: str) -> List[Dict[str, Any]]:
        """Get the real-time runtime status of every entity in a pipeline.

        Calls the CoreHub ``GET /pipelines/{pipeline_id}/entities-status`` endpoint,
        which returns the same status data the MPP UI uses to render Active / Hold /
        Error / Warning. Each entry carries ``isSyncActive``, ``isMigrationActive``,
        ``isBusy`` and ``errorState`` flags.

        Returns:
            A list of entity status dicts, or an empty list if the request failed.
        """
        response = self.fetch_core_hub(f'/pipelines/{pipeline_id}/entities-status')
        if not response:
            return []
        if isinstance(response, list):
            return response
        if isinstance(response, dict):
            for key in ('entities', 'statuses', 'data', 'items'):
                if isinstance(response.get(key), list):
                    return response[key]
            return [response]
        return []

    @staticmethod
    def _entity_status_id(entry: Dict[str, Any]) -> Optional[str]:
        """Best-effort extraction of the entity identifier from a status entry."""
        for key in ('entityId', 'entityID', 'id', 'entity_id'):
            value = entry.get(key)
            if value:
                return str(value)
        return None

    @staticmethod
    def _has_nonempty_state(entry: Dict[str, Any], key: str) -> bool:
        """True when ``entry[key]`` is a non-null, non-empty payload."""
        if not isinstance(entry, dict):
            return False
        state = entry.get(key)
        if state is None:
            return False
        if isinstance(state, dict):
            return len(state) > 0
        return bool(state)

    @staticmethod
    def _entity_has_error(entry: Dict[str, Any]) -> bool:
        """Return True when ``errorState`` denotes an actual error or warning.

        Mirrors the CoreHub / MPP UI computation: an issue is present only when
        ``errorState`` is a non-null **and non-empty** object. An empty ``{}``
        (cleared issue) is treated as no error, matching the Kotlin MCP code.
        Hub !2219 stores WARNING vs ERROR on ``errorState.severity``.
        """
        return CoreHubClient._has_nonempty_state(entry, "errorState")

    @staticmethod
    def _error_state_severity(entry: Dict[str, Any]) -> Optional[str]:
        """Return ``errorState.severity`` uppercased, or None."""
        if not isinstance(entry, dict):
            return None
        state = entry.get("errorState")
        if not isinstance(state, dict):
            return None
        raw = state.get("severity")
        if isinstance(raw, str) and raw.strip():
            return raw.strip().upper()
        return None

    @staticmethod
    def _entity_has_warning(entry: Dict[str, Any]) -> bool:
        """Return True when Hub reports ``errorState.severity == WARNING``."""
        return CoreHubClient._error_state_severity(entry) == "WARNING"

    @staticmethod
    def _is_entity_settled(entry: Dict[str, Any]) -> bool:
        """Return True when redo may proceed for this entity.

        Hold (paused), Error, and Warning are acceptable. Warning and Error
        remain settled even if Hub still reports ``isSyncActive`` /
        ``isMigrationActive`` (Hub !2219: an entity can keep running while
        Warning, same as Error).
        """
        if not isinstance(entry, dict):
            return False
        if CoreHubClient._entity_has_error(entry) or CoreHubClient._entity_has_warning(entry):
            return True
        if entry.get("isSyncActive") or entry.get("isMigrationActive"):
            return False
        return True

    def _pending_settled_ids(self, statuses, target_ids):
        """Return target IDs that are missing or still Active (not yet settled)."""
        status_by_id = {}
        for entry in statuses:
            eid = self._entity_status_id(entry)
            if eid:
                status_by_id[eid] = entry
        pending = set()
        for eid in target_ids:
            entry = status_by_id.get(eid)
            if entry is None or not self._is_entity_settled(entry):
                pending.add(eid)
        return pending

    def _wait_targets_or_proceed(self, pipeline_id, entity_ids, timeout_error, missing_warning) -> bool:
        """Wait for Hold/Error/Warning, or continue without polling when IDs cannot be resolved."""
        if entity_ids:
            if not self._wait_for_entities_settled(pipeline_id, entity_ids):
                logger.error(timeout_error)
                return False
            return True
        logger.warning(missing_warning)
        return True

    def _wait_for_entities_settled(self, pipeline_id: str, entity_ids: List[str],
                                   timeout: Optional[float] = None,
                                   poll_interval: Optional[float] = None) -> bool:
        """Poll CoreHub until every entity in ``entity_ids`` is no longer Active.

        An entity is considered ready to proceed when it reports Hold (paused),
        Error, or Warning. Only the Active state (``isSyncActive`` or
        ``isMigrationActive`` true, with no error/warning) keeps the poller waiting.

        Args:
            pipeline_id: Pipeline hosting the entities.
            entity_ids: Entity IDs that must all leave the Active state.
            timeout: Maximum seconds to wait before giving up (defaults to
                ``CHRONOS_REDO_PAUSE_TIMEOUT`` or 60s).
            poll_interval: Seconds between status checks (defaults to
                ``CHRONOS_REDO_POLL_INTERVAL`` or 5s).

        Returns:
            True if all entities reached Hold/Error/Warning within the timeout, False otherwise.
        """
        if not entity_ids:
            return True

        if timeout is None:
            timeout = float(os.getenv('CHRONOS_REDO_PAUSE_TIMEOUT', '60'))
        if poll_interval is None:
            poll_interval = float(os.getenv('CHRONOS_REDO_POLL_INTERVAL', '5'))

        target_ids = {str(eid) for eid in entity_ids}
        deadline = time.time() + timeout
        last_pending: set = set(target_ids)

        logger.info(
            f"Waiting for {len(target_ids)} entity(ies) in pipeline {pipeline_id} "
            f"to leave the Active state (Hold, Error, or Warning accepted) "
            f"(timeout={timeout}s, poll={poll_interval}s)"
        )

        while time.time() < deadline:
            pending = self._pending_settled_ids(
                self.get_pipeline_entities_status(pipeline_id), target_ids
            )

            if not pending:
                logger.info(
                    f"All {len(target_ids)} target entity(ies) in pipeline "
                    f"{pipeline_id} are now settled (Hold, Error, or Warning)"
                )
                return True

            if pending != last_pending:
                logger.info(
                    f"Pipeline {pipeline_id}: {len(target_ids) - len(pending)}/"
                    f"{len(target_ids)} entities settled; still waiting on: "
                    f"{sorted(pending)}"
                )
                last_pending = pending

            time.sleep(poll_interval)

        logger.error(
            f"Timed out after {timeout}s waiting for entities to settle in pipeline "
            f"{pipeline_id}; still pending: {sorted(last_pending)}"
        )
        return False

    def _get_group_entity_ids(self, pipeline_id: str, group_id: str) -> List[str]:
        """Synchronously resolve the entity IDs that belong to a group.

        Mirrors ``GroupService.get_group_entities`` but stays synchronous so it
        can be used from the synchronous ``CoreHubClient.redo_group`` flow.
        """
        response = self.fetch_core_hub(f'/pipelines/{pipeline_id}/config/entities')
        if not response:
            return []
        entities = response if isinstance(response, list) else response.get('entities', [])
        if not isinstance(entities, list):
            return []
        group_entity_ids: List[str] = []
        for entity in entities:
            if isinstance(entity, dict) and entity.get('groupId') == group_id:
                entity_id = entity.get('id') or entity.get('entityId')
                if entity_id:
                    group_entity_ids.append(str(entity_id))
        return group_entity_ids

    def _get_list(self, path: str) -> Optional[List[Any]]:
        """The JSON array Core Hub answers to a GET; None when asking again may work, else raises CoreHubRejected."""
        response = self.fetch_core_hub(path, timeout=_ENTITY_READ_TIMEOUT_SECONDS)
        if not isinstance(response, dict):
            return None
        _raise_when_rejected(response)
        entries = response.get('entities') if response.get('status') == 'success' else None
        return entries if isinstance(entries, list) else None

    def get_groups_entity_ids(self, pipeline_id: str, group_ids: List[str]) -> Optional[Set[str]]:
        """IDs of the entities of the given groups; None and CoreHubRejected as in _get_list.

        ``_get_group_entity_ids`` hides a failed read, and its ``/config/entities`` route is a 404 on Core Hub.
        """
        try:
            entities = self._get_list(f'/pipelines/{pipeline_id}/entities-summary')
        except CoreHubRejected as exc:
            if exc.status_code != 404:
                raise
            # Before 2.3.3.1 only the full list exists, which can be very large.
            entries = self._get_list(f'/pipelines/{pipeline_id}/entities')
            entities = None if entries is None else [entry['entity'] for entry in entries]
        if entities is None:
            return None
        return {entity['entityId'] for entity in entities if entity.get('groupId') in group_ids}

    def get_snapshot_only_entity_ids(self, pipeline_id: str) -> Optional[Set[str]]:
        """IDs of the entities that never run CDC; none before Core Hub 2.3.3.1, which has no list of them.

        None and CoreHubRejected as in _get_list.
        """
        try:
            entities = self._get_list(f'/pipelines/{pipeline_id}/entities-list')
        except CoreHubRejected as exc:
            if exc.status_code != 404:
                raise
            return set()
        if entities is None:
            return None
        return {e['entityId'] for e in entities if any(side.get('snapshotOnly') for side in e['agentEntities'])}

    def read_entity_statuses(self, pipeline_id: str) -> Optional[List[Dict[str, Any]]]:
        """The status of every entity started at least once; None and CoreHubRejected as in _get_list."""
        return self._get_list(f'/pipelines/{pipeline_id}/entities-status')

    def get_unfinished_snapshots(self, pipeline_id: str, entity_ids: List[str]) -> Optional[List[str]]:
        """Which of the entities have a snapshot that did not reach its end; None and CoreHubRejected as in _get_list.

        An entity without progress is one of them: Core Hub stores it with the first page, and with the end of an empty table.
        """
        unfinished = []
        for start in range(0, len(entity_ids), _SNAPSHOT_STATUS_BATCH_SIZE):
            batch = entity_ids[start:start + _SNAPSHOT_STATUS_BATCH_SIZE]
            progress = self.fetch_core_hub(f'/pipelines/{pipeline_id}/snapshot-status',
                                           timeout=_ENTITY_READ_TIMEOUT_SECONDS, raw=True,
                                           params={'entity': batch})
            if not isinstance(progress, dict):
                return None
            _raise_when_rejected(progress)
            if progress.get('status') == 'error':
                return None
            unfinished += [e for e in batch
                           if not progress.get(e) or not all(t.get('isCompleted') for t in progress[e])]
        return unfinished

    def start_entity(self, pipeline_id: str, entity_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Start a specific entity in a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/start'
        params = {
            'entity': entity_id,
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }
            
        response = self.fetch_core_hub(path, method='POST', params=params)
        
        # Check for auth errors specifically
        if response and isinstance(response, dict) and response.get('status') == 'error':
            logger.error(f"Error starting entity {entity_id}: {response.get('message')}")
            return False
            
        return response is not None
    
    def redo_entity(self, pipeline_id: str, entity_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Restart CDC for a specific entity after snapshot using redo command"""
        # Pause the entity first so the target is stopped before the redo is applied
        logger.info(f"Pausing entity {entity_id} before redo...")
        pause_success = self.stop_entity(pipeline_id, entity_id)
        if not pause_success:
            logger.error(f"Failed to pause entity {entity_id} before redo")
            return False

        # Poll CoreHub until the entity leaves the Active state (Hold or Error) before issuing the redo
        if not self._wait_for_entities_settled(pipeline_id, [entity_id]):
            logger.error(f"Entity {entity_id} did not leave the Active state before redo")
            return False

        path = f'/pipelines/{pipeline_id}/commands/sync/redo'
        params = {
            'entity': entity_id,
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }

        response = self.fetch_core_hub(path, method='POST', params=params)

        if response and isinstance(response, dict) and response.get('status') == 'error':
            logger.error(f"Error redoing entity {entity_id}: {response.get('message')}")
            return False

        return response is not None

    def stop_entity(self, pipeline_id: str, entity_id: str) -> bool:
        """Stop a specific entity in a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/stop'
        params = {'entity': entity_id}
        response = self.fetch_core_hub(path, method='POST', params=params)
        
        # Check for auth errors specifically
        if response and isinstance(response, dict) and response.get('status') == 'error':
            logger.error(f"Error stopping entity {entity_id}: {response.get('message')}")
            return False
            
        return response is not None
    
    def resync_entity(self, pipeline_id: str, entity_id: str, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for a specific entity"""
        # First, stop the entity to ensure data consistency during snapshot
        logger.info(f"Stopping entity {entity_id} before snapshot...")
        stop_success = self.stop_entity(pipeline_id, entity_id)
        if not stop_success:
            logger.error(f"Failed to stop entity {entity_id} before snapshot")
            return False
        
        # Wait a moment to ensure the entity is fully stopped
        import time
        time.sleep(5)
        
        # Now perform the snapshot
        path = f'/pipelines/{pipeline_id}/commands/sync/one-time-snapshot'
        params = {
            'entity': entity_id,
            'snapshotWriteMethod': snapshot_write_method,
            # A scheduled run is independent of the previous one, so the migration
            # checkpoint must always be reset. CoreHub defaults fromScratch to false and
            # then resumes positionally: with a relative where clause the query selects a
            # different set of rows on the next run, and those rows are skipped without
            # any error (GSSD-1346). This resets the migration checkpoint only, unlike
            # redo, which also drops the CDC read position.
            'fromScratch': 'true'
        }
        
        try:
            response = self.fetch_core_hub(path, method='POST', params=params)
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error resyncing entity {entity_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully resynced entity {entity_id} in pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to resync entity {entity_id} in pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error resyncing entity {entity_id}: {str(e)}")
            # Don't hide errors anymore
            return False
    
    def start_pipeline(self, pipeline_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Start all entities in a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/start'
        params = {
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }
            
        response = self.fetch_core_hub(path, method='POST', params=params)
        
        # Check for auth errors specifically
        if response and isinstance(response, dict) and response.get('status') == 'error':
            logger.error(f"Error starting pipeline {pipeline_id}: {response.get('message')}")
            return False
            
        return response is not None
    
    def redo_pipeline(self, pipeline_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo command to run snapshot then restart CDC for entire pipeline"""
        # Pause the pipeline first so the target is stopped before the redo is applied
        logger.info(f"Pausing pipeline {pipeline_id} before redo...")
        pause_success = self.stop_pipeline(pipeline_id)
        if not pause_success:
            logger.error(f"Failed to pause pipeline {pipeline_id} before redo")
            return False

        # Poll CoreHub until every entity in the pipeline leaves the Active state (Hold or Error)
        pipeline_entity_ids = [
            str(e.get('id') or e.get('entityId'))
            for e in self.get_pipeline_entities(pipeline_id)
            if isinstance(e, dict) and (e.get('id') or e.get('entityId'))
        ]
        if not self._wait_targets_or_proceed(
            pipeline_id,
            pipeline_entity_ids,
            f"Pipeline {pipeline_id} entities did not all leave the Active state before redo",
            f"Could not resolve entity IDs for pipeline {pipeline_id}; "
            f"proceeding with redo without status polling",
        ):
            return False

        path = f'/pipelines/{pipeline_id}/commands/sync/redo'
        params = {
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }

        try:
            response = self.fetch_core_hub(path, method='POST', params=params)

            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error redoing pipeline {pipeline_id}: {response.get('message')}")
                return False

            success = response is not None
            if success:
                logger.info(f"Successfully triggered redo for pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to trigger redo for pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error redoing pipeline {pipeline_id}: {str(e)}")
            return False

    def stop_pipeline(self, pipeline_id: str) -> bool:
        """Stop all entities in a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/stop'
        
        try:
            response = self.fetch_core_hub(path, method='POST')
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error stopping pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully stopped pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to stop pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error stopping pipeline {pipeline_id}: {str(e)}")
            # Don't hide errors anymore
            return False
    
    def resync_pipeline(self, pipeline_id: str, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for all entities in a pipeline"""
        # First, stop the pipeline to ensure data consistency during snapshot
        logger.info(f"Stopping pipeline {pipeline_id} before snapshot...")
        stop_success = self.stop_pipeline(pipeline_id)
        if not stop_success:
            logger.error(f"Failed to stop pipeline {pipeline_id} before snapshot")
            return False
        
        # Wait a moment to ensure the pipeline is fully stopped
        import time
        time.sleep(5)
        
        # Now perform the snapshot
        path = f'/pipelines/{pipeline_id}/commands/sync/one-time-snapshot'
        params = {
            'snapshotWriteMethod': snapshot_write_method,
            # Always reset the migration checkpoint, see resync_entity (GSSD-1346).
            'fromScratch': 'true'
        }
        
        try:
            response = self.fetch_core_hub(path, method='POST', params=params)
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error resyncing pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully resynced pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to resync pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error resyncing pipeline {pipeline_id}: {str(e)}")
            # Don't hide errors anymore
            return False
    
    def start_group(self, pipeline_id: str, group_id: str, with_snapshot: bool = False, snapshot_write_method: str = 'UPSERT') -> bool:
        """Start all entities in a specific group within a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/start-group'
        params = {
            'groupId': group_id,
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }
            
        try:
            response = self.fetch_core_hub(path, method='POST', params=params)
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error starting group {group_id} in pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully started group {group_id} in pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to start group {group_id} in pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error starting group {group_id} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    def stop_group(self, pipeline_id: str, group_id: str) -> bool:
        """Stop all entities in a specific group within a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/sync/stop-group'
        params = {
            'groupId': group_id
        }
        
        try:
            response = self.fetch_core_hub(path, method='POST', params=params)
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error stopping group {group_id} in pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully stopped group {group_id} in pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to stop group {group_id} in pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error stopping group {group_id} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    def resync_group(self, pipeline_id: str, group_id: str, snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger a one-time snapshot for all entities in a specific group within a pipeline"""
        # First, stop the group to ensure data consistency during snapshot
        logger.info(f"Stopping group {group_id} before snapshot...")
        stop_success = self.stop_group(pipeline_id, group_id)
        if not stop_success:
            logger.error(f"Failed to stop group {group_id} before snapshot")
            return False
        
        # Wait a moment to ensure the group is fully stopped
        import time
        time.sleep(5)
        
        # Now perform the snapshot
        path = f'/pipelines/{pipeline_id}/commands/sync/one-time-snapshot-group'
        params = {
            'groupId': group_id,
            'snapshotWriteMethod': snapshot_write_method,
            # Always reset the migration checkpoint, see resync_entity (GSSD-1346).
            'fromScratch': 'true'
        }
        
        try:
            response = self.fetch_core_hub(path, method='POST', params=params)
            
            # Check for auth errors specifically
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error resyncing group {group_id} in pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully resynced group {group_id} in pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to resync group {group_id} in pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error resyncing group {group_id} in pipeline {pipeline_id}: {str(e)}")
            return False

    def redo_group(self, pipeline_id: str, group_id: str, with_snapshot: bool = False,
                   snapshot_write_method: str = 'UPSERT') -> bool:
        """Trigger redo command for all entities within a group"""
        # Pause the group first so the target is stopped before the redo is applied
        logger.info(f"Pausing group {group_id} in pipeline {pipeline_id} before redo...")
        pause_success = self.stop_group(pipeline_id, group_id)
        if not pause_success:
            logger.error(f"Failed to pause group {group_id} in pipeline {pipeline_id} before redo")
            return False

        # Poll CoreHub until every entity in the group leaves the Active state (Hold or Error)
        group_entity_ids = self._get_group_entity_ids(pipeline_id, group_id)
        if not self._wait_targets_or_proceed(
            pipeline_id,
            group_entity_ids,
            f"Group {group_id} entities in pipeline {pipeline_id} did not all "
            f"leave the Active state before redo",
            f"Could not resolve entity IDs for group {group_id} in pipeline "
            f"{pipeline_id}; proceeding with redo without status polling",
        ):
            return False

        path = f'/pipelines/{pipeline_id}/commands/sync/redo-group'
        params = {
            'groupId': group_id,
            'withSnapshot': 'true' if with_snapshot else 'false',
            'snapshotWriteMethod': snapshot_write_method
        }

        try:
            response = self.fetch_core_hub(path, method='POST', params=params)

            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error redoing group {group_id} in pipeline {pipeline_id}: {response.get('message')}")
                return False

            success = response is not None
            if success:
                logger.info(f"Successfully triggered redo for group {group_id} in pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to trigger redo for group {group_id} in pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error redoing group {group_id} in pipeline {pipeline_id}: {str(e)}")
            return False
    
    def enter_maintenance_mode(self, pipeline_id: str) -> bool:
        """Enter maintenance mode for a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/maintenance/enter'
        
        try:
            response = self.fetch_core_hub(path, method='POST')
            
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error entering maintenance mode for pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully entered maintenance mode for pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to enter maintenance mode for pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error entering maintenance mode for pipeline {pipeline_id}: {str(e)}")
            return False
    
    def exit_maintenance_mode(self, pipeline_id: str) -> bool:
        """Exit maintenance mode for a pipeline"""
        path = f'/pipelines/{pipeline_id}/commands/maintenance/exit'
        
        try:
            response = self.fetch_core_hub(path, method='POST')
            
            if response and isinstance(response, dict) and response.get('status') == 'error':
                logger.error(f"Error exiting maintenance mode for pipeline {pipeline_id}: {response.get('message')}")
                return False
                
            success = response is not None
            if success:
                logger.info(f"Successfully exited maintenance mode for pipeline {pipeline_id}")
            else:
                logger.error(f"Failed to exit maintenance mode for pipeline {pipeline_id}")
            return success
        except Exception as e:
            logger.error(f"Error exiting maintenance mode for pipeline {pipeline_id}: {str(e)}")
            return False



    QUERY_STUDIO_TIMEOUT_SECONDS = 120

    def list_query_studio_agents(self):
        """Return CoreHub Query Studio agents payload as-is."""
        return self.fetch_core_hub("/query-studio/agents", method="GET", raw=True)

    def fetch_saved_query(self, saved_query_id: str):
        """GET CoreHub Query Studio saved query by id (raw Hub payload)."""
        from urllib.parse import quote
        path = f"/query-studio/saved-queries/{quote(str(saved_query_id), safe='')}"
        return self.fetch_core_hub(path, method="GET", raw=True)

    def _fetch_saved_query_payload(self, saved_query_id):
        """GET a saved query; return payload or None if the Hub call fails."""
        try:
            return self.fetch_saved_query(saved_query_id)
        except Exception:
            logger.exception(
                "Failed to fetch Query Studio saved query %s; using snapshot", saved_query_id
            )
            return None

    def _live_saved_query(self, saved_query_id, snapshot_sql, snapshot_agent):
        """Prefer live Hub SQL/agent; keep snapshot values when live SQL is missing."""
        payload = self._fetch_saved_query_payload(saved_query_id)
        live_sql, live_agent = _extract_saved_query_fields(payload)
        if live_sql:
            logger.info("Using live SQL from Query Studio saved query %s", saved_query_id)
            return live_sql, live_agent or snapshot_agent
        logger.warning(
            "Query Studio saved query %s unavailable (404/403/failure); falling back to stored snapshot",
            saved_query_id,
        )
        return snapshot_sql, snapshot_agent

    def resolve_query_studio_execution(self, agent_id, query_sql, saved_query_id=None):
        """Prefer live Hub SQL for a saved query; fall back to stored snapshot.

        Returns (agent_id, query_sql) or (None, None) if neither live nor snapshot SQL is available.
        On 404/403/failure fetching the saved query, uses the stored query_sql snapshot.
        """
        from gluesync_scheduler.models.models import stripped_or_none

        resolved_sql = stripped_or_none(query_sql)
        resolved_agent = stripped_or_none(agent_id)
        sid = stripped_or_none(saved_query_id)
        if sid:
            resolved_sql, resolved_agent = self._live_saved_query(
                sid, resolved_sql, resolved_agent
            )
        if not resolved_sql or not resolved_agent:
            return None, None
        return resolved_agent, resolved_sql

    def execute_query_studio(self, pipeline_id: str, agent_id: str, query_sql: str, saved_query_id: str = None, query_read_only: bool = True) -> bool:
        """Execute a Query Studio SQL query against a pipeline agent.

        If saved_query_id is set, try Hub live SQL first and fall back to query_sql snapshot.
        Hub HTTP 2xx with status ERROR / failed query is treated as failure.

        query_read_only defaults True (SELECT-only). False opts into writes
        (UPDATE/INSERT/DELETE) via Hub QueryOptions.readOnly / SafetyGate.
        """
        from gluesync_scheduler.models.models import preview_query_sql, coerce_query_read_only
        query_read_only = coerce_query_read_only(query_read_only)

        resolved_agent, resolved_sql = self.resolve_query_studio_execution(
            agent_id, query_sql, saved_query_id
        )
        if not resolved_agent or not resolved_sql:
            logger.error(
                "Query Studio execute missing agent_id/SQL for pipeline %s (saved_query_id=%s)",
                pipeline_id, saved_query_id,
            )
            return False
        agent_id = resolved_agent
        query_sql = resolved_sql

        logger.info(
            "Executing Query Studio SQL on pipeline %s agent %s readOnly=%s: %s",
            pipeline_id, agent_id, query_read_only, preview_query_sql(query_sql),
        )
        path = f"/query-studio/pipelines/{pipeline_id}/agents/{agent_id}/execute"
        # Hub QueryOptions.readOnly defaults true (SELECT). Writable DML is
        # user-opted via query_read_only=false (UI must acknowledge harm).
        response = self.fetch_core_hub(
            path,
            method="POST",
            body={"sql": query_sql, "options": {"readOnly": query_read_only}},
            timeout=self.QUERY_STUDIO_TIMEOUT_SECONDS,
        )
        return _query_studio_execute_succeeded(response, pipeline_id, agent_id)

    AI_AGENT_RUN_TIMEOUT_SECONDS = 120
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
        mode: str = VALIDATION_MODE_FULL,
    ) -> tuple:
        """Run a Validator comparison for one entity and wait for its outcome.

        Returns ``(success, message, details)``. The message carries the full
        difference breakdown so it can be stored as the job error and shipped
        through webhooks / e-mail by whoever consumes the job result.

        ``mode`` is the job's ``validation_mode``: ``full`` sends only the
        entity, ``count_only`` asks Core Hub to count the rows, and
        ``saved_settings`` sends the Validator settings saved for the entity
        (a full comparison when it has none).

        * no differences → success
        * a count-only run → success when the row counts match, else failure
          with both counts; nothing is reconciled
        * differences and ``reconcile`` → reconcile everything, success when
          nothing is left behind
        * differences and not ``reconcile`` → failure with the breakdown
        * FAILED / CANCELLED / timeout → failure
        """
        entity = (entity_id or "").strip()
        if not entity:
            return False, "entity_validate requires a non-empty entity id", {}

        body, note = self._validation_run_body(pipeline_id, entity, mode)
        if body is None:
            logger.error(note)
            return False, note, {"entityId": entity}
        success, message, details = self._run_entity_validation(entity, body, reconcile)
        if note:
            message = f"{note}. {message}"
        return success, message, details

    def _validation_run_body(self, pipeline_id: str, entity: str, mode: str) -> tuple:
        """``(body, note)`` of ``POST /data-comparison/runs`` for a mode; ``(None, reason)`` when it cannot be built."""
        from gluesync_scheduler.models.entity_validation import (
            VALIDATION_MODE_COUNT_ONLY,
            VALIDATION_MODE_SAVED_SETTINGS,
            VALIDATION_SETTINGS_PATH,
            coerce_validation_mode,
            saved_settings_run_fields,
        )

        body = {"pipelineId": pipeline_id, "entityId": entity}
        try:
            mode = coerce_validation_mode(mode)
        except ValueError as e:
            return None, f"Validation of entity {entity} could not be started: {e}"
        if mode == VALIDATION_MODE_COUNT_ONLY:
            body["options"] = {"countOnly": True}
            return body, None
        if mode != VALIDATION_MODE_SAVED_SETTINGS:
            return body, None

        response = self.fetch_core_hub(
            VALIDATION_SETTINGS_PATH,
            method="GET",
            params={"pipelineId": pipeline_id, "entityId": entity},
            timeout=self.DATA_VALIDATION_TRIGGER_TIMEOUT_SECONDS,
            raw=True,
            retry_unavailable=True,
        )
        if not _hub_result_ok(response):
            reason = response.get("message") if isinstance(response, dict) else "Core Hub gave no usable answer"
            return None, f"Validation of entity {entity} could not read its saved Validator settings: {reason}"
        saved = saved_settings_run_fields(response)
        if saved is None:
            # Staff decision on GS-1564: no saved settings means today's plain full run, never `defaults`,
            # which would replay a JVM UDF on every scheduled run without anyone asking for it.
            note = f"No saved Validator settings for entity {entity}: ran a full comparison"
            logger.info(note)
            return body, note
        body.update(saved)
        return body, None

    def _run_entity_validation(self, entity: str, body: dict, reconcile: bool) -> tuple:
        """Start one Validator run with ``body``, wait for it and judge its outcome."""
        from gluesync_scheduler.models.entity_validation import (
            VALIDATION_FAILURE_STATUSES,
            describe_differences,
            total_differences,
            validation_run_summary,
        )

        trigger = self.fetch_core_hub(
            "/data-comparison/runs",
            method="POST",
            body=body,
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

        # A count-only run never computes the difference counters, so total_differences would
        # always be 0 and pass a job whose target misses rows. The request is also checked, for a
        # Core Hub whose summary does not carry countOnly.
        requested_count_only = bool((body.get("options") or {}).get("countOnly"))
        if details["countOnly"] or requested_count_only:
            return self._judge_count_only_validation(entity, run, details, reconcile)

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

    @staticmethod
    def _judge_count_only_validation(entity, run, details, reconcile) -> tuple:
        """A count-only run passes only when the two row counts match, whatever Core Hub explains."""
        from gluesync_scheduler.models.entity_validation import describe_count_difference, has_row_counts

        skipped = ". Reconciliation skipped: a count-only run finds no rows to reconcile" if reconcile else ""
        # Without the counts the difference would read 0 and pass a run nobody counted.
        if not has_row_counts(run):
            message = (
                f"Count-only validation of entity {entity} could not be judged: Core Hub reported "
                f"no row counts{skipped}"
            )
            logger.error(message)
            return False, message, details

        counts = describe_count_difference(run)
        difference = details["rowCountDifference"]
        if difference == 0:
            message = (
                f"Count-only validation of entity {entity} completed: source and target have "
                f"the same number of rows ({counts}){skipped}"
            )
            logger.info(message)
            return True, message, details

        message = (
            f"Count-only validation of entity {entity} found a row count difference of "
            f"{difference} ({counts})"
        )
        if run.get("errorMessage"):
            message = f"{message}. Core Hub: {run.get('errorMessage')}"
        message = f"{message}{skipped}"
        logger.error(message)
        return False, message, details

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
    
    def update_job_status(self, success: bool, error_message: Optional[str] = None,
                          started_at: Optional[datetime] = None):
        """
        Update the job's execution status in the database.
        
        Args:
            success: Whether the job execution was successful
            error_message: Error message if the job failed (None if successful)
            started_at: When the run started (the current time if None)
        """
        if not self.job_identifier:
            logger.warning("No job identifier set, cannot update job status")
            return
        
        try:
            from gluesync_scheduler.cli.job_runner import update_job_status
            update_job_status(self.job_identifier, success, error_message, started_at=started_at)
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
        return await _in_executor(loop, self.client.start_pipeline, pipeline_id, with_snapshot)
    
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
            result = await _in_executor(loop, self.client.start_entity, pipeline_id, entity_id, with_snapshot)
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
            if not await _in_executor(loop, self.client.start_group, pipeline_id, group_id, with_snapshot, snapshot_write_method):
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
        return await _in_executor(loop, self.client.redo_group, pipeline_id, group_id, with_snapshot, snapshot_write_method)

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
        return await _in_executor(loop, self.client.redo_pipeline, pipeline_id, with_snapshot, snapshot_write_method)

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
            result = await _in_executor(loop, self.client.redo_entity, pipeline_id, entity_id, with_snapshot, snapshot_write_method)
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
            result = await _in_executor(loop, self.client.stop_entity, pipeline_id, entity_id)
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
        return await _in_executor(loop, self.client.resync_pipeline, pipeline_id, snapshot_write_method)
    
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
            result = await _in_executor(loop, self.client.resync_entity, pipeline_id, entity_id, snapshot_write_method)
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
        """Snapshot each group with Core Hub's one-time-snapshot-group command, as scheduled group jobs do."""
        loop = asyncio.get_running_loop()
        success = True
        for group_id in group_ids:
            logger.info("Snapshotting group %s in pipeline %s (method=%s)", group_id, pipeline_id, snapshot_write_method)
            if not await loop.run_in_executor(
                None, self.client.resync_group, pipeline_id, group_id, snapshot_write_method
            ):
                logger.error("Failed to snapshot group %s", group_id)
                success = False
        return success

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
        return await _in_executor(loop, self.client.execute_query_studio, pipeline_id, agent_id, query_sql, saved_query_id, query_read_only)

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
        return await _in_executor(loop, self.client.execute_visualize_refresh, viz_id, parameters, schedule_id,)

    async def execute_corehub_backup(self, job_id, fired_at=None, manual: bool = False) -> dict:
        """POST a scheduled Core Hub backup run; see CoreHubClient."""
        logger.info("Core Hub backup requested job_id=%s manual=%s", job_id, manual)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_corehub_backup, job_id, fired_at, manual,)

    async def execute_audit_action(self, action: str, pipeline_id: str, entity_ids=None) -> dict:
        """Start or stop a transactions audit; see CoreHubClient."""
        logger.info("Transactions audit %s requested pipeline=%s entities=%s", action, pipeline_id, entity_ids)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_action, action, pipeline_id, entity_ids,)

    async def execute_audit_group_action(self, action: str, pipeline_id: str, group_ids=None) -> dict:
        """Start or stop the transactions audit of groups; see CoreHubClient."""
        logger.info("Transactions audit group %s requested pipeline=%s groups=%s", action, pipeline_id, group_ids)
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_group_action, action, pipeline_id, group_ids,)

    async def execute_audit_purge(self, pipeline_id: str, older_than_days=None, entity_ids=None) -> dict:
        """Purge the transactions audit ledger; see CoreHubClient."""
        logger.info(
            "Transactions audit purge requested pipeline=%s older_than_days=%s entities=%s",
            pipeline_id, older_than_days, entity_ids,
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_audit_purge, pipeline_id, older_than_days, entity_ids,)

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
        mode: str = VALIDATION_MODE_FULL,
    ) -> tuple:
        """Validate one entity through the CoreHub Validator; see CoreHubClient."""
        logger.info(
            "Validator execute pipeline=%s entity=%s reconcile=%s mode=%s",
            pipeline_id, entity_id, reconcile, mode,
        )
        loop = asyncio.get_running_loop()
        return await _in_executor(loop, self.client.execute_entity_validation,
            pipeline_id,
            entity_id,
            reconcile,
            mode,
        )


async def main_async():
    """Async main entry point for the script"""
    started_at = datetime.now(timezone.utc)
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
            pipeline_manager.update_job_status(
                success, None if success else "Action failed", started_at=started_at)
        
        # Exit with appropriate status code
        return 0 if success else 1
    except Exception as e:
        logger.error(f"Error executing action: {str(e)}")
        
        # Update job status if job ID is provided
        if args.job_id:
            pipeline_manager.update_job_status(False, str(e), started_at=started_at)
        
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

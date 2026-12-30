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

import asyncio
import logging
import logging.handlers
import os
import ssl
from typing import Optional

from gluesync_sdk import (
    GluesyncClient,
    GluesyncError,
    GluesyncConnectionError,
    GluesyncAuthenticationError,
    GluesyncLicenseError
)

from .path_resolver import resolve_gluesync_file
from .url_utils import normalize_corehub_host, DEFAULT_COREHUB_PORT

# Configure logging
# Ensure timestamps are always included in logs, even when run as a standalone script
log_level = getattr(logging, os.getenv('LOG_LEVEL', 'INFO'), logging.INFO)
log_dir = os.getenv('LOG_DIR', './logs')
os.makedirs(log_dir, exist_ok=True)
logging.basicConfig(
    level=log_level,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.handlers.RotatingFileHandler(
            filename=os.path.join(log_dir, "sdk_client.log"),
            maxBytes=100 * 1024 * 1024,  # 100MB per file
            backupCount=9  # 9 backup files + current = 10 files total (1GB max)
        )
    ],
    force=True  # Apply even if the root logger is already configured
)
# At DEBUG the websockets library logs the headers and frames of the SDK handshake, which carry the
# licence and the sign-in token: keep it at INFO, or at LOG_LEVEL when that is higher.
logging.getLogger("websockets").setLevel(max(log_level, logging.INFO))
# The INFO lines of the SDK's keystore loading are not free of secrets: only its warnings are kept.
logging.getLogger("gluesync_sdk.utils").setLevel(max(log_level, logging.WARNING))
logger = logging.getLogger(__name__)


def _module_endpoint_headers():
    return {
        "Module-Port": os.getenv("PORT", "1717"),
        "Module-Scheme": (
            "https"
            if os.getenv("SSL_ENABLED", "False").lower() in ("true", "1", "t")
            else "http"
        ),
    }


def _with_module_endpoint_headers(client):
    """Advertise Chronos's REST address on the SDK handshake."""
    original = client.get_connection_headers

    def get_connection_headers():
        headers = dict(original() or {})
        headers.update(_module_endpoint_headers())
        return headers

    client.get_connection_headers = get_connection_headers
    return client


class GluesyncSDKClient:
    """Singleton class for managing the Gluesync SDK client connection"""
    
    _instance = None
    _token = None
    _client = None
    _is_initialized = False
    _initializing = False
    # A forced re-login gave up: the old client is gone, so only a new login brings the link back.
    _relogin_failed = False
    # shutdown() ran: no login until allow_logins(), nothing would close its connection.
    _shut_down = False
    # The event loop the SDK lives on (the app's main loop): its WebSocket and ping task run there.
    _home_loop = None
    
    @classmethod
    def get_instance(cls):
        """Get the singleton instance"""
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance
    
    @property
    def token(self) -> Optional[str]:
        """Get the current JWT token"""
        return self._token
    
    @property
    def client(self) -> Optional[GluesyncClient]:
        """Get the Gluesync client instance"""
        return self._client
    
    @property
    def home_loop(self):
        """The event loop the SDK connection runs on, once initialize() ran there."""
        return self._home_loop

    @property
    def is_initialized(self) -> bool:
        """Check if the client is initialized"""
        return self._is_initialized

    @property
    def relogin_failed(self) -> bool:
        """True when a forced re-login failed and nothing is logging in again."""
        return self._relogin_failed and not self._is_initialized and not self._initializing
        
    @property
    def corehub_url(self) -> str:
        """Get the CoreHub URL after discovery"""
        if not self._client or not self._is_initialized:
            return None
            
        # Get the host and port from the client
        host = self._client.host
        port = self._client.port
        
        # Use the helper method to build the URL
        return self._build_corehub_url(host, port)
        
    def _build_corehub_url(self, host, port):
        """Build a proper CoreHub URL with the given host, port and SSL setting
        
        Args:
            host (str): The host name or IP address
            port (int): The port number
            
        Returns:
            str: The formatted CoreHub URL
        """
        if not host:
            return None
            
        # Use default port if None
        if port is None:
            port = 1717
            
        scheme = "https" if os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't') else "http"
        return f"{scheme}://{host}:{port}"
    
    async def initialize(self, force_reconnect: bool = False):
        """Initialize the Gluesync client with indefinite retries and exponential backoff

        The method will retry indefinitely with exponential backoff starting at 1 second,
        doubling each time up to 30 seconds, then resetting back to 1 second.

        Args:
            force_reconnect: When True, disconnect and discard the existing client
                so a fresh login handshake is performed. This is used by the 401
                retry path in CoreHubClient to recover from stale/invalidated tokens.
        """
        if self._shut_down:
            logger.info("Chronos is shutting down: not logging in to CoreHub")
            return
        if not force_reconnect and (self._home_loop is None or self._home_loop.is_closed()):
            self._home_loop = asyncio.get_running_loop()
        if force_reconnect:
            await self._discard_client()
            # Another login may have started during that disconnect: two clients would stay connected.
            while self._client is not None:
                await self._discard_client()
            if self._shut_down:
                logger.info("Shut down during a forced re-login: not logging in again")
                return
        elif self._initializing:
            logger.info("Gluesync SDK client is already initializing, skipping duplicate initialization call")
            return

        self._initializing = True
        client = None
        try:
            if self._is_initialized and self._token:
                logger.info("Gluesync SDK client already initialized with valid token")
                return
            elif self._is_initialized and not self._token:
                logger.warning("SDK client marked as initialized but no token available - reinitializing")
                self._is_initialized = False

            # If client already exists and is active (connected or reconnecting), do not re-create it
            if self._client and (self._client.is_connected or getattr(self._client, '_reconnecting', False)):
                logger.info("SDK client already exists and is connected or reconnecting, skipping recreation")
                if self._client.is_connected and not self._token:
                    self._token = self._client.token
                    if self._token:
                        self._is_initialized = True
                return

            ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
            ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
            logger.info(f"SSL is {'enabled' if ssl_enabled else 'disabled'}")

            host, port = self._resolve_host_and_port(ssl_enabled)
            license_file_path = self._resolve_license_file()
            security_config = self._resolve_security_config(ssl_enabled)

            client_args = self._build_client_args(
                host, port, ssl_enabled, ssl_skip_verify,
                license_file_path, security_config,
            )

            client = _with_module_endpoint_headers(GluesyncClient(**client_args))
            self._client = client
            self._setup_event_handlers()

            protocol = 'https' if ssl_enabled else 'http'
            await self._connect_with_retry(host, port, protocol)

            await self._wait_for_token(client)
        except Exception:
            if client is None or self._client is client:
                # Only a login that succeeds clears it (_on_connected).
                self._relogin_failed = self._relogin_failed or force_reconnect
            raise
        finally:
            # A login that a newer one replaced leaves the newer one's state alone.
            if client is None or self._client is client:
                self._initializing = False

    async def _discard_client(self):
        """Clear the login state and disconnect the existing client for good.

        The client is disconnected even when its connection is lost: the SDK is then retrying in
        the background, and would open a second Core Hub connection next to the new client's.
        """
        client, self._client = self._client, None
        self._token = None
        self._is_initialized = False
        self._initializing = False
        if client is None:
            return
        # What the old client still reports must not touch the state of the next one.
        client.on_connected = None
        client.on_disconnected = None
        client.on_error = None
        await self._disconnect_quietly(client)

    @staticmethod
    async def _disconnect_quietly(client):
        """Disconnect a client nobody uses any more; an error is logged, not raised."""
        logger.info("Disconnecting the SDK client from CoreHub...")
        try:
            await client.disconnect()
        except Exception:
            logger.exception("Error disconnecting the SDK client")

    def _resolve_host_and_port(self, ssl_enabled):
        """Parse host and port from GLUESYNC_HOST, falling back to UDP discovery."""
        host = None
        port = None
        gluesync_host = os.getenv('GLUESYNC_HOST', '')
        if not gluesync_host:
            logger.info("No CoreHub URL provided, will use UDP discovery instead")
            return host, port

        logger.info(f"GLUESYNC_HOST environment variable set to: {gluesync_host}")
        normalized_host, normalized_port, normalized_url = normalize_corehub_host(
            gluesync_host, ssl_enabled, DEFAULT_COREHUB_PORT,
        )
        if normalized_host:
            host = normalized_host
            port = normalized_port
            if normalized_url and normalized_url != gluesync_host:
                os.environ['GLUESYNC_HOST'] = normalized_url
                logger.info(f"Normalized GLUESYNC_HOST to: {normalized_url}")
        else:
            logger.warning("Unable to parse GLUESYNC_HOST value, falling back to discovery")
        return host, port

    def _resolve_license_file(self):
        """Resolve the license file path, warning if not found."""
        license_file_path, license_exists = resolve_gluesync_file(
            'GLUESYNC_LICENSE_FILE', 'gs-license.dat'
        )
        if not license_exists:
            logger.warning(
                "License file not found at %s (including legacy fallbacks), will attempt to proceed without it",
                license_file_path,
            )
        return license_file_path

    def _resolve_security_config(self, ssl_enabled):
        """Resolve the security config path, only when SSL is enabled."""
        config_path, config_exists = resolve_gluesync_file(
            'GLUESYNC_SECURITY_CONFIG', 'security-config.json'
        )
        if ssl_enabled:
            if config_exists:
                logger.info(f"Using security config from: {config_path}")
                return config_path
            logger.warning(
                "Security config file not found at %s (including legacy fallbacks), will use default settings",
                config_path,
            )
            return None
        if config_exists:
            logger.info(
                "Security config found at %s but SSL is disabled - ignoring security config",
                config_path,
            )
        return None

    def _build_client_args(self, host, port, ssl_enabled, ssl_skip_verify,
                           license_file_path, security_config):
        """Build the GluesyncClient constructor arguments and log them."""
        protocol = 'https' if ssl_enabled else 'http'
        logger.info(f"Creating GluesyncClient with:")
        logger.info(f"  - host: {host}")
        logger.info(f"  - port: {port if port is not None else DEFAULT_COREHUB_PORT}")
        logger.info(f"  - protocol: {protocol}")
        logger.info(f"  - use_ssl: {ssl_enabled}")
        logger.info(f"  - verify_ssl: {not ssl_skip_verify}")
        logger.info(f"  - security_config: {security_config}")
        logger.info(f"  - module_tag: {os.getenv('GLUESYNC_MODULE_TAG', 'chronos')}")
        logger.info(f"  - module_api_port: {os.getenv('PORT', '1717')}")
        logger.info(f"  - module_api_scheme: {protocol}")

        client_args = {
            'host': host,
            'port': port if port is not None else 1717,
            'license_file_path': license_file_path,
            'module_tag': os.getenv('GLUESYNC_MODULE_TAG', 'chronos'),
            'use_ssl': ssl_enabled,
            'security_config': security_config,
            'verify_ssl': not ssl_skip_verify,
            'ping_interval': 5.0,
            'timeout': 10.0,
            'discovery_start_port': 1717,
            'discovery_port_range': 10,
        }

        safe_args = client_args.copy()
        if safe_args.get('security_config'):
            safe_args['security_config'] = '[REDACTED]'
        logger.info(f"Initializing GluesyncClient with args: {safe_args}")
        return client_args

    def _setup_event_handlers(self):
        """Attach connection event handlers to the SDK client."""
        self._client.on_connected = self._on_connected
        self._client.on_disconnected = self._on_disconnected
        self._client.on_error = self._on_error

    async def _connect_with_retry(self, host, port, protocol):
        """Connect to CoreHub with indefinite retry and exponential backoff.

        Stops when the client is discarded meanwhile (a forced re-login, a shutdown): whoever
        discarded it takes care of the next login.
        """
        client = self._client
        retry_count = 0
        backoff_delay = 1
        max_backoff = 30
        cycle_count = 0

        while self._client is client:
            try:
                await self._connect_once(client, host, port, protocol, retry_count, cycle_count)
                break
            except GluesyncConnectionError as e:
                if self._client is not client:
                    break
                retry_count += 1
                logger.warning(f"Connection attempt {retry_count} failed: {e}")
                logger.info(f"Waiting {backoff_delay} seconds before next retry...")
                await asyncio.sleep(backoff_delay)
                backoff_delay = min(backoff_delay * 2, max_backoff)
                if backoff_delay >= max_backoff:
                    backoff_delay = 1
                    cycle_count += 1
                    logger.info(f"Completed backoff cycle {cycle_count}, resetting delay to 1 second")
            except (GluesyncLicenseError, GluesyncAuthenticationError) as e:
                logger.exception(f"{type(e).__name__}: {e}")
                raise

        if self._client is not client:
            # Discarded during UDP discovery, the SDK had no connection to stop yet: it connected
            # anyway. For a client that is not connected this does nothing.
            await self._disconnect_quietly(client)

    async def _connect_once(self, client, host, port, protocol, retry_count, cycle_count):
        """Connect to the configured host, or to the one UDP discovery finds."""
        if host and port:
            await self._connect_direct(client, host, port, protocol, retry_count, cycle_count)
        else:
            await self._connect_discovery(client, retry_count, cycle_count)

    async def _connect_direct(self, client, host, port, protocol, retry_count, cycle_count):
        """Connect using a known host and port."""
        if retry_count == 0:
            logger.info(f"Connecting to CoreHub at {protocol}://{host}:{port}...")
        else:
            logger.info(f"Retry {retry_count} (cycle {cycle_count}) connecting to CoreHub at {protocol}://{host}:{port}...")
        await client.connect()

    async def _connect_discovery(self, client, retry_count, cycle_count):
        """Connect using UDP discovery."""
        if retry_count > 0:
            logger.info(f"Retry {retry_count} (cycle {cycle_count}) for UDP discovery...")
        else:
            logger.info("Starting UDP discovery to find CoreHub...")
        await client.connect()
        if client.host:
            logger.info("UDP discovery successful! Found CoreHub at %s:%s", client.host, client.port)
            corehub_url = self._build_corehub_url(client.host, client.port)
            logger.info("Updated CoreHub URL to %s", corehub_url)
        else:
            raise GluesyncConnectionError("UDP discovery did not find a CoreHub")

    async def _wait_for_token(self, client):
        """Wait for the SDK token to arrive after connection, with a timeout.

        When a newer login replaced this one, its token is what the caller gets, and the shared
        state is left to that login.
        """
        connection_timeout = 10
        token_check_interval = 0.5
        total_wait = 0

        while total_wait < connection_timeout and not self._token and not self._shut_down:
            await asyncio.sleep(token_check_interval)
            total_wait += token_check_interval
            logger.debug(f"Waiting for token... ({total_wait}s/{connection_timeout}s)")

        if self._client is not client:
            if not self._token and not self._shut_down:
                raise GluesyncAuthenticationError(
                    "This login was replaced by a newer one, which has no token yet"
                )
            logger.info("This login to CoreHub was replaced by a newer one or by a shutdown")
        elif self._token:
            self._is_initialized = True
            logger.info("Gluesync SDK client initialized successfully with token")
        else:
            self._is_initialized = False
            logger.error("SDK client connected but no token received within timeout")
            raise GluesyncAuthenticationError("No authentication token received after connection")
    
    def allow_logins(self):
        """Let initialize() log in again after a shutdown(); called by the application's startup."""
        self._shut_down = False

    async def shutdown(self):
        """Disconnect the client for good; initialize() does nothing until allow_logins()."""
        self._shut_down = True
        await self._discard_client()
    
    async def _on_connected(self, token):
        """
        Handle the connected event.
        
        Args:
            token: The JWT token received from the server
        """
        if token:
            self._token = token
            self._relogin_failed = False
            self._is_initialized = True  # Mark as initialized when connected
            logger.info(f"Connected to CoreHub successfully! Token received and stored.")
        else:
            logger.error("Connected to CoreHub but no token provided in callback")
            self._token = None
            self._is_initialized = False
    
    async def _on_disconnected(self, reason):
        """
        Handle a lost connection (an intentional disconnect does not get here).
        
        Args:
            reason: The reason for disconnection
        """
        logger.warning(f"Disconnected from CoreHub: {reason}")
        
        # Clear authentication state
        old_token = self._token
        self._token = None
        self._is_initialized = False
        
        if old_token:
            logger.info("Previous authentication token invalidated")
        
        # Note: The SDK handles reconnection internally, so we don't need to start a reconnection task
        logger.info("SDK will handle reconnection automatically")
    
    async def _on_error(self, error):
        """
        Handle the error event.
        
        Args:
            error: The exception that occurred
        """
        logger.error(f"Error in connection: {error}")
        
        # Reset token and initialization state
        self._token = None
        self._is_initialized = False
        
        # Note: The SDK handles reconnection internally, so we don't need custom reconnection logic
        logger.info("Connection error occurred - SDK will handle reconnection automatically")
    
    # Note: Callback methods for on_reconnecting, on_reconnected, and on_token_updated
    # have been removed as they are not supported by the current SDK version.
    # The SDK handles reconnection internally and updates tokens through the on_connected callback.
        
    # Note: Custom reconnection methods have been removed as the SDK handles
    # reconnection internally. The SDK will automatically attempt to reconnect
    # when the connection is lost and will call the on_connected callback
    # when reconnection is successful.
        
# Create a global instance for easy import
gluesync_sdk_client = GluesyncSDKClient.get_instance()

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
import random
from typing import Optional

from gluesync_sdk import (
    GluesyncClient,
    GluesyncConnectionError,
    GluesyncAuthenticationError,
    GluesyncError,
    GluesyncLicenseError,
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

# How the SDK says that CoreHub cannot be reached or refuses the login: the message says it all
EXPECTED_LOGIN_ERRORS = (
    GluesyncError, GluesyncConnectionError, GluesyncAuthenticationError, GluesyncLicenseError, asyncio.TimeoutError,
)
# The wait between two login attempts doubles from the first value to the second. There is no last attempt.
FIRST_RETRY_DELAY_SECONDS = 1
# The longest wait is well below RELOGIN_WAIT_SECONDS: a run that comes due when CoreHub is back sees an attempt.
MAX_RETRY_DELAY_SECONDS = 20
# With UDP discovery the attempt itself takes long: CoreHub broadcasts its address every 6 seconds or more
MAX_DISCOVERY_RETRY_DELAY_SECONDS = 10
# The SDK bounds its own steps (the longest, UDP discovery, takes 15 seconds): this ends an attempt that hangs anyway
ATTEMPT_TIMEOUT_SECONDS = 60
# Longer than the 10 seconds after which websockets drops a connection whose close is not answered:
# cut short before that, the disconnection would leave the socket open
DISCONNECT_TIMEOUT_SECONDS = 15
# How long a caller of a forced login waits for it. The login itself goes on.
RELOGIN_WAIT_SECONDS = 25
RELOGIN_POLL_SECONDS = 0.5
# The SDK restores a lost connection with the settings and certificates its client was created with.
# After this long a new client, which reads them again, takes over as soon as somebody needs the login.
# By then the waits of the SDK can be longer than RELOGIN_WAIT_SECONDS too.
SDK_RECONNECTION_PATIENCE_SECONDS = 30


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
    # The one login in progress, or the last one. Kept here also because the loop holds only a weak reference.
    _login_task = None
    # The first error of that login that is not about reaching CoreHub (a missing licence, a keystore), for its caller.
    _login_refused = None
    # Why the last attempt of that login failed, for the runs that wait for it in vain.
    _last_login_error = None
    # The last disconnection of a client that the login replaced.
    _disconnect_task = None
    # When the connection was lost (event loop time), until there is a new one.
    _lost_at = None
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
    def needs_login(self) -> bool:
        """True when Chronos lost its login to CoreHub and nothing is bringing it back.

        Also when the connection ended without a word from the SDK: the token is then still here,
        and CoreHub can still accept it.
        """
        return (
            self._login_task is not None
            and not self._shut_down
            and not (self._is_initialized and self._token and self._client and self._client.is_connected)
            and not self._is_connecting
        )

    @property
    def _is_logging_in(self) -> bool:
        """True while the login task runs. One left on an event loop that stopped never ends."""
        task = self._login_task
        return task is not None and not task.done() and task.get_loop().is_running()

    @property
    def _is_connecting(self) -> bool:
        """True while a login, or the SDK's own reconnection, is on its way to a connection."""
        if self._is_logging_in:
            return True
        client = self._client
        if client is None or client.is_connected or not getattr(client, '_reconnecting', False):
            return False
        now = asyncio.get_running_loop().time()
        if self._lost_at is None:
            # The SDK reconnects without having said so: its time counts from here
            self._lost_at = now
        return now - self._lost_at < SDK_RECONNECTION_PATIENCE_SECONDS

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
    
    async def initialize(self, force_reconnect: bool = False, rejected_token: Optional[str] = None):
        """Log in to CoreHub, unless Chronos is logged in or on its way to be.

        There is one login at a time, whoever asks for it: a second one would open a second
        connection next to the first, or start its waits again. It retries until it succeeds or
        shutdown() is called, whatever makes an attempt fail.

        Without force_reconnect this returns when the login it started succeeds, and at once when
        there is nothing to start. It raises the first error that is not about reaching CoreHub (a
        missing licence, a keystore that cannot be read), so that the startup goes on without
        CoreHub. The login goes on too. A licence that CoreHub refuses is not such an error: the
        SDK reports it as a connection that failed.

        Args:
            force_reconnect: When True, replace a connection that looks healthy, because CoreHub
                refused its token or does not answer. A login or an SDK reconnection already in
                progress is waited for, not replaced.
            rejected_token: The token CoreHub refused. When another caller has replaced it
                already, the new login is kept.

        Raises:
            GluesyncConnectionError: A forced login has not succeeded within RELOGIN_WAIT_SECONDS.
                It goes on in the background.
        """
        if self._shut_down:
            logger.info("Chronos is shutting down: not logging in to CoreHub")
            return
        loop = asyncio.get_running_loop()
        home = self._home_loop
        if home is not None and home is not loop and home.is_running():
            # The connection belongs to the loop that opens it, and so does the state here
            await asyncio.wrap_future(
                asyncio.run_coroutine_threadsafe(self.initialize(force_reconnect, rejected_token), home)
            )
            return
        if not force_reconnect and (home is None or home.is_closed()):
            self._home_loop = loop

        if force_reconnect:
            self.request_login(rejected_token)
            await self._wait_for_relogin(rejected_token)
            return
        if self._is_connecting:
            logger.info("Already logging in to CoreHub, not starting a second login")
            return
        if self._is_initialized and self._token:
            logger.info("Gluesync SDK client already initialized with valid token")
            return
        if self._client and self._client.is_connected and self._client.token:
            logger.info("SDK client is connected already, using its token")
            self._logged_in(self._client.token)
            return
        # Not awaited itself: a caller that is cancelled must not cancel the login of the others
        login = self._start_login()
        refused = self._login_refused
        await asyncio.wait({login, refused}, return_when=asyncio.FIRST_COMPLETED)
        if refused.done():
            raise refused.result()

    def request_login(self, rejected_token: Optional[str] = None):
        """Start a forced login without waiting for it, unless one is in progress or not needed any more.

        To be called on the event loop the SDK lives on.
        """
        if self._shut_down or self._is_connecting or self._has_other_token(rejected_token):
            return
        self._start_login()

    def _has_other_token(self, rejected_token):
        """True when there is a token that CoreHub is not known to refuse."""
        return bool(
            rejected_token is not None and self._is_initialized
            and self._token and self._token != rejected_token
        )

    async def _wait_for_relogin(self, rejected_token):
        """Wait until the login in progress brings a token, for RELOGIN_WAIT_SECONDS at most."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + RELOGIN_WAIT_SECONDS
        while not self._shut_down:
            if self._has_other_token(rejected_token):
                return
            if not self._is_connecting:
                if self._is_initialized and self._token:
                    return
                # The reconnection waited for has ended without a connection
                self._start_login()
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise self._no_login_in_time()
            pause = min(RELOGIN_POLL_SECONDS, remaining)
            if self._is_logging_in:
                await asyncio.wait({self._login_task}, timeout=pause)
            else:
                await asyncio.sleep(pause)

    def _no_login_in_time(self):
        """The error of a caller that waited for a login in vain, with the reason of the last attempt."""
        error = self._last_login_error
        reason = f". Last attempt: {type(error).__name__}: {error}" if error else ""
        return GluesyncConnectionError(
            f"Not logged in to CoreHub after {RELOGIN_WAIT_SECONDS} seconds, still trying{reason}"
        )

    def _start_login(self):
        """Replace the current client, if any, with one that logs in. Returns the login task.

        The state is cleared here, before anything is awaited: from this moment every other caller
        finds a login in progress and no token.
        """
        if self._login_task is not None and not self._login_task.done():
            # On a loop that stopped (see _is_logging_in): it must not go on if that loop runs again
            if not self._login_task.get_loop().is_closed():
                self._login_task.cancel()
        # Started here, not in the login: a shutdown can cancel that before its first step
        disconnection = self._retire(self._take_client())
        loop = asyncio.get_running_loop()
        self._login_refused = loop.create_future()
        self._last_login_error = None
        self._login_task = loop.create_task(self._login(disconnection, self._login_refused))
        return self._login_task

    async def _login(self, disconnection, refused):
        """Wait until the replaced client is disconnected, then try to connect until it succeeds or Chronos stops.

        Each attempt has a client of its own, so it uses the licence, the security config and the
        certificates as they are now.
        """
        await asyncio.shield(disconnection)
        failures = 0
        last_unexpected = None
        while not self._shut_down:
            try:
                await self._attempt_login(refused)
                return
            except Exception as error:
                # Also when an attempt fails, the SDK can have started to reconnect on its own
                await asyncio.shield(self._retire(self._take_client()))
                if self._shut_down:
                    return
                self._last_login_error = error
                failures += 1
                delay = self._retry_delay(failures)
                # The stack trace of an unexpected error, once: the attempts go on for as long as it lasts
                unexpected = None if isinstance(error, EXPECTED_LOGIN_ERRORS) else repr(error)
                show_trace = unexpected is not None and unexpected != last_unexpected
                last_unexpected = unexpected
                logger.warning(
                    "Login attempt %d to CoreHub failed (%s: %s). Next one in %.1f seconds",
                    failures, type(error).__name__, error, delay, exc_info=show_trace,
                )
            await asyncio.sleep(delay)

    @staticmethod
    def _retry_delay(failures):
        """Seconds to wait after this many failed attempts."""
        maximum = MAX_RETRY_DELAY_SECONDS if os.getenv('GLUESYNC_HOST') else MAX_DISCOVERY_RETRY_DELAY_SECONDS
        longest = min(FIRST_RETRY_DELAY_SECONDS * 2 ** min(failures - 1, 10), maximum)
        # Partly random: the modules of a CoreHub that comes back do not all call it at once
        return longest * random.uniform(0.5, 1)

    async def _attempt_login(self, refused):
        """Create a client and connect it. Raises when it does not end with a live connection and a token.

        An error that is not about reaching CoreHub is also the result of `refused`, the first time.
        """
        try:
            client = self._create_client()
        except Exception as error:
            # Whatever its class: the SDK reports a keystore it cannot read as a connection error
            self._refuse(refused, error)
            raise
        try:
            await self._connect(client)
        except (GluesyncConnectionError, asyncio.TimeoutError):
            raise
        except Exception as error:
            self._refuse(refused, error)
            raise

    @staticmethod
    def _refuse(refused, error):
        if not refused.done():
            refused.set_result(error)

    async def _connect(self, client):
        self._client = client
        if client.host:
            logger.info("Connecting to CoreHub at %s:%s...", client.host, client.port)
        else:
            logger.info("Starting UDP discovery to find CoreHub...")
        token = await asyncio.wait_for(client.connect(), timeout=ATTEMPT_TIMEOUT_SECONDS)
        if self._shut_down:
            # shutdown() has disconnected this client already, when there was no connection to close yet
            await self._disconnect_quietly(client)
            return
        if not client.host:
            raise GluesyncConnectionError("UDP discovery did not find a CoreHub")
        if not client.is_connected:
            raise GluesyncConnectionError("The connection was lost right after the login")
        token = token or client.token
        if not token:
            raise GluesyncAuthenticationError("No authentication token received after connection")
        self._logged_in(token)
        logger.info(
            "Gluesync SDK client initialized successfully with token (CoreHub at %s)",
            self._build_corehub_url(client.host, client.port),
        )

    def _logged_in(self, token):
        """Store the token of a live connection."""
        self._token = token
        self._is_initialized = True
        self._lost_at = None

    def _create_client(self):
        """Create an SDK client from the environment and the files as they are now."""
        ssl_enabled = os.getenv('SSL_ENABLED', 'False').lower() in ('true', '1', 't')
        ssl_skip_verify = os.getenv('SSL_SKIP_VERIFY', 'False').lower() in ('true', '1', 't')
        host, port = self._resolve_host_and_port(ssl_enabled)
        client = _with_module_endpoint_headers(GluesyncClient(**self._build_client_args(
            host, port, ssl_enabled, ssl_skip_verify,
            self._resolve_license_file(), self._resolve_security_config(ssl_enabled),
        )))
        client.on_connected = self._on_connected
        client.on_disconnected = self._on_disconnected
        client.on_error = self._on_error
        return client

    def _take_client(self):
        """Clear the login state and return the client it belonged to, if any, to be disconnected.

        It has to be disconnected even when its connection is lost: the SDK is then retrying in the
        background, and would open a second CoreHub connection next to the new client's.
        """
        client, self._client = self._client, None
        self._token = None
        self._is_initialized = False
        self._lost_at = None
        if client is not None:
            # What the old client still reports must not touch the state of the next one.
            client.on_connected = None
            client.on_disconnected = None
            client.on_error = None
        return client

    def _retire(self, client):
        """Start to disconnect a client that the login replaces, if there is one. Returns the task.

        To be awaited through a shield: a shutdown cancels the login, not this, or the connection
        would stay open.
        """
        self._disconnect_task = asyncio.ensure_future(self._disconnect_quietly(client))
        return self._disconnect_task

    @staticmethod
    async def _disconnect_quietly(client):
        """Disconnect a client nobody uses any more; an error is logged, not raised."""
        if client is None:
            return
        logger.info("Disconnecting the SDK client from CoreHub...")
        try:
            await asyncio.wait_for(client.disconnect(), timeout=DISCONNECT_TIMEOUT_SECONDS)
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

    def allow_logins(self):
        """Let initialize() log in again after a shutdown(); called by the application's startup."""
        self._shut_down = False

    async def shutdown(self):
        """Disconnect the client for good; initialize() does nothing until allow_logins()."""
        self._shut_down = True
        if self._is_logging_in:
            self._login_task.cancel()
            # It ends at once; the bound is for an SDK that holds the cancellation back
            await asyncio.wait({self._login_task}, timeout=1)
        await self._disconnect_quietly(self._take_client())
        if self._disconnect_task is not None and not self._disconnect_task.done():
            # The client that the login was replacing. The caller bounds the whole shutdown.
            await asyncio.wait({self._disconnect_task})
    
    def _forget_token(self):
        """Clear the token of a lost connection, and remember since when it is lost."""
        self._token = None
        self._is_initialized = False
        if self._lost_at is None:
            self._lost_at = asyncio.get_running_loop().time()

    async def _on_connected(self, token):
        """
        Handle the connected event.
        
        Args:
            token: The JWT token received from the server
        """
        if token:
            self._logged_in(token)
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
        self._forget_token()
        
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
        self._forget_token()
        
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

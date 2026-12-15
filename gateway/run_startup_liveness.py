"""Startup loop guards and crash-dump hooks, separate from the gateway startup coordinator."""
import asyncio
import faulthandler
import logging
import os
import signal

from gateway.run_shutdown import _log_suppressed
from gateway.shutdown_watchdog import (
    DEFAULT_LOOP_WATCHDOG_INTERVAL_S, DEFAULT_LOOP_WATCHDOG_MAX_STRIKES,
    DEFAULT_LOOP_WATCHDOG_TIMEOUT_S,
)

logger = logging.getLogger("gateway.run")


def start_loop_liveness_guards(self, loop: asyncio.AbstractEventLoop) -> None:
    """Arm the selector floor and out-of-loop watchdog before adapters. Disabled entirely with
    ``gateway.loop_watchdog: false`` in config.yaml (config-only knob).

    See #69089.
    """
    from gateway.shutdown_watchdog import _arm_loop_floor_timer, start_loop_liveness_watchdog
    from gateway.run import _load_gateway_config
    from hermes_state_loop_guard import install_from_config
    install_from_config(_load_gateway_config())  # gateway.sessiondb_loop_guard (debug, default off)
    config = getattr(self, "config", None)
    if config is not None and not getattr(config, "loop_watchdog", True):
        return
    if getattr(self, "_loop_floor_timer_handle", None) is None:
        with _log_suppressed(logging.DEBUG, "Failed to arm gateway loop floor timer", exc_info=True):
            self._loop_floor_timer_handle = _arm_loop_floor_timer(loop)
    watchdog = getattr(self, "_loop_liveness_watchdog", None)
    if watchdog is None or not watchdog.is_alive():
        try:
            # getattr defaults cover config=None test paths; loaded values are already clamped.
            self._loop_liveness_watchdog = start_loop_liveness_watchdog(
                loop,
                probe_interval=float(getattr(
                    config, "loop_watchdog_probe_interval_s", DEFAULT_LOOP_WATCHDOG_INTERVAL_S
                )),
                probe_timeout=float(getattr(
                    config, "loop_watchdog_probe_timeout_s", DEFAULT_LOOP_WATCHDOG_TIMEOUT_S
                )),
                max_strikes=int(getattr(
                    config, "loop_watchdog_max_strikes", DEFAULT_LOOP_WATCHDOG_MAX_STRIKES
                )),
            )
        except Exception:
            logger.debug("Failed to start gateway loop liveness watchdog", exc_info=True)


def open_faulthandler_log(self):
    """Open (append) ``<log_dir>/gateway_faulthandler.log``, creating the directory."""
    from gateway.run import get_hermes_home
    log_dir = getattr(self.config, "log_dir", None) or os.path.join(str(get_hermes_home()), "logs")
    os.makedirs(log_dir, exist_ok=True)
    return open(os.path.join(log_dir, "gateway_faulthandler.log"), "a", encoding="utf-8")  # windows-footgun: ok (append log writer, not a read)


def install_faulthandler(self) -> None:
    """Enable faulthandler (stderr or a log file) plus the SIGUSR2 stack-dump hook."""
    # sys.stderr may be None (Windows VBS / pythonw / detached service): fall back to a log file.
    try:
        # Enable faulthandler for stack dumps on freezes/crashes (#70344). Falls back to a log file when
        # sys.stderr is None (Windows VBS / pythonw / detached service) — otherwise the gateway would
        # die here and take every adapter offline. See #71671.
        faulthandler.enable()
    except (RuntimeError, ValueError, OSError):
        with _log_suppressed(logging.DEBUG, "faulthandler.enable() unavailable", exc_info=True):
            faulthandler.enable(file=open_faulthandler_log(self), all_threads=True)
    # SIGUSR2 stack dump to file for service managers that drop stderr; POSIX-only.
    # chain=False: SIGUSR2's default disposition is "terminate", so chaining to it
    # dumps the stacks and then kills the gateway the operator was trying to inspect.
    _sigusr2 = getattr(signal, "SIGUSR2", None)
    if _sigusr2 is not None and hasattr(faulthandler, "register"):
        with _log_suppressed(logging.DEBUG, "Could not set up faulthandler file logging", exc_info=True):
            faulthandler.register(
                _sigusr2, file=open_faulthandler_log(self), all_threads=True, chain=False,
            )

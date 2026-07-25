"""
Logging configuration for the ELT pipeline.

All module-level loggers should be created with::

    from src.utils.logger import setup_logger
    logger = setup_logger(__name__)

This ensures every logger is a named child of the ``src`` root logger,
enabling unified handler configuration (console + file) while preserving
per-module filtering via standard Python logging hierarchy.
"""

import logging
import sys

from ..config import ROOT_DIR, settings


LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_ROOT_LOGGER_NAME = "src"


def _configure_root_logger() -> None:
    """
    Attach console and (optionally) file handlers to the ``src`` root logger.

    Called once the first time ``setup_logger`` is invoked. Subsequent calls
    are no-ops because the handlers guard prevents duplication.
    """
    root = logging.getLogger(_ROOT_LOGGER_NAME)

    if root.handlers:
        return  # Already configured

    level = getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO)
    root.setLevel(level)

    formatter = logging.Formatter(LOG_FORMAT, DATE_FORMAT)

    # --- Console handler ---
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)
    root.addHandler(console_handler)

    # --- File handler (optional) ---
    if settings.LOG_FILE_PATH:
        log_path = ROOT_DIR / settings.LOG_FILE_PATH
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        root.addHandler(file_handler)


def setup_logger(name: str) -> logging.Logger:
    """
    Return a configured ``logging.Logger`` for the given module name.

    Configures the ``src`` root logger with console and file handlers on first
    call. All child loggers (e.g. ``src.extract.postgres``) inherit these
    handlers automatically through Python's logging propagation.

    Args:
        name: Logger name, typically ``__name__`` of the calling module.

    Returns:
        A ``logging.Logger`` instance ready for use.

    Example::

        from src.utils.logger import setup_logger
        logger = setup_logger(__name__)
        logger.info("Module loaded.")
    """
    _configure_root_logger()
    return logging.getLogger(name)


# ---------------------------------------------------------------------------
# Backward-compatible alias — prefer setup_logger(__name__) in new code
# ---------------------------------------------------------------------------
app_logger = setup_logger(_ROOT_LOGGER_NAME)
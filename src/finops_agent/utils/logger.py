import logging
import sys

_configured = False


def setup_logging(level: int = logging.INFO) -> None:
    """Configure logging once for the whole app. Safe to call multiple times."""
    global _configured
    if _configured:
        return

    logging.basicConfig(
        level=level,
        format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
        force=True,
    )
    _configured = True


def get_logger(name: str) -> logging.Logger:
    """Return the shared logger for a module, configuring logging if needed."""
    setup_logging()
    return logging.getLogger(name)
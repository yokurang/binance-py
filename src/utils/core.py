import logging
import sys
from datetime import datetime, timezone


def setup_logger(name: str, log_level=logging.INFO) -> logging.Logger:
    """
    Defines a logger with the provided name and level
    """

    logger = logging.getLogger(name)
    logger.setLevel(log_level)

    handler = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter("[%(name)s] %(asctime)s [%(levelname)s] %(message)s")
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def ts_us_to_str(ts_us: int) -> str:
    dt = datetime.fromtimestamp(ts_us / 1_000_000, tz=timezone.utc)
    return dt.strftime("%Y%m%d_%H-%M-%S_%f")

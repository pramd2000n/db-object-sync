import logging
from pathlib import Path


def get_logger():
    log_dir = Path("../logs")
    log_dir.mkdir(exist_ok=True)

    log_file = log_dir / "sync.log"

    logger = logging.getLogger("sync_logger")

    if not logger.handlers:
        logger.setLevel(logging.INFO)

        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
        file_handler.setFormatter(formatter)

        logger.addHandler(file_handler)

    return logger
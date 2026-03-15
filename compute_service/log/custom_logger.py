import logging.config
import json
from pathlib import Path


class CustomLogger:
    def __init__(self):
        base_dir = Path(__file__).parent.parent
        config_file = base_dir / "logging_config" / "config.json"
        log_dir = base_dir / "logs"
        log_dir.mkdir(exist_ok=True)
        with open(config_file) as f:
            config = json.load(f)
        config["handlers"]["file"]["filename"] = str(log_dir / "compute_service.log")
        logging.config.dictConfig(config)
        self.logger = logging.getLogger("compute_service_logger")

    def debug(self, message):
        self.logger.debug(message)

    def info(self, message):
        self.logger.info(message)

    def warning(self, message):
        self.logger.warning(message)

    def error(self, message):
        self.logger.error(message)

    def critical(self, message):
        self.logger.critical(message)

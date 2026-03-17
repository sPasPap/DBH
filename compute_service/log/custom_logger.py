import logging.config
import json
from pathlib import Path
from enum import Enum


class Type(Enum):
    SERVER = 1
    CLIENT = 2


class CustomLogger:
    def __init__(self, typ: Type):
        base_dir = Path(__file__).parent.parent
        config_file = base_dir / "logging_config" / "config.json"
        log_dir = base_dir / "logs"
        log_dir.mkdir(exist_ok=True)

        with open(config_file) as f:
            config = json.load(f)

        config["handlers"]["file_server"]["filename"] = str(log_dir / "compute_service_server.log")
        config["handlers"]["file_client"]["filename"] = str(log_dir / "compute_service_client.log")

        logging.config.dictConfig(config)
        if typ == Type.SERVER:
            self.logger = logging.getLogger("server")
        elif typ == Type.CLIENT:
            self.logger = logging.getLogger("client")
        else:
            raise ValueError("Invalid logger type specified. Use Type.SERVER or Type.CLIENT.")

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

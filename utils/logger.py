import logging
import os
import sys

# Nível customizado entre INFO (20) e WARNING (30) para marcar operações concluídas com sucesso
SUCCESS = 25
logging.addLevelName(SUCCESS, "SUCCESS")

def _success(self, message, *args, **kwargs):
    if self.isEnabledFor(SUCCESS):
        self._log(SUCCESS, message, args, **kwargs)

logging.Logger.success = _success

def _resolve_level() -> int:
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    return logging.getLevelNamesMapping().get(level_name, logging.INFO)

def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)

    # Evita handlers duplicados quando o mesmo logger é obtido mais de uma vez
    if not logger.handlers:
        logger.setLevel(_resolve_level())

        formatter = logging.Formatter(
            fmt='%(asctime)s | %(levelname)-7s | %(name)s | %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )

        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(formatter)

        logger.addHandler(console_handler)
        logger.propagate = False

    return logger

"""
Configuração centralizada de logging do pipeline (RF - auditoria de execução).

Cada módulo do pipeline chama `get_logger(__name__)` para obter um logger
que grava simultaneamente:
  - no console (útil ao rodar localmente ou ver o log de uma task no Airflow);
  - no arquivo logs/pipeline.log (histórico persistente para auditoria).
"""

import logging
import sys

from config.settings import LOG_FILE

_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_configured = False


def _configure_root_logger() -> None:
    global _configured
    if _configured:
        return

    formatter = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)

    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(file_handler)
    root.addHandler(console_handler)

    _configured = True


def get_logger(name: str) -> logging.Logger:
    """Retorna um logger nomeado (ex.: get_logger(__name__)) já configurado
    para escrever no console e em logs/pipeline.log."""
    _configure_root_logger()
    return logging.getLogger(name)

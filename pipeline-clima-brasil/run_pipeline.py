"""
Executa o pipeline completo (extract -> transform -> load) localmente,
sem depender do Airflow. Útil para desenvolvimento, depuração de uma etapa
por vez, ou para gerar rapidamente uma evidência de execução ponta a ponta.

Uso:
    python run_pipeline.py            # roda as 3 etapas em sequência
    python run_pipeline.py extract    # roda só a extração
    python run_pipeline.py transform  # roda só a transformação
    python run_pipeline.py load       # roda só a carga
"""

import sys

from src.extract.main import run as run_extract
from src.load.main import run as run_load
from src.transform.main import run as run_transform
from src.utils.logger import get_logger

logger = get_logger(__name__)

ETAPAS = {
    "extract": run_extract,
    "transform": run_transform,
    "load": run_load,
}


def main() -> None:
    etapa_unica = sys.argv[1] if len(sys.argv) > 1 else None

    if etapa_unica:
        if etapa_unica not in ETAPAS:
            logger.error("Etapa desconhecida: %s. Use extract, transform ou load.", etapa_unica)
            sys.exit(1)
        ETAPAS[etapa_unica]()
        return

    logger.info("Iniciando pipeline completo: extract -> transform -> load")
    run_extract()
    run_transform()
    run_load()
    logger.info("Pipeline completo executado com sucesso.")


if __name__ == "__main__":
    main()

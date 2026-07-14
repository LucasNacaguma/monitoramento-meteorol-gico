"""
Etapa de CARGA (Load) do pipeline.

Responsável por:
  - conectar ao PostgreSQL;
  - inserir os registros processados na tabela de fatos `fato_clima`;
  - garantir a não duplicidade de registros para a mesma cidade/hora,
    usando um upsert (INSERT ... ON CONFLICT ... DO UPDATE) baseado na
    constraint UNIQUE(cidade, coletado_em) definida em sql/schema.sql;
  - registrar metadados da execução na tabela `log_execucao` (auditoria).
"""

import glob
from pathlib import Path

import pandas as pd
import psycopg2.extras

from config.settings import PROCESSED_DATA_DIR
from src.utils.db import get_connection, registrar_execucao
from src.utils.logger import get_logger

logger = get_logger(__name__)

_UPSERT_SQL = """
    INSERT INTO fato_clima (
        cidade, uf, temperatura_atual_c, temperatura_min_c, temperatura_max_c,
        sensacao_termica_c, umidade_pct, pressao_hpa, velocidade_vento_ms,
        direcao_vento_graus, descricao_clima, coletado_em, inserido_em
    )
    VALUES %s
    ON CONFLICT (cidade, coletado_em) DO UPDATE SET
        temperatura_atual_c = EXCLUDED.temperatura_atual_c,
        temperatura_min_c   = EXCLUDED.temperatura_min_c,
        temperatura_max_c   = EXCLUDED.temperatura_max_c,
        sensacao_termica_c  = EXCLUDED.sensacao_termica_c,
        umidade_pct         = EXCLUDED.umidade_pct,
        pressao_hpa         = EXCLUDED.pressao_hpa,
        velocidade_vento_ms = EXCLUDED.velocidade_vento_ms,
        direcao_vento_graus = EXCLUDED.direcao_vento_graus,
        descricao_clima     = EXCLUDED.descricao_clima,
        inserido_em         = EXCLUDED.inserido_em;
"""

_COLUNAS_ORDENADAS = [
    "cidade",
    "uf",
    "temperatura_atual_c",
    "temperatura_min_c",
    "temperatura_max_c",
    "sensacao_termica_c",
    "umidade_pct",
    "pressao_hpa",
    "velocidade_vento_ms",
    "direcao_vento_graus",
    "descricao_clima",
    "coletado_em",
    "inserido_em",
]


def _localizar_processado_mais_recente(diretorio: Path = PROCESSED_DATA_DIR) -> Path:
    arquivos = sorted(glob.glob(str(diretorio / "clima_processado_*.csv")))
    if not arquivos:
        raise FileNotFoundError(
            f"Nenhum arquivo clima_processado_*.csv encontrado em {diretorio}. "
            "Rode a etapa de transformação antes da carga."
        )
    return Path(arquivos[-1])


def carregar_dataframe(df: pd.DataFrame) -> int:
    """Insere/atualiza (upsert) os registros do DataFrame na tabela fato_clima.

    Retorna a quantidade de registros processados na chamada.
    """
    if df.empty:
        logger.warning("DataFrame vazio recebido pela etapa de carga - nada a fazer.")
        return 0

    valores = list(df[_COLUNAS_ORDENADAS].itertuples(index=False, name=None))

    with get_connection() as conn:
        with conn.cursor() as cur:
            psycopg2.extras.execute_values(cur, _UPSERT_SQL, valores)
        conn.commit()

    logger.info("Carga concluída: %d registros upsertados em fato_clima.", len(valores))
    return len(valores)


def run() -> int:
    """Ponto de entrada da etapa de carga."""
    caminho_csv = _localizar_processado_mais_recente()
    df = pd.read_csv(caminho_csv, parse_dates=["coletado_em", "inserido_em"])

    try:
        qtd = carregar_dataframe(df)
        registrar_execucao(
            etapa="load",
            status="sucesso",
            mensagem=f"Arquivo {caminho_csv.name} carregado com sucesso.",
            qtd_registros=qtd,
        )
        return qtd
    except Exception as exc:
        logger.error("Falha na etapa de carga: %s", exc)
        registrar_execucao(etapa="load", status="falha", mensagem=str(exc))
        raise


if __name__ == "__main__":
    run()

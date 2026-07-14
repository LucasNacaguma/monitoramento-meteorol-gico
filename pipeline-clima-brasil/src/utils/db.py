"""
Utilitário de conexão com o PostgreSQL.

Centraliza a criação de conexões psycopg2 para que extract/transform/load
(e a própria DAG) não precisem conhecer os detalhes de configuração do banco.
"""

import psycopg2

from config.settings import DB_HOST, DB_NAME, DB_PASSWORD, DB_PORT, DB_USER
from src.utils.logger import get_logger

logger = get_logger(__name__)


def get_connection():
    """Abre e retorna uma nova conexão com o PostgreSQL.

    Lança psycopg2.OperationalError se o banco estiver indisponível — o
    chamador é responsável por tratar/logar essa falha (ver src/load/main.py).
    """
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
    )


def registrar_execucao(etapa: str, status: str, mensagem: str, qtd_registros: int = 0) -> None:
    """Grava uma linha na tabela log_execucao para fins de auditoria do pipeline.

    Se o banco estiver indisponível, o erro é apenas logado (em arquivo/console)
    para não interromper o restante do pipeline por causa de um problema no
    registro de auditoria.
    """
    query = """
        INSERT INTO log_execucao (etapa, status, mensagem, qtd_registros)
        VALUES (%s, %s, %s, %s)
    """
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(query, (etapa, status, mensagem, qtd_registros))
            conn.commit()
    except Exception as exc:  # noqa: BLE001 - auditoria não pode derrubar o pipeline
        logger.warning("Não foi possível registrar log_execucao no banco: %s", exc)

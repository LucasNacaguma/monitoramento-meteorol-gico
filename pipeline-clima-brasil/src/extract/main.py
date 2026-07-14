"""
Etapa de EXTRAÇÃO do pipeline.

Responsável por:
  - autenticar e consultar a API do OpenWeatherMap para cada cidade
    monitorada (RF - coleta automatizada de dados meteorológicos);
  - tratar falhas de conexão e rate limiting com retry e backoff
    exponencial (RNF - tratamento de falhas da API);
  - salvar o JSON bruto retornado pela API em data/raw/, sem nenhuma
    transformação, para permitir auditoria/reprocessamento posterior.
"""

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from config.settings import (
    API_MAX_RETRIES,
    API_RETRY_BACKOFF_SECONDS,
    API_TIMEOUT_SECONDS,
    CIDADES_MONITORADAS,
    OPENWEATHER_API_KEY,
    OPENWEATHER_BASE_URL,
    RAW_DATA_DIR,
)
from src.utils.db import registrar_execucao
from src.utils.logger import get_logger

logger = get_logger(__name__)


class OpenWeatherAPIError(Exception):
    """Erro ao consultar a API do OpenWeatherMap (falha de rede, rate limit,
    chave inválida, cidade não encontrada, etc.)."""


@retry(
    reraise=True,
    stop=stop_after_attempt(API_MAX_RETRIES),
    wait=wait_exponential(multiplier=API_RETRY_BACKOFF_SECONDS, min=2, max=30),
    retry=retry_if_exception_type(
        (requests.exceptions.ConnectionError, requests.exceptions.Timeout, OpenWeatherAPIError)
    ),
)
def _consultar_cidade(query: str, api_key: str) -> dict[str, Any]:
    """Faz uma requisição GET para uma única cidade, com retry automático em
    caso de erro de conexão, timeout ou rate limiting (HTTP 429)."""
    params = {"q": query, "appid": api_key}

    response = requests.get(OPENWEATHER_BASE_URL, params=params, timeout=API_TIMEOUT_SECONDS)

    if response.status_code == 429:
        logger.warning("Rate limit atingido para '%s' (HTTP 429). Nova tentativa em breve.", query)
        raise OpenWeatherAPIError(f"Rate limit (429) ao consultar '{query}'")

    if response.status_code == 401:
        # Chave inválida não se resolve com retry - falha imediatamente.
        raise OpenWeatherAPIError(
            f"Chave de API inválida ou não autorizada (HTTP 401) ao consultar '{query}'"
        )

    if response.status_code == 404:
        raise OpenWeatherAPIError(f"Cidade '{query}' não encontrada na API (HTTP 404)")

    response.raise_for_status()
    return response.json()


def extrair_dados_climaticos(api_key: str | None = None) -> list[dict[str, Any]]:
    """Consulta a API do OpenWeatherMap para todas as cidades monitoradas.

    Retorna a lista de respostas brutas (uma por cidade que respondeu com
    sucesso). Falhas em cidades individuais são logadas e não interrompem
    a coleta das demais cidades.
    """
    api_key = api_key or OPENWEATHER_API_KEY
    if not api_key:
        raise OpenWeatherAPIError(
            "OPENWEATHER_API_KEY não configurada. Defina a variável de ambiente "
            "(veja .env.example) antes de rodar a extração."
        )

    resultados: list[dict[str, Any]] = []

    for cidade in CIDADES_MONITORADAS:
        try:
            logger.info("Consultando clima atual para %s/%s...", cidade["nome"], cidade["uf"])
            dados = _consultar_cidade(cidade["query"], api_key)
            dados["_cidade_monitorada"] = cidade
            resultados.append(dados)
        except OpenWeatherAPIError as exc:
            logger.error("Falha ao coletar dados de %s: %s", cidade["nome"], exc)
        except requests.exceptions.RequestException as exc:
            logger.error("Erro de rede ao coletar dados de %s: %s", cidade["nome"], exc)

    logger.info(
        "Extração concluída: %d/%d cidades coletadas com sucesso.",
        len(resultados),
        len(CIDADES_MONITORADAS),
    )
    return resultados


def salvar_raw(dados: list[dict[str, Any]], diretorio: Path = RAW_DATA_DIR) -> Path:
    """Salva a lista de respostas brutas da API em um único arquivo JSON,
    nomeado com o timestamp da coleta (para rastreabilidade/reprocessamento)."""
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    caminho = diretorio / f"clima_raw_{timestamp}.json"

    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False, indent=2)

    logger.info("JSON bruto salvo em %s (%d registros)", caminho, len(dados))
    return caminho


def run() -> Path:
    """Ponto de entrada da etapa de extração: coleta os dados e salva o raw."""
    try:
        dados = extrair_dados_climaticos()
        if not dados:
            raise OpenWeatherAPIError("Nenhuma cidade retornou dados válidos na extração.")
        caminho = salvar_raw(dados)
        registrar_execucao(
            etapa="extract",
            status="sucesso",
            mensagem=f"Arquivo {caminho.name} gerado.",
            qtd_registros=len(dados),
        )
        return caminho
    except Exception as exc:
        logger.error("Falha na etapa de extração: %s", exc)
        registrar_execucao(etapa="extract", status="falha", mensagem=str(exc))
        raise


if __name__ == "__main__":
    run()

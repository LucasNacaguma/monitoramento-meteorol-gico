"""
Etapa de TRANSFORMAÇÃO do pipeline.

Responsável por:
  - filtrar apenas as chaves de interesse do JSON bruto da API
    (temperatura, umidade, vento, descrição do clima);
  - converter a temperatura de Kelvin para graus Celsius;
  - normalizar o texto da descrição climática;
  - adicionar o campo de controle `coletado_em` (timestamp de ingestão,
    arredondado à hora — usado depois pelo load para evitar duplicidade
    do mesmo período/cidade).
"""

import glob
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from config.settings import PROCESSED_DATA_DIR, RAW_DATA_DIR
from src.utils.db import registrar_execucao
from src.utils.logger import get_logger

logger = get_logger(__name__)

KELVIN_PARA_CELSIUS = 273.15


def _kelvin_para_celsius(temp_kelvin: float) -> float:
    return round(temp_kelvin - KELVIN_PARA_CELSIUS, 2)


def _normalizar_descricao(descricao: str) -> str:
    """Padroniza a descrição climática (ex.: 'CÉU LIMPO ' -> 'Céu limpo')."""
    return descricao.strip().capitalize()


def _arredondar_para_hora(momento_utc: datetime) -> datetime:
    """Arredonda um timestamp para a hora cheia (minutos/segundos zerados).

    Usado como parte da chave de deduplicação: mesmo que o pipeline rode
    algumas vezes dentro da mesma hora, cada cidade fica com um único
    registro por hora no banco.
    """
    return momento_utc.replace(minute=0, second=0, microsecond=0)


def transformar_registro(registro_bruto: dict[str, Any]) -> dict[str, Any]:
    """Transforma um único registro bruto da API em um dicionário "achatado"
    e pronto para ser carregado no banco."""
    cidade_info = registro_bruto["_cidade_monitorada"]
    main = registro_bruto["main"]
    wind = registro_bruto.get("wind", {})
    weather = (registro_bruto.get("weather") or [{}])[0]

    agora_utc = datetime.now(timezone.utc)

    return {
        "cidade": cidade_info["nome"],
        "uf": cidade_info["uf"],
        "temperatura_atual_c": _kelvin_para_celsius(main["temp"]),
        "temperatura_min_c": _kelvin_para_celsius(main["temp_min"]),
        "temperatura_max_c": _kelvin_para_celsius(main["temp_max"]),
        "sensacao_termica_c": _kelvin_para_celsius(main["feels_like"]),
        "umidade_pct": main.get("humidity"),
        "pressao_hpa": main.get("pressure"),
        "velocidade_vento_ms": wind.get("speed"),
        "direcao_vento_graus": wind.get("deg"),
        "descricao_clima": _normalizar_descricao(weather.get("description", "")),
        "coletado_em": _arredondar_para_hora(agora_utc).isoformat(),
        "inserido_em": agora_utc.isoformat(),
    }


def _localizar_raw_mais_recente(diretorio: Path = RAW_DATA_DIR) -> Path:
    """Localiza o arquivo de JSON bruto mais recente em data/raw/, permitindo
    que a etapa de transformação seja reexecutada isoladamente."""
    arquivos = sorted(glob.glob(str(diretorio / "clima_raw_*.json")))
    if not arquivos:
        raise FileNotFoundError(
            f"Nenhum arquivo clima_raw_*.json encontrado em {diretorio}. "
            "Rode a etapa de extração antes da transformação."
        )
    return Path(arquivos[-1])


def transformar_arquivo(caminho_raw: Path | None = None) -> pd.DataFrame:
    """Lê o JSON bruto (o mais recente, se não especificado), aplica as
    transformações em cada registro e retorna um DataFrame pronto para carga."""
    caminho_raw = caminho_raw or _localizar_raw_mais_recente()

    with open(caminho_raw, encoding="utf-8") as f:
        registros_brutos = json.load(f)

    registros_transformados = []
    for registro in registros_brutos:
        try:
            registros_transformados.append(transformar_registro(registro))
        except (KeyError, TypeError) as exc:
            cidade = registro.get("_cidade_monitorada", {}).get("nome", "desconhecida")
            logger.error("Registro de %s descartado por dado incompleto: %s", cidade, exc)

    df = pd.DataFrame(registros_transformados)
    logger.info("Transformação concluída: %d registros válidos.", len(df))
    return df


def salvar_processado(df: pd.DataFrame, diretorio: Path = PROCESSED_DATA_DIR) -> Path:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    caminho = diretorio / f"clima_processado_{timestamp}.csv"
    df.to_csv(caminho, index=False)
    logger.info("CSV processado salvo em %s", caminho)
    return caminho


def run() -> Path:
    """Ponto de entrada da etapa de transformação."""
    try:
        df = transformar_arquivo()
        if df.empty:
            raise ValueError("Transformação não gerou nenhum registro válido.")
        caminho = salvar_processado(df)
        registrar_execucao(
            etapa="transform",
            status="sucesso",
            mensagem=f"Arquivo {caminho.name} gerado.",
            qtd_registros=len(df),
        )
        return caminho
    except Exception as exc:
        logger.error("Falha na etapa de transformação: %s", exc)
        registrar_execucao(etapa="transform", status="falha", mensagem=str(exc))
        raise


if __name__ == "__main__":
    run()

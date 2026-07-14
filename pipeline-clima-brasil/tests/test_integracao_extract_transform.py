"""
Teste de integração (extract -> transform) usando mock da API do
OpenWeatherMap, já que o ambiente de testes não tem acesso à internet
para chamadas externas reais. Valida que o arquivo raw gerado pela
extração é lido corretamente pela transformação, ponta a ponta.
"""

from unittest.mock import patch

from config.settings import CIDADES_MONITORADAS
from src.extract.main import salvar_raw
from src.transform.main import transformar_arquivo


def _resposta_falsa_para(cidade: dict) -> dict:
    return {
        "main": {
            "temp": 300.0,
            "temp_min": 298.0,
            "temp_max": 303.0,
            "feels_like": 301.0,
            "humidity": 55,
            "pressure": 1012,
        },
        "wind": {"speed": 2.1, "deg": 90},
        "weather": [{"description": "nublado"}],
        "_cidade_monitorada": cidade,
    }


def test_extract_to_transform_end_to_end(tmp_path):
    dados_falsos = [_resposta_falsa_para(c) for c in CIDADES_MONITORADAS]

    caminho_raw = salvar_raw(dados_falsos, diretorio=tmp_path)
    assert caminho_raw.exists()

    df = transformar_arquivo(caminho_raw=caminho_raw)

    assert len(df) == len(CIDADES_MONITORADAS)
    assert set(df["cidade"]) == {c["nome"] for c in CIDADES_MONITORADAS}
    # 300.0 K -> 26.85 °C
    assert (df["temperatura_atual_c"] == 26.85).all()
    assert (df["descricao_clima"] == "Nublado").all()

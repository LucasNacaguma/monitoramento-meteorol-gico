"""
Testes unitários da etapa de transformação.

Não dependem de rede nem de banco de dados: usam um registro bruto de
exemplo (no formato retornado pela API do OpenWeatherMap) para validar
as regras de conversão e normalização.
"""

from datetime import datetime

from src.transform.main import (
    _arredondar_para_hora,
    _kelvin_para_celsius,
    _normalizar_descricao,
    transformar_registro,
)

REGISTRO_BRUTO_EXEMPLO = {
    "_cidade_monitorada": {"nome": "São Paulo", "uf": "SP", "query": "Sao Paulo,BR"},
    "main": {
        "temp": 293.15,       # 20.00 °C
        "temp_min": 291.15,   # 18.00 °C
        "temp_max": 295.15,   # 22.00 °C
        "feels_like": 292.65,  # 19.50 °C
        "humidity": 70,
        "pressure": 1015,
    },
    "wind": {"speed": 3.6, "deg": 180},
    "weather": [{"description": "céu limpo"}],
}


def test_kelvin_para_celsius():
    assert _kelvin_para_celsius(273.15) == 0.0
    assert _kelvin_para_celsius(293.15) == 20.0


def test_normalizar_descricao():
    assert _normalizar_descricao("  CÉU LIMPO ") == "Céu limpo"
    assert _normalizar_descricao("chuva leve") == "Chuva leve"


def test_arredondar_para_hora():
    momento = datetime(2026, 7, 13, 14, 37, 52)
    esperado = datetime(2026, 7, 13, 14, 0, 0)
    assert _arredondar_para_hora(momento) == esperado


def test_transformar_registro_campos_obrigatorios():
    resultado = transformar_registro(REGISTRO_BRUTO_EXEMPLO)

    assert resultado["cidade"] == "São Paulo"
    assert resultado["uf"] == "SP"
    assert resultado["temperatura_atual_c"] == 20.0
    assert resultado["temperatura_min_c"] == 18.0
    assert resultado["temperatura_max_c"] == 22.0
    assert resultado["sensacao_termica_c"] == 19.5
    assert resultado["umidade_pct"] == 70
    assert resultado["pressao_hpa"] == 1015
    assert resultado["velocidade_vento_ms"] == 3.6
    assert resultado["direcao_vento_graus"] == 180
    assert resultado["descricao_clima"] == "Céu limpo"
    assert "coletado_em" in resultado
    assert "inserido_em" in resultado


def test_transformar_registro_sem_vento_nao_quebra():
    registro = {**REGISTRO_BRUTO_EXEMPLO, "wind": {}}
    resultado = transformar_registro(registro)
    assert resultado["velocidade_vento_ms"] is None
    assert resultado["direcao_vento_graus"] is None

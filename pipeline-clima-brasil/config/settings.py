"""
Configurações centralizadas do pipeline de monitoramento meteorológico.

Todos os caminhos, parâmetros de API e de conexão com o banco de dados
ficam concentrados aqui para que os módulos de extract/transform/load
não tenham valores "hardcoded" espalhados pelo código (RNF01 - modularidade).
"""

import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Caminhos do projeto
# ---------------------------------------------------------------------------
BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
LOGS_DIR = BASE_DIR / "logs"

for _dir in (RAW_DATA_DIR, PROCESSED_DATA_DIR, LOGS_DIR):
    _dir.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOGS_DIR / "pipeline.log"

# ---------------------------------------------------------------------------
# OpenWeatherMap API
# ---------------------------------------------------------------------------
OPENWEATHER_API_KEY = os.getenv("OPENWEATHER_API_KEY", "")
OPENWEATHER_BASE_URL = "https://api.openweathermap.org/data/2.5/weather"

# Número de tentativas e tempo de espera (segundos) em caso de falha de rede
# ou rate limiting (HTTP 429) na API.
API_MAX_RETRIES = int(os.getenv("API_MAX_RETRIES", "3"))
API_RETRY_BACKOFF_SECONDS = int(os.getenv("API_RETRY_BACKOFF_SECONDS", "2"))
API_TIMEOUT_SECONDS = int(os.getenv("API_TIMEOUT_SECONDS", "10"))

# Lista pré-definida de capitais brasileiras monitoradas pelo pipeline.
# Mantida enxuta para respeitar o limite gratuito de chamadas/minuto da API.
CIDADES_MONITORADAS = [
    {"nome": "São Paulo", "uf": "SP", "query": "Sao Paulo,BR"},
    {"nome": "Rio de Janeiro", "uf": "RJ", "query": "Rio de Janeiro,BR"},
    {"nome": "Brasília", "uf": "DF", "query": "Brasilia,BR"},
    {"nome": "Salvador", "uf": "BA", "query": "Salvador,BR"},
    {"nome": "Fortaleza", "uf": "CE", "query": "Fortaleza,BR"},
    {"nome": "Belo Horizonte", "uf": "MG", "query": "Belo Horizonte,BR"},
    {"nome": "Manaus", "uf": "AM", "query": "Manaus,BR"},
    {"nome": "Curitiba", "uf": "PR", "query": "Curitiba,BR"},
    {"nome": "Recife", "uf": "PE", "query": "Recife,BR"},
    {"nome": "Porto Alegre", "uf": "RS", "query": "Porto Alegre,BR"},
]

# ---------------------------------------------------------------------------
# PostgreSQL
# ---------------------------------------------------------------------------
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "clima_brasil")
DB_USER = os.getenv("DB_USER", "clima_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "clima_pass")

# Pipeline de Dados — Monitoramento Meteorológico de Capitais Brasileiras

Pipeline ETL que coleta dados meteorológicos atuais de 10 capitais brasileiras na API pública [OpenWeatherMap](https://openweathermap.org/api), transforma e padroniza as métricas (temperatura, umidade, vento e condição do tempo) e carrega o resultado em um banco **PostgreSQL**, pronto para consultas históricas e agregações. Toda a execução é orquestrada por hora através de uma DAG do **Apache Airflow**.

## Índice

- [Arquitetura](#arquitetura)
- [Requisitos do projeto (RF/RNF)](#requisitos-do-projeto-rfrnf)
- [Estrutura do projeto](#estrutura-do-projeto)
- [Modelo de dados](#modelo-de-dados)
- [Tecnologias](#tecnologias)
- [Pré-requisitos](#pré-requisitos)
- [Configuração e instalação](#configuração-e-instalação)
- [Como executar](#como-executar)
- [Onde ver os resultados](#onde-ver-os-resultados)
- [Testes automatizados](#testes-automatizados)
- [Evidências de execução](#evidências-de-execução)
- [Decisões de projeto e próximos passos](#decisões-de-projeto-e-próximos-passos)

## Arquitetura

```mermaid
flowchart LR
    API["OpenWeatherMap API"] -->|"GET por cidade\nretry + backoff exponencial"| EX["EXTRACT\nsrc/extract/main.py"]
    EX -->|"JSON bruto, sem transformação"| RAW[("data/raw/")]
    RAW --> TR["TRANSFORM\nsrc/transform/main.py"]
    TR -->|"Kelvin → Celsius\nnormalização de texto\ntimestamp de ingestão"| PROC[("data/processed/")]
    PROC --> LD["LOAD\nsrc/load/main.py"]
    LD -->|"upsert idempotente\n(cidade, hora)"| DB[("PostgreSQL\nfato_clima")]
    LD -.->|"auditoria da execução"| LOG[("PostgreSQL\nlog_execucao")]

    DAG["Airflow DAG: pipeline_clima_brasil\n(agendada @hourly)"] -.orquestra.-> EX
    DAG -.orquestra.-> TR
    DAG -.orquestra.-> LD
```

Cada etapa lê o arquivo mais recente gerado pela etapa anterior (localizado pelo timestamp no nome do arquivo), o que permite reprocessar/depurar qualquer etapa isoladamente — por exemplo, rodar só a transformação de novo sobre o último JSON bruto coletado, sem precisar chamar a API outra vez.

## Requisitos do projeto (RF/RNF)

| Requisito | Descrição                                            | Onde está implementado                                                                 |
| --------- | ----------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| RF01      | Autenticação segura na API via API Key                | `config/settings.py` lê `OPENWEATHER_API_KEY` do `.env` (nunca commitado)               |
| RF02      | Coleta automatizada de cidades pré-definidas           | `src/extract/main.py` — `extrair_dados_climaticos()`, lista em `CIDADES_MONITORADAS`     |
| RF03      | Persistência em banco relacional (PostgreSQL)          | `src/load/main.py` + `sql/schema.sql` (tabela `fato_clima`)                              |
| RF04      | Consultas históricas e agregações (médias diárias/mensais) | Índices em `cidade` e `coletado_em` + exemplos de consulta comentados em `sql/schema.sql` |
| RF05      | Registro de metadados de cada execução (auditoria)     | `src/utils/db.py` — `registrar_execucao()` grava na tabela `log_execucao`                |
| RNF01     | Orquestração e agendamento via Apache Airflow          | `dags/weather_pipeline_dag.py` — DAG `pipeline_clima_brasil`, `schedule_interval="@hourly"` |
| RNF02     | Código modular (extract / transform / load separados)  | Pacotes independentes em `src/extract`, `src/transform`, `src/load`, `src/utils`         |
| RNF03     | Reprodutibilidade / conteinerização                    | `docker-compose.yaml` conteineriza o PostgreSQL (ver nota abaixo sobre o Airflow)         |
| RNF04     | Tratamento de falhas de rede e rate limiting da API    | Retry com backoff exponencial via `tenacity` em `src/extract/main.py` (`_consultar_cidade`) |
| RNF05     | Não duplicidade de registros por cidade/período        | `UNIQUE (cidade, coletado_em)` em `fato_clima` + `INSERT ... ON CONFLICT DO UPDATE`       |

> **Nota sobre conteinerização:** o escopo original previa Docker + Docker Compose para todo o ambiente (banco, orquestrador e scripts). Para as duas semanas de implementação, seguimos a orientação de rodar o **Airflow localmente via `pip install`** (mais simples de depurar durante o desenvolvimento) e mantivemos **apenas o PostgreSQL conteinerizado**, que é a peça que mais se beneficia de isolamento/reprodutibilidade. Containerizar o Airflow completo fica registrado como próximo passo (veja [Decisões de projeto e próximos passos](#decisões-de-projeto-e-próximos-passos)).

## Estrutura do projeto

```
pipeline-clima-brasil/
├── config/
│   └── settings.py          # caminhos, cidades monitoradas, parâmetros de API/DB
├── dags/
│   └── weather_pipeline_dag.py  # DAG do Airflow (extract → transform → load)
├── data/
│   ├── raw/                 # JSON bruto da API (gerado em tempo de execução, não versionado)
│   └── processed/           # CSVs transformados (gerado em tempo de execução, não versionado)
├── docs/
│   └── screenshots/         # evidências visuais (prints do Airflow, do banco etc.)
├── logs/
│   └── pipeline.log         # log de todas as execuções (gerado em tempo de execução)
├── sql/
│   └── schema.sql           # DDL das tabelas fato_clima e log_execucao
├── src/
│   ├── extract/main.py      # RF01 / RF02 / RNF04
│   ├── transform/main.py    # conversão de unidades e normalização
│   ├── load/main.py         # RF03 / RF05 / RNF05
│   └── utils/{db,logger}.py # conexão com o banco + logging centralizado
├── tests/
│   ├── test_transform.py                    # testes unitários das regras de transformação
│   └── test_integracao_extract_transform.py # teste de integração extract → transform
├── run_pipeline.py           # roda o pipeline completo (ou uma etapa) sem precisar do Airflow
├── docker-compose.yaml        # sobe apenas o PostgreSQL
├── requirements.txt
├── .env.example
└── .gitignore
```

## Modelo de dados

DDL completo em [`sql/schema.sql`](sql/schema.sql):

- **`fato_clima`** — uma linha por cidade/hora coletada: temperaturas (atual, mín., máx., sensação térmica), umidade, pressão, vento e descrição do clima. A constraint `UNIQUE (cidade, coletado_em)` é a base do upsert que evita duplicidade.
- **`log_execucao`** — histórico de execução de cada etapa do pipeline (`etapa`, `status`, `mensagem`, `qtd_registros`, `executado_em`), usado para auditoria.

## Tecnologias

Python 3.12 · requests · tenacity (retry/backoff) · Pandas · psycopg2 · python-dotenv · PostgreSQL 16 · Apache Airflow 2.9 · Docker / Docker Compose · pytest

## Pré-requisitos

- Python 3.10+
- Docker + Docker Compose (para o PostgreSQL)
- Uma chave gratuita da API OpenWeatherMap ([cadastro aqui](https://home.openweathermap.org/users/sign_up))
- Git

## Configuração e instalação

### 1. Clonar o repositório e criar o ambiente virtual

```bash
git clone <url-do-seu-repositorio>
cd pipeline-clima-brasil
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Instalar o Apache Airflow

O Airflow tem um arquivo de "constraints" próprio por versão do Python — instalar sem ele frequentemente quebra dependências. Rode (ajuste `PYTHON_VERSION` se necessário):

```bash
AIRFLOW_VERSION=2.9.3
PYTHON_VERSION="$(python --version | cut -d ' ' -f2 | cut -d '.' -f1-2)"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
```

### 3. Variáveis de ambiente

```bash
cp .env.example .env
```

Edite o `.env` e preencha `OPENWEATHER_API_KEY` com sua chave. Os valores padrão de banco já combinam com o `docker-compose.yaml`.

### 4. Subir o PostgreSQL

```bash
docker compose up -d
```

O `docker-compose.yaml` já aplica automaticamente o `sql/schema.sql` na primeira subida do container (via `docker-entrypoint-initdb.d`). Se o banco já existia de antes, aplique manualmente:

```bash
docker exec -i clima_brasil_postgres psql -U clima_user -d clima_brasil < sql/schema.sql
```

### 5. Configurar o Airflow para encontrar a DAG

```bash
export AIRFLOW_HOME=~/airflow_clima
export PYTHONPATH="$(pwd):$PYTHONPATH"
airflow db migrate
mkdir -p "$AIRFLOW_HOME/dags"
ln -s "$(pwd)/dags/weather_pipeline_dag.py" "$AIRFLOW_HOME/dags/weather_pipeline_dag.py"
airflow users create --username admin --password admin --firstname Lucas --lastname Nacaguma --role Admin --email admin@example.com
```

> **Importante:** os módulos do projeto usam imports absolutos (`from src.extract.main import ...`), por isso o `PYTHONPATH` precisa incluir a raiz do repositório — tanto para rodar os scripts manualmente quanto para o Airflow conseguir importar `src/` a partir da DAG.

## Como executar

### Opção A — Etapas isoladas, sem Airflow (bom para depurar)

```bash
source venv/bin/activate
python -m src.extract.main
python -m src.transform.main
python -m src.load.main

# ou o pipeline completo de uma vez:
python run_pipeline.py
```

### Opção B — Orquestrado pelo Airflow

```bash
airflow webserver --port 8080 &
airflow scheduler &
```

Acesse `http://localhost:8080` (login `admin`/`admin`), ative a DAG `pipeline_clima_brasil` e dispare uma execução manual (▶) ou aguarde o schedule `@hourly`.

## Onde ver os resultados

- **Interface do Airflow** — `http://localhost:8080` → DAGs → `pipeline_clima_brasil` → aba **Graph** (as 3 tasks) ou **Grid** (histórico de execuções). Clique em uma task para ver o log daquela execução.
- **Arquivos intermediários** — `data/raw/` (JSON bruto) e `data/processed/` (CSV transformado); não versionados no Git, gerados a cada execução.
- **Banco de dados**:
  ```bash
  docker exec -it clima_brasil_postgres psql -U clima_user -d clima_brasil \
    -c "SELECT cidade, temperatura_atual_c, umidade_pct, descricao_clima, coletado_em FROM fato_clima ORDER BY coletado_em DESC LIMIT 10;"
  ```
  Ou conecte uma ferramenta gráfica (DBeaver, pgAdmin, TablePlus) em `localhost:5432`, banco `clima_brasil`.
- **Log em arquivo** — `logs/pipeline.log`.

## Testes automatizados

```bash
pytest tests/ -v
```

Cobrem a conversão Kelvin → Celsius, a normalização da descrição do clima, o arredondamento do timestamp de coleta e um teste de integração que gera um JSON bruto simulado e valida que a transformação o processa corretamente de ponta a ponta.

## Evidências de execução

Estas evidências foram coletadas rodando o pipeline em um ambiente de validação com PostgreSQL 16 real e dados simulados (sem custo/limite da API real):

**Testes automatizados:**
```
tests/test_integracao_extract_transform.py::test_extract_to_transform_end_to_end PASSED
tests/test_transform.py::test_kelvin_para_celsius PASSED
tests/test_transform.py::test_normalizar_descricao PASSED
tests/test_transform.py::test_arredondar_para_hora PASSED
tests/test_transform.py::test_transformar_registro_campos_obrigatorios PASSED
tests/test_transform.py::test_transformar_registro_sem_vento_nao_quebra PASSED
========================= 6 passed in 0.56s =========================
```

**Carga real no PostgreSQL** (`SELECT * FROM fato_clima`), já com a conversão Kelvin→Celsius aplicada:
```
     cidade     | uf | temperatura_atual_c | umidade_pct | descricao_clima |      coletado_em
----------------+----+----------------------+-------------+------------------+------------------------
 Porto Alegre   | RS |                30.85 |          60 | Céu limpo       | 2026-07-14 01:00:00+00
 Recife         | PE |                29.85 |          60 | Céu limpo       | 2026-07-14 01:00:00+00
 Curitiba       | PR |                28.85 |          60 | Céu limpo       | 2026-07-14 01:00:00+00
 ...
 São Paulo      | SP |                21.85 |          60 | Céu limpo       | 2026-07-14 01:00:00+00
(10 rows)
```

**Auditoria de execução** (`SELECT * FROM log_execucao`):
```
   etapa   | status  |                               mensagem                                | qtd_registros
-----------+---------+------------------------------------------------------------------------+---------------
 load      | sucesso | Arquivo clima_processado_20260714T015423Z.csv carregado com sucesso.   |            10
 transform | sucesso | Arquivo clima_processado_20260714T015423Z.csv gerado.                  |            10
```

Rodar a carga uma segunda vez sobre o mesmo lote manteve `SELECT COUNT(*) FROM fato_clima` em **10 linhas** (e não 20), confirmando que o upsert por `(cidade, coletado_em)` evita duplicidade como esperado.

**DAG reconhecida pelo Airflow sem erros de import:**
```
Erros de import: {}
DAGs carregadas: ['pipeline_clima_brasil']
Tasks: ['extract', 'transform', 'load']
Schedule: @hourly
```

> Ao rodar o projeto de verdade com sua própria chave de API, recomenda-se substituir este bloco por prints reais da interface do Airflow (aba Graph com as 3 tasks verdes) — deixe uma pasta `docs/screenshots/` com as imagens e referencie-as aqui.

## Decisões de projeto e próximos passos

- **Cidades monitoradas:** lista enxuta de 10 capitais (em vez das 27) para respeitar o limite de chamadas/minuto do plano gratuito do OpenWeatherMap. Fica fácil de estender — basta adicionar entradas em `CIDADES_MONITORADAS` (`config/settings.py`).
- **Deduplicação por hora:** o timestamp de coleta é arredondado para a hora cheia antes de virar chave de upsert; isso é intencional para casar com o agendamento `@hourly` da DAG, mesmo que o pipeline seja disparado manualmente mais de uma vez dentro da mesma hora.
- **Próximos passos possíveis:** conteinerizar também o Airflow (Dockerfile + docker-compose com `CeleryExecutor`, como no projeto de referência); adicionar uma etapa de validação de qualidade dos dados antes do load (semelhante a um estágio de quarentena); dashboards em Metabase/Power BI consumindo `fato_clima` diretamente.

## Autor

Lucas Nacaguma

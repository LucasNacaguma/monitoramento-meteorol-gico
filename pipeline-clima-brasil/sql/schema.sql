-- =============================================================================
-- Schema do banco clima_brasil
-- Pipeline de Monitoramento Meteorológico de Capitais Brasileiras
-- =============================================================================

-- Tabela de fatos: um registro por cidade/hora coletada.
CREATE TABLE IF NOT EXISTS fato_clima (
    id                      SERIAL PRIMARY KEY,
    cidade                  VARCHAR(60)     NOT NULL,
    uf                      CHAR(2)         NOT NULL,
    temperatura_atual_c     NUMERIC(5, 2)   NOT NULL,
    temperatura_min_c       NUMERIC(5, 2)   NOT NULL,
    temperatura_max_c       NUMERIC(5, 2)   NOT NULL,
    sensacao_termica_c      NUMERIC(5, 2),
    umidade_pct             SMALLINT,
    pressao_hpa             SMALLINT,
    velocidade_vento_ms     NUMERIC(5, 2),
    direcao_vento_graus     SMALLINT,
    descricao_clima         VARCHAR(100),
    coletado_em             TIMESTAMPTZ     NOT NULL,
    inserido_em             TIMESTAMPTZ     NOT NULL DEFAULT now(),

    -- Garante um único registro por cidade a cada hora, permitindo que o
    -- pipeline seja reexecutado sem gerar duplicidade (upsert no load).
    CONSTRAINT uq_fato_clima_cidade_hora UNIQUE (cidade, coletado_em)
);

-- Índices para acelerar consultas históricas e agregações
-- (ex.: "dias mais quentes do mês", "média de umidade por região").
CREATE INDEX IF NOT EXISTS idx_fato_clima_cidade ON fato_clima (cidade);
CREATE INDEX IF NOT EXISTS idx_fato_clima_coletado_em ON fato_clima (coletado_em);

-- Tabela de auditoria: registra cada execução de cada etapa do pipeline.
CREATE TABLE IF NOT EXISTS log_execucao (
    id              SERIAL PRIMARY KEY,
    etapa           VARCHAR(20)  NOT NULL,   -- extract | transform | load
    status          VARCHAR(20)  NOT NULL,   -- sucesso | falha
    mensagem        TEXT,
    qtd_registros   INTEGER      NOT NULL DEFAULT 0,
    executado_em    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_log_execucao_executado_em ON log_execucao (executado_em);

-- -----------------------------------------------------------------------------
-- Consultas de exemplo (mencionadas no escopo do projeto)
-- -----------------------------------------------------------------------------

-- Dias mais quentes do mês, por cidade:
-- SELECT cidade, date_trunc('day', coletado_em) AS dia, MAX(temperatura_max_c) AS temp_maxima
-- FROM fato_clima
-- WHERE date_trunc('month', coletado_em) = date_trunc('month', now())
-- GROUP BY cidade, dia
-- ORDER BY temp_maxima DESC;

-- Média de umidade por cidade nos últimos 7 dias:
-- SELECT cidade, ROUND(AVG(umidade_pct), 1) AS umidade_media
-- FROM fato_clima
-- WHERE coletado_em >= now() - INTERVAL '7 days'
-- GROUP BY cidade
-- ORDER BY umidade_media DESC;

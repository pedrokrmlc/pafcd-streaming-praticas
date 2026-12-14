-- Tabelas de saída do pipeline da Aula 5 (criadas no primeiro boot do Postgres)

CREATE TABLE IF NOT EXISTS vendas_por_janela (
    janela_inicio  TIMESTAMPTZ NOT NULL,
    janela_fim     TIMESTAMPTZ NOT NULL,
    categoria      TEXT        NOT NULL,
    pedidos        INTEGER     NOT NULL,
    unidades       INTEGER     NOT NULL,
    receita        NUMERIC(12,2) NOT NULL,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (janela_inicio, categoria)
);

CREATE TABLE IF NOT EXISTS cliques_por_janela (
    janela_inicio  TIMESTAMPTZ NOT NULL,
    janela_fim     TIMESTAMPTZ NOT NULL,
    categoria      TEXT        NOT NULL,
    cliques        INTEGER     NOT NULL,
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (janela_inicio, categoria)
);

CREATE TABLE IF NOT EXISTS alertas (
    id          BIGSERIAL PRIMARY KEY,
    tipo        TEXT        NOT NULL,   -- 'login_suspeito' | 'pedido_sem_pagamento'
    chave       TEXT        NOT NULL,   -- usuario_id ou pedido_id
    detalhe     TEXT,
    ts_evento   TIMESTAMPTZ NOT NULL,
    criado_em   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tipo, chave, ts_evento)     -- reprocessamento não duplica alertas
);

-- Laboratório final: preço dinâmico (o notebook também cria estas tabelas, para VMs antigas)

CREATE TABLE IF NOT EXISTS preco_dinamico (            -- última janela de cada zona (o "mapa atual")
    zona           TEXT PRIMARY KEY,
    zona_lat       INTEGER NOT NULL,
    zona_lon       INTEGER NOT NULL,
    lat            DOUBLE PRECISION NOT NULL,          -- centro da zona
    lon            DOUBLE PRECISION NOT NULL,
    janela_inicio  TIMESTAMP NOT NULL,                 -- UTC
    janela_fim     TIMESTAMP NOT NULL,
    demanda        BIGINT NOT NULL,
    oferta         BIGINT NOT NULL,
    multiplicador  DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS preco_dinamico_historico (  -- uma linha por zona e janela
    zona           TEXT NOT NULL,
    zona_lat       INTEGER NOT NULL,
    zona_lon       INTEGER NOT NULL,
    lat            DOUBLE PRECISION NOT NULL,
    lon            DOUBLE PRECISION NOT NULL,
    janela_inicio  TIMESTAMP NOT NULL,
    janela_fim     TIMESTAMP NOT NULL,
    demanda        BIGINT NOT NULL,
    oferta         BIGINT NOT NULL,
    multiplicador  DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (janela_inicio, zona)
);

CREATE TABLE IF NOT EXISTS motoristas_atual (          -- última posição de cada motorista
    motorista_id   TEXT PRIMARY KEY,
    lat            DOUBLE PRECISION NOT NULL,
    lon            DOUBLE PRECISION NOT NULL,
    status         TEXT NOT NULL,
    ts             TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS corridas_por_minuto (
    janela_inicio      TIMESTAMP PRIMARY KEY,
    janela_fim         TIMESTAMP NOT NULL,
    solicitadas        BIGINT NOT NULL,
    aceitas            BIGINT NOT NULL,
    sem_motorista      BIGINT NOT NULL,
    distancia_media_km DOUBLE PRECISION
);

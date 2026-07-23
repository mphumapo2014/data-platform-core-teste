-- Gold model: Railway Origin-Destination (O-D) matrix for grain cargo
-- (soybean, corn and their meal/bran by-products), by year, origin and
-- destination.
--
-- This is the Matriz OD ferroviária requested by CONAB (see reunião
-- semanal 14/07/2026 e 07/07/2026, e Dados_Importantes_Graos_TED_CONAB.pdf,
-- secao 2.2 "Escoamento": "Pares origem-destino ... Alimenta modelo de
-- Cadeias de Markov").
--
-- Source: stg_antt_movimentacaocarga (raw.antt_movimentacaocarga), ANTT's
-- station-to-station cargo movement dataset -- the ONLY ONTL railway
-- source with real origin/destination granularity. Confirmed live
-- 2026-07-20: destination stations map to real Brazilian grain export
-- terminals (Santos/SP, Ponta da Madeira/MA, Tubarão/ES, D. Pedro II/PR,
-- São Francisco do Sul/SC, Rio Grande/RS, among others).
--
-- vw_anuario_transpsojamilhoinstportuarias, despite its name ("...
-- inst portuárias"), was inspected live and ruled out as a source: it has
-- no origin/destination columns at all, just a national annual total by
-- modal (see stg_antt_transp_soja_milho_portos).
--
-- Grain filter: mercadoria IN ('Soja', 'Farelo de Soja', 'Grãos - Milho',
-- 'Farelo de Milho') -- confirmed live against the actual distinct
-- vhr_mercadoria values in raw.antt_movimentacaocarga (there is no single
-- "grupo"/"subgrupo" value that isolates exactly these four; grupo =
-- 'Setor Agrícola, Extração Vegetal e Celulose' also includes fertilizers,
-- wood, sugar, etc.).
--
-- Grain: one row per ano + mercadoria + origin station + destination
-- station (both UF/região are carried along for roll-up in Superset).
-- Checked live: only ~14k raw rows behind this filter across 2007-2026,
-- 102 origin stations, 95 destination stations -- station-level detail is
-- cheap here, no need to pre-aggregate up to UF-only.
WITH base AS (
    SELECT
        ano,
        mercadoria,
        grupo,
        subgrupo,
        uf_origem,
        regiao_origem,
        estacao_origem,
        sigla_estacao_origem,
        uf_destino,
        regiao_destino,
        estacao_destino,
        sigla_estacao_destino,
        toneladas_uteis,
        toneladas_km_uteis
    FROM {{ ref('stg_antt_movimentacaocarga') }}
    WHERE mercadoria IN ('Soja', 'Farelo de Soja', 'Grãos - Milho', 'Farelo de Milho')
)

SELECT
    ano,
    mercadoria,
    uf_origem,
    regiao_origem,
    estacao_origem,
    sigla_estacao_origem,
    uf_destino,
    regiao_destino,
    estacao_destino,
    sigla_estacao_destino,
    COUNT(*) AS qtd_movimentacoes,
    SUM(toneladas_uteis) AS toneladas_uteis,
    SUM(toneladas_km_uteis) AS toneladas_km_uteis
FROM base
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
ORDER BY ano DESC, toneladas_uteis DESC

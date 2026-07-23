-- Gold model: National annual grain-by-rail overview
-- Cross-references soybean/corn/soybean-meal railway volumes with overall
-- railway production and cargo-mix context, to support CONAB's grain
-- logistics analysis.
--
-- Note on granularity: the ONTL "Anuario" source datasets behind
-- stg_antt_soja_milho_ferrovia, stg_antt_ferro_producao and
-- stg_antt_ferro_cargas_transp are published at national level only (one
-- row per ano) -- there is no per-railway breakdown for soja/milho/farelo
-- at the source. Per-railway detail lives in ferrovia_infraestrutura_operacao
-- instead.

WITH graos AS (
    SELECT
        ano,
        soja_toneladas,
        milho_toneladas,
        farelo_soja_toneladas,
        (soja_toneladas + milho_toneladas + farelo_soja_toneladas) AS total_graos_toneladas
    FROM {{ ref('stg_antt_soja_milho_ferrovia') }}
),

producao AS (
    SELECT
        ano,
        toneladas_uteis AS total_toneladas_uteis,
        toneladas_km_uteis AS total_toneladas_km_uteis
    FROM {{ ref('stg_antt_ferro_producao') }}
),

cargas_mix AS (
    SELECT
        ano,
        pct_graneis_agricolas,
        pct_minerio_ferro,
        pct_outros
    FROM {{ ref('stg_antt_ferro_cargas_transp') }}
),

bulk AS (
    SELECT
        ano,
        toneladas_uteis AS total_granel_nao_agricola_toneladas
    FROM {{ ref('stg_antt_mov_transp_ferroviario') }}
),

trens AS (
    SELECT
        ano,
        SUM(qtd_trens_movimentados) AS total_trens_movimentados
    FROM {{ ref('stg_antt_movimentotrensdecarga') }}
    GROUP BY 1
)

SELECT
    g.ano,
    g.soja_toneladas,
    g.milho_toneladas,
    g.farelo_soja_toneladas,
    g.total_graos_toneladas,
    p.total_toneladas_uteis,
    p.total_toneladas_km_uteis,
    c.pct_graneis_agricolas,
    c.pct_minerio_ferro,
    c.pct_outros,
    COALESCE(b.total_granel_nao_agricola_toneladas, 0.0) AS total_granel_nao_agricola_toneladas,
    COALESCE(t.total_trens_movimentados, 0) AS total_trens_movimentados,
    ROUND(
        CASE WHEN p.total_toneladas_uteis > 0
             THEN (g.total_graos_toneladas / p.total_toneladas_uteis) * 100
             ELSE NULL END,
    2) AS pct_graos_sobre_producao_total
FROM graos g
LEFT JOIN producao p ON g.ano = p.ano
LEFT JOIN cargas_mix c ON g.ano = c.ano
LEFT JOIN bulk b ON g.ano = b.ano
LEFT JOIN trens t ON g.ano = t.ano
ORDER BY g.ano DESC

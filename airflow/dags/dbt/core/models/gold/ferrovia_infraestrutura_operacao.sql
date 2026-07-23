-- Gold model: Per-railway annual infrastructure & operation profile
-- Combines the ida/volta traffic split, train movement counts, terminal
-- capacity and authorized max speed -- one row per ferrovia/ano -- to help
-- identify which railways have the throughput and infrastructure to move
-- grain efficiently to port.
--
-- Base table is stg_antt_ferrovia_portos (ida/volta split) since that's the
-- metric most directly relevant to CONAB's grain-to-port logistics
-- question; other railways that never move freight toward a port (and so
-- never appear in that source) are intentionally excluded rather than
-- padded in with nulls.
--
-- Note: pct_tu_ida/pct_tu_volta are PERCENTAGES (sum to 100 per row at the
-- source), not absolute tonnage -- confirmed on 2026-07-18 against
-- raw.vw_anuario_ferrooperacaoportos. An earlier version of this model
-- mislabeled and summed them as if they were tonnage; there is no absolute
-- port-bound tonnage figure in this source, so it's simply not included.

WITH portos AS (
    SELECT
        ferrovia,
        ano,
        pct_tu_ida,
        pct_tu_volta
    FROM {{ ref('stg_antt_ferrovia_portos') }}
),

trens AS (
    SELECT
        ferrovia,
        ano,
        SUM(qtd_trens_movimentados) AS total_trens_movimentados
    FROM {{ ref('stg_antt_movimentotrensdecarga') }}
    GROUP BY 1, 2
),

terminais AS (
    SELECT
        ferrovia,
        ano,
        COUNT(DISTINCT id_terminal_ferroviario) AS total_terminais,
        SUM(capacidade_tu_dia) AS capacidade_total_tu_dia,
        SUM(capacidade_vagoes_dia) AS capacidade_total_vagoes_dia
    FROM {{ ref('stg_antt_terminal_ferroviario') }}
    GROUP BY 1, 2
),

velocidade AS (
    SELECT
        ferrovia,
        ano,
        ROUND(AVG(velocidade_maxima_kmh), 2) AS velocidade_media_autorizada_kmh
    FROM {{ ref('stg_antt_velocidade_max_trem') }}
    GROUP BY 1, 2
)

SELECT
    p.ferrovia,
    p.ano,
    p.pct_tu_ida,
    p.pct_tu_volta,
    COALESCE(t.total_trens_movimentados, 0) AS total_trens_movimentados,
    COALESCE(term.total_terminais, 0) AS total_terminais,
    COALESCE(term.capacidade_total_tu_dia, 0) AS capacidade_total_tu_dia,
    COALESCE(term.capacidade_total_vagoes_dia, 0) AS capacidade_total_vagoes_dia,
    v.velocidade_media_autorizada_kmh
FROM portos p
LEFT JOIN trens t ON p.ferrovia = t.ferrovia AND p.ano = t.ano
LEFT JOIN terminais term ON p.ferrovia = term.ferrovia AND p.ano = term.ano
LEFT JOIN velocidade v ON p.ferrovia = v.ferrovia AND p.ano = v.ano
ORDER BY p.ano DESC, p.ferrovia

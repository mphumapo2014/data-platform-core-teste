-- Gold model: Cross-referencing CONAB static storage capacity with ANTAQ vessel berthing operations
-- Provides insights into port grain buffers (storage capacity vs queue and operational times)

WITH conab_grouped AS (
    SELECT
        municipio_ibge,
        municipio_nome,
        uf,
        ano,
        SUM(quantidade_armazens) AS total_armazens,
        SUM(capacidade_estatica_t) AS total_capacidade_estatica_t
    FROM {{ ref('stg_conab_armazens') }}
    GROUP BY 1, 2, 3, 4
),

antaq_grouped AS (
    SELECT
        municipio_ibge,
        ano,
        COUNT(DISTINCT id_atracacao) AS total_atracacoes,
        -- Tempo de espera medio em fundeio/fila para iniciar operacao (dias)
        ROUND(AVG(data_inicio_operacao - data_chegada), 2) AS tempo_espera_medio_dias,
        -- Tempo medio de permanencia no berco (dias)
        ROUND(AVG(data_desatracacao - data_atracacao), 2) AS tempo_berco_medio_dias
    FROM {{ ref('stg_antaq_atracacoes') }}
    GROUP BY 1, 2
)

SELECT
    c.municipio_ibge,
    c.municipio_nome,
    c.uf,
    c.ano,
    c.total_armazens,
    c.total_capacidade_estatica_t,
    COALESCE(a.total_atracacoes, 0) AS total_atracacoes_portuarias,
    COALESCE(a.tempo_espera_medio_dias, 0.0) AS tempo_espera_navio_medio_dias,
    COALESCE(a.tempo_berco_medio_dias, 0.0) AS tempo_operacao_navio_medio_dias
FROM conab_grouped c
LEFT JOIN antaq_grouped a
    ON c.municipio_ibge = a.municipio_ibge
    AND c.ano = a.ano
ORDER BY c.total_capacidade_estatica_t DESC, a.total_atracacoes DESC

-- Cleaned staging model for ANTT monthly railway transport summary (resenha), by merchandise group
WITH source AS (
    SELECT * FROM {{ source('raw', 'resenha_transporteferroviario') }}
),
staged AS (
    SELECT
        CAST(int_idatransporteferroviario AS INT) AS id_resenha_transporte,
        CAST(int_ano AS INT) AS ano,
        CAST(int_mes AS INT) AS mes,
        TRIM(vhr_grupomercadoria) AS grupo_mercadoria,
        CAST(int_cargaferroviaria AS NUMERIC(18, 2)) AS carga_ferroviaria_toneladas
    FROM source
)
SELECT * FROM staged

-- Cleaned staging model for ANTT annual non-agricultural solid bulk movement by railway
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_movtranspferroviario') }}
),
staged AS (
    SELECT
        CAST(int_ano AS INT) AS ano,
        CAST(int_tu AS NUMERIC(18, 2)) AS toneladas_uteis
    FROM source
)
SELECT * FROM staged

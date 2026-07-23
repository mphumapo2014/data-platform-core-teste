-- Cleaned staging model for ANTT annual soybean/corn/soybean-meal transported by railway
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_ferrotranspmilhosoja') }}
),
staged AS (
    SELECT
        CAST(int_ano AS INT) AS ano,
        CAST(int_milho AS NUMERIC(18, 2)) AS milho_toneladas,
        CAST(int_soja AS NUMERIC(18, 2)) AS soja_toneladas,
        CAST(int_farelosoja AS NUMERIC(18, 2)) AS farelo_soja_toneladas
    FROM source
)
SELECT * FROM staged

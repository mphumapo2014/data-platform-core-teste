-- Cleaned staging model for ANTT total annual railway production (TU/TKU)
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_ferrotranspproducao') }}
),
staged AS (
    SELECT
        CAST(int_ano AS INT) AS ano,
        CAST(int_tu AS NUMERIC(18, 2)) AS toneladas_uteis,
        CAST(int_tku AS NUMERIC(20, 2)) AS toneladas_km_uteis
    FROM source
)
SELECT * FROM staged

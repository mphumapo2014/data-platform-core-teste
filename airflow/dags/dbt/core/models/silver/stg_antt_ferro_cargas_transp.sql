-- Cleaned staging model for ANTT railway cargo composition (% share by group, per year)
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_ferrocargastransp') }}
),
staged AS (
    SELECT
        CAST(int_ano AS INT) AS ano,
        CAST(flt_graneisagricolas AS NUMERIC(10, 4)) AS pct_graneis_agricolas,
        CAST(flt_minerioferro AS NUMERIC(10, 4)) AS pct_minerio_ferro,
        CAST(flt_outros AS NUMERIC(10, 4)) AS pct_outros
    FROM source
)
SELECT * FROM staged

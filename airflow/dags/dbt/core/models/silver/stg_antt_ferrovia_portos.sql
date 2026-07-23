-- Cleaned staging model for ANTT annual railway operation towards ports, per railway.
-- int_tuida/int_tuvolta are percentages (they sum to 100 per ferrovia/ano in the
-- source, confirmed against raw.vw_anuario_ferrooperacaoportos on 2026-07-18),
-- i.e. the split of useful-tonnage movement between "ida" (toward port) and
-- "volta" (return trip) -- NOT absolute tonnage. Named pct_* to avoid the
-- earlier mistake of treating them as tonnage.
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_ferrooperacaoportos') }}
),
staged AS (
    SELECT
        CAST(int_ano AS INT) AS ano,
        -- UPPER: normalized so Gold-layer joins against other railway
        -- Silver models work regardless of this source's casing.
        UPPER(TRIM(vhr_ferrovia)) AS ferrovia,
        CAST(int_tuida AS NUMERIC(5, 2)) AS pct_tu_ida,
        CAST(int_tuvolta AS NUMERIC(5, 2)) AS pct_tu_volta
    FROM source
)
SELECT * FROM staged

-- Cleaned staging model for ANTT annual soybean/corn transport reaching
-- port facilities, broken down by modal (railway / inland waterway /
-- highway).
--
-- SCHEMA CORRECTION (validated live against Postgres on 2026-07-20): despite
-- its name and this project's original docstrings, vw_anuario_transpsojamilhoinstportuarias
-- is NOT an origin-destination table. It has no per-port, per-station or
-- per-product (soja vs. milho) breakdown at all. Its real (and only) raw
-- columns are int_ano, vhr_ferroviario, flt_navinterior and flt_rodoviario:
-- one row per year with the total soybean+corn tonnage reaching port
-- facilities nationally, split by each of the three transport modals. It
-- does NOT feed the railway Origin-Destination matrix -- that comes
-- entirely from stg_antt_movimentacaocarga instead (see the
-- ferrovia_matriz_od Gold model). Kept here as a useful multimodal
-- comparison metric (how much of the soja/milho-to-port flow moves by each
-- modal, nationally, per year).
--
-- Also confirmed live: the raw table carries 2-7 duplicate (fully
-- identical) rows per year. This matches the source API/view itself, not
-- an artifact of our own upsert logic -- both the daily sync and the
-- historical backfill already delete-then-insert per year, so re-running
-- them does not accumulate duplicates across runs. Deduplicated here at
-- staging with SELECT DISTINCT.
WITH source AS (
    SELECT * FROM {{ source('raw', 'vw_anuario_transpsojamilhoinstportuarias') }}
),
staged AS (
    SELECT DISTINCT
        CAST(int_ano AS INT) AS ano,
        CAST(vhr_ferroviario AS NUMERIC(18, 2)) AS soja_milho_ferroviario_toneladas,
        CAST(flt_navinterior AS NUMERIC(18, 2)) AS soja_milho_navinterior_toneladas,
        CAST(flt_rodoviario AS NUMERIC(18, 2)) AS soja_milho_rodoviario_toneladas
    FROM source
)
SELECT * FROM staged

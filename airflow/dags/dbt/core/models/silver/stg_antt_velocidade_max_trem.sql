-- Cleaned staging model for ANTT authorized max train speed per line segment (loaded + empty)
WITH source AS (
    SELECT * FROM {{ source('raw', 'antt_velocidademaximatrem') }}
),
staged AS (
    SELECT
        CAST(id_velocidade_registro AS INT) AS id_velocidade_registro,
        CAST(int_ano AS INT) AS ano,
        -- UPPER: this source's casing ("Efc", "Mrs"...) doesn't match other
        -- railway sources ("EFC", "MRS"...); normalized so Gold-layer joins
        -- across railway Silver models work regardless of source casing.
        UPPER(TRIM(vhr_ferrovia)) AS ferrovia,
        TRIM(vhr_dadovmlinhaferrea) AS linha_ferrea,
        CAST(int_velocidade AS INT) AS velocidade_maxima_kmh,
        CAST(int_kminicial AS INT) AS km_inicial,
        CAST(int_kmfinal AS INT) AS km_final,
        TRIM(tipo_trem) AS tipo_trem
    FROM source
)
SELECT * FROM staged

-- Cleaned staging model for ANTT cargo train movements per railway/month
WITH source AS (
    SELECT * FROM {{ source('raw', 'antt_movimentotrensdecarga') }}
),
staged AS (
    SELECT
        CAST(int_idamovimentotrensdecarga AS INT) AS id_movimentacao_trem,
        -- UPPER: normalized so Gold-layer joins against other railway
        -- Silver models work regardless of this source's casing.
        UPPER(TRIM(vhr_ferrovia)) AS ferrovia,
        CAST(int_ano AS INT) AS ano,
        TRIM(vhr_mes) AS mes_nome,
        CAST(int_qtdmovimtrentranspferrov AS INT) AS qtd_trens_movimentados
    FROM source
)
SELECT * FROM staged

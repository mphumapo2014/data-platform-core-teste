-- Cleaned staging model for ANTT railway cargo movement (station-to-station, TU/TKU by merchandise)
WITH source AS (
    SELECT * FROM {{ source('raw', 'antt_movimentacaocarga') }}
),

staged AS (
    SELECT
        CAST(int_idamovimentacaocarga AS INT) AS id_movimentacao_carga,
        CAST(int_ano AS INT) AS ano,
        TRIM(vhr_mes) AS mes_nome,
        CAST(dtt_datamovimentacao AS DATE) AS data_movimentacao,
        TRIM(vhr_ferrovia) AS ferrovia,
        TRIM(vhr_mercadoria) AS mercadoria,
        TRIM(vhr_codmercadoria) AS codigo_mercadoria,
        TRIM(vhr_subgrupo) AS subgrupo,
        TRIM(vhr_grupo) AS grupo,
        TRIM(vhr_estacaoorigem) AS estacao_origem,
        TRIM(vhr_siglaestacaoorigem) AS sigla_estacao_origem,
        CAST(int_codigoibgeuf_origem AS INT) AS uf_origem_ibge,
        TRIM(vhr_uforigem) AS uf_origem,
        TRIM(vhr_nomeregiao_origem) AS regiao_origem,
        TRIM(vhr_estacaodestino) AS estacao_destino,
        TRIM(vhr_siglaestacaodestino) AS sigla_estacao_destino,
        CAST(int_codigoibgeuf_destino AS INT) AS uf_destino_ibge,
        TRIM(vhr_ufdestino) AS uf_destino,
        TRIM(vhr_nomeregiao_destino) AS regiao_destino,
        CAST(int_tu AS NUMERIC(15, 2)) AS toneladas_uteis,
        CAST(int_tku AS NUMERIC(18, 2)) AS toneladas_km_uteis
    FROM source
)

SELECT * FROM staged

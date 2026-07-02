-- Cleaned staging model for CONAB storage capacities
WITH source AS (
    SELECT * FROM {{ source('raw', 'conab_qtdcapacidarmazenmunicipio') }}
),

staged AS (
    SELECT
        CAST(int_idaqtdcapacidarmazenmunicipio AS INT) AS id_capacidade_municipio,
        CAST(int_codigoibgemunicipio AS INT) AS municipio_ibge,
        TRIM(vhr_municipio) AS municipio_nome,
        TRIM(vhr_uf) AS uf,
        CAST(int_ano AS INT) AS ano,
        TRIM(vhr_mes) AS mes_nome,
        CAST(int_quantidade AS INT) AS quantidade_armazens,
        CAST(int_capacidadeestatica AS NUMERIC(15, 2)) AS capacidade_estatica_t,
        CAST(dtt_etlultimaalteracao AS TIMESTAMP) AS data_atualizacao_etl
    FROM source
)

SELECT * FROM staged

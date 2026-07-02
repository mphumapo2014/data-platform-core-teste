-- Cleaned staging model for ANTAQ port vessel dockings
WITH source AS (
    SELECT * FROM {{ source('raw', 'antaq_atracacaoembarcacao') }}
),

staged AS (
    SELECT
        CAST(int_idaatracacaoembarcacao AS INT) AS id_atracacao_embarcacao,
        CAST(int_idatracacao AS INT) AS id_atracacao,
        TRIM(vhr_cdtup) AS codigo_porto,
        TRIM(vhr_porto_atracacao) AS porto_nome,
        TRIM(vhr_apelido_instalacaoportuaria) AS porto_apelido,
        TRIM(vhr_complexoportuario) AS complexo_portuario,
        -- Conversao de datas do formato brasileiro DD/MM/YYYY para DATE
        TO_DATE(dte_dataatracacaoo, 'DD/MM/YYYY') AS data_atracacao,
        TO_DATE(dte_datachegada, 'DD/MM/YYYY') AS data_chegada,
        TO_DATE(dte_datadesatracacao, 'DD/MM/YYYY') AS data_desatracacao,
        TO_DATE(dte_datainiciooperacao, 'DD/MM/YYYY') AS data_inicio_operacao,
        TO_DATE(dte_dataterminooperacao, 'DD/MM/YYYY') AS data_termino_operacao,
        CAST(int_ano AS INT) AS ano,
        TRIM(vhr_mes) AS mes_nome,
        TRIM(vhr_tipodeoperacao) AS tipo_operacao,
        TRIM(vhr_tipodenavegacaodaatracacao) AS tipo_navegacao,
        CAST(int_codigoibgemunicipio AS INT) AS municipio_ibge,
        TRIM(vhr_nomemunicipio) AS municipio_nome,
        TRIM(vhr_siglauf) AS uf
    FROM source
)

SELECT * FROM staged

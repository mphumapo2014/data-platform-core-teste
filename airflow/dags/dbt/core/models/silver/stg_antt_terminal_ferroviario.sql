-- Cleaned staging model for ANTT railway terminals: capacity, timings and location by station
WITH source AS (
    SELECT * FROM {{ source('raw', 'antt_terminalferroviario') }}
),
staged AS (
    SELECT
        CAST(int_idaterminalferroviario AS INT) AS id_terminal_ferroviario,
        CAST(int_ano AS INT) AS ano,
        -- UPPER: normalized so Gold-layer joins against other railway
        -- Silver models work regardless of this source's casing.
        UPPER(TRIM(vhr_ferrovia)) AS ferrovia,
        TRIM(vhr_estacaoferroviaria) AS estacao_ferroviaria,
        TRIM(vhr_terminal) AS terminal,
        CAST(int_capacidadevagaodia AS INT) AS capacidade_vagoes_dia,
        CAST(int_capacidadevagaotudia AS INT) AS capacidade_tu_dia,
        CAST(int_horasfuncionamentopordia AS INT) AS horas_funcionamento_dia,
        CAST(flt_tempomediocargavagaohora AS NUMERIC(10, 4)) AS tempo_medio_carga_vagao_horas,
        CAST(flt_tempomediocargatuhora AS NUMERIC(10, 4)) AS tempo_medio_carga_tu_horas,
        CAST(flt_tempomediodescargavagaohora AS NUMERIC(10, 4)) AS tempo_medio_descarga_vagao_horas,
        CAST(flt_tempomediodescargatuhora AS NUMERIC(10, 4)) AS tempo_medio_descarga_tu_horas,
        TRIM(vhr_mercadorias) AS mercadorias,
        CAST(int_codigoibgemunicipio AS INT) AS municipio_ibge,
        TRIM(vhr_nomemunicipio) AS municipio_nome,
        CAST(int_codigoibgeuf AS INT) AS uf_ibge,
        TRIM(vhr_siglauf) AS uf,
        CAST(int_codigoibgeregiao AS INT) AS regiao_ibge,
        TRIM(vhr_regiao) AS regiao
    FROM source
)
SELECT * FROM staged

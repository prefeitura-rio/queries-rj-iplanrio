{{
    config(
        alias='funcoes_ev',
        materialized="table",
        tags=["raw", "ergon", "funcoes_ev"],
        description="Funções existentes na administração direta ou indireta da prefeitura do Rio de Janeiro."
    )
}}

SELECT
    SAFE_CAST(FUNCAO AS STRING) AS id_funcao,
    SAFE_CAST(NOME AS STRING) AS nome,
    SAFE_CAST(CONTROLE_VAGA AS STRING) AS tipo_controle_vaga,
    SAFE_CAST(PONTPUBL AS STRING) AS id_publicacao,
    DATE(DT_INICIO_CONTR_VAGA) AS data_inicio_controle_vaga,
    SAFE_CAST(ID_REG AS STRING) AS id_registro,
    _prefect_extracted_at AS updated_at
FROM {{ source('brutos_recursos_humanos_ergon', 'funcoes_ev_') }}

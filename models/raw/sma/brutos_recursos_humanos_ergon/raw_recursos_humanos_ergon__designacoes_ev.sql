{{
    config(
        alias='designacoes_ev',
        materialized="table",
        tags=["raw", "ergon", "designacoes_ev"],
        description="Eventos de designação de funcionários para funções na administração direta ou indireta da prefeitura do Rio de Janeiro."
    )
}}

SELECT
    SAFE_CAST(NUMFUNC AS STRING) AS id_funcionario,
    SAFE_CAST(NUMVINC AS STRING) AS id_vinculo,
    DATE(DTINI) AS data_inicio,
    DATE(DTFIM) AS data_fim,
    SAFE_CAST(FUNCAO AS STRING) AS id_funcao,
    SAFE_CAST(SETOR AS STRING) AS id_setor,
    SAFE_CAST(OBS AS STRING) AS observacoes,
    SAFE_CAST(NUMFUNCSUBS1 AS STRING) AS id_funcionario_substituido_1,
    SAFE_CAST(NUMVINCSUBS1 AS STRING) AS id_vinculo_substituido_1,
    SAFE_CAST(NUMFUNCSUBS2 AS STRING) AS id_funcionario_substituido_2,
    SAFE_CAST(NUMVINCSUBS2 AS STRING) AS id_vinculo_substituido_2,
    SAFE_CAST(PONTPUBL AS STRING) AS id_publicacao,
    SAFE_CAST(NUMERO_VAGA AS STRING) AS numero_vaga,
    SAFE_CAST(PONTLEI AS STRING) AS id_lei,
    SAFE_CAST(EMP_CODIGO AS STRING) AS id_empresa,
    SAFE_CAST(ID_REG AS STRING) AS id_registro,
    _prefect_extracted_at AS updated_at
FROM {{ source('brutos_recursos_humanos_ergon', 'designacoes_ev') }}

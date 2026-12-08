{{
    config(
        alias='classificacao_cenario_sla',
        schema='adm_central_atendimento_1746',
        materialized='table',
    )
}}

SELECT
    SAFE_CAST(ds_cenario AS STRING) AS ds_cenario,
    SAFE_CAST(fl_ativo AS BOOL) AS fl_ativo,
    SAFE_CAST(fl_padrao AS BOOL) AS fl_padrao,
    SAFE_CAST(fl_prazo_corrido AS BOOL) AS fl_prazo_corrido,
    SAFE_CAST(fl_prazo_corrido_bonus AS BOOL) AS fl_prazo_corrido_bonus,
    SAFE_CAST(ic_prazo_tipo AS STRING) AS ic_prazo_tipo,
    SAFE_CAST(ic_prazo_tipo_bonus AS STRING) AS ic_prazo_tipo_bonus,
    SAFE_CAST(ic_prazo_unidade_tempo AS STRING) AS ic_prazo_unidade_tempo,
    SAFE_CAST(ic_prazo_unidade_tempo_bonus AS STRING) AS ic_prazo_unidade_tempo_bonus,
    SAFE_CAST(id_cenario AS INT64) AS id_cenario,
    SAFE_CAST(id_classificacao_fk AS INT64) AS id_classificacao_fk,
    SAFE_CAST(nu_prazo AS INT64) AS nu_prazo,
    SAFE_CAST(nu_prazo_bonus AS INT64) AS nu_prazo_bonus,
FROM {{ source('brutos_1746_staging_airbyte', 'tb_classificacao_cenario_sla') }}

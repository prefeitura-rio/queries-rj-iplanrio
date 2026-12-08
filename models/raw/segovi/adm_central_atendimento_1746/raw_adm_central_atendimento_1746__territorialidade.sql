{{
    config(
        alias='territorialidade',
        schema='adm_central_atendimento_1746',
        materialized='table',
    )
}}

SELECT
    SAFE_CAST(ds_area_planejamento AS STRING) AS ds_area_planejamento,
    SAFE_CAST(fl_ativo AS BOOL) AS fl_ativo,
    SAFE_CAST(id_territorialidade AS INT64) AS id_territorialidade,
    SAFE_CAST(no_area_planejamento AS STRING) AS no_area_planejamento,
FROM {{ source('brutos_1746_staging_airbyte', 'tb_territorialidade') }}

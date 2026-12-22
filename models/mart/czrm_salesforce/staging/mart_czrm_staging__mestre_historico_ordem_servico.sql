{{
    config(
        alias="mestre_historico_ordem_servico",
        materialized="table",
        partition_by={"field": "alterado_em", "data_type": "datetime", "granularity": "day"},
        cluster_by=["os_id", "campo"],
    )
}}
{{ mart_czrm__mestre_historico_ordem_servico("raw_czrm_staging__") }}

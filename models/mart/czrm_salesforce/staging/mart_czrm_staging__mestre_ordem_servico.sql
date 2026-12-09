{{ config(
    alias="mestre_ordem_servico",
    materialized="table",
    partition_by={"field": "criado_em", "data_type": "datetime", "granularity": "day"},
    cluster_by=["status", "servico"],
) }}
{{ mart_czrm__mestre_ordem_servico("raw_czrm_staging__") }}

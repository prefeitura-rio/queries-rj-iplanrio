{{ config(
    alias="mestre_andamento",
    materialized="table",
    partition_by={"field": "data_hora", "data_type": "datetime", "granularity": "day"},
    cluster_by=["tipo", "status"],
) }}
{{ mart_czrm__mestre_andamento("raw_czrm_staging__") }}

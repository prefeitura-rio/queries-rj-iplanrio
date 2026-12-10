{{
    config(
        alias="mestre_pesquisa_satisfacao",
        materialized="table",
        partition_by={
            "field": "data_da_resposta",
            "data_type": "datetime",
            "granularity": "day",
        },
        cluster_by=["numero_pesquisa"],
    )
}}
{{ mart_czrm__mestre_pesquisa_satisfacao("raw_czrm_staging__") }}

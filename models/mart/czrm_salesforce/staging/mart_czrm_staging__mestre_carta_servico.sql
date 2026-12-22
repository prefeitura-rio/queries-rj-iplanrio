{{
    config(
        alias="mestre_carta_servico",
        materialized="table",
        cluster_by=["knowledge_article_id"],
    )
}}
{{ mart_czrm__mestre_carta_servico("raw_czrm_staging__") }}

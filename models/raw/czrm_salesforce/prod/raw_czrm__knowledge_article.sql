{{
    config(
        alias="knowledge_article",
        materialized="table",
    )
}}
{{ raw_czrm__knowledge_article("czrm_salesforce_org_producao") }}

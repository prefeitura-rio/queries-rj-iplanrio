{{
    config(
        alias="knowledge_article",
        materialized="table",
        on_schema_change="sync_all_columns",
    )
}}
{{ raw_czrm__knowledge_article("czrm_salesforce_org_producao") }}

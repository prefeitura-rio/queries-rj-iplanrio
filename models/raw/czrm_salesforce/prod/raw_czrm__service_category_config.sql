{{
    config(
        alias="service_category_config",
        materialized="table",
        on_schema_change="sync_all_columns",
    )
}}
{{ raw_czrm__service_category_config("czrm_salesforce_org_producao") }}

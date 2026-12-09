{{
    config(
        alias="service_category_config",
        materialized="table",
    )
}}
{{ raw_czrm__service_category_config("czrm_salesforce_org_producao") }}

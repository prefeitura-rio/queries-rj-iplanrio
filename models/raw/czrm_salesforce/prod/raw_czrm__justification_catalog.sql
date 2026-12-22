{{
    config(
        alias="justification_catalog",
        materialized="table",
    )
}}
{{ raw_czrm__justification_catalog("czrm_salesforce_org_producao") }}

{{
    config(
        alias="administrative_division",
        materialized="table",
    )
}}
{{ raw_czrm__administrative_division("czrm_salesforce_org_producao") }}

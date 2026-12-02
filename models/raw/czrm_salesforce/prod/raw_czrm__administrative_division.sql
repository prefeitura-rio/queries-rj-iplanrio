{{
    config(
        alias="administrative_division",
        materialized="table",
        on_schema_change="sync_all_columns",
    )
}}
{{ raw_czrm__administrative_division("czrm_salesforce_org_producao") }}

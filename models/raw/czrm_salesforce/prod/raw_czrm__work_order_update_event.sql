{{
    config(
        alias="work_order_update_event",
        materialized="table",
        on_schema_change="sync_all_columns",
    )
}}
{{ raw_czrm__work_order_update_event("czrm_salesforce_org_producao") }}

{{
    config(
        alias="work_order_update_event",
        materialized="table",
    )
}}
{{ raw_czrm__work_order_update_event("czrm_salesforce_org_producao") }}

{{
    config(
        alias="work_order_history",
        materialized="incremental",
        unique_key="id",
        incremental_strategy="merge",
        partition_by={
            "field": "created_date",
            "data_type": "datetime",
            "granularity": "day",
        },
        cluster_by=["work_order_id"],
        on_schema_change="sync_all_columns",
    )
}}
{{ raw_czrm__work_order_history("czrm_salesforce_org_producao") }}

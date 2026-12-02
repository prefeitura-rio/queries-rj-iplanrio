{
    config(
        alias="service_category_config",
        materialized="incremental",
        unique_key="id",
        partition_by={
            "field": "system_modstamp",
            "data_type": "datetime",
            "granularity": "day",
        },
        on_schema_change="sync_all_columns",
    )
}
{{ raw_czrm__service_category_config("czrm_salesforce_org_producao") }}

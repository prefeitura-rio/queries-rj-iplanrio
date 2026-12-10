{% macro raw_czrm__work_order_history(source_name) %}
select
    cast(Id as string)                          as id,
    cast(IsDeleted as boolean)                  as is_deleted,
    cast(WorkOrderId as string)                 as work_order_id,
    cast(Field as string)                       as field,
    cast(DataType as string)                    as data_type,
    cast(OldValue as string)                    as old_value,
    cast(NewValue as string)                    as new_value,
    cast(CreatedById as string)                 as created_by_id,
    datetime(CreatedDate, 'UTC')  as created_date,
    datetime(_airbyte_extracted_at, 'UTC') as _airbyte_extracted_at
from {{ source(source_name, "WorkOrderHistory") }}

{% if is_incremental() %}
where datetime(CreatedDate, 'UTC') >= (
    select coalesce(max(created_date), '1900-01-01 00:00:00') from {{ this }}
)
{% endif %}
{% endmacro %}

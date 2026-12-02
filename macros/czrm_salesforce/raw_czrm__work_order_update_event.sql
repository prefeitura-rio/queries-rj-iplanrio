{% macro raw_czrm__work_order_update_event(source_name) %}
select
    cast(Id as string)                         as id,
    cast(IsDeleted as boolean)                 as is_deleted,
    cast(Name as string)                       as name,
    cast(OwnerId as string)                    as owner_id,
    datetime(CreatedDate, 'UTC')               as created_date,
    cast(CreatedById as string)                as created_by_id,
    datetime(LastModifiedDate, 'UTC')          as last_modified_date,
    cast(LastModifiedById as string)           as last_modified_by_id,
    datetime(SystemModstamp, 'UTC')            as system_modstamp,
    datetime(LastViewedDate, 'UTC')            as last_viewed_date,
    datetime(LastReferencedDate, 'UTC')        as last_referenced_date,
    cast(Event_Type__c as string)              as event_type,
    cast(Unique_Key__c as string)              as unique_key,
    datetime(_airbyte_extracted_at, 'UTC')     as _airbyte_extracted_at
from {{ source(source_name, "WorkOrderUpdate_Event__c") }}

{% if is_incremental() %}
where datetime(SystemModstamp, 'UTC') >= (
    select coalesce(max(system_modstamp), '1900-01-01 00:00:00') from {{ this }}
)
{% endif %}
{% endmacro %}

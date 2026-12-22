{% macro raw_czrm__justification_catalog(source_name) %}
select
    cast(Id as string)                          as id,
    cast(OwnerId as string)                     as owner_id,
    cast(IsDeleted as boolean)                  as is_deleted,
    cast(Name as string)                        as name,
    cast(Is_Active__c as boolean)               as is_active,
    cast(Notification_Text__c as string)        as notification_text,
    cast(SGRC_Justification_Id__c as string)    as sgrc_justification_id,
    datetime(CreatedDate, 'UTC')  as created_date,
    cast(CreatedById as string)                 as created_by_id,
    datetime(LastModifiedDate, 'UTC') as last_modified_date,
    cast(LastModifiedById as string)            as last_modified_by_id,
    datetime(SystemModstamp, 'UTC') as system_modstamp,
    datetime(_airbyte_extracted_at, 'UTC') as _airbyte_extracted_at
from {{ source(source_name, "Justification_Catalog__c") }}
{% endmacro %}

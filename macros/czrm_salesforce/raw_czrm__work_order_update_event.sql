{% macro raw_czrm__work_order_update_event(source_name) %}
SELECT
    cast(Id AS string) AS id,
    cast(IsDeleted AS boolean) AS is_deleted,
    cast(Name AS string) AS name,
    cast(OwnerId AS string) AS owner_id,
    datetime(CreatedDate, 'UTC') AS created_date,
    cast(CreatedById AS string) AS created_by_id,
    datetime(LastModifiedDate, 'UTC') AS last_modified_date,
    cast(LastModifiedById AS string) AS last_modified_by_id,
    datetime(SystemModstamp, 'UTC') AS system_modstamp,
    datetime(LastViewedDate, 'UTC') AS last_viewed_date,
    datetime(LastReferencedDate, 'UTC') AS last_referenced_date,
    cast(Event_Type__c AS string) AS event_type,
    cast(Unique_Key__c AS string) AS unique_key,
    datetime(_airbyte_extracted_at, 'UTC') AS _airbyte_extracted_at
FROM
    {{source (source_name, "WorkOrderUpdate_Event__c")}} {% if is_incremental () %}
WHERE
    datetime(SystemModstamp, 'UTC') >= (
        SELECT
            coalesce(max(system_modstamp), '1900-01-01 00:00:00')
        FROM
            {{this}}
    ) {% endif %} {% endmacro %}

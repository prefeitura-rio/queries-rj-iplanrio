{% macro raw_czrm__administrative_division(source_name) %}
select
    cast(Id as string)                         as id,
    cast(OwnerId as string)                    as owner_id,
    cast(IsDeleted as boolean)                 as is_deleted,
    cast(Name as string)                       as nome,
    datetime(CreatedDate, 'UTC')               as created_date,
    cast(CreatedById as string)                as created_by_id,
    datetime(LastModifiedDate, 'UTC')          as last_modified_date,
    cast(LastModifiedById as string)           as last_modified_by_id,
    datetime(SystemModstamp, 'UTC')            as system_modstamp,
    datetime(LastViewedDate, 'UTC')            as last_viewed_date,
    datetime(LastReferencedDate, 'UTC')        as last_referenced_date,
    cast(Type__c as string)                    as type,
    cast(Nome_completo__c as string)           as nome_completo,
    cast(Codigo_IPP__c as string)              as codigo_ipp,
    cast(IPP_Source_Field_Name__c as string)   as ipp_source_field_name,
    datetime(_airbyte_extracted_at, 'UTC')     as _airbyte_extracted_at
from {{ source(source_name, "Administrative_Division__c") }}
{% endmacro %}

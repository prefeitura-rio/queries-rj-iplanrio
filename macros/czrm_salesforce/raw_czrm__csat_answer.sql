{% macro raw_czrm__csat_answer(source_name) %}
select
    cast(Id as string)                         as id,
    cast(IsDeleted as boolean)                 as is_deleted,
    cast(Name as string)                       as numero_resposta,
    datetime(CreatedDate, 'UTC')               as created_date,
    cast(CreatedById as string)                as created_by_id,
    datetime(LastModifiedDate, 'UTC')          as last_modified_date,
    cast(LastModifiedById as string)           as last_modified_by_id,
    datetime(SystemModstamp, 'UTC')            as system_modstamp,
    datetime(LastViewedDate, 'UTC')            as last_viewed_date,
    datetime(LastReferencedDate, 'UTC')        as last_referenced_date,
    cast(Pesquisa_de_satisfacao__c as string)  as pesquisa_de_satisfacao_id,
    cast(Pergunta__c as string)                as pergunta,
    cast(Ordem_da_pergunta__c as numeric)      as ordem_da_pergunta,
    cast(Nota__c as numeric)                   as nota,
    cast(Tipo_da_resposta__c as string)        as tipo_da_resposta,
    cast(Resposta_Texto__c as string)          as resposta_texto,
    cast(Resposta_texto_resumida__c as string) as resposta_texto_resumida,
    cast(Resposta_Multipicklist__c as string)  as resposta_multipicklist,
    datetime(_airbyte_extracted_at, 'UTC')     as _airbyte_extracted_at
from {{ source(source_name, "CSAT_Answers__c") }}

{% if is_incremental() %}
where datetime(SystemModstamp, 'UTC') >= (
    select coalesce(max(system_modstamp), '1900-01-01 00:00:00') from {{ this }}
)
{% endif %}
{% endmacro %}

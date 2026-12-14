{% macro raw_czrm__csat(source_name) %}
select
    cast(Id as string)                         as id,
    cast(OwnerId as string)                    as owner_id,
    cast(IsDeleted as boolean)                 as is_deleted,
    cast(Name as string)                       as numero_pesquisa,
    datetime(CreatedDate, 'UTC')               as created_date,
    cast(CreatedById as string)                as created_by_id,
    datetime(LastModifiedDate, 'UTC')          as last_modified_date,
    cast(LastModifiedById as string)           as last_modified_by_id,
    datetime(SystemModstamp, 'UTC')            as system_modstamp,
    datetime(LastViewedDate, 'UTC')            as last_viewed_date,
    datetime(LastReferencedDate, 'UTC')        as last_referenced_date,
    cast(Caso_avaliado__c as string)           as caso_avaliado_id,
    cast(Servico_avaliado__c as string)        as os_avaliada_id,
    cast(Sessao_de_mensagem_avaliada__c as string) as sessao_mensagem_avaliada_id,
    cast(Responsavel_pelo_atendimento__c as string) as responsavel_pelo_atendimento_id,
    cast(Responsible_Unit__c as string)        as uo_responsavel,
    cast(Service_Unit__c as string)            as service_unit_id,
    cast(Attending_Unit__c as string)          as attending_unit_id,
    cast(Protocol__c as string)                as protocolo,
    cast(Canal__c as string)                   as canal,
    cast(Nome_da_pesquisa__c as string)        as nome_pesquisa,
    datetime(Data_da_resposta__c, 'UTC')       as data_resposta,
    cast(Nota_media__c as numeric)             as nota_media,
    cast(Quantidade_de_notas__c as numeric)    as quantidade_notas,
    cast(Soma_das_notas__c as numeric)         as soma_notas,
    cast(Closing_Event__c as string)           as closing_event,
    datetime(_airbyte_extracted_at, 'UTC')     as _airbyte_extracted_at
from {{ source(source_name, "CSAT__c") }}

{% if is_incremental() %}
where datetime(SystemModstamp, 'UTC') >= (
    select coalesce(max(system_modstamp), '1900-01-01 00:00:00') from {{ this }}
)
{% endif %}
{% endmacro %}

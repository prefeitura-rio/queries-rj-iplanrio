{% macro raw_czrm__service_category_config(source_name) %}
select
    cast(Id as string)                         as id,
    cast(Name as string)                       as codigo,
    datetime(CreatedDate, 'UTC')               as created_date,
    cast(CreatedById as string)                as created_by_id,
    datetime(LastModifiedDate, 'UTC')          as last_modified_date,
    cast(LastModifiedById as string)           as last_modified_by_id,
    datetime(SystemModstamp, 'UTC')            as system_modstamp,
    cast(IsDeleted as boolean)                 as is_deleted,
    cast(Service__c as string)                 as service_id,
    cast(Service_category__c as string)        as categoria,
    cast(Service_Name_Formula__c as string)    as servico_nome,
    cast(Hierarquia_do_servico__c as string)   as servico_hierarquia,
    cast(main_organizational_unit__c as string) as orgao_central,
    cast(SelfService_Channels__c as string)    as self_service_channels,
    cast(Allows_Internal_Opening__c as boolean) as allows_internal_opening,
    cast(Allows_Anonymity__c as boolean)       as allows_anonymity,
    cast(IsActive__c as boolean)               as is_active,
    cast(Is_Confidential__c as boolean)        as is_confidential,
    cast(Service_Deadline__c as numeric)       as service_deadline,
    cast(Entitlement_Process__c as string)     as entitlement_process,
    cast(Business_Hours__c as string)          as business_hours_id,
    cast(Has_Equivalence__c as boolean)        as has_equivalence,
    cast(Equivalence_Mechanism__c as string)   as equivalence_mechanism,
    cast(Equivalence_Radius__c as numeric)     as equivalence_radius,
    cast(Equivalence_Max_Window__c as numeric) as equivalence_max_window,
    cast(Block_duplicate_requests__c as boolean) as block_duplicate_requests,
    cast(Duplicate_Scope__c as string)         as duplicate_scope,
    cast(Routing_Type__c as string)            as routing_type,
    cast(Transfer_SLA_Block_Percent__c as numeric) as transfer_sla_block_percent,
    cast(is_ai_enabled__c as boolean)          as is_ai_enabled,
    cast(ask_for_attachment__c as boolean)     as ask_for_attachment,
    cast(ai_instructions__c as string)         as ai_instructions,
    cast(Permitir_Transferencia_Sem_Formulario__c as boolean) as permitir_transferencia_sem_formulario,
    cast(Integracao_Ativa__c as boolean)       as integracao_ativa,
    cast(Tipo_Externo__c as string)            as tipo_externo,
    cast(Subtipo_Externo__c as string)         as subtipo_externo,
    cast(External_Integration_Key__c as string) as external_integration_key,
    cast(Unique_Key__c as string)              as unique_key,
    cast(SGRC_Legacy_CRM_Category_Id__c as string) as sgrc_legacy_crm_category_id,
    cast(SGRC_Classificacao_Id__c as string)   as sgrc_classificacao_id,
    cast(WorkOrder_Update_Event_Bundle__c as string) as work_order_update_event_bundle_id,
    cast(Form_Fields_Count__c as numeric)      as form_fields_count,
    datetime(_airbyte_extracted_at, 'UTC')     as _airbyte_extracted_at
from {{ source(source_name, "Service_Category_Config__c") }}

{% if is_incremental() %}
where datetime(SystemModstamp, 'UTC') >= (
    select coalesce(max(system_modstamp), '1900-01-01 00:00:00') from {{ this }}
)
{% endif %}
{% endmacro %}

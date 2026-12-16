{% macro mart_czrm__mestre_historico_ordem_servico(ref_prefix) %}

with

hist as (
    select
        work_order_id,
        field,
        data_type,
        old_value,
        new_value,
        created_by_id,
        datetime(timestamp(created_date), 'America/Sao_Paulo') as created_date,
        id
    from {{ ref(ref_prefix ~ 'work_order_history') }}
    where not coalesce(is_deleted, false)
),

os as (
    select
        id,
        work_order_number,
        case_id
    from {{ ref(ref_prefix ~ 'work_order') }}
    where not coalesce(is_deleted, false)
),

protocolo as (
    select
        id,
        protocolo_texto
    from {{ ref(ref_prefix ~ 'service_case') }}
    where not coalesce(is_deleted, false)
),

usuario as (
    select
        id,
        name
    from {{ ref(ref_prefix ~ 'user') }}
),

fila as (
    select
        id,
        name
    from {{ ref(ref_prefix ~ 'queue_group') }}
),

uo as (
    select
        id,
        name,
        main_organizational_unit
    from {{ ref(ref_prefix ~ 'organizational_unity') }}
),

bairro as (
    select
        id,
        name
    from {{ ref(ref_prefix ~ 'neighborhood') }}
),

-- Nomes dos lookups por campo: cada campo resolve o ID contra a sua tabela.
-- 'Owner' aponta para usuario ou fila.
alvo as (
    select 'Assigned_UO__c' as field, id, name, main_organizational_unit as orgao
    from uo
    union all
    select 'Neighborhood__c', id, name, cast(null as string)
    from bairro
    union all
    select 'Owner', id, name, cast(null as string)
    from usuario
    union all
    select 'Owner', id, name, cast(null as string)
    from fila
),

-- Para campos de lookup o Salesforce grava DUAS linhas no mesmo instante:
-- uma 'EntityId' (o ID) e uma 'Text' (o rótulo). Aqui viram uma linha só.
mudanca as (
    select
        work_order_id,
        field,
        created_date,
        min(id)                                                       as id,
        max(if(data_type = 'EntityId', old_value, null))              as id_anterior,
        max(if(data_type = 'EntityId', new_value, null))              as id_novo,
        max(if(data_type = 'Text', old_value, null))                  as texto_anterior,
        max(if(data_type = 'Text', new_value, null))                  as texto_novo,
        max(if(data_type in ('DateTime', 'Date'), old_value, null))   as data_txt_anterior,
        max(if(data_type in ('DateTime', 'Date'), new_value, null))   as data_txt_novo,
        max(if(data_type not in ('EntityId', 'Text', 'DateTime', 'Date'), old_value, null)) as outro_anterior,
        max(if(data_type not in ('EntityId', 'Text', 'DateTime', 'Date'), new_value, null)) as outro_novo,
        max(created_by_id)                                            as created_by_id
    from hist
    group by work_order_id, field, created_date
),

enriquecido as (
    select
        m.work_order_id,
        m.field,
        m.created_date,
        m.id,
        m.id_anterior,
        m.id_novo,
        m.texto_anterior,
        m.texto_novo,
        m.data_txt_anterior,
        m.data_txt_novo,
        m.outro_anterior,
        m.outro_novo,
        m.created_by_id,
        case
            when m.id_anterior is not null or m.id_novo is not null then 'Lookup'
            when m.data_txt_anterior is not null or m.data_txt_novo is not null then 'Data'
            else 'Texto'
        end as tipo,
        lookup_anterior.name                                               as nome_anterior,
        lookup_novo.name                                                   as nome_novo,
        lookup_anterior.orgao                                              as orgao_anterior,
        lookup_novo.orgao                                                  as orgao_novo,
        datetime(safe_cast(m.data_txt_anterior as timestamp), 'America/Sao_Paulo')   as data_anterior,
        datetime(safe_cast(m.data_txt_novo as timestamp), 'America/Sao_Paulo') as data_novo
    from mudanca m
    left join alvo lookup_anterior on lookup_anterior.field = m.field and lookup_anterior.id = m.id_anterior
    left join alvo lookup_novo     on lookup_novo.field     = m.field and lookup_novo.id     = m.id_novo
)

select
    e.work_order_id                                             as os_id,
    os.work_order_number                                        as numero_os,
    p.protocolo_texto                                           as numero_protocolo,
    e.field                                                     as campo,
    e.tipo                                                      as tipo_valor,
    coalesce(e.id_anterior, e.texto_anterior, e.data_txt_anterior, e.outro_anterior)    as valor_anterior,
    coalesce(e.id_novo, e.texto_novo, e.data_txt_novo, e.outro_novo) as valor_novo,
    coalesce(e.texto_anterior, e.nome_anterior)                             as nome_anterior,
    coalesce(e.texto_novo, e.nome_novo)                         as nome_novo,
    e.orgao_anterior,
    e.orgao_novo,
    e.data_anterior,
    e.data_novo,
    e.created_date                                              as alterado_em,
    u.name                                                      as alterado_por,
    row_number() over (
        partition by e.work_order_id
        order by e.created_date, e.id
    )                                                           as ordem,
    date_diff(
        lead(e.created_date) over (
            partition by e.work_order_id, e.field
            order by e.created_date
        ),
        e.created_date,
        day
    )                                                           as dias_estado

from enriquecido e
left join os          on os.id = e.work_order_id
left join protocolo p on p.id = os.case_id
left join usuario u   on u.id = e.created_by_id

{% endmacro %}

{% macro mart_czrm__mestre_historico_ordem_servico(ref_prefix) %}

with

hist as (
    select
        work_order_id,
        field,
        case
            when data_type = 'EntityId' then 'id'
            when data_type = 'Text' then 'texto'
            when data_type in ('DateTime', 'Date') then 'data'
            else 'outro'
        end as familia,
        old_value,
        new_value,
        created_by_id,
        {{ czrm_datetime_brasilia('created_date') }} as created_date,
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

-- Duas trocas do mesmo campo na mesma transação chegam com o mesmo instante,
-- por exemplo o dono que passa de um usuário para uma fila e da fila para outro
-- usuário. Dentro de OS, campo, instante e família do valor, a troca inicial é
-- a que tem um valor anterior que nenhuma outra troca deixou, e a final é a que
-- deixa um valor que nenhuma outra troca recebe.
elo as (
    select
        work_order_id,
        field,
        familia,
        old_value,
        new_value,
        created_by_id,
        created_date,
        id,
        coalesce(
            old_value not in unnest(array_agg(new_value ignore nulls) over grupo), true
        ) as inicio,
        coalesce(
            new_value not in unnest(array_agg(old_value ignore nulls) over grupo), true
        ) as fim
    from hist
    window grupo as (partition by work_order_id, field, created_date, familia)
),

-- Marca uma troca inicial e uma final por grupo. Quando o encadeamento não
-- aponta nenhuma, como numa ida e volta no mesmo instante, vale a ordem do Id.
ponta as (
    select
        work_order_id,
        field,
        familia,
        old_value,
        new_value,
        created_by_id,
        created_date,
        id,
        row_number() over (
            partition by work_order_id, field, created_date, familia
            order by inicio desc, id
        ) = 1 as primeira,
        row_number() over (
            partition by work_order_id, field, created_date, familia
            order by fim desc, id desc
        ) = 1 as ultima
    from elo
),

-- Para campos de lookup o Salesforce grava duas linhas no mesmo instante:
-- uma 'EntityId' (o ID) e uma 'Text' (o rótulo). Aqui viram uma linha só, com
-- o valor anterior da troca inicial e o valor novo da troca final.
mudanca as (
    select
        work_order_id,
        field,
        created_date,
        min(id)                                                      as id,
        max(if(familia = 'id' and primeira, old_value, null))        as id_anterior,
        max(if(familia = 'id' and ultima, new_value, null))          as id_novo,
        max(if(familia = 'texto' and primeira, old_value, null))     as texto_anterior,
        max(if(familia = 'texto' and ultima, new_value, null))       as texto_novo,
        max(if(familia = 'data' and primeira, old_value, null))      as data_txt_anterior,
        max(if(familia = 'data' and ultima, new_value, null))        as data_txt_novo,
        max(if(familia = 'outro' and primeira, old_value, null))     as outro_anterior,
        max(if(familia = 'outro' and ultima, new_value, null))       as outro_novo,
        max(created_by_id)                                           as created_by_id
    from ponta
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
        -- Campo Date chega só com o dia e fica nele, à meia-noite. Campo DateTime
        -- chega em UTC e é convertido para Brasília.
        if(
            regexp_contains(m.data_txt_anterior, r'^\d{4}-\d{2}-\d{2}$'),
            datetime(safe_cast(m.data_txt_anterior as date)),
            datetime(safe_cast(m.data_txt_anterior as timestamp), 'America/Sao_Paulo')
        )                                                                  as data_anterior,
        if(
            regexp_contains(m.data_txt_novo, r'^\d{4}-\d{2}-\d{2}$'),
            datetime(safe_cast(m.data_txt_novo as date)),
            datetime(safe_cast(m.data_txt_novo as timestamp), 'America/Sao_Paulo')
        )                                                                  as data_novo,
        lead(m.created_date) over (
            partition by m.work_order_id, m.field
            order by m.created_date
        )                                                                  as proxima_mudanca_em
    from mudanca m
    left join alvo lookup_anterior on lookup_anterior.field = m.field and lookup_anterior.id = m.id_anterior
    left join alvo lookup_novo     on lookup_novo.field     = m.field and lookup_novo.id     = m.id_novo
)

select
    e.work_order_id                                             as os_id,
    os.work_order_number                                        as numero_os,
    p.protocolo_texto,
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
    -- O estado atual, que ainda não tem mudança seguinte, conta até agora.
    e.proxima_mudanca_em is null                                as estado_atual,
    date_diff(
        coalesce(e.proxima_mudanca_em, current_datetime('America/Sao_Paulo')),
        e.created_date,
        day
    )                                                           as dias_estado,
    datetime_diff(
        coalesce(e.proxima_mudanca_em, current_datetime('America/Sao_Paulo')),
        e.created_date,
        hour
    )                                                           as horas_estado

from enriquecido e
left join os          on os.id = e.work_order_id
left join protocolo p on p.id = os.case_id
left join usuario u   on u.id = e.created_by_id

{% endmacro %}

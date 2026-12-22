{% macro mart_czrm__mestre_ordem_servico(ref_prefix) %}

with

os as (
    select
        id,
        work_order_number,
        case_id,
        created_date,
        system_modstamp,
        status,
        is_wo_closed,
        priority,
        canal_atendimento,
        tipo_solicitante,
        close_reason,
        categoria,
        description,
        main_organizational_unit,
        data_fechamento,
        sla_target_date,
        public_way,
        door_number,
        no_number,
        complement,
        landmark,
        neighborhood,
        postal_code,
        city,
        state,
        latitude,
        longitude,
        geolocation_precise,
        favela_name,
        public_way_code,
        solicitante_nome,
        solicitante_telefone,
        service,
        assigned_uo,
        owner_id,
        created_by_id,
        account_id,
        parent_work_order_id,
        equivalent_count,
        is_equivalencia
    from {{ ref(ref_prefix ~ 'work_order') }}
    where not coalesce(is_deleted, false)
),

protocolo as (
    select
        id,
        case_number,
        protocolo_texto,
        record_type_developer_name,
        categoria,
        subcategoria,
        status,
        subject,
        origin,
        priority,
        created_date,
        closed_date,
        is_closed
    from {{ ref(ref_prefix ~ 'service_case') }}
    where not coalesce(is_deleted, false)
),

servico as (
    select
        id,
        service_name,
        theme_formula,
        subtheme_formula,
        responsible_org_unit
    from {{ ref(ref_prefix ~ 'service_catalog') }}
    where not coalesce(is_deleted, false)
),

uo as (
    select
        id,
        shortname,
        name,
        main_organizational_unit
    from {{ ref(ref_prefix ~ 'organizational_unity') }}
WHERE
    NOT coalesce(is_deleted, FALSE)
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

bairro as (
    select
        id,
        name,
        codbairro,
        subprefeitura,
        ra
    from {{ ref(ref_prefix ~ 'neighborhood') }}
WHERE
    NOT coalesce(is_deleted, FALSE)
),

divisao as (
    select
        id,
        nome
    from {{ ref(ref_prefix ~ 'administrative_division') }}
    where not coalesce(is_deleted, false)
),

conta as (
    select
        id,
        nome_completo,
        cpf,
        person_email,
        phone_1,
        phone_1_type,
        phone_2,
        phone_3
    from {{ ref(ref_prefix ~ 'account') }}
WHERE
    NOT coalesce(is_deleted, FALSE)
),

andamentos as (
    select
        work_order as os_id,
        count(*)   as qtd_andamentos
    from {{ ref(ref_prefix ~ 'work_order_update') }}
    where not coalesce(is_deleted, false)
    group by work_order
),

-- Último andamento: mesma regra do CRM (WorkOrderLastUpdateStatusService e
-- WorkOrdersSelector): CreatedDate DESC, Id DESC, excluindo registros em Rascunho.
-- O campo nativo WorkOrder.Last_Update_Status__c é calculado com essa mesma ordem.
ultimo_andamento as (
    select
        u.work_order                                  as os_id,
        u.name                                        as codigo,
        u.event_type                                  as tipo,
        e.name                                        as evento,
        u.status_normalizado                          as status_orgao,
        u.status                                      as situacao,
        u.modified_comments                           as relato,
        coalesce(
            {{ czrm_datetime_brasilia_data_informada('u.data_hora_andamento') }},
            {{ czrm_datetime_brasilia('u.created_date') }}
        )                                             as ocorrido_em,
        {{ czrm_datetime_brasilia_data_informada('u.data_hora_andamento') }} as informado_em,
        u.publication_datetime                        as publicado_em
    from {{ ref(ref_prefix ~ 'work_order_update') }} u
    left join {{ ref(ref_prefix ~ 'work_order_update_event') }} e
           on e.id = u.event_name
          and not coalesce(e.is_deleted, false)
    where not coalesce(u.is_deleted, false)
      and coalesce(u.status, '') <> 'Rascunho'
    qualify row_number() over (
        partition by u.work_order
        order by u.created_date desc, u.id desc
    ) = 1
),

-- Reiteracoes (WOR tipo Reiteracao): cidadao fala da mesma OS e gera novo protocolo, sem OS nova.
reiteracoes as (
    select
        wo_origem as os_id,
        count(*)  as qtd
    from {{ ref(ref_prefix ~ 'work_order_relationship') }}
    where not coalesce(is_deleted, false)
      and tipo = 'Reiteracao'
    group by wo_origem
),

-- OS e protocolo que originaram esta OS (WOR em que ela e a relacionada).
origem as (
    select
        r.wo_relacionada         as os_id,
        wo_o.work_order_number   as os_origem_numero,
        c_o.protocolo_texto      as protocolo_origem,
        wo_o.description         as descricao_os_origem
    from {{ ref(ref_prefix ~ 'work_order_relationship') }} r
    join {{ ref(ref_prefix ~ 'work_order') }} wo_o
      on wo_o.id = r.wo_origem
     and not coalesce(wo_o.is_deleted, false)
    left join {{ ref(ref_prefix ~ 'service_case') }} c_o
      on c_o.id = wo_o.case_id
     and not coalesce(c_o.is_deleted, false)
    where not coalesce(r.is_deleted, false)
      and r.tipo <> 'Equivalencia'
      and r.wo_relacionada is not null
      and r.wo_origem <> r.wo_relacionada
    qualify row_number() over (
        partition by r.wo_relacionada
        order by r.created_date desc, r.id desc
    ) = 1
),

respostas as (
    select
        work_order as os_id,
        count(*) as qtd_respostas,
        countif(is_internal) as respostas_internas,
        to_json_string(
            array_agg(
                struct(
                    attribute_label as campo,
                    coalesce(
                        value_display,
                        value_text,
                        value_long_text,
                        value_multipicklist,
                        cast(value_number as string),
                        cast(value_date as string),
                        cast(value_date_time as string),
                        cast(value_boolean as string)
                    ) as valor
                )
                order by attribute_order, id
            )
        ) as respostas_json
    from {{ ref(ref_prefix ~ 'work_order_attribute_answer') }}
    where not coalesce(is_deleted, false)
    group by work_order
)

select
    -- chaves
    os.id                        as os_id,
    os.work_order_number         as numero_os,
    p.case_number                as numero_protocolo,
    p.protocolo_texto,
    {{ czrm_datetime_brasilia('os.created_date') }} as criado_em,
    {{ czrm_datetime_brasilia('os.system_modstamp') }} as atualizado_em,

    -- status e classificação
    os.status,
    os.is_wo_closed              as encerrada,
    case os.priority
        when 'Low'    then 'Baixa'
        when 'Medium' then 'Média'
        when 'High'   then 'Alta'
        else os.priority
    end                          as prioridade,
    os.canal_atendimento,
    os.tipo_solicitante,
    os.close_reason              as motivo_encerramento,
    os.categoria                 as tipo_categoria_servico,
    os.description               as descricao_wo,

    -- protocolo (classificação)
    p.record_type_developer_name as protocolo_tipo_registro,
    p.categoria                  as protocolo_categoria,
    p.subcategoria               as protocolo_subcategoria,

    -- serviço, UO e responsáveis
    s.service_name               as servico,
    s.theme_formula              as servico_tema,
    s.subtheme_formula           as servico_subtema,
    uo.shortname                 as uo_sigla,
    uo.name                      as uo_nome,
    uo_resp.shortname            as uo_responsavel_sigla,
    uo_resp.name                 as uo_responsavel_nome,
    uo_resp.main_organizational_unit as orgao_responsavel,
    os.main_organizational_unit  as orgao_central,
    coalesce(u.name, f.name)     as dono_nome,
    f.name                       as fila,
    criador.name                 as criado_por,

    -- datas
    {{ czrm_datetime_brasilia('os.data_fechamento') }} as fechada_em,
    {{ czrm_datetime_brasilia('os.sla_target_date') }} as sla_prazo,

    -- local
    os.public_way                as logradouro,
    os.door_number               as numero,
    os.no_number                 as sem_numero,
    os.complement                as complemento,
    os.landmark                  as referencia,
    b.name                       as bairro,
    b.codbairro                  as cod_bairro,
    b.subprefeitura,
    b.ra                         as regiao_administrativa,
    sub.nome                     as subprefeitura_nome,
    ra.nome                      as regiao_administrativa_nome,
    os.postal_code               as cep,
    os.city                      as cidade,
    os.state                     as uf,
    os.latitude,
    os.longitude,
    os.geolocation_precise       as precisao_geo,
    os.favela_name               as favela,
    os.public_way_code           as codigo_logradouro,

    -- solicitante
    os.solicitante_nome,
    os.solicitante_telefone,
    c.nome_completo,
    c.cpf,
    c.person_email               as email,
    c.phone_1                    as telefone_1,
    c.phone_1_type               as telefone_1_tipo,
    c.phone_2                    as telefone_2,
    c.phone_3                    as telefone_3,

    -- protocolo
    p.status                     as protocolo_status,
    p.subject                    as protocolo_assunto,
    p.origin                     as protocolo_origem,
    p.priority                   as protocolo_prioridade,
    {{ czrm_datetime_brasilia('p.created_date') }} as protocolo_criado_em,
    {{ czrm_datetime_brasilia('p.closed_date') }} as protocolo_fechado_em,
    p.is_closed                  as protocolo_fechado,

    -- último andamento
    coalesce(a.qtd_andamentos, 0)  as qtd_andamentos,
    ult.ocorrido_em                as ultimo_andamento_em,
    ult.codigo                     as ultimo_andamento,
    ult.tipo                       as ultimo_andamento_tipo,
    ult.evento                     as ultimo_andamento_evento,
    ult.status_orgao               as ultimo_andamento_status,
    ult.situacao                   as ultimo_andamento_situacao,
    ult.informado_em               as ultimo_andamento_informado_em,
    ult.relato                     as ultimo_andamento_relato,
    {{ czrm_datetime_brasilia('ult.publicado_em') }} as ultimo_andamento_publicado_em,

    -- vínculos
    pai.work_order_number          as os_pai_numero,
    os.equivalent_count            as qtd_equivalentes,
    os.is_equivalencia             as e_equivalencia,
    coalesce(reit.qtd, 0)          as qtd_reiteracoes,
    org.os_origem_numero,
    org.protocolo_origem           as protocolo_texto_origem,
    org.descricao_os_origem,

    -- formulário
    coalesce(r.qtd_respostas, 0)      as qtd_respostas,
    coalesce(r.respostas_json, '[]')  as respostas_json,
    coalesce(r.respostas_internas, 0) as respostas_internas

from os
left join protocolo p          on os.case_id              = p.id
left join servico s            on os.service              = s.id
left join uo                   on os.assigned_uo          = uo.id
left join uo uo_resp           on s.responsible_org_unit  = uo_resp.id
left join usuario u            on os.owner_id             = u.id
left join fila f               on os.owner_id             = f.id
left join usuario criador      on os.created_by_id        = criador.id
left join bairro b             on os.neighborhood         = b.id
left join divisao sub          on b.subprefeitura         = sub.id
left join divisao ra           on b.ra                    = ra.id
left join conta c              on os.account_id           = c.id
left join andamentos a         on os.id                   = a.os_id
left join ultimo_andamento ult on os.id                   = ult.os_id
left join reiteracoes reit      on os.id                   = reit.os_id
left join origem org           on os.id                   = org.os_id
left join respostas r          on os.id                   = r.os_id
left join os pai               on os.parent_work_order_id = pai.id

{% endmacro %}

{% macro mart_czrm__mestre_pesquisa_satisfacao(ref_prefix) %}

{# Pesquisas acompanhadas (nome em CSAT__c.Nome_da_pesquisa__c). Default: CSAT 1746.
   czrm_csat_pesquisa aceita um nome ou uma lista de nomes. #}
{% set pesquisas = var('czrm_csat_pesquisa', ['CSAT 1746']) %}
{% if pesquisas is string %}{% set pesquisas = [pesquisas] %}{% endif %}

with

respostas as (
    select
        id,
        numero_resposta,
        pesquisa_satisfacao_id,
        pergunta,
        tipo_resposta,
        ordem_pergunta,
        nota,
        resposta_texto,
        resposta_multipicklist,
        {{ czrm_datetime_brasilia('created_date') }} as created_date
    from {{ ref(ref_prefix ~ 'csat_answer') }}
    where not coalesce(is_deleted, false)
),
-- Filtrando por CSAT 1746, uma vez que as outras pesquisas se referem ao Taxirio e não está no nosso escopo de análise.
pesquisas as (
    select
        id,
        numero_pesquisa,
        nome_pesquisa,
        canal,
        {{ czrm_datetime_brasilia('data_resposta') }} as data_resposta,
        protocolo,
        caso_avaliado_id,
        os_avaliada_id,
        sessao_mensagem_avaliada_id,
        responsavel_pelo_atendimento_id,
        service_unit_id,
        attending_unit_id,
        closing_event
    from {{ ref(ref_prefix ~ 'csat') }}
    where not coalesce(is_deleted, false)
        and nome_pesquisa in ({% for nome in pesquisas %}'{{ nome | replace("'", "\\'") }}'{% if not loop.last %}, {% endif %}{% endfor %})
),

os as (
    select
        id,
        work_order_number,
        status,
        service,
        assigned_uo
    from {{ ref(ref_prefix ~ 'work_order') }}
    where not coalesce(is_deleted, false)
),

servico as (
    select
        id,
        service_name,
        responsible_org_unit
    from {{ ref(ref_prefix ~ 'service_catalog') }}
),

uo as (
    select
        id,
        name,
        shortname,
        main_organizational_unit
    from {{ ref(ref_prefix ~ 'organizational_unity') }}
),

protocolo as (
    select
        id,
        case_number
    from {{ ref(ref_prefix ~ 'service_case') }}
    where not coalesce(is_deleted, false)
),

usuario as (
    select
        id,
        name
    from {{ ref(ref_prefix ~ 'user') }}
)

select
    a.id                                    as resposta_id,
    a.numero_resposta,

    p.id                                    as pesquisa_id,
    p.numero_pesquisa,
    p.nome_pesquisa,
    p.canal,
    p.data_resposta,

    p.protocolo,
    p.caso_avaliado_id,
    c.case_number                           as numero_protocolo,
    p.os_avaliada_id,
    os.work_order_number                    as numero_os,
    os.status                               as status_os,
    s.service_name                          as servico_avaliado,
    p.sessao_mensagem_avaliada_id,

    p.responsavel_pelo_atendimento_id       as responsavel_id,
    u.name                                  as responsavel,
    case
        when p.service_unit_id is not null then 'pesquisa'
        when s.responsible_org_unit is not null then 'catalogo'
    end                                     as uo_servico_origem,
    uo_servico.shortname                    as uo_servico_sigla,
    uo_servico.name                         as uo_servico_nome,
    uo_servico.main_organizational_unit     as orgao_servico,
    case
        when p.attending_unit_id is not null then 'pesquisa'
        when os.assigned_uo is not null then 'os'
    end                                     as uo_atendimento_origem,
    uo_atendimento.shortname                as uo_atendimento_sigla,
    uo_atendimento.name                     as uo_atendimento_nome,
    uo_atendimento.main_organizational_unit as orgao_atendimento,

    a.pergunta,
    a.tipo_resposta,
    cast(a.ordem_pergunta as int64)      as ordem_pergunta,
    a.nota,
    a.resposta_texto,
    a.resposta_multipicklist,

    p.closing_event,

    a.created_date                          as respondido_em

from respostas a
join pesquisas p            on a.pesquisa_satisfacao_id = p.id
left join protocolo c       on c.id = p.caso_avaliado_id
left join os                on os.id = p.os_avaliada_id
left join servico s         on s.id = os.service
-- UO gravada na pesquisa, no momento da resposta. Nas pesquisas sem o campo, a UO do
-- serviço vem do catálogo, e a do atendimento, da OS. A work_order.assigned_uo é a UO
-- atual da OS, que pode não ser a da época da resposta. As colunas uo_servico_origem e
-- uo_atendimento_origem dizem de onde veio cada uma.
left join uo uo_servico     on uo_servico.id = coalesce(p.service_unit_id, s.responsible_org_unit)
left join uo uo_atendimento on uo_atendimento.id = coalesce(p.attending_unit_id, os.assigned_uo)
left join usuario u         on u.id = p.responsavel_pelo_atendimento_id

{% endmacro %}

{% macro mart_czrm__mestre_pesquisa_satisfacao(ref_prefix) %}

{# Pesquisa de satisfacao acompanhada. Default: CSAT 1746 (atendimento 1746). #}
{% set pesquisa = var('czrm_csat_pesquisa', 'CSAT 1746') %}

with

respostas as (
    select
        id,
        numero_resposta,
        pesquisa_de_satisfacao_id,
        pergunta,
        tipo_da_resposta,
        ordem_da_pergunta,
        nota,
        resposta_texto,
        resposta_multipicklist,
        datetime(timestamp(created_date), 'America/Sao_Paulo') as created_date
    from {{ ref(ref_prefix ~ 'csat_answer') }}
    where not coalesce(is_deleted, false)
),
-- Filtrando por CSAT 1746, uma vez que as outras pesquisas se referem ao Taxirio e não está no nosso escopo de análise.
pesquisas as (
    select
        id,
        numero_pesquisa,
        nome_da_pesquisa,
        canal,
        datetime(timestamp(data_da_resposta), 'America/Sao_Paulo') as data_da_resposta,
        protocolo,
        caso_avaliado_id,
        os_avaliada_id,
        sessao_de_mensagem_avaliada_id,
        responsavel_pelo_atendimento_id,
        closing_event
    from {{ ref(ref_prefix ~ 'csat') }}
    where not coalesce(is_deleted, false)
        and nome_da_pesquisa = '{{ pesquisa }}'
),

os as (
    select
        id,
        work_order_number,
        status,
        service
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
    p.nome_da_pesquisa,
    p.canal,
    p.data_da_resposta,

    p.protocolo,
    p.caso_avaliado_id,
    c.case_number                           as numero_caso,
    p.os_avaliada_id                   as os_avaliada_id,
    os.work_order_number                    as numero_os,
    os.status                               as status_os,
    s.service_name                          as servico_avaliado,
    p.sessao_de_mensagem_avaliada_id,

    p.responsavel_pelo_atendimento_id       as responsavel_id,
    u.name                                  as responsavel,
    uo_resp.shortname                       as uo_responsavel_sigla,
    uo_resp.name                            as uo_responsavel_nome,
    uo_resp.main_organizational_unit        as orgao_responsavel,

    a.pergunta,
    a.tipo_da_resposta,
    cast(a.ordem_da_pergunta as int64)      as ordem_da_pergunta,
    a.nota,
    a.resposta_texto,
    a.resposta_multipicklist,

    p.closing_event,

    a.created_date                          as respondido_em

from respostas a
join pesquisas p          on a.pesquisa_de_satisfacao_id = p.id
left join protocolo c     on c.id = p.caso_avaliado_id
left join os              on os.id = p.os_avaliada_id
left join servico s       on s.id = os.service
left join uo uo_resp      on uo_resp.id = s.responsible_org_unit
left join usuario u       on u.id = p.responsavel_pelo_atendimento_id

{% endmacro %}

{% macro mart_czrm__mestre_carta_servico(ref_prefix) %}

with

artigo as (
    select
        id,
        knowledge_article_id,
        article_number,
        version_number,
        publish_status,
        language,
        record_type_developer_name,
        article_type,
        article_title,
        service_summary,
        full_description,
        how_to_request,
        required_docs,
        service_result,
        service_exclusions,
        internal_script,
        target_audience,
        service_time_text,
        cost_type,
        cost_value,
        cost_value_text,
        is_free_formula,
        legislation,
        service_channels,
        external_links,
        service_catalog_id,
        theme_n1,
        theme_n2,
        autoservice_category_id,
        validation_status,
        first_published_date,
        last_published_date,
        scheduled_publication_date,
        next_review_date,
        content_valid_until,
        content_verified_on,
        created_date,
        last_modified_date,
        _airbyte_extracted_at
    from {{ ref(ref_prefix ~ 'knowledge_article') }}
    where not coalesce(is_deleted, false)
      and record_type_developer_name = 'Carta_de_Servico'
),

-- O raw guarda uma linha por versao ja vista. IsLatestVersion nao serve como filtro:
-- versoes antigas ficam congeladas com a flag antiga.
-- 1) dedup por (artigo, versao): existem linhas duplicadas da mesma versao.
versao as (
    select
        id,
        knowledge_article_id,
        article_number,
        version_number,
        publish_status,
        language,
        record_type_developer_name,
        article_type,
        article_title,
        service_summary,
        full_description,
        how_to_request,
        required_docs,
        service_result,
        service_exclusions,
        internal_script,
        target_audience,
        service_time_text,
        cost_type,
        cost_value,
        cost_value_text,
        is_free_formula,
        legislation,
        service_channels,
        external_links,
        service_catalog_id,
        theme_n1,
        theme_n2,
        autoservice_category_id,
        validation_status,
        first_published_date,
        last_published_date,
        scheduled_publication_date,
        next_review_date,
        content_valid_until,
        content_verified_on,
        created_date,
        last_modified_date,
        _airbyte_extracted_at,
        row_number() over (
            partition by knowledge_article_id, version_number
            order by last_modified_date desc, _airbyte_extracted_at desc
        ) as rn_versao
    from artigo
    where publish_status in ('Online', 'Draft', 'Archived')
),

dedup as (
    select
        id,
        knowledge_article_id,
        article_number,
        version_number,
        publish_status,
        language,
        record_type_developer_name,
        article_type,
        article_title,
        service_summary,
        full_description,
        how_to_request,
        required_docs,
        service_result,
        service_exclusions,
        internal_script,
        target_audience,
        service_time_text,
        cost_type,
        cost_value,
        cost_value_text,
        is_free_formula,
        legislation,
        service_channels,
        external_links,
        service_catalog_id,
        theme_n1,
        theme_n2,
        autoservice_category_id,
        validation_status,
        first_published_date,
        last_published_date,
        scheduled_publication_date,
        next_review_date,
        content_valid_until,
        content_verified_on,
        created_date,
        last_modified_date,
        _airbyte_extracted_at,
        row_number() over (
            partition by knowledge_article_id
            order by version_number desc
        ) as ordem_versao
    from versao
    where rn_versao = 1
),

-- 2) rank dentro de cada status: 1 = versao mais recente daquele status
ranqueado as (
    select
        id,
        knowledge_article_id,
        article_number,
        version_number,
        publish_status,
        language,
        record_type_developer_name,
        article_type,
        article_title,
        service_summary,
        full_description,
        how_to_request,
        required_docs,
        service_result,
        service_exclusions,
        internal_script,
        target_audience,
        service_time_text,
        cost_type,
        cost_value,
        cost_value_text,
        is_free_formula,
        legislation,
        service_channels,
        external_links,
        service_catalog_id,
        theme_n1,
        theme_n2,
        autoservice_category_id,
        validation_status,
        first_published_date,
        last_published_date,
        scheduled_publication_date,
        next_review_date,
        content_valid_until,
        content_verified_on,
        created_date,
        last_modified_date,
        _airbyte_extracted_at,
        ordem_versao,
        row_number() over (
            partition by knowledge_article_id, publish_status
            order by version_number desc
        ) as rn
    from dedup
),

publicada as (
    select knowledge_article_id, version_number
    from ranqueado
    where publish_status = 'Online' and rn = 1
),

rascunho as (
    select knowledge_article_id, version_number
    from ranqueado
    where publish_status = 'Draft' and rn = 1
),

arquivada as (
    select knowledge_article_id, version_number
    from ranqueado
    where publish_status = 'Archived' and rn = 1
),

-- Mantem todas as versoes publicadas (vigente + anteriores) + rascunho futuro
-- (versao maior que a publicada, ou rascunho de artigo nunca publicado).
-- Arquivado so quando nao ha publicado.
selecionadas as (
    select
        r.id,
        r.knowledge_article_id,
        r.article_number,
        r.version_number,
        r.publish_status,
        r.language,
        r.record_type_developer_name,
        r.article_type,
        r.article_title,
        r.service_summary,
        r.full_description,
        r.how_to_request,
        r.required_docs,
        r.service_result,
        r.service_exclusions,
        r.internal_script,
        r.target_audience,
        r.service_time_text,
        r.cost_type,
        r.cost_value,
        r.cost_value_text,
        r.is_free_formula,
        r.legislation,
        r.service_channels,
        r.external_links,
        r.service_catalog_id,
        r.theme_n1,
        r.theme_n2,
        r.autoservice_category_id,
        r.validation_status,
        r.first_published_date,
        r.last_published_date,
        r.scheduled_publication_date,
        r.next_review_date,
        r.content_valid_until,
        r.content_verified_on,
        r.created_date,
        r.last_modified_date,
        r._airbyte_extracted_at,
        r.ordem_versao,
        r.rn,
        case
            when r.publish_status = 'Online'   and r.rn = 1  then 'Vigente'
            when r.publish_status = 'Online'   and r.rn > 1  then 'Versao anterior'
            when r.publish_status = 'Draft'    and r.rn = 1  then 'Rascunho'
            when r.publish_status = 'Archived' and r.rn = 1  then 'Arquivado'
        end                                          as situacao,
        (r.publish_status = 'Online' and r.rn = 1)   as vigente,
        (r.publish_status = 'Online' and r.rn > 1)   as versao_anterior,
        (r.publish_status = 'Draft'  and r.rn = 1)   as rascunho
    from ranqueado r
    left join publicada p   on p.knowledge_article_id = r.knowledge_article_id
    left join rascunho d    on d.knowledge_article_id = r.knowledge_article_id
    left join arquivada ar  on ar.knowledge_article_id = r.knowledge_article_id
    where (r.publish_status = 'Online')
       or (r.publish_status = 'Draft' and r.rn = 1
           and (p.version_number is null or r.version_number > p.version_number))
       or (r.publish_status = 'Archived' and r.rn = 1
           and p.version_number is null)
),

servico as (
    select
        id,
        service_name,
        theme_formula,
        subtheme_formula,
        responsible_org_unit
    from {{ ref(ref_prefix ~ 'service_catalog') }}
),

uo as (
    select
        id,
        main_organizational_unit,
        shortname
    from {{ ref(ref_prefix ~ 'organizational_unity') }}
)

select
    -- identificacao e versao
    t.id                                         as artigo_id,
    t.knowledge_article_id,
    t.article_number                             as numero_artigo,
    t.version_number                             as versao,
    t.situacao,
    t.publish_status,
    t.vigente,
    t.versao_anterior,
    t.rascunho,
    t.ordem_versao,
    t.language                                   as idioma,
    t.record_type_developer_name                 as tipo_registro,
    t.article_type                               as tipo_artigo,

    -- conteudo da carta (html + texto)
    t.article_title                              as titulo,
    {{ czrm_html_texto('t.service_summary') }}    as resumo,
    t.service_summary                            as resumo_html,
    {{ czrm_html_texto('t.full_description') }}   as descricao,
    t.full_description                           as descricao_html,
    {{ czrm_html_texto('t.how_to_request') }}     as como_solicitar,
    t.how_to_request                             as como_solicitar_html,
    {{ czrm_html_texto('t.required_docs') }}      as documentos_exigidos,
    t.required_docs                              as documentos_exigidos_html,
    {{ czrm_html_texto('t.service_result') }}     as resultado_servico,
    t.service_result                             as resultado_servico_html,
    {{ czrm_html_texto('t.service_exclusions') }} as exclusoes,
    t.service_exclusions                         as exclusoes_html,
    t.internal_script,
    t.target_audience                            as publico_alvo,
    t.service_time_text                          as prazo_texto,
    t.cost_type                                  as custo_tipo,
    t.cost_value                                 as custo_valor,
    t.cost_value_text                            as custo_texto,
    t.is_free_formula                            as gratuito,

    -- listas estruturadas (json da origem)
    array(
        select as struct
            json_value(e, '$.titulo')                          as titulo,
            json_value(e, '$.descricao')                       as descricao,
            json_value(e, '$.numeroNorma')                     as numero_norma,
            json_value(e, '$.link')                            as link,
            safe_cast(json_value(e, '$.order') as int64)       as ordem,
            safe_cast(json_value(e, '$.enabled') as bool)      as habilitado
        from unnest(json_query_array(coalesce(safe.parse_json(t.legislation), json '[]'))) e
    )                                            as legislacao,

    array(
        select as struct
            json_value(e, '$.type')                            as tipo,
            json_value(e, '$.channelType')                     as canal_tipo,
            json_value(e, '$.titulo')                          as titulo,
            json_value(e, '$.endereco')                        as endereco,
            json_value(e, '$.value')                           as url,
            json_value(e, '$.mapUrl')                          as mapa_url,
            json_value(e, '$.horario')                         as horario,
            safe_cast(json_value(e, '$.order') as int64)       as ordem,
            safe_cast(json_value(e, '$.enabled') as bool)      as habilitado
        from unnest(json_query_array(coalesce(safe.parse_json(t.service_channels), json '[]'))) e
    )                                            as canais_atendimento,

    array(
        select as struct
            json_value(e, '$.title')                           as titulo,
            json_value(e, '$.description')                     as descricao,
            json_value(e, '$.url')                             as url,
            safe_cast(json_value(e, '$.order') as int64)       as ordem,
            safe_cast(json_value(e, '$.enabled') as bool)      as habilitado
        from unnest(json_query_array(coalesce(safe.parse_json(t.external_links), json '[]'))) e
    )                                            as links_externos,

    -- servico e orgao
    t.service_catalog_id,
    s.service_name                               as servico,
    s.theme_formula                              as servico_tema,
    s.subtheme_formula                           as servico_subtema,
    t.theme_n1,
    t.theme_n2,
    uo_resp.main_organizational_unit             as orgao,
    uo_resp.shortname                            as orgao_sigla,
    t.autoservice_category_id,

    -- publicacao e gestao
    t.validation_status,
    t.first_published_date                       as primeira_publicacao,
    t.last_published_date                        as ultima_publicacao,
    t.scheduled_publication_date                 as publicacao_agendada,
    t.next_review_date                           as proxima_revisao,
    t.content_valid_until                        as validade_conteudo,
    t.content_verified_on                        as verificado_em,
    t.created_date,
    t.last_modified_date,
    t._airbyte_extracted_at

from selecionadas t
left join servico s   on s.id = t.service_catalog_id
left join uo uo_resp  on uo_resp.id = s.responsible_org_unit

{% endmacro %}

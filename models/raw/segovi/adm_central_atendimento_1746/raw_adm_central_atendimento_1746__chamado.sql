{{
    config(
        alias="chamado",
        schema="adm_central_atendimento_1746",
        materialized="table",
        partition_by={
            "field": "data_particao",
            "data_type": "date",
            "granularity": "month",
        },
    )
}}

with
    chamados as (
        -- Elimina linhas duplicadas
        select
            -- _airbyte_extracted_at,
            cast(tipo as string) as tipo,
            cast(status as string) as status,
            cast(id_tipo as string) as id_tipo,
            cast(subtipo as string) as subtipo,
            cast(data_fim as string) as data_fim,
            cast(latitude as string) as latitude,
            cast(situacao as string) as situacao,
            cast(categoria as string) as categoria,
            cast(descricao as string) as descricao,
            cast(id_bairro as string) as id_bairro,
            cast(longitude as string) as longitude,
            cast(id_chamado as string) as id_chamado,
            cast(id_subtipo as string) as id_subtipo,
            cast(prazo_tipo as string) as prazo_tipo,
            cast(data_inicio as string) as data_inicio,
            cast(reclamacoes as string) as reclamacoes,
            cast(tempo_prazo as string) as tempo_prazo,
            cast(dentro_prazo as string) as dentro_prazo,
            cast(id_logradouro as string) as id_logradouro,
            cast(id_bairro_logradouro as string) as id_bairro_logradouro,
            cast(prazo_unidade as string) as prazo_unidade,
            cast(tipo_situacao as string) as tipo_situacao,
            cast(dt_atualizacao as string) as dt_atualizacao,
            cast(numero_logradouro as string) as numero_logradouro,
            cast(id_territorialidade as string) as id_territorialidade,
            cast(id_origem_ocorrencia as string) as id_origem_ocorrencia,
            cast(justificativa_status as string) as justificativa_status,
            cast(data_alvo_diagnostico as string) as data_alvo_diagnostico,
            cast(data_alvo_finalizacao as string) as data_alvo_finalizacao,
            cast(data_real_diagnostico as string) as data_real_diagnostico,
            cast(id_unidade_organizacional as string) as id_unidade_organizacional,
            cast(nome_unidade_organizacional as string) as nome_unidade_organizacional,
            cast(
                id_unidade_organizacional_mae as string
            ) as id_unidade_organizacional_mae,
            cast(
                unidade_organizacional_ouvidoria as string
            ) as unidade_organizacional_ouvidoria
        from
            (
                -- Alguns ds_endereco_numero vem no formato "15,17,19" e selecionamos
                -- o primeiro que aparece
                select
                    * except (numero_logradouro),
                    case
                        when regexp_contains(cast(numero_logradouro as string), ",")
                        then
                            split(cast(numero_logradouro as string), ',')[
                                safe_offset(0)
                            ]
                        else numero_logradouro
                    end as numero_logradouro,
                    row_number() over (
                        partition by id_chamado
                        order by data_fim desc, data_inicio desc, dt_atualizacao desc
                    ) as ranking
                from {{ ref("raw_sgrc_1746__viewdatalake") }} as t
            )
        where ranking = 1
    ),

    municipio as (
        -- Polígono do município simplificado, com folga de ~500 m. O buffer fica
        -- dentro da agregação (de uma
        -- única linha) para o BigQuery calculá-lo uma vez, em vez de repeti-lo em
        -- cada linha que usa o polígono
        select
            st_union_agg(
                st_simplify(st_buffer(st_simplify(geometry, 100), 500), 50)
            ) as geometry
        from {{ ref("raw_iplanrio_dados_mestres__rio_janeiro") }}
    ),

    bairros as (
        select
            safe_cast(id_bairro as int64) as id_bairro,
            nome,
            subprefeitura,
            nome_regiao_administrativa,
            nome_regiao_planejamento,
            geometry
        from {{ ref("raw_iplanrio_dados_mestres__bairro") }}
    ),

    chamados_chaves as (
        select
            *,
            safe_cast(safe_cast(id_logradouro as float64) as int64) as chave_logradouro,
            safe_cast(safe_cast(numero_logradouro as float64) as int64) as chave_numero,
            safe_cast(safe_cast(id_bairro as float64) as int64) as chave_bairro,
            safe_cast(longitude as float64) as coordenada_x,
            safe_cast(latitude as float64) as coordenada_y
        from chamados
    ),

    chamados_utm as (
        select
            *,
            -- nu_coord_x/y vem em UTM 23S: SAD69 até 2021, SIRGAS 2000 a partir de 2022
            if(
                data_inicio < '2022-01-01',
                safe.st_geogpoint(
                    {{ utm_to_longitude("coordenada_x", "coordenada_y", "sad69") }},
                    {{ utm_to_latitude("coordenada_x", "coordenada_y", "sad69") }}
                ),
                safe.st_geogpoint(
                    {{ utm_to_longitude("coordenada_x", "coordenada_y") }},
                    {{ utm_to_latitude("coordenada_x", "coordenada_y") }}
                )
            ) as ponto_utm
        from chamados_chaves
    ),

    chamados_pontos as (
        select
            ch.* except (ponto_utm),
            if(
                st_intersects(ch.ponto_utm, (select geometry from municipio)),
                ch.ponto_utm,
                null
            ) as ponto_chamado
        from chamados_utm ch
    ),

    numeros_porta as (
        select
            safe_cast(np.id_logradouro as int64) as id_logradouro,
            np.numero_porta,
            np.geometry
        from {{ ref("raw_iplanrio_dados_mestres__numero_porta") }} np
        where
            np.numero_porta is not null
            and st_intersects(np.geometry, (select geometry from municipio))
        qualify
            row_number() over (
                partition by np.id_logradouro, np.numero_porta
                order by np.complemento_numero_porta is not null, np.id_numero_porta
            )
            = 1
    ),

    enderecos_geolocalizados as (
        -- Endereços geocodificados em 2022. Alguns caem fora do município e são
        -- descartados antes de eliminar duplicatas
        select
            safe_cast(geo.id_logradouro as int64) as id_logradouro,
            geo.numero_porta,
            st_geogpoint(geo.longitude, geo.latitude) as geometry
        from {{ source("brutos_dados_mestres", "enderecos_geolocalizados") }} geo
        where
            geo.numero_porta is not null
            and st_intersects(
                st_geogpoint(geo.longitude, geo.latitude),
                (select geometry from municipio)
            )
        qualify
            row_number() over (
                partition by geo.id_logradouro, geo.numero_porta
                order by geo.endereco_completo, geo.latitude, geo.longitude
            )
            = 1
    ),

    logradouros_bairro as (
        -- Ponto do logradouro mais próximo do centróide dos seus trechos no bairro
        select *
        from
            (
                select
                    safe_cast(id_logradouro as int64) as id_logradouro,
                    safe_cast(id_bairro as int64) as id_bairro,
                    st_closestpoint(
                        st_union_agg(geometry), st_centroid(st_union_agg(geometry))
                    ) as geometry
                from {{ ref("raw_iplanrio_dados_mestres__logradouro") }}
                group by 1, 2
            )
        where st_intersects(geometry, (select geometry from municipio))
    ),

    chamados_geolocalizados as (
        select
            ch.* except (ponto_chamado),
            coalesce(ch.ponto_chamado, np.geometry, geo.geometry, lb.geometry) as ponto,
            case
                when ch.ponto_chamado is not null
                then 'chamado'
                when coalesce(np.geometry, geo.geometry) is not null
                then 'numero_porta'
                when lb.geometry is not null
                then 'logradouro'
            end as precisao_coordenada
        from chamados_pontos ch
        left join
            numeros_porta np
            on np.id_logradouro = ch.chave_logradouro
            and np.numero_porta = ch.chave_numero
        left join
            enderecos_geolocalizados geo
            on geo.id_logradouro = ch.chave_logradouro
            and geo.numero_porta = ch.chave_numero
        left join
            logradouros_bairro lb
            on lb.id_logradouro = ch.chave_logradouro
            and lb.id_bairro = ch.chave_bairro
    ),

    bairros_chamado as (
        -- Bairro onde o ponto cai. Na divisa entre bairros, prefere o bairro
        -- informado no chamado
        select ch.id_chamado, b.id_bairro
        from chamados_geolocalizados ch
        inner join bairros b on st_intersects(ch.ponto, b.geometry)
        qualify
            row_number() over (
                partition by ch.id_chamado
                order by b.id_bairro = ch.chave_bairro desc, b.id_bairro
            )
            = 1
    )

select
    {{ padronize_id("ch.id_chamado") }} id_chamado,
    {{ padronize_id("ch.id_origem_ocorrencia") }} id_origem_ocorrencia,
    safe_cast(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', ch.data_inicio) as datetime
    ) as data_inicio,
    safe_cast(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', ch.data_fim) as datetime
    ) as data_fim,
    {{ padronize_id("ch.id_bairro") }} id_bairro,
    {{ padronize_id("ch.id_territorialidade") }} id_territorialidade,
    {{ padronize_id("ch.id_logradouro") }} id_logradouro,
    {{ padronize_id("ch.id_bairro_logradouro") }} id_bairro_logradouro,
    ch.chave_numero as numero_logradouro,
    {{ padronize_id("ch.id_unidade_organizacional") }} id_unidade_organizacional,
    {{ padronize_id("ch.nome_unidade_organizacional") }} nome_unidade_organizacional,
    {{ padronize_id("ch.id_unidade_organizacional_mae") }} id_unidade_organizacional_mae,
    {{ padronize_id("ch.unidade_organizacional_ouvidoria") }} unidade_organizacional_ouvidoria,
    safe_cast(ch.categoria as string) categoria,
    {{ padronize_id("ch.id_tipo") }} id_tipo,
    safe_cast(ch.tipo as string) tipo,
    {{ padronize_id("ch.id_subtipo") }} id_subtipo,
    safe_cast(ch.subtipo as string) subtipo,
    safe_cast(ch.status as string) status,
    st_x(ch.ponto) longitude,
    st_y(ch.ponto) latitude,
    safe_cast(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', ch.data_alvo_finalizacao) as datetime
    ) as data_alvo_finalizacao,
    safe_cast(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', ch.data_alvo_diagnostico) as datetime
    ) as data_alvo_diagnostico,
    safe_cast(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', ch.data_real_diagnostico) as datetime
    ) as data_real_diagnostico,
    safe_cast(ch.tempo_prazo as int64) tempo_prazo,
    {{ padronize_id("ch.prazo_unidade") }} prazo_unidade,
    safe_cast(ch.prazo_tipo as string) prazo_tipo,
    safe_cast(ch.dentro_prazo as string) dentro_prazo,
    safe_cast(ch.situacao as string) situacao,
    safe_cast(ch.tipo_situacao as string) tipo_situacao,
    safe_cast(ch.justificativa_status as string) justificativa_status,
    safe_cast(ch.reclamacoes as int64) reclamacoes,
    safe_cast(ch.descricao as string) descricao,
    -- _airbyte_extracted_at as extracted_at,
    ch.dt_atualizacao as updated_at,
    safe_cast(date_trunc(date(ch.data_inicio), day) as date) data_particao,
    ch.coordenada_x,
    ch.coordenada_y,
    ch.precisao_coordenada,
    cast(coalesce(bc.id_bairro, ch.chave_bairro) as string) as id_bairro_ipp,
    b.nome as nome_bairro_ipp,
    b.subprefeitura as subprefeitura_ipp,
    b.nome_regiao_administrativa as regiao_administrativa_ipp,
    b.nome_regiao_planejamento as regiao_planejamento_ipp,
from chamados_geolocalizados ch
left join bairros_chamado bc on bc.id_chamado = ch.id_chamado
left join bairros b on b.id_bairro = coalesce(bc.id_bairro, ch.chave_bairro)
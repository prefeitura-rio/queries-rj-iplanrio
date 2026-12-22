-- tabela de CNO - Cadastro Nacional de Obras
{{
    config(
        alias="chcno_bcadastros_parsed",
        schema="brutos_bcadastro_staging",
        materialized="table",
        partition_by={
            "field": "cno_particao",
            "data_type": "int64",
            "range": {
                "start": 0,
                "end": 100000000000,
                "interval": 26000000,
            },
        },
        cluster_by=["cno", "niResponsavel", "uf", "situacao"],
    )
}}


with
    fonte as (
        {{ bcadastro_versao_atual(source("brutos_bcadastro_staging", "chcno_bcadastros")) }}
    ),

    fonte_parseada as (
        select
            -- Campos extraídos do JSON conforme a imagem fornecida
            nullif(json_value(doc, '$.areas'), '') as areas,
            nullif(json_value(doc, '$.art'), '') as art,
            nullif(json_value(doc, '$.bairro'), '') as bairro,
            nullif(json_value(doc, '$.cadastromobiliario'), '') as cadastromobiliario,
            nullif(json_value(doc, '$.cep'), '') as cep,
            nullif(json_value(doc, '$.cib'), '') as cib,
            coalesce(
                nullif(json_value(doc, '$.cno'), ''), split(id, '-')[offset(0)]
            ) as cno,
            nullif(json_value(doc, '$.cnoVinculado'), '') as cnovinculado,
            nullif(json_value(doc, '$.codigoMunicipio'), '') as codigomunicipio,
            nullif(json_value(doc, '$.complemento'), '') as complemento,
            safe.parse_date(
                '%Y-%m-%d', nullif(json_value(doc, '$.dataInicioObra'), '')
            ) as datainicioobra,
            safe.parse_date(
                '%Y-%m-%d', nullif(json_value(doc, '$.dataInicioResponsabilidade'), '')
            ) as datainicioresponsabilidade,
            safe.parse_date(
                '%Y-%m-%d', nullif(json_value(doc, '$.dataSituacao'), '')
            ) as datasituacao,
            nullif(json_value(doc, '$.logradouro'), '') as logradouro,
            nullif(json_value(doc, '$.municipio'), '') as municipio,
            nullif(json_value(doc, '$.niResponsavel'), '') as niresponsavel,
            nullif(json_value(doc, '$.numeroLogradouro'), '') as numerologradouro,
            nullif(json_value(doc, '$.rrt'), '') as rrt,
            nullif(json_value(doc, '$.situacao'), '') as situacao,
            nullif(json_value(doc, '$.tipoLogradouro'), '') as tipologradouro,
            nullif(
                json_value(doc, '$.tipoResponsabilidade'), ''
            ) as tiporesponsabilidade,
            nullif(json_value(doc, '$.uf'), '') as uf,
            nullif(json_value(doc, '$.unidadeMedida'), '') as unidademedida,
            nullif(json_value(doc, '$.valorMedida'), '') as valormedida,

            -- Legados: timestamp, tipo e id_doc só existiam nos relatórios diários, _id
            -- é igual a id e _rev é a revisão do documento no CouchDB
            nullif(json_value(doc, '$.timestamp'), '') as timestamp,
            nullif(json_value(doc, '$.tipo'), '') as tipo,
            nullif(json_value(doc, '$.id_doc'), '') as id_doc,
            nullif(json_value(doc, '$._id'), '') as _id,
            nullif(json_value(doc, '$._rev'), '') as _rev,

            -- Versão atual do documento (macro bcadastro_versao_atual)
            id,
            version,
            bloco,
            transacao,
            versao_ordem,
            data_versao,
            excluido,

            _prefect_extracted_at AS _prefect_extracted_at
        from fonte
    ),

    dedup as (
        select *,
        -- Partition by cno
            safe_cast(cno as int64) as cno_particao,
        from fonte_parseada
        qualify
            row_number() over (partition by cno order by versao_ordem desc) = 1
    )

select *
from dedup

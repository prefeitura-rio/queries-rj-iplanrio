-- tabela de CAEPF - Cadastro de Atividade Econômica da Pessoa Física
{{
    config(
        alias="chcaepf_bcadastros_parsed",
        schema="brutos_bcadastro_staging",
        materialized="table",
        partition_by={
            "field": "cpf_particao",
            "data_type": "int64",
            "range": {
                "start": 0,
                "end": 100000000000,
                "interval": 26000000
            }
        },
        cluster_by=["nroCpf", "nroAepf", "ufMunicipio", "codSituacao"],
    )
}}


with
    fonte as (
        {{ bcadastro_versao_atual(source("brutos_bcadastro_staging", "chcaepf_bcadastros")) }}
    ),

    fonte_parseada as (
        select
            -- Campos extraídos do JSON conforme a imagem fornecida
            nullif(json_value(doc, '$.bairro'), '') as bairro,
            nullif(json_value(doc, '$.cei'), '') as cei,
            nullif(json_value(doc, '$.cep'), '') as cep,
            nullif(json_value(doc, '$.cnaes'), '') as cnaes,
            nullif(json_value(doc, '$.codAtividade'), '') as codAtividade,
            nullif(json_value(doc, '$.codMotivoSituacao'), '') as codMotivoSituacao,
            nullif(json_value(doc, '$.codMunicipio'), '') as codMunicipio,
            nullif(json_value(doc, '$.codOrgaoCpf'), '') as codOrgaoCpf,
            nullif(json_value(doc, '$.codOrgaoMunicipio'), '') as codOrgaoMunicipio,
            nullif(json_value(doc, '$.codQualificacao'), '') as codQualificacao,
            nullif(json_value(doc, '$.codSituacao'), '') as codSituacao,
            nullif(json_value(doc, '$.codSituacaoCpf'), '') as codSituacaoCpf,
            nullif(json_value(doc, '$.codTipoContribuinte'), '') as codTipoContribuinte,
            nullif(json_value(doc, '$.complemento'), '') as complemento,
            safe.parse_date(
                '%Y-%m-%d', nullif(json_value(doc, '$.dataInicioAtividade'), '')
            ) as dataInicioAtividade,
            safe.parse_date(
                '%Y-%m-%d', nullif(json_value(doc, '$.dataSituacao'), '')
            ) as dataSituacao,
            nullif(json_value(doc, '$.emailContato'), '') as emailContato,
            nullif(json_value(doc, '$.logradouro'), '') as logradouro,
            nullif(json_value(doc, '$.nomeAtividade'), '') as nomeAtividade,
            nullif(json_value(doc, '$.nomeCpf'), '') as nomeCpf,
            nullif(json_value(doc, '$.nomeMotivoSituacao'), '') as nomeMotivoSituacao,
            nullif(json_value(doc, '$.nomeMunicipio'), '') as nomeMunicipio,
            nullif(json_value(doc, '$.nomeQualificacao'), '') as nomeQualificacao,
            nullif(json_value(doc, '$.nomeSituacao'), '') as nomeSituacao,
            nullif(json_value(doc, '$.nomeSituacaoCpf'), '') as nomeSituacaoCpf,
            nullif(json_value(doc, '$.nomeTipoContribuinte'), '') as nomeTipoContribuinte,
            nullif(json_value(doc, '$.nroAepf'), '') as nroAepf,
            nullif(json_value(doc, '$.nroAepfCompleto'), '') as nroAepfCompleto,
            coalesce(
                nullif(json_value(doc, '$.nroCpf'), ''), left(split(id, '-')[offset(0)], 11)
            ) as nroCpf,
            nullif(json_value(doc, '$.numeroLogradouro'), '') as numeroLogradouro,
            nullif(json_value(doc, '$.telefoneContato'), '') as telefoneContato,
            nullif(json_value(doc, '$.ufMunicipio'), '') as ufMunicipio,

            -- Legados: timestamp, tipo e language só existiam nos relatórios diários,
            -- _id é igual a id e _rev é a revisão do documento no CouchDB
            nullif(json_value(doc, '$.timestamp'), '') as timestamp,
            nullif(json_value(doc, '$.tipo'), '') as tipo,
            nullif(json_value(doc, '$.language'), '') as language,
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
            -- Partition by cpf
            safe_cast(nroCpf as int64) as cpf_particao,

        from fonte_parseada
        qualify
            row_number() over (partition by id order by versao_ordem desc)
            = 1
    )

select *
from dedup

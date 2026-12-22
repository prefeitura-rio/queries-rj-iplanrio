-- tabela de CPF - Cadastro de Pessoas Físicas

{{
    config(
        alias="chcpf_bcadastros_parsed",
        schema="brutos_bcadastro_staging",
        materialized="table",
        partition_by={
            "field": "cpf_particao",
            "data_type": "int64",
            "range": {
                "start": 0,
                "end": 100000000000,
                "interval": 26000000,
            },
        },
        cluster_by=["cpfId", "ufMunDomic", "codSitCad", "codMunDomic"],
    )
}}


with
    fonte as (
        {{ bcadastro_versao_atual(source("brutos_bcadastro_staging", "chcpf_bcadastros")) }}
    ),

    fonte_parseada as (
        select
            -- Alphabetically ordered fields
            safe_cast(nullif(trim(json_value(doc, '$.anoExerc')), "") as int64) as anoExerc,
            nullif(json_value(doc, '$.anoObito'), "") as anoObito,
            nullif(json_value(doc, '$.bairro'), "") as bairro,
            nullif(json_value(doc, '$.cep'), "") as cep,
            nullif(json_value(doc, '$.codMunDomic'), "") as codMunDomic,
            nullif(json_value(doc, '$.codMunNat'), "") as codMunNat,
            nullif(json_value(doc, '$.codNatOcup'), "") as codNatOcup,
            nullif(json_value(doc, '$.codOcup'), "") as codOcup,
            nullif(json_value(doc, '$.codPaisNac'), "") as codPaisNac,
            nullif(json_value(doc, '$.codPaisRes'), "") as codPaisRes,
            nullif(json_value(doc, '$.codSexo'), "") as codSexo,
            nullif(json_value(doc, '$.codSitCad'), "") as codSitCad,
            nullif(json_value(doc, '$.codUA'), "") as codUA,
            nullif(json_value(doc, '$.complemento'), "") as complemento,
            coalesce(
                nullif(json_value(doc, '$.cpfId'), ""), split(id, '-')[offset(0)]
            ) as cpfId,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dtInscricao'), "")
            ) as dtInscricao,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dtNasc'), "")
            ) as dtNasc,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dtUltAtualiz'), "")
            ) as dtUltAtualiz,
            nullif(json_value(doc, '$.email'), "") as email,
            nullif(json_value(doc, '$.indEstrangeiro'), "") as indEstrangeiro,
            nullif(json_value(doc, '$.indResExt'), "") as indResExt,
            nullif(json_value(doc, '$.logradouro'), "") as logradouro,
            nullif(json_value(doc, '$.municipio'), "") as municipio,
            nullif(json_value(doc, '$.nomeContribuinte'), "") as nomeContribuinte,
            nullif(json_value(doc, '$.nomeMae'), "") as nomeMae,
            nullif(json_value(doc, '$.nomePaisNac'), "") as nomePaisNac,
            nullif(json_value(doc, '$.nomePaisRes'), "") as nomePaisRes,
            nullif(json_value(doc, '$.nomeSocial'), "") as nomeSocial,
            nullif(json_value(doc, '$.nroLogradouro'), "") as nroLogradouro,
            nullif(json_value(doc, '$.telefone'), "") as telefone,
            nullif(json_value(doc, '$.tipoLogradouro'), "") as tipoLogradouro,
            nullif(json_value(doc, '$.ufMunDomic'), "") as ufMunDomic,
            nullif(json_value(doc, '$.ufMunNat'), "") as ufMunNat,

            -- Legados: só os relatórios diários tinham esses campos
            nullif(json_value(doc, '$.timestamp'), "") as timestamp,
            nullif(json_value(doc, '$.tipo'), "") as tipo,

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
         -- Partition by cpfId
            safe_cast(cpfId as int64) as cpf_particao,
        
        from fonte_parseada
        qualify
            row_number() over (partition by cpfId order by versao_ordem desc)
            = 1
    )

select *
from dedup
where cpfId is not null and cpfId != ''


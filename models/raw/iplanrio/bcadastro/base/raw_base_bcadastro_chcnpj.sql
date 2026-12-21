-- tabela de CNPJ - Cadastro de Pessoas Jurídicas

{{
    config(
        alias="chcnpj_bcadastros_parsed",
        schema="brutos_bcadastro_staging",
        materialized="table",
        partition_by={
            "field": "cnpj_particao",
            "data_type": "int64",
            "range": {
                "start": 0,
                "end": 99999999999999,
                "interval": 26000000000,
            },
        },
        cluster_by=["cnpj", "uf", "situacaoCadastral", "codigoMunicipio"],
    )
}}


with
    fonte as (
        {{ bcadastro_versao_atual(source("brutos_bcadastro_staging", "chcnpj_bcadastros")) }}
    ),

    fonte_parseada as (
        select
            -- Alphabetically ordered fields
            nullif(json_value(doc, '$.bairro'), '') as bairro,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.classificacaoCrcContadorPF')), '') as int64)
                as string
            ) as classificacaoCrcContadorPF,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.classificacaoCrcContadorPJ')), '') as int64)
                as string
            ) as classificacaoCrcContadorPJ,
            nullif(json_value(doc, '$.cnae'), '') as cnae,
            coalesce(
                nullif(json_value(doc, '$.cnaeSecundarias'), ''),
                json_query(doc, '$.cnaeSecundarias')
            ) as cnaeSecundarias,
            coalesce(
                nullif(json_value(doc, '$.cnpj'), ''), split(id, '-')[offset(0)]
            ) as cnpj,
            nullif(json_value(doc, '$.cnpjSucedida'), '') as cnpjSucedida,
            nullif(json_value(doc, '$.codMunDomic'), '') as codMunDomic,
            nullif(json_value(doc, '$.codMunNat'), '') as codMunNat,
            nullif(json_value(doc, '$.codNatOcup'), '') as codNatOcup,
            nullif(json_value(doc, '$.codOcup'), '') as codOcup,
            nullif(json_value(doc, '$.codPaisNac'), '') as codPaisNac,
            nullif(json_value(doc, '$.codPaisRes'), '') as codPaisRes,
            nullif(json_value(doc, '$.codSexo'), '') as codSexo,
            nullif(json_value(doc, '$.codSitCad'), '') as codSitCad,
            nullif(json_value(doc, '$.codUA'), '') as codUA,
            nullif(json_value(doc, '$.codigoMunicipio'), '') as codigoMunicipio,
            nullif(json_value(doc, '$.codigoPais'), '') as codigoPais,
            nullif(json_value(doc, '$.complemento'), '') as complemento,
            nullif(json_value(doc, '$.contadorPF'), '') as contadorPF,
            nullif(json_value(doc, '$.contadorPJ'), '') as contadorPJ,
            nullif(json_value(doc, '$.cpfResponsavel'), '') as cpfResponsavel,
            nullif(json_value(doc, '$.dddTelefone1'), '') as dddTelefone1,
            nullif(json_value(doc, '$.dddTelefone2'), '') as dddTelefone2,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dataInclusaoResponsavel'), '')
            ) as dataInclusaoResponsavel,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dataInicioAtividade'), '')
            ) as dataInicioAtividade,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dataSituacaoCadastral'), '')
            ) as dataSituacaoCadastral,
            safe.parse_date(
                '%Y%m%d', nullif(json_value(doc, '$.dataSituacaoEspecial'), '')
            ) as dataSituacaoEspecial,
            nullif(json_value(doc, '$.email'), '') as email,
            case
                when regexp_contains(json_value(doc, '$.enteFederativo'), r'^[0-9]+$')
                then
                    cast(
                        cast(
                            nullif(json_value(doc, '$.enteFederativo'), '') as int64
                        ) as string
                    )
                else upper(nullif(json_value(doc, '$.enteFederativo'), ''))
            end as enteFederativo,
            json_extract_array(doc, '$.formasAtuacao') as formasAtuacao,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.indicadorMatriz')), '') as int64)
                as string
            ) as indicadorMatriz,
            nullif(json_value(doc, '$.logradouro'), '') as logradouro,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.motivoSituacao')), '') as int64) as string
            ) as motivoSituacao,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.naturezaJuridica')), '') as int64)
                as string
            ) as naturezaJuridica,
            nullif(json_value(doc, '$.nire'), '') as nire,
            nullif(json_value(doc, '$.nomeCidadeExterior'), '') as nomeCidadeExterior,
            nullif(json_value(doc, '$.nomeEmpresarial'), '') as nomeEmpresarial,
            nullif(json_value(doc, '$.nomeFantasia'), '') as nomeFantasia,
            nullif(json_value(doc, '$.numero'), '') as numero,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.porteEmpresa')), '') as int64) as string
            ) as porteEmpresa,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.qualificacaoResponsavel')), '') as int64)
                as string
            ) as qualificacaoResponsavel,
            nullif(
                json_value(doc, '$.sequencialCrcContadorPF'), ''
            ) as sequencialCrcContadorPF,
            nullif(
                json_value(doc, '$.sequencialCrcContadorPJ'), ''
            ) as sequencialCrcContadorPJ,
            cast(
                safe_cast(nullif(trim(json_value(doc, '$.situacaoCadastral')), '') as int64)
                as string
            ) as situacaoCadastral,
            nullif(json_value(doc, '$.situacaoEspecial'), '') as situacaoEspecial,
            json_extract_array(doc, '$.socios') as socios,
            json_extract_array(doc, '$.sucessoes') as sucessoes,
            nullif(json_value(doc, '$.telefone1'), '') as telefone1,
            nullif(json_value(doc, '$.telefone2'), '') as telefone2,
            nullif(json_value(doc, '$.tipoLogradouro'), '') as tipoLogradouro,
            nullif(json_value(doc, '$.tipoOrgaoRegistro'), '') as tipoOrgaoRegistro,
            json_extract_array(doc, '$.tiposUnidade') as tiposUnidade,
            nullif(json_value(doc, '$.tipoCrcContadorPF'), '') as tipoCrcContadorPF,
            nullif(json_value(doc, '$.tipoCrcContadorPJ'), '') as tipoCrcContadorPJ,
            nullif(json_value(doc, '$.uf'), '') as uf,
            nullif(json_value(doc, '$.ufCrcContadorPF'), '') as ufCrcContadorPF,
            nullif(json_value(doc, '$.ufCrcContadorPJ'), '') as ufCrcContadorPJ,

            -- Campos que faltavam
            nullif(json_value(doc, '$.cnaeFiscal'), '') as cnaeFiscal,
            nullif(json_value(doc, '$.cep'), '') as cep,
            safe_cast(
                nullif(trim(json_value(doc, '$.capitalSocial')), '') as int64
            ) as capitalSocial,

            -- Legados: timestamp e language só existiam nos relatórios diários
            nullif(json_value(doc, '$.timestamp'), '') as timestamp,
            nullif(json_value(doc, '$.language'), '') as language,

            -- Legado: brutos_bcadastro.cnpj expõe este struct para a API
            {{ bcadastro_couchdb() }} as couchdb,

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

    -- Os documentos `<cnpj>-SUCESSAO` guardam a sucessão de um estabelecimento: entram
    -- na linha dele, que fica com a versão mais recente dos dois.
    sucessao as (
        select
            split(id, '-')[offset(0)] as cnpj_sucedido,
            cnpjSucedida,
            sucessoes,
            versao_ordem,
            data_versao,
            version
        from fonte_parseada
        where id like '%-SUCESSAO'
    ),

    com_sucessao as (
        select
            documento.* replace (
                coalesce(documento.cnpjSucedida, sucessao.cnpjSucedida) as cnpjSucedida,
                coalesce(documento.sucessoes, sucessao.sucessoes) as sucessoes,
                if(
                    sucessao.versao_ordem > documento.versao_ordem,
                    sucessao.version,
                    documento.version
                ) as version,
                div(
                    greatest(
                        documento.versao_ordem,
                        coalesce(sucessao.versao_ordem, documento.versao_ordem)
                    ),
                    1000000
                ) as bloco,
                mod(
                    greatest(
                        documento.versao_ordem,
                        coalesce(sucessao.versao_ordem, documento.versao_ordem)
                    ),
                    1000000
                ) as transacao,
                greatest(
                    documento.versao_ordem,
                    coalesce(sucessao.versao_ordem, documento.versao_ordem)
                ) as versao_ordem,
                if(
                    sucessao.versao_ordem > documento.versao_ordem,
                    sucessao.data_versao,
                    documento.data_versao
                ) as data_versao
            )
        from fonte_parseada as documento
        left join sucessao on documento.cnpj = sucessao.cnpj_sucedido
        where documento.id not like '%-SUCESSAO'
    ),

    dedup as (
        select *,
        -- CNPJ vai passar a aceitar caracteres alfanuméricos (Receita Federal), por isso
        -- a particao usa hash em vez de CAST direto do numero do CNPJ, garantindo que o
        -- resultado seja sempre int64 e caiba no range 0-99999999999999 do partition_by.
            {{ hash_particao("cnpj") }} as cnpj_particao,
        from com_sucessao
        qualify
            row_number() over (partition by cnpj order by versao_ordem desc)
            = 1
    )

select *
from dedup
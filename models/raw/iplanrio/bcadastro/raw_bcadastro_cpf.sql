{{
    config(
        alias="cpf",
        schema="brutos_bcadastro",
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
        cluster_by=["cpf", "uf", "situacao_cadastral_tipo", "id_municipio"],
    )
}}

with
    fonte as (select * from {{ ref("raw_base_bcadastro_chcpf") }}),

    municipio_bd as (
        select id_municipio_rf, nome as municipio_nome
        from {{ source("br_bd_diretorios_brasil", "municipio") }}
    ),

    dominio as (
        select id, {{ proper_br("descricao") }} as descricao, column
        from {{ source("brutos_bcadastro_staging", "dominio_cpf") }}
    ),

    fonte_parseada as (
        select
            -- Primary key
            cpfId as cpf_id,

            -- Foreign keys
            codMunDomic as id_municipio_domicilio,
            codMunNat as id_nascimento_municipio,
            codPaisNac as id_pais_nascimento,
            codPaisRes as id_pais_residencia,
            codNatOcup as id_natureza_ocupacao,
            codOcup as id_ocupacao,
            codUA as id_ua,

            -- Person data
            nomeContribuinte as nome,
            nomeSocial as nome_social,
            nomeMae as mae_nome,

            -- Dates
            dtNasc as nascimento_data,
            dtInscricao as inscricao_data,
            dtUltAtualiz as atualizacao_data,

            -- Status and demographics
            codSitCad as id_situacao_cadastral,
            codSexo as id_sexo,
            anoObito as obito_ano,
            indEstrangeiro as indicativo_estrangeiro,
            indResExt as indicativo_residente_exterior,

            -- Contact
            telefone,  -- necessário tratativa para extrair ddi,ddd,numero
            email,

            -- Address
            cep as endereco_cep,
            ufMunDomic as endereco_uf,
            bairro as endereco_bairro,
            tipoLogradouro as endereco_tipo_logradouro,
            logradouro as endereco_logradouro,
            nroLogradouro as endereco_numero,
            complemento as endereco_complemento,
            municipio as endereco_municipio,

            -- Birth and residence
            ufMunNat as nascimento_uf,
            nomePaisNac as nascimento_pais,
            nomePaisRes as residencia_pais,

            -- Metadata
            anoExerc as exercicio_ano,
            version,
            tipo,
            timestamp,

            -- Technical fields
            id,
            SAFE_CAST(_prefect_extracted_at AS TIMESTAMP) AS _prefect_extracted_at,

            -- Versão atual do documento (macro bcadastro_versao_atual)
            bloco,
            transacao,
            versao_ordem,
            data_versao,
            excluido,
        from fonte
    ),

    fonte_intermediaria as (
        select
            -- Primary key
            cpf_id as cpf,

            -- Foreign keys
            id_municipio_domicilio,
            id_nascimento_municipio,
            id_pais_nascimento,
            id_pais_residencia,
            id_natureza_ocupacao,
            t.id_ocupacao,
            id_ua,

            -- Person data
            nome,
            nome_social,
            mae_nome,

            -- Dates
            nascimento_data,
            inscricao_data,
            atualizacao_data,

            -- Status and demographics
            sc.descricao as situacao_cadastral_tipo,
            s.descricao as sexo,
            obito_ano,
            ie.descricao as estrangeiro_indicador,
            re.descricao as residente_exterior_indicador,

            -- Contact
            telefone,  -- necessário tratativa para extrair ddi,ddd,numero
            email,

            -- Address
            endereco_cep,
            endereco_uf,
            endereco_bairro,
            endereco_tipo_logradouro,
            endereco_logradouro,
            endereco_numero,
            endereco_complemento,

            -- Birth and residence
            nascimento_uf,
            mn.municipio_nome as nascimento_municipio,  -- TODO: CORRIGIR
            nascimento_pais,
            residencia_pais,
            md.municipio_nome as endereco_municipio,

            -- Occupation
            o.descricao as ocupacao_nome,

            -- Metadata
            exercicio_ano,
            version,
            tipo,
            timestamp,

            -- Technical fields
            _prefect_extracted_at,

            -- Partition
            safe_cast(cpf_id as int64) as cpf_particao,

            -- Outros
            id,

            -- Versão atual do documento
            bloco,
            transacao,
            versao_ordem,
            data_versao,
            excluido,

        from fonte_parseada t
        left join
            municipio_bd as md
            on safe_cast(t.id_municipio_domicilio as int64)
            = safe_cast(md.id_municipio_rf as int64)
        left join
            municipio_bd as mn
            on safe_cast(t.id_nascimento_municipio as int64)
            = safe_cast(mn.id_municipio_rf as int64)
        left join
            (
                select id as id_ocupacao, descricao
                from dominio
                where column = 'ocupacao'
            ) o
            on t.id_ocupacao = o.id_ocupacao
        left join
            (select id as id_sexo, descricao from dominio where column = 'sexo') s
            on t.id_sexo = s.id_sexo
        left join
            (
                select id as id_situacao_cadastral, descricao
                from dominio
                where column = 'situacao_cadastral'
            ) sc
            on t.id_situacao_cadastral = sc.id_situacao_cadastral
        left join
            (
                select
                    id as indicativo_estrangeiro,
                    case
                        upper(id) when 'N' then false when 'S' then true else null
                    end as descricao
                from dominio
                where column = 'indicativo_estrangeiro'
            ) ie
            on upper(t.indicativo_estrangeiro) = upper(ie.indicativo_estrangeiro)
        left join
            (
                select
                    id as indicativo_residente_exterior,
                    case
                        upper(id) when 'N' then false when 'S' then true else null
                    end as descricao
                from dominio
                where column = 'indicativo_residente_exterior'
            ) re
            on upper(t.indicativo_residente_exterior)
            = upper(re.indicativo_residente_exterior)
    ),

    fonte_padronizada as (
        select
            -- Primary key
            cpf,

            -- Foreign keys
            id_municipio_domicilio,
            id_nascimento_municipio,
            id_pais_nascimento,
            id_pais_residencia,
            id_natureza_ocupacao,
            id_ocupacao,
            id_ua,

            -- Person data
            nome,
            nome_social,
            mae_nome,

            -- Dates
            nascimento_data,
            inscricao_data,
            atualizacao_data,

            -- Status and demographics
            situacao_cadastral_tipo,
            lower(sexo) as sexo,
            obito_ano,
            estrangeiro_indicador,
            residente_exterior_indicador,

            -- Contact
            trim(telefone) as telefone_original,
            case
                when regexp_contains(telefone, r'\+')
                then regexp_extract(telefone, r'\+([^\s]+)')
                else null
            end as telefone_ddi,
            case
                when regexp_contains(telefone, r'\(')
                then regexp_extract(telefone, r'\(([^\)]+)\)')
                else null
            end as telefone_ddd,
            case
                when telefone is not null
                then
                    if(
                        strpos(reverse(regexp_replace(telefone, r'-', '')), ' ') > 0,
                        substr(
                            regexp_replace(telefone, r'-', ''),
                            length(telefone) - strpos(reverse(telefone), ' ') + 1
                        ),
                        regexp_replace(telefone, r'-', '')
                    )
                else null
            end as telefone_numero,
            email,

            -- Address
            endereco_cep,
            lower(endereco_uf) as endereco_uf,
            endereco_municipio,
            endereco_bairro,
            endereco_tipo_logradouro,
            endereco_logradouro,
            endereco_numero,
            endereco_complemento,

            -- Birth and residence
            lower(nascimento_uf) as nascimento_uf,
            nascimento_municipio,
            nascimento_pais,
            residencia_pais,

            -- Occupation
            ocupacao_nome,

            -- Metadata
            exercicio_ano as ano_exercicio,
            version,
            tipo,
            timestamp,

            -- Technical fields
            _prefect_extracted_at  AS _prefect_extracted_at,

            -- Partition
            cpf_particao,

            -- Outros
            id,

            -- Versão atual do documento
            bloco,
            transacao,
            versao_ordem,
            data_versao,
            excluido
        from fonte_intermediaria
    ),

    fonte_deduplicada as (
        select *
        from fonte_padronizada
        qualify row_number() over (partition by cpf order by versao_ordem desc) = 1
    ),

    final as (
        select
            -- Primary key
            cpf,

            -- Location (top-level)
            endereco_uf as uf,
            id_municipio_domicilio as id_municipio,

            -- Foreign keys
            -- id_municipio_domicilio,
            -- id_nascimento_municipio,
            -- id_pais_nascimento,
            -- id_pais_residencia,
            -- id_natureza_ocupacao,
            -- id_ocupacao,
            -- id_ua,

            -- Person data
            nome,
            nome_social,
            mae_nome,

            -- Dates
            nascimento_data,
            inscricao_data,
            atualizacao_data,

            -- Status and demographics
            situacao_cadastral_tipo,
            sexo,
            obito_ano,
            estrangeiro_indicador,
            residente_exterior_indicador,

            -- Contato
            struct(
                struct(
                    telefone_ddi as ddi, telefone_ddd as ddd, telefone_numero as numero
                ) as telefone,
                email
            ) as contato,

            -- Endereço
            struct(
                endereco_cep as cep,
                id_pais_residencia as id_pais,
                residencia_pais as pais,
                endereco_uf as uf,
                id_municipio_domicilio as id_municipio,
                endereco_municipio as municipio,
                endereco_bairro as bairro,
                endereco_tipo_logradouro as tipo_logradouro,
                endereco_logradouro as logradouro,
                endereco_numero as numero,
                endereco_complemento as complemento 
            ) as endereco,

            -- Nascimento e residência
            struct(
                id_pais_nascimento as id_pais,
                nascimento_pais as pais,
                nascimento_uf as uf,
                id_nascimento_municipio as id_municipio,
                nascimento_municipio as municipio
            ) as nascimento_local,

            -- Ocupação
            struct(
                id_ocupacao as id,
                ocupacao_nome as nome,
                id_natureza_ocupacao as id_natureza,
                id_ua
            ) as ocupacao,

            -- Metadados (legado: version repete a coluna version, e tipo e timestamp só
            -- existiam nos relatórios diários)
            struct(ano_exercicio, version, tipo, timestamp) as metadados,

            -- Versão atual do documento
            id,
            version,
            bloco,
            transacao,
            versao_ordem,
            data_versao,
            excluido,

            -- Technical fields
            _prefect_extracted_at,

            -- Partition
            cpf_particao

        from fonte_deduplicada
        where cpf is not null and cpf != ''
    )

select *
from final

-- tabela de CNPJ - Cadastro de Pessoas Jurídicas
{{
    config(
        materialized="ephemeral",
    )
}}


with
    -- A versão atual de cada documento já lida do JSON, com a sucessão do
    -- estabelecimento na linha dele (ver raw_base_bcadastro_chcnpj). Uma tabela grava
    -- uma lista nula como vazia: a lista vazia volta a ser nula para que o coalesce
    -- entre estabelecimento e matriz pegue a da matriz, como os sócios, que só a
    -- matriz tem.
    fonte_parseada as (
        select
            * replace (
                if(
                    array_length(json_extract_array(cnaeSecundarias)) = 0,
                    null,
                    json_extract_array(cnaeSecundarias)
                ) as cnaeSecundarias,
                if(array_length(socios) = 0, null, socios) as socios,
                if(array_length(sucessoes) = 0, null, sucessoes) as sucessoes,
                if(array_length(formasAtuacao) = 0, null, formasAtuacao) as formasAtuacao,
                if(array_length(tiposUnidade) = 0, null, tiposUnidade) as tiposUnidade
            )
        from {{ ref("raw_base_bcadastro_chcnpj") }}
    ),

    -- separa as collections em tabelas diferentes
    matriz as (
        select * except (cnpj), cnpj as cnpj_matriz
        from fonte_parseada
        where length(cnpj) = 8
    ),
    estabelecimento as (
        select *, left(cnpj, 8) as cnpj_matriz
        from fonte_parseada
        where length(cnpj) = 14
    ),

    -- dedup das tabelas
    dedup_matriz as (
        select *
        from matriz
        qualify
            row_number() over (
                partition by cnpj_matriz order by versao_ordem desc
            )
            = 1
    ),

    dedup_estabelecimento as (
        select *
        from estabelecimento
        qualify
            row_number() over (partition by cnpj order by versao_ordem desc) = 1
    ),


    merged as (
        select
            est.cnpj,
            -- mat.cnpj_8,
            coalesce(est.bairro, mat.bairro) as bairro,
            coalesce(est.capitalsocial, mat.capitalsocial) as capitalsocial,
            coalesce(est.cep, mat.cep) as cep,
            coalesce(
                est.classificacaocrccontadorpf, mat.classificacaocrccontadorpf
            ) as classificacaocrccontadorpf,
            coalesce(
                est.classificacaocrccontadorpj, mat.classificacaocrccontadorpj
            ) as classificacaocrccontadorpj,
            coalesce(est.cnaefiscal, mat.cnaefiscal) as cnaefiscal,
            coalesce(est.cnaesecundarias, mat.cnaesecundarias) as cnaesecundarias,
            coalesce(est.cnpjsucedida, mat.cnpjsucedida) as cnpjsucedida,
            coalesce(est.codmundomic, mat.codmundomic) as codmundomic,
            coalesce(est.codmunnat, mat.codmunnat) as codmunnat,
            coalesce(est.codnatocup, mat.codnatocup) as codnatocup,
            coalesce(est.codocup, mat.codocup) as codocup,
            coalesce(est.codpaisnac, mat.codpaisnac) as codpaisnac,
            coalesce(est.codpaisres, mat.codpaisres) as codpaisres,
            coalesce(est.codsexo, mat.codsexo) as codsexo,
            coalesce(est.codsitcad, mat.codsitcad) as codsitcad,
            coalesce(est.codua, mat.codua) as codua,
            coalesce(est.codigomunicipio, mat.codigomunicipio) as codigomunicipio,
            coalesce(est.codigopais, mat.codigopais) as codigopais,
            coalesce(est.complemento, mat.complemento) as complemento,
            coalesce(est.contadorpf, mat.contadorpf) as contadorpf,
            coalesce(est.contadorpj, mat.contadorpj) as contadorpj,
            coalesce(est.cpfresponsavel, mat.cpfresponsavel) as cpfresponsavel,
            coalesce(est.dddtelefone1, mat.dddtelefone1) as dddtelefone1,
            coalesce(est.dddtelefone2, mat.dddtelefone2) as dddtelefone2,
            coalesce(
                est.datainclusaoresponsavel, mat.datainclusaoresponsavel
            ) as datainclusaoresponsavel,
            coalesce(
                est.datainicioatividade, mat.datainicioatividade
            ) as datainicioatividade,
            coalesce(
                est.datasituacaocadastral, mat.datasituacaocadastral
            ) as datasituacaocadastral,
            coalesce(
                est.datasituacaoespecial, mat.datasituacaoespecial
            ) as datasituacaoespecial,
            coalesce(est.email, mat.email) as email,
            coalesce(est.entefederativo, mat.entefederativo) as entefederativo,
            coalesce(est.formasatuacao, mat.formasatuacao) as formasatuacao,
            coalesce(est.indicadormatriz, mat.indicadormatriz) as indicadormatriz,
            coalesce(est.language, mat.language) as language,
            coalesce(est.logradouro, mat.logradouro) as logradouro,
            coalesce(est.motivosituacao, mat.motivosituacao) as motivosituacao,
            coalesce(est.naturezajuridica, mat.naturezajuridica) as naturezajuridica,
            coalesce(est.nire, mat.nire) as nire,
            coalesce(
                est.nomecidadeexterior, mat.nomecidadeexterior
            ) as nomecidadeexterior,
            coalesce(est.nomeempresarial, mat.nomeempresarial) as nomeempresarial,
            coalesce(est.nomefantasia, mat.nomefantasia) as nomefantasia,
            coalesce(est.numero, mat.numero) as numero,
            coalesce(est.porteempresa, mat.porteempresa) as porteempresa,
            coalesce(
                est.qualificacaoresponsavel, mat.qualificacaoresponsavel
            ) as qualificacaoresponsavel,
            coalesce(
                est.sequencialcrccontadorpf, mat.sequencialcrccontadorpf
            ) as sequencialcrccontadorpf,
            coalesce(
                est.sequencialcrccontadorpj, mat.sequencialcrccontadorpj
            ) as sequencialcrccontadorpj,
            coalesce(est.situacaocadastral, mat.situacaocadastral) as situacaocadastral,
            coalesce(est.situacaoespecial, mat.situacaoespecial) as situacaoespecial,
            coalesce(est.socios, mat.socios) as socios,
            est.sucessoes as sucessoes,
            coalesce(est.telefone1, mat.telefone1) as telefone1,
            coalesce(est.telefone2, mat.telefone2) as telefone2,
            coalesce(est.timestamp, mat.timestamp) as timestamp,
            coalesce(est.tipologradouro, mat.tipologradouro) as tipologradouro,
            coalesce(est.tipoorgaoregistro, mat.tipoorgaoregistro) as tipoorgaoregistro,
            coalesce(est.tiposunidade, mat.tiposunidade) as tiposunidade,
            coalesce(est.tipocrccontadorpf, mat.tipocrccontadorpf) as tipocrccontadorpf,
            coalesce(est.tipocrccontadorpj, mat.tipocrccontadorpj) as tipocrccontadorpj,
            coalesce(est.uf, mat.uf) as uf,
            coalesce(est.ufcrccontadorpf, mat.ufcrccontadorpf) as ufcrccontadorpf,
            coalesce(est.ufcrccontadorpj, mat.ufcrccontadorpj) as ufcrccontadorpj,
            if(
                mat.versao_ordem > est.versao_ordem, mat.version, est.version
            ) as version,

            -- CouchDB fields
            struct(
                coalesce(est.couchdb.id, mat.couchdb.id) as id,
                coalesce(est.couchdb.key, mat.couchdb.key) as key,
                coalesce(est.couchdb.rev, mat.couchdb.rev) as rev,
                coalesce(est.couchdb.seq, mat.couchdb.seq) as seq,
                coalesce(est.couchdb.last_seq, mat.couchdb.last_seq) as last_seq
            ) as couchdb,

            est._prefect_extracted_at as _prefect_extracted_at,
    

            -- CNPJ vai passar a aceitar caracteres alfanuméricos (Receita Federal), por isso
            -- a particao usa hash em vez de CAST direto do numero do CNPJ, garantindo que o
            -- resultado seja sempre int64 e caiba no range 0-99999999999999 do partition_by.
            {{ hash_particao("est.cnpj") }} as cnpj_particao,

            -- Versão atual: a mais recente do estabelecimento (que já inclui a da
            -- sucessão) e da matriz
            est.id,
            greatest(
                est.versao_ordem, coalesce(mat.versao_ordem, est.versao_ordem)
            ) as versao_ordem,
            if(
                mat.versao_ordem > est.versao_ordem, mat.data_versao, est.data_versao
            ) as data_versao,
            est.excluido,

        from dedup_estabelecimento as est
        left join dedup_matriz as mat on est.cnpj_matriz = mat.cnpj_matriz
    )

select
    *,
    div(versao_ordem, 1000000) as bloco,
    mod(versao_ordem, 1000000) as transacao
from merged

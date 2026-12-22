{#
    O campo `~version` de um documento do bcadastro é gravado pelo Hyperledger Fabric:
    é o base64 de uma mensagem protobuf cujo primeiro campo é a altura no ledger, o
    número do bloco seguido do número da transação, cada um como um byte de tamanho
    mais os bytes do número em big-endian. Ex.: `CgYDDeL/AQQ=` é o bloco 910079,
    transação 4. A altura cresce a cada gravação e não muda quando a réplica do
    CouchDB é reconstruída, ao contrário do `seq`.

    `bcadastro_bloco` e `bcadastro_transacao` recebem o `~version` em hexadecimal
    (`bcadastro_version_hex`).
#}
{% macro bcadastro_version_hex(version) %}
    to_hex(safe.from_base64({{ version }}))
{% endmacro %}


{% macro bcadastro_hex_int(hex) %}
    if({{ hex }} = '', 0, safe_cast(concat('0x', {{ hex }}) as int64))
{% endmacro %}


{% macro bcadastro_bloco(hex) %}
    {%- set tamanho = bcadastro_hex_int("substr(" ~ hex ~ ", 5, 2)") -%}
    {{ bcadastro_hex_int("substr(" ~ hex ~ ", 7, 2 * " ~ tamanho ~ ")") }}
{% endmacro %}


{% macro bcadastro_transacao(hex) %}
    {%- set tamanho_bloco = bcadastro_hex_int("substr(" ~ hex ~ ", 5, 2)") -%}
    {%- set tamanho = bcadastro_hex_int(
        "substr(" ~ hex ~ ", 7 + 2 * " ~ tamanho_bloco ~ ", 2)"
    ) -%}
    {{ bcadastro_hex_int(
        "substr(" ~ hex ~ ", 9 + 2 * " ~ tamanho_bloco ~ ", 2 * " ~ tamanho ~ ")"
    ) }}
{% endmacro %}


{#
    Os campos do CouchDB da versão atual de um documento, para uma consulta sobre o
    resultado de `bcadastro_versao_atual`. Existe para o struct `couchdb` que
    `brutos_bcadastro.cnpj` já expunha para a API. `key` é igual a `id`, e `seq` e
    `last_seq` são da réplica do CouchDB e mudam quando ela é reconstruída: nenhum deles
    ordena as versões, e a ordem é a de `versao_ordem`.
#}
{% macro bcadastro_couchdb() %}
    struct(id, key, nullif(json_value(value, '$.rev'), '') as rev, seq, last_seq)
{% endmacro %}


{#
    Devolve a versão atual de cada documento de uma tabela bruta do bcadastro, uma
    linha por `id`, com as colunas da tabela e mais:

    - `version`: o `~version` da versão mais recente;
    - `versao_ordem`: `bloco * 1000000 + transacao` da versão mais recente, que ordena
      as versões em uma coluna;
    - `bloco` e `transacao`: a altura da versão mais recente no ledger;
    - `data_versao`: o dia da carga do SERPRO da versão mais recente, que é o do
      primeiro relatório diário (`tipo: report`) gravado depois dela. É nula para uma
      versão anterior ao primeiro relatório ou posterior ao último;
    - `excluido`: se a versão mais recente é uma exclusão (`_deleted: true`).

    `doc`, `key`, `seq`, `value`, `last_seq` e `batch` são da versão mais recente que
    não é uma exclusão, para que um documento excluído mantenha os seus dados. Só vêm
    da exclusão quando a tabela não tem nenhuma versão do documento antes dela.
    `_prefect_extracted_at` é a carga da versão mais recente. Os relatórios diários
    ficam de fora.
#}
{% macro bcadastro_versao_atual(relation) %}
    with
        versoes_hex as (
            select
                *,
                json_value(doc, '$."~version"') as version,
                {{ bcadastro_version_hex("json_value(doc, '$.\"~version\"')") }}
                as version_hex,
                coalesce(json_value(doc, '$._deleted') = 'true', false) as excluido,
                coalesce(json_value(doc, '$.tipo') = 'report', false) as relatorio
            from {{ relation }}

            {% if target.name == "dev" %}
                where
                    timestamp(_prefect_extracted_at)
                    >= timestamp_sub(current_timestamp(), interval 3 day)
            {% endif %}
        ),

        versoes as (
            select
                * except (version_hex),
                {{ bcadastro_bloco("version_hex") }} * 1000000
                + {{ bcadastro_transacao("version_hex") }} as versao_ordem
            from versoes_hex
        ),

        -- Os relatórios têm ids que começam com letra (`CPF-<data>`), e o filtro no id
        -- deixa o BigQuery ler só os arquivos deles, em vez da tabela inteira de novo.
        relatorios as (
            select
                {{ bcadastro_version_hex("json_value(doc, '$.\"~version\"')") }}
                as version_hex,
                safe_cast(left(json_value(doc, '$.timestamp'), 10) as date) as data
            from {{ relation }}
            where id >= 'A' and json_value(doc, '$.tipo') = 'report'
        ),

        calendario as (
            select
                array_agg(ordem order by ordem) as ordens,
                array_agg(data order by ordem) as datas
            from
                (
                    select
                        {{ bcadastro_bloco("version_hex") }} * 1000000
                        + {{ bcadastro_transacao("version_hex") }} as ordem,
                        data
                    from relatorios
                )
            where ordem is not null
        ),

        atual as (
            select
                id,
                doc,
                key,
                seq,
                value,
                last_seq,
                batch,
                first_value(_prefect_extracted_at) over recente as extraido_recente,
                first_value(version) over recente as version_recente,
                first_value(versao_ordem) over recente as ordem_recente,
                first_value(excluido) over recente as excluido_recente
            from versoes
            where not relatorio
            qualify
                row_number() over (
                    partition by id
                    order by excluido, versao_ordem desc, _prefect_extracted_at desc
                )
                = 1
            window
                recente as (
                    partition by id order by versao_ordem desc, _prefect_extracted_at desc
                )
        )

    select
        atual.id,
        atual.doc,
        atual.key,
        atual.seq,
        atual.value,
        atual.last_seq,
        atual.batch,
        atual.extraido_recente as _prefect_extracted_at,
        atual.version_recente as version,
        atual.ordem_recente as versao_ordem,
        div(atual.ordem_recente, 1000000) as bloco,
        mod(atual.ordem_recente, 1000000) as transacao,
        if(
            range_bucket(atual.ordem_recente, calendario.ordens) = 0,
            null,
            calendario.datas[
                safe_offset(range_bucket(atual.ordem_recente, calendario.ordens))
            ]
        ) as data_versao,
        atual.excluido_recente as excluido
    from atual
    cross join calendario
{% endmacro %}

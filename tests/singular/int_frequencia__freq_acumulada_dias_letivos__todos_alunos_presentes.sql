-- este teste checa o calculo da frequencia entre aquilo que é calculado no SGA (model
-- 'gestao_escolar__avaliacao') contra o calculado no lake (model
-- 'mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos')

{{
    config(
        alias="int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes",
        warn_if = ">0",
        error_if = ">5000"
    )
}}



with
    sga as (select * from {{ ref("gestao_escolar__avaliacao") }}),

    lake as (
        select
            *,
            substr(
                sha256(
                    concat(
                        '{{ var("HASH_SEED") }}',
                        regexp_replace(trim(cast(id_aluno as string)), r'\.0$', '')
                    )
                ),
                2,
                17
            ) as id_aluno_hash
        from {{ ref("int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos") }}
    ),

    joined as (

        select
            sga.id_aluno,
            sga.ano,
            sga.id_coc,
            sga.frequencia as freq_sga,
            lake.frequencia_percentual as freq_lake
        from sga
        left join
            lake
            on sga.id_aluno = lake.id_aluno_hash
            and cast(sga.ano as string) = cast(lake.ano_calendario as string)
            and cast(sga.id_coc as string) = cast(lake.id_tipo_calendario as string)
    ),

    final as (
        select distinct id_aluno, ano, id_coc
        from joined
        where cast(ano as string) = '2026' and cast(id_coc as string) in ('1', '2', '3') and freq_lake is null
    )

select * from final


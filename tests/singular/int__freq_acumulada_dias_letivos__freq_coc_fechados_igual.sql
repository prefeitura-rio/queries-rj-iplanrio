-- este teste checa o calculo da frequencia entre aquilo que é calculado no SGA (model
-- 'gestao_escolar__avaliacao') contra o calculado no lake (model
-- 'mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos')
{{
    config(
        alias="int_frequencia__freq_acumulada_dias_letivos__freq_coc_fechados_igual",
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
        select id_aluno, ano, id_coc, any_value(freq_lake) as freq_lake_valor
        from joined
        where cast(ano as string) = '2026' and cast(id_coc as string) in ('1', '2', '3')
        group by id_aluno, ano, id_coc
        having min(abs(freq_sga - freq_lake)) >= 0.1
    )

select *
from final

-- Lista as chaves (id_aluno, ano, coc, id_matricula_turma) descartadas por
-- gestao_escolar__avaliacao por aparecerem mais de uma vez na origem
-- (VW_BI_Avaliacao). O modelo mantém apenas chaves com count(*) = 1.
-- Retorna warn quando houver chaves descartadas; não bloqueia o pipeline.

{{
    config(
        alias="raw_sme_gestao_escolar__avaliacao__chaves_descartadas",
        warn_if=">0",
        error_if=">5",
    )
}}

with
    source as (
        select
            substr(
                sha256(
                    concat(
                        '{{ var("HASH_SEED") }}',
                        regexp_replace(trim(alu_id), r'\.0$', '')
                    )
                ),
                2,
                17
            ) as id_aluno,
            safe_cast(ano as int64) as ano,
            safe_cast(tpc_nome as string) as coc,
            safe_cast(regexp_replace(mtu_id, r'\.0$', '') as string) as id_matricula_turma,
            _prefect_extracted_at
        from {{ source("brutos_gestao_escolar_staging", "VW_BI_Avaliacao") }}
        where safe_cast(ano as int64) >= 2023
    )

select
    to_hex(id_aluno) as id_aluno_hash,
    ano,
    coc,
    id_matricula_turma,
    count(*) as qtd_ocorrencias,
from source
group by to_hex(id_aluno), ano, coc, id_matricula_turma
having count(*) > 1

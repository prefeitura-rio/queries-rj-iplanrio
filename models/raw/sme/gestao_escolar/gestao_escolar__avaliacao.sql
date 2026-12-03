{{
    config(
        alias="avaliacao",
        schema="gestao_escolar",
        unique_key="id",
        partition_by = {
            "field": "data_particao",
            "data_type": "date",
            "granularity": "year",
        }
    )
}}

with
    source as (
    SELECT SAFE_CAST (ano AS INT64) AS ano,
    SAFE_CAST (REGEXP_REPLACE(tur_id, r'\.0$', '') AS STRING) AS id_turma,
    SUBSTR(SHA256(
        CONCAT(
            '{{ var("HASH_SEED") }}',
            REGEXP_REPLACE(TRIM(alu_id), r'\.0$', '')
        )
    ), 2,17) as  id_aluno,
    SUBSTR(SHA256(
        CONCAT(
            '{{ var("HASH_SEED") }}',
            REGEXP_REPLACE(TRIM(alu_id), r'\.0$', ''),
            SAFE_CAST(TRIM(ano) AS STRING)
        )
    ), 2,17) as  id_aluno_ano,
    SAFE_CAST (REGEXP_REPLACE(mtu_id, r'\.0$', '') AS STRING) AS id_matricula_turma,
    SAFE_CAST (REGEXP_REPLACE(cur_id, r'\.0$', '') AS STRING) AS id_curriculo,
    SAFE_CAST (REGEXP_REPLACE(crp_id, r'\.0$', '') AS STRING) AS id_curriculo_periodo,
    SAFE_CAST (REGEXP_REPLACE(coc, r'\.0$', '') AS STRING) AS id_coc,
    SAFE_CAST (tpc_nome AS STRING) AS coc,
    SAFE_CAST (
        REGEXP_REPLACE(tur_codigo, r'\.0$', '') AS STRING
    ) AS id_turma_escola,
    NULLIF(conceito, 'Sem Informação') AS conceito,
    NULLIF(REGEXP_REPLACE(glb, r',', '.'), 'Sem Informação') AS nota_fundamental_1,
    NULLIF(REGEXP_REPLACE(mat, r',', '.'), 'Sem Informação') AS matematica,
    NULLIF(REGEXP_REPLACE(por, r',', '.'), 'Sem Informação') AS portugues,
    NULLIF(REGEXP_REPLACE(cie, r',', '.'), 'Sem Informação') AS ciencias,
    NULLIF(REGEXP_REPLACE(geo, r',', '.'), 'Sem Informação') AS geografia,
    NULLIF(REGEXP_REPLACE(his, r',', '.'), 'Sem Informação') AS historia,
    NULLIF(REGEXP_REPLACE(efi, r',', '.'), 'Sem Informação') AS educacao_fisica,
    NULLIF(REGEXP_REPLACE(ing, r',', '.'), 'Sem Informação') AS ingles,
    NULLIF(REGEXP_REPLACE(esp, r',', '.'), 'Sem Informação') AS espanhol,
    NULLIF(REGEXP_REPLACE(fra, r',', '.'), 'Sem Informação') AS frances,
    NULLIF(REGEXP_REPLACE(ale, r',', '.'), 'Sem Informação') AS alemao,
    NULLIF(REGEXP_REPLACE(le, r',', '.'), 'Sem Informação') AS lingua_estrangeira,
    NULLIF(REGEXP_REPLACE(avi, r',', '.'), 'Sem Informação') AS artes_visuais,
    NULLIF(REGEXP_REPLACE(apl, r',', '.'), 'Sem Informação') AS artes_plasticas,
    NULLIF(REGEXP_REPLACE(ace, r',', '.'), 'Sem Informação') AS artes_cenicas,
    NULLIF(REGEXP_REPLACE(tea, r',', '.'), 'Sem Informação') AS teatro,
    NULLIF(REGEXP_REPLACE(mus, r',', '.'), 'Sem Informação') AS musica,
    NULLIF(REGEXP_REPLACE(art, r',', '.'), 'Sem Informação') AS artes,
    NULLIF(
        REGEXP_REPLACE(reuniao_pais, r',', '.'),
        'Sem Informação'
    ) AS reuniao_pais,

    SAFE_CAST(REGEXP_REPLACE(frequencia, r',', '.') AS FLOAT64) AS frequencia,
    SAFE_CAST(REGEXP_REPLACE(freq_acumulada, r',', '.') AS FLOAT64) AS freq_acumulada,
    SAFE_CAST(data_particao AS DATE) data_particao,
    _prefect_extracted_at
from {{ source("brutos_gestao_escolar_staging", "VW_BI_Avaliacao") }}
where safe_cast(ano as int64) >= 2023
    ),
    renamed as (
        select
            {{ dbt_utils.generate_surrogate_key(["to_hex(id_aluno)", "ano", "coc", "id_matricula_turma"]) }}
            as id,
            
            {{ dbt_utils.generate_surrogate_key(["to_hex(id_aluno)", "ano", "coc"]) }}
            as id_aluno_ano_coc,
            *

        from source
    ),

number AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY
                to_hex(id_aluno),
                ano,
                coc,
                id_matricula_turma
            ORDER BY
                _prefect_extracted_at DESC
        ) AS row_number
    FROM
        renamed
)
SELECT
    *
EXCEPT
(row_number, _prefect_extracted_at)
FROM
    number
WHERE
    row_number = 1
    AND frequencia IS NOT NULL


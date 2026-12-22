{{
    config(
        alias='funcao',
        materialized="table",
        tags=["raw", "ergon", "funcao"],
        description="Tabela que contém os registros das funções para as quais os funcionários são nomeados para exercer funções de confiança."
    )
}}

select distinct safe_cast(FUNCAO as string) as id_funcao, 
    NOME as nome_funcao,
    _prefect_extracted_at AS updated_at
from {{ source('brutos_recursos_humanos_ergon', 'funcoes_ev_') }}

{{
    config(
        alias='funcao',
        materialized="table",
        tags=["raw", "ergon", "funcao", "função"],
        description="Tabela que contém os registros das funções para as quais os funcionários são nomeados para exercer funções de confiança."
    )
}}

select distinct d.id_funcao, f.nome_funcao
from {{ ref("raw_ergon_Iplanrio__empresa") }} e
inner join {{ ref("raw_ergon_iplanrio__designacao") }} as d
  on d.id_empresa = e.id_empresa
inner join {{ ref("raw_recursos_humanos_ergon__funcao") }} as f
  on f.id_funcao = d.id_funcao  
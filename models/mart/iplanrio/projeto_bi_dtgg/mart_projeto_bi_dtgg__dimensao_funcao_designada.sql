{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_funcao_designada',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "funcoes"],
        description="Tabela que contém as funções ou cargos de confiança exercidos pelos funcionários da IplanRio no Ergon, de acordo com as designações em cargos comissionados."
    )
}}

select id_funcao,
  upper(nome_funcao) as nome_funcao,
  'SIM' as possui_funcao
from {{ ref("raw_ergon_iplanrio__funcao") }} 
union distinct
select '000000', 'NÃO POSSUI', 'NÃO'
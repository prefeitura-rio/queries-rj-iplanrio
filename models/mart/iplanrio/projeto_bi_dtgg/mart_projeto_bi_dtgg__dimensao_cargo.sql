{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_cargo',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "cargos"],
        description="Tabela que contém os cargos exercidos pelos funcionários da IplanRio no Ergon, de acordo com seus provimentos."
    )
}}

with 

cargo_provimento as (
  select distinct id_cargo
  from {{ ref('raw_ergon_iplanrio__provimento') }}
)

select a.id_cargo, a.nome as nome_cargo, a.subcategoria, a.categoria
from {{ ref('raw_ergon_iplanrio__cargo') }} a
inner join cargo_provimento b on b.id_cargo = a.id_cargo
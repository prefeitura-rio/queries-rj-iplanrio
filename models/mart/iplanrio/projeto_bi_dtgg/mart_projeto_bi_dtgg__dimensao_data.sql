{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_data',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "datas"],
        description="Tabela de datas que compreendem todo o período de análise de provimentos e versionamento de setores da IplanRio."
    )
}}

with 

intervalo_provimentos as (
  select min(data_inicio) as data_inicio, 
    max(data_fim) as data_fim
  from {{ ref('raw_ergon_iplanrio__provimento') }}
),

intervalo_setores as (
  select min(data_inicio) as data_inicio,
    max(data_fim) as data_fim
  from {{ ref('raw_ergon_iplanrio__setor') }}
),

intervalo_geral as (
  select min(data_inicio) as data_inicio, 
    case 
      when max(data_fim) < current_date("America/Sao_Paulo") then current_date("America/Sao_Paulo")
      else max(data_fim) 
    end as data_fim
  from (
      select data_inicio, data_fim from intervalo_provimentos
      union all
      select data_inicio, data_fim from intervalo_setores
  )
)

select distinct concat(extract(year from data), repeat("0", 2 - length(cast(extract(month from data) as string))), extract(month from data)) as id_data,
  extract(year from data) as ano,
  concat(repeat("0", 2 - length(cast(extract(month from data) as string))), extract(month from data)) as mes,
  [
    'JANEIRO', 'FEVEREIRO', 'MARÇO', 'ABRIL',
    'MAIO', 'JUNHO', 'JULHO', 'AGOSTO',
    'SETEMBRO', 'OUTUBRO', 'NOVEMBRO', 'DEZEMBRO'
  ][OFFSET(EXTRACT(month from data) - 1)] as nome_mes
from intervalo_geral
  cross join UNNEST(
    generate_date_array(
        date_trunc(data_inicio, month),
        last_day(data_fim),
        interval 1 DAY
    )
  ) as data
order by ano, mes
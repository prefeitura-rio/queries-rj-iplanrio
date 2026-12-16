{{
    config(
        schema="projeto_bi_dtgg",
        alias='fato_censo',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "fato", "censo"],
        description="Tabela fato que contém a distribuição dos funcionários da IplanRio por censo demográfico ao longo do tempo, com base nos dados de provimentos e setores disponíveis no Ergon."
    )
}}

with 

designacoes as (
  select v.id_matricula_vinculo,
    d.id_funcao,
    concat(extract(year from data), 
        repeat('0', 2 - length(cast(extract(month from data) as string))), extract(month from data)) as id_data,
    d.data_inicio,
    d.data_fim
  from {{ ref("raw_ergon_iplanrio__designacao") }} as d
  inner join {{ ref("raw_ergon_iplanrio__vinculo") }} as v
    on v.id_funcionario = d.id_funcionario
    and v.id_vinculo = d.id_vinculo
  cross join UNNEST(
      generate_date_array(
          date_trunc(d.data_inicio, month),
          date_trunc(ifnull(d.data_fim, current_date("America/Sao_Paulo")), month),
          interval 1 month
      )
    ) as data  
  order by v.id_matricula_vinculo, d.data_inicio
),

fato_censo as (
  select b.id_matricula_vinculo as id_matricula_vinculo_funcionario, 
    d.id_setor_hash,
    a.id_cargo,
    if(e.id_funcao is null, '000000', e.id_funcao) as id_funcao,
    cast(date_diff(last_day(data),
              c.data_nascimento,
              year) - if(
                          FORMAT_DATE('%m%d', last_day(data)) <
                          FORMAT_DATE('%m%d', c.data_nascimento),
                          1,
                          0
                        ) as string
    ) as id_idade,
    concat(
            extract(year from data), 
            repeat('0', 2 - length(cast(extract(month from data) as string))), extract(month from data)
    ) as id_data,
    a.data_inicio as data_inicio_provimento,
    a.data_fim as data_fim_provimento,
    e.data_inicio as data_inicio_designacao,
    e.data_fim as data_fim_designacao,
    a.updated_at as data_atualizacao
  from {{ ref("raw_ergon_iplanrio__provimento") }} a
  inner join {{ ref("raw_ergon_iplanrio__vinculo") }} b 
    on b.id_funcionario = a.id_funcionario
    and b.id_vinculo = a.id_vinculo
  inner join {{ ref("raw_ergon_iplanrio__funcionario") }} c
    on c.id_funcionario = b.id_funcionario
  inner join {{ ref("mart_projeto_bi_dtgg__view_estrutura_setores") }} d 
    on d.id_empresa = a.id_empresa
    and d.id_setor = a.id_setor
    and a.data_inicio between d.data_inicio and ifnull(d.data_fim, current_date("America/Sao_Paulo"))
  cross join UNNEST(
      generate_date_array(
          date_trunc(a.data_inicio, month),
          date_trunc(ifnull(a.data_fim, current_date("America/Sao_Paulo")), month),
          interval 1 month
      )
    ) as data
  left join designacoes e
    on e.id_matricula_vinculo = b.id_matricula_vinculo
    and e.id_data = concat(
                          extract(year from data), 
                          repeat('0', 2 - length(cast(extract(month from data) as string))), extract(month from data)
                        )

)

select * from fato_censo
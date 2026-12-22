{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_funcionario',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "funcionario"],
        description="Tabela dimensão que contém as informações dos funcionários da IplanRio no Ergon, e as hierarquias para análise."
    )
}}

with 

sexo as (
  select distinct sexo,
    case upper(sexo)
      when 'F' then 'FEMININO'
      when 'M' then 'MASCULINO' 
      ELSE 'NÃO CATALOGADO'
    end as nome_sexo
  from {{ ref('raw_ergon_iplanrio__funcionario') }}
),

escolaridade as (
  select ifnull(escolaridade, 'NÃO INFORMADA') as escolaridade,
    cast(row_number() over(order by escolaridade) as string) as id_escolaridade,
    case escolaridade
      when 'fundamental incomp' then '01'
      when 'fundamental' then '02'
      when 'medio incompleto' then '03'
      when 'medio' then '04'
      when 'medio especializado' then '05'
      when 'superior incompleto' then '06'
      when 'superior' then '07'
      when 'pos-graduacao' then '08'
      when 'mestrado' then '09'
      when 'doutorado' then '10'
      when 'pos-doutorado' then '11'
      when null then '99'
      else '00'
    end as nivel
  from (select distinct escolaridade from {{ ref('raw_ergon_iplanrio__funcionario') }}) 
),

vinculos as (
  select id_funcionario, 
    id_vinculo, 
    id_matricula_vinculo, 
    case upper(regime_juridico)
        when 'EST. AOS QUADROS' then 'DIRETOR NÃO EMPREGADO'
        else regime_juridico
    end AS regime_juridico,
    tipo_vinculo,
    data_exercicio,
    data_vacancia
  from {{ ref('raw_ergon_iplanrio__vinculo') }}
),

identidade_genero_censo as (
  select distinct matricula as id_matricula_vinculo, identidade_genero
  from {{ source('planilhas_iplanrio__censo', 'genero') }}
  qualify row_number() over (
    partition by matricula
  ) = 1
),

raca_cor_etnia_censo as (
  select matricula as id_matricula_vinculo, upper(nome_raca_cor_etnia) as nome_raca_cor_etnia
  from {{ source('planilhas_iplanrio__censo', 'cor_raca_etnia') }}
  qualify row_number() over (
    partition by matricula
    order by 
      case upper(nome_raca_cor_etnia)
        when 'PRETA' then 1
        when 'PARDA' then 2
        when 'AMARELA' then 3
        when 'INDÍGENA' then 4
        when 'BRANCA' then 5
        else 99 
      end
  ) = 1
),

deficiencia_censo as (
  select matricula as id_matricula_vinculo, 
    case
        when coalesce(trim(tipo), '') = ''
        and coalesce(trim(nome_deficiencia), '') = ''
            then 'NÃO'
        else 'SIM'
    end as possui_deficiencia,
    case
        when coalesce(trim(tipo), '') = ''
        and coalesce(trim(nome_deficiencia), '') = ''
            then 'SEM DEFICIÊNCIA'

        when coalesce(trim(tipo), '') = ''
        and coalesce(trim(nome_deficiencia), '') <> ''
            then 'NÃO CLASSIFICADO'

        else upper(tipo)
    end as tipo_deficiencia,
    case
        when coalesce(trim(tipo), '') = ''
        and coalesce(trim(nome_deficiencia), '') = ''
            then 'SEM DEFICIÊNCIA'

        when coalesce(trim(tipo), '') <> ''
        and coalesce(trim(nome_deficiencia), '') = ''
            then 'NÃO CLASSIFICADO'

        else upper(nome_deficiencia)
    end as nome_deficiencia
  from {{ source('planilhas_iplanrio__censo', 'deficiencia') }}
  qualify row_number() over (
    partition by matricula
  ) = 1
)

select d.id_matricula_vinculo as id_matricula_vinculo_funcionario,
  a.id_funcionario,
  d.id_vinculo,
  d.data_exercicio as data_inicio_vinculo,
  d.data_vacancia as data_fim_vinculo,
  d.regime_juridico,
  d.tipo_vinculo,
  nome_funcionario, 
  a.sexo as id_sexo, 
  b.nome_sexo,
  c.id_escolaridade, 
  upper(c.escolaridade) as nome_escolaridade,
  c.nivel as nivel_escolaridade,
  a.data_nascimento,
  ifnull(e.identidade_genero, 'NÃO INFORMADA') as identidade_genero,
  upper(ifnull(f.nome_raca_cor_etnia, 'NÃO INFORMADA')) as raca_cor_etnia,
  ifnull(g.possui_deficiencia, 'NÃO') as possui_deficiencia,
  ifnull(g.tipo_deficiencia, 'SEM DEFICIÊNCIA') as tipo_deficiencia,
  ifnull(g.nome_deficiencia, 'SEM DEFICIÊNCIA') as nome_deficiencia
from {{ ref('raw_ergon_iplanrio__funcionario') }} a
inner join sexo b on b.sexo = ifnull(a.sexo, 'NÃO CATALOGADO')
inner join escolaridade c on c.escolaridade = IFNULL(a.escolaridade, 'NÃO INFORMADA')
inner join vinculos d on d.id_funcionario = a.id_funcionario
left join identidade_genero_censo e on e.id_matricula_vinculo = d.id_matricula_vinculo
left join raca_cor_etnia_censo f on f.id_matricula_vinculo = d.id_matricula_vinculo
left join deficiencia_censo g on g.id_matricula_vinculo = d.id_matricula_vinculo
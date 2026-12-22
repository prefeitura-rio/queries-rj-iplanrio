{{
    config(
        schema="projeto_bi_dtgg",
        alias='view_funcionario',
        materialized="view",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "funcionarios"],
        description="View que contém informações dos funcionários da IplanRio, sobre os vínculos, provimentos e designações para funções ou empregos de confiança, compilando com os dados de planilhas do censo para extração de dados pessoais complementares (cor/raça, identidade de gênero e condição de PCD)."
    )
}}

with 

provimentos_vinculos as (
  select c.id_funcionario, 
    array_agg(
      struct(
        c.id_vinculo,
        c.id_matricula_vinculo,
        c.tipo_vinculo,
        case upper(regime_juridico)
            when 'EST. AOS QUADROS' then 'DIRETOR NÃO EMPREGADO'
            else upper(regime_juridico)
        end as regime_juridico,
        f.nome as nome_cargo,
        f.subcategoria as subcategoria_cargo,
        f.categoria as categoria_cargo,
        data_exercicio as data_inicio_vinculo,
        data_vacancia as data_fim_vinculo,
        d.data_inicio as inicio_provimento,
        d.data_fim as fim_provimento,
        d.id_setor,
        e.caminho_sigla as sigla_setor,
        upper(e.nome_completo) as nome_setor
      ) order by d.data_inicio
    ) as provimentos
  from {{ ref("raw_ergon_iplanrio__vinculo") }} as c 
  inner join {{ ref("raw_ergon_iplanrio__provimento") }} as d
    on d.id_funcionario = c.id_funcionario
    and d.id_vinculo = c.id_vinculo
  inner join {{ ref("mart_projeto_bi_dtgg__view_estrutura_setores") }} as e
    on e.id_setor = d.id_setor
    and d.data_inicio between e.data_inicio and ifnull(e.data_fim, '9999-12-31') --current_date("America/Sao_Paulo"))
  inner join {{ ref("raw_ergon_iplanrio__cargo") }} as f
    on f.id_cargo = d.id_cargo
  group by c.id_funcionario
),

designacoes_vinculos as (
  select d.id_funcionario,
    array_agg(
      struct(
        v.id_matricula_vinculo,
        d.id_funcao,
        f.nome_funcao,
        d.data_inicio as inicio_designacao,
        d.data_fim as fim_designacao,
        d.id_setor as id_setor_funcao,
        s.caminho_sigla as sigla_setor_funcao,
        upper(s.nome_completo) as nome_setor_funcao
      ) order by d.data_inicio
    ) as designacoes
  from {{ ref("raw_ergon_iplanrio__designacao") }}  as d
  inner join {{ ref("raw_ergon_iplanrio__funcao") }} as f
    on f.id_funcao = d.id_funcao
  inner join {{ ref('raw_ergon_iplanrio__vinculo') }} as v
    on v.id_funcionario = d.id_funcionario
    and v.id_vinculo = d.id_vinculo
  inner join {{ ref("mart_projeto_bi_dtgg__view_estrutura_setores") }} as s
    on s.id_setor = d.id_setor
    and d.data_inicio between s.data_inicio and ifnull(s.data_fim, '9999-12-31') --current_date("America/Sao_Paulo"))
  group by d.id_funcionario
),

identidade_genero_censo as (
  select distinct v.id_funcionario, identidade_genero
  from {{ source('planilhas_iplanrio__censo', 'genero') }} g
  inner join {{ ref('raw_ergon_iplanrio__vinculo') }} as v
    on v.id_matricula_vinculo = g.matricula
  qualify row_number() over (
    partition by v.id_funcionario
  ) = 1
),

raca_cor_etnia_censo as (
  select distinct v.id_funcionario, upper(nome_raca_cor_etnia) as nome_raca_cor_etnia
  from {{ source('planilhas_iplanrio__censo', 'cor_raca_etnia') }} e
  inner join {{ ref('raw_ergon_iplanrio__vinculo') }} as v
    on v.id_matricula_vinculo = e.matricula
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
  select distinct v.id_funcionario,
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
  from {{ source('planilhas_iplanrio__censo', 'deficiencia') }} d
  inner join {{ ref('raw_ergon_iplanrio__vinculo') }} as v
    on v.id_matricula_vinculo = d.matricula
  qualify row_number() over (
    partition by matricula
  ) = 1
),

idades as (
  select idade
  from unnest(
    generate_array(18, 999, 1)
  ) as idade
),

faixas_etarias as (
  select idade,
    id_faixa,
    nome_faixa, 
    idade_inicial, 
    idade_final, 
    cast(idade as string) as id_idade
  from idades
  inner join unnest([
    struct(1 AS id_faixa, 'Geração Z (1997–2012): 18-29 anos' AS nome_faixa, 18 AS idade_inicial, 29 AS idade_final),
    struct(2, 'Geração Y ou Millennials (1981–1996): 30-45 anos', 30, 45),
    struct(3, 'Geração X (1965–1980): 46-61 anos', 46, 61),
    struct(4, 'Baby Boomers (1946–1964): 62-80 anos', 62, 80),
    struct(5, 'Geração Silenciosa (1925–1945): de 81 anos pra cima', 81, 999)
  ]) faixas on idades.idade between faixas.idade_inicial and idade_final
)

select f.id_funcionario,
  f.nome_funcionario,
  f.data_nascimento,
  case
    when f.data_nascimento is null then null
    else
      date_diff(
                current_date("America/Sao_Paulo"),
                f.data_nascimento,
                year
      ) 
      - 
      If(
          format_date('%m%d', current_date("America/Sao_Paulo")) 
          <
          format_date('%m%d', f.data_nascimento),
          1,
          0
      )
  end as idade,
  fe.nome_faixa as faixa_etaria,
  upper(ifnull(escolaridade, 'NÃO INFORMADA')) as escolaridade,
  case lower(escolaridade)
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
  end as nivel_escolaridade,
  case upper(sexo)
    when 'F' then 'FEMININO'
    when 'M' then 'MASCULINO' 
    ELSE 'NÃO CATALOGADO'
  end as nome_sexo,
  gc.identidade_genero,
  rc.nome_raca_cor_etnia,
  struct(
    ifnull(dc.possui_deficiencia, 'NÃO') as possui_deficiencia,
    ifnull(dc.tipo_deficiencia, 'SEM DEFICIÊNCIA') as tipo_deficiencia,
    ifnull(dc.nome_deficiencia, 'SEM DEFICIÊNCIA') as nome_deficiencia
  ) as condicao_pcd,
  p.provimentos,
  d.designacoes,
  f.updated_at
from {{ ref('raw_ergon_iplanrio__funcionario') }} as f
left join provimentos_vinculos as p
  on p.id_funcionario = f.id_funcionario
left join designacoes_vinculos as d
  on d.id_funcionario = f.id_funcionario
left join identidade_genero_censo as gc
  on gc.id_funcionario = f.id_funcionario
left join raca_cor_etnia_censo rc
  on rc.id_funcionario = f.id_funcionario
left join deficiencia_censo as dc
  on dc.id_funcionario = f.id_funcionario
left join faixas_etarias as fe
  on  date_diff(
                current_date("America/Sao_Paulo"),
                f.data_nascimento,
                year
      ) 
      - 
      If(
          format_date('%m%d', current_date("America/Sao_Paulo")) 
          <
          format_date('%m%d', f.data_nascimento),
          1,
          0
      ) = fe.idade
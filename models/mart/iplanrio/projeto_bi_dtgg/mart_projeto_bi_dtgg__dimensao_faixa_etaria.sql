{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_faixa_etaria',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "faixa_etaria"],
        description="Tabela dimensão que contém as faixas etárias para análises das métricas estudadas no BI, de acordo com a idade do funcionário na data de ocorrência de cada evento estudado."
    )
}}

with 

idades as (
  select idade
  from unnest(
    generate_array(18, 999, 1)
  ) as idade
)

select id_faixa, 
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
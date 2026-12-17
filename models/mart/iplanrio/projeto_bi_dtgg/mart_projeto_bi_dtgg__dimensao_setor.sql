{{
    config(
        schema="projeto_bi_dtgg",
        alias='dimensao_setor',
        materialized="table",
        tags=["mart", "projeto_bi_dtgg", "recursos_humanos", "dtgg", "setores"],
        description="Tabela que contém a dimensão de setores, com relacionamento hierárquico, de modo que é possível estabelecer relação de subordinação e o caminho até chegar num setor específico."
    )
}}

select distinct ordem_exibicao, 
  id_setor_hash,
  id_setor_hash_pai,
  caminho_id_setor,
  caminho_sigla,
  id_setor, 
  id_setor_pai, 
  sigla_cadastro,
  sigla_individual,
  nome_completo,
  id_nivel,
  SPLIT(caminho_sigla, '/')[safe_offset(0)] as sigla_nivel_1, 
  SPLIT(caminho_sigla, '/')[safe_offset(1)] as sigla_nivel_2, 
  SPLIT(caminho_sigla, '/')[safe_offset(2)] as sigla_nivel_3, 
  SPLIT(caminho_sigla, '/')[safe_offset(3)] as sigla_nivel_4, 
  SPLIT(caminho_sigla, '/')[safe_offset(4)] as sigla_nivel_5
from {{ ref("mart_projeto_bi_dtgg__view_estrutura_setores") }}
order by ordem_exibicao
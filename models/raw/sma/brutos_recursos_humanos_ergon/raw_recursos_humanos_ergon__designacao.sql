{{
    config(
        alias='designacao',
        materialized="table",
        tags=["raw", "ergon", "designacao"],
        description="Tabela que contém os registros das designações de funcionários para exercer funções de confiança."
    )
}}

SELECT safe_cast(NUMFUNC as string) as id_funcionario,
  safe_cast(NUMVINC as string) as id_vinculo,
  safe_cast(FUNCAO as string) as id_funcao,
  safe_cast(DTINI as date) AS data_inicio,
  safe_cast(DTFIM as date) AS data_fim,
  safe_cast(EMP_CODIGO as string) as id_empresa,
  safe_cast(SETOR as string) as id_setor,
  safe_cast(NUMERO_VAGA as string) as numero_vaga,
  _prefect_extracted_at as updated_at
from {{ source('brutos_recursos_humanos_ergon', 'designacoes_ev') }}

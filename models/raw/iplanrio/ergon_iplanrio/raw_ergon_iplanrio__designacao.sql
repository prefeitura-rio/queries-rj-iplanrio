{{
    config(
        alias='designacao',
        materialized="table",
        tags=["raw", "ergon", "designacao"],
        description="Tabela que contém apenas os registros das designações de funcionários da IplanRio disponíveis no Ergon."
    )
}}

SELECT a.id_funcionario, 
    a.id_vinculo, 
    a.id_funcao, 
    a.data_inicio, 
    a.data_fim, 
    a.id_empresa, 
    a.id_setor, 
    a.numero_vaga, 
    a.updated_at 
FROM {{ ref("raw_recursos_humanos_ergon__designacao") }} a
inner join {{ ref("raw_ergon_Iplanrio__empresa") }} e ON a.id_empresa = e.id_empresa
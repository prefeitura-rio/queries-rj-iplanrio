{{
    config(
        schema="poc_cgm_triagem_nf",
        alias="despesas_classificada_cgm",
        materialized="table",
    )
}}

-- Mart de entrega para a CGM. Não aplica regra de negócio: apenas seleciona e
-- renomeia colunas de `mart_cgm_triagem_nf__despesas_classificada` conforme o schema
-- solicitado pela CGM (sufixos `_osinfo` e `_agente_ia` identificam a fonte do campo).
select
    -- Chave primária e contexto administrativo
    id_documento as id_documento_osinfo,
    contrato_numero as contrato_numero_osinfo,
    contrato_periodo_vigencia,
    secretaria_nome as secretaria_nome_osinfo,
    id_organizacao,
    organizacao_nome as organizacao_nome_osinfo,
    id_unidade,
    unidade_nome,

    -- Dados da declaração (OSINFO)
    declaracao_envio_data,
    declaracao_arquivo_nome,
    declaracao_referencia_ano as declaracao_referencia_ano_osinfo,
    declaracao_referencia_mes as declaracao_referencia_mes_osinfo,
    declaracao_numero_documento,
    declaracao_cnpj_cpf,
    declaracao_documento_valor as declaracao_documento_valor_osinfo,
    declaracao_pago_valor as declaracao_pago_valor_osinfo,
    declaracao_emissao_data as declaracao_emissao_data_osinfo,
    declaracao_pagamento_data,
    declaracao_tipo_documento as declaracao_tipo_documento_osinfo,

    -- Dados da extração (Agente de IA)
    extracao_resultado as extracao_resultado_agente_ia,
    extracao_pagina,
    extracao_documento_tipo,
    extracao_numero_documento,
    extracao_cnpj_cpf,
    extracao_documento_valor as extracao_documento_valor_agente_ia,
    extracao_emissao_data as extracao_emissao_data_agente_ia,
    extracao_paginas_com_match,
    extracao_paginas_sem_match,

    -- Dados do fornecedor (bCadastro)
    fornecedor_razao_social,
    fornecedor_uf,
    fornecedor_cnae_descricao,
    fornecedor_situacao_cadastral_atual,

    -- Apontamentos
    apontamento_resultado,
    apontamento_duplicidade_indicador,
    apontamento_duplicidade_ids,
    declaracoes_contendo_nf_ids,
    apontamento_cancelamento_indicador,
    apontamento_cnpj_inativo_indicador,
    apontamento_valor_pago_excedente_indicador,
    apontamento_emissao_divergente_indicador,
    apontamento_valor_divergente_indicador,

    -- Metadados de processamento
    versao_pipeline,
    data_processamento,
    timestamp_processamento,
    timestamp_geracao
from {{ ref("mart_cgm_triagem_nf__despesas_classificada") }}

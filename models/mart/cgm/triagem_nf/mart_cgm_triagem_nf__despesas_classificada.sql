{{
  config(alias="despesas_classificada")
}}

-- Diferença mínima (R$) entre o valor pago total e o valor extraído pela IA para que o
-- excedente seja considerado Grave. Excedentes abaixo disso são classificados como Leve.
{% set limite_excedente_grave = 10000.0 %}

WITH
  ep AS (
    SELECT
      nome_arquivo,
      versao_pipeline,
      data_geracao AS data_processamento,
      timestamp_geracao AS timestamp_processamento
    FROM {{ ref("core_cgm_triagem_nf__extracao_pagina") }}
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY nome_arquivo
      ORDER BY timestamp_geracao DESC
    ) = 1
  ),

  od AS (
    SELECT d.*
    FROM {{ ref("core_cgm_triagem_nf__osinfo_despesas") }} d
    WHERE d.nome_arquivo IN (SELECT nome_arquivo FROM ep)
  ),

  epd AS (
    SELECT e.*
    FROM {{ ref("core_cgm_triagem_nf__extracao_ia_match") }} e
    WHERE e.id_documento IN (SELECT id_documento FROM od)
  ),

  bc as (
    SELECT * FROM {{ ref("core_cgm_triagem_nf__bcadastro_cnpj") }}
  ),

  canc as (
    select * from {{ ref("core_cgm_triagem_nf__nf_cancelamento") }}
  ),

  -- =========================================================================
  -- APONTAMENTOS - REGRAS DE NEGÓCIO
  -- =========================================================================
  apontamentos_base AS (
    SELECT
      od.id_documento,

      (
        epd.valor_pago_total_documento > (epd.valor_documento_extracao_ia + 1)
        AND epd.ids_grupo_nf LIKE '%,%') AS apontamento_duplicidade_indicador,

      -- Todas as declarações associadas à mesma NF (rateios, parcelamentos e duplicidades)
      CASE
        WHEN
          epd.ids_grupo_nf LIKE '%,%'
          THEN epd.ids_grupo_nf
        ELSE NULL
        END AS declaracoes_contendo_nf_ids,

      canc.cancelada AS apontamento_cancelamento_indicador,

      -- Mantido NULL: bcadastro_cnpj traz situacao_cadastral ATUAL (hoje),
      -- não o status na data de emissão da NF
      CAST(NULL AS BOOL) AS apontamento_cnpj_inativo_indicador,

      -- Auxiliares do excedente de valor pago (não expostos na saída)
      (epd.valor_pago_total_documento > (epd.valor_documento_extracao_ia + 1))
        AS valor_pago_excedente_qualquer_indicador,
      (epd.valor_pago_total_documento - epd.valor_documento_extracao_ia)
        AS valor_pago_excedente_diferenca,

      -- Informativo: não entra na classificação final (desconsiderado a pedido da CGM)
      CASE
        WHEN epd.data_emissao_extracao_ia IS NULL THEN NULL
        WHEN bc.inicio_atividade_data IS NULL THEN NULL
        WHEN
          DATE(bc.inicio_atividade_data) > IF(
            EXTRACT(YEAR FROM epd.data_emissao_extracao_ia) < 100,
            DATE_ADD(DATE(epd.data_emissao_extracao_ia), INTERVAL 2000 YEAR),
            DATE(epd.data_emissao_extracao_ia)
          )
          THEN TRUE
        ELSE FALSE
        END AS apontamento_emissao_anterior_abertura_indicador,

      (od.data_emissao <> epd.data_emissao_extracao_ia)
        AS apontamento_emissao_divergente_indicador,

      (ABS(od.valor_documento - epd.valor_documento_extracao_ia) > 1.0)
        AS apontamento_valor_divergente_indicador
    FROM od
    LEFT JOIN epd ON epd.id_documento = od.id_documento
    LEFT JOIN canc
      ON
        canc.nome_arquivo = od.nome_arquivo
        AND canc.cnpj_modelo = epd.cnpj_cpf_extracao_ia
        AND canc.numero_nf_modelo = SAFE_CAST(epd.numero_documento_extracao_ia_norm AS INT64)
    LEFT JOIN bc
      ON epd.cnpj_cpf_extracao_ia = bc.cnpj
  ),

  apontamentos_indicadores AS (
    SELECT
      *,

      -- Duplicidade: lista de IDs restrita aos casos com indicador confirmado
      IF(
        apontamento_duplicidade_indicador IS TRUE,
        declaracoes_contendo_nf_ids,
        NULL
      ) AS apontamento_duplicidade_ids,

      -- Excedente Grave: somente quando a diferença supera o limite
      CASE
        WHEN valor_pago_excedente_qualquer_indicador IS NULL THEN NULL
        WHEN
          valor_pago_excedente_qualquer_indicador
          AND valor_pago_excedente_diferenca > {{ limite_excedente_grave }}
          THEN TRUE
        ELSE FALSE
        END AS apontamento_valor_pago_excedente_indicador
    FROM apontamentos_base
  ),

  apontamentos AS (
    SELECT
      *,
      CASE
        WHEN
          apontamento_duplicidade_indicador IS TRUE
          OR apontamento_cancelamento_indicador IS TRUE
          OR apontamento_cnpj_inativo_indicador IS TRUE
          OR apontamento_valor_pago_excedente_indicador IS TRUE
          THEN 'Grave'
        WHEN
          apontamento_emissao_divergente_indicador IS TRUE
          OR apontamento_valor_divergente_indicador IS TRUE
          -- Excedente de valor pago abaixo do limite Grave
          OR valor_pago_excedente_qualquer_indicador IS TRUE
          THEN 'Leve'
        ELSE 'Descartado'
        END AS apontamento_classificacao_indicadores
    FROM apontamentos_indicadores
  )

-- =========================================================================
-- CLASSIFICAÇÃO FINAL
-- =========================================================================
SELECT
  od.id_documento,
  od.numero_contrato AS contrato_numero,
  od.periodo_vigencia_contrato AS contrato_periodo_vigencia,
  od.secretaria_nome,
  od.cod_organizacao AS id_organizacao,
  od.organizacao_nome,
  od.cod_unidade AS id_unidade,
  od.unidade_nome,
  od.data_envio AS declaracao_envio_data,
  od.nome_arquivo AS declaracao_arquivo_nome,
  od.referencia_ano AS declaracao_referencia_ano,
  od.referencia_mes AS declaracao_referencia_mes,
  od.numero_documento AS declaracao_numero_documento,
  od.cnpj_cpf_normalizado AS declaracao_cnpj_cpf,
  od.valor_documento AS declaracao_documento_valor,
  od.valor_pago AS declaracao_pago_valor,
  od.data_emissao AS declaracao_emissao_data,
  od.data_pagamento AS declaracao_pagamento_data,
  od.tipo_documento_nome AS declaracao_tipo_documento,
  epd.resultado_extracao_ia AS extracao_resultado,
  epd.pagina_nf_extracao_ia AS extracao_pagina,
  epd.tipo_documento_extracao_ia AS extracao_documento_tipo,
  epd.numero_documento_extracao_ia AS extracao_numero_documento,
  epd.cnpj_cpf_extracao_ia AS extracao_cnpj_cpf,
  epd.valor_documento_extracao_ia AS extracao_documento_valor,
  epd.data_emissao_extracao_ia AS extracao_emissao_data,
  epd.arquivo_paginas_com_match AS extracao_paginas_com_match,
  epd.arquivo_paginas_sem_match AS extracao_paginas_sem_match,
  bc.razao_social AS fornecedor_razao_social,
  bc.uf AS fornecedor_uf,
  bc.cnae_fiscal_descricao AS fornecedor_cnae_descricao,
  bc.situacao_cadastral AS fornecedor_situacao_cadastral_atual,
  CASE
    WHEN epd.resultado_extracao_ia = "NF Sem Match" THEN "Não avaliado"
    WHEN epd.resultado_extracao_ia = "NF Não Encontrada" THEN "Grave"
    WHEN epd.resultado_extracao_ia = "NF Encontrada"
      THEN ap.apontamento_classificacao_indicadores
    ELSE NULL
    END AS apontamento_resultado,
  ap.apontamento_duplicidade_indicador,
  ap.apontamento_duplicidade_ids,
  ap.declaracoes_contendo_nf_ids,
  ap.apontamento_cancelamento_indicador,
  ap.apontamento_cnpj_inativo_indicador,
  ap.apontamento_valor_pago_excedente_indicador,
  ap.apontamento_emissao_anterior_abertura_indicador,
  ap.apontamento_emissao_divergente_indicador,
  ap.apontamento_valor_divergente_indicador,
  ep.versao_pipeline,
  ep.data_processamento AS data_processamento,
  ep.timestamp_processamento,
  current_timestamp() AS timestamp_geracao
FROM od
LEFT JOIN ep
  ON od.nome_arquivo = ep.nome_arquivo
LEFT JOIN epd USING (id_documento)
LEFT JOIN apontamentos ap USING (id_documento)
LEFT JOIN bc
  ON epd.cnpj_cpf_extracao_ia = bc.cnpj
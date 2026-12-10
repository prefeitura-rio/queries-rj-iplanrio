# Changelog

Todas as mudanças notáveis nos modelos `sme/frequencia` são documentadas neste arquivo.

> O formato utilizado para documentação segue as boas práticas de [Keep a Changelog](https://keepachangelog.com/pt-BR/1.0.0/).

### 🧪 Melhoria

#### Commit: `9050985` + `2e21a43` - 03/12/2026
**refactor(sme/gestao_escolar): move avaliacao to raw source**

Move a avaliação do SGA para a camada raw de `gestao_escolar`, removendo o modelo duplicado em `educacao_basica`, e ajusta os testes e o particionamento dos modelos de frequência.

**Arquivos modificados:**
- `models/mart/sme/frequencia/mart_frequencia__frq_frequencia.sql`
- `models/raw/sme/educacao_basica/_educacao_basica__source.yml`
- `models/raw/sme/educacao_basica/gestao_escolar_vw_bi_avaliacao.sql` (removido)
- `models/raw/sme/educacao_basica/gestao_escolar_vw_bi_avaliacao.yml` (removido)
- `models/raw/sme/gestao_escolar/_raw_gestao_escolar__sources.yml`
- `models/raw/sme/gestao_escolar/gestao_escolar__avaliacao.sql`
- `models/raw/sme/gestao_escolar/gestao_escolar__avaliacao.yml`
- `models/raw/sme/gestao_escolar/gestao_escolar__turma.sql`
- `models/raw/sme/gestao_escolar/gestao_escolar__vw_bi_aluno.sql`
- `tests/singular/int__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql`
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`
- `tests/singular/raw_sme_gestao_escolar__avaliacao__chaves_descartadas.sql` (novo)

**Mudanças aplicadas:**
1. **Avaliação movida para a camada raw** (`gestao_escolar__avaliacao`)
   - Antes: o modelo `gestao_escolar_vw_bi_avaliacao` (em `educacao_basica`) lia o source `gestao_escolar_staging`
   - Agora: `gestao_escolar__avaliacao` lê `brutos_gestao_escolar_staging.VW_BI_Avaliacao`, declarada em `_raw_gestao_escolar__sources.yml` com `loaded_at_field` em `_prefect_extracted_at`
   - O source duplicado `gestao_escolar_staging` e o modelo antigo (`.sql` e `.yml`) foram removidos
2. **`gestao_escolar__avaliacao.sql`**
   - Antes: lia `educacao_basica_staging.avaliacao`, com `id_aluno` e `id_aluno_ano` hasheados no `select` final e partição anual por `data_particao`
   - Agora: o CTE `source` lê `brutos_gestao_escolar_staging.VW_BI_Avaliacao` e concentra os casts, o hash e os `NULLIF(..., 'Sem Informação')`; o CTE `renamed` gera as chaves `id` e `id_aluno_ano_coc`; o CTE `contagem` calcula `count(*) over (partition by to_hex(id_aluno), ano, coc, id_matricula_turma)` em `qtd_chave`, e o `select` final mantém só `qtd_chave = 1` e `frequencia` não nula. Chaves duplicadas na origem são descartadas por inteiro, em vez de manter a linha de maior `_prefect_extracted_at`. O `except` remove só `qtd_chave`, então `_prefect_extracted_at` permanece no resultado
   - `alu_id` e `coc` (id numérico) viram `id_aluno` e `id_coc`; `tpc_nome` vira `coc`
   - Corrigidos o `id_aluno` duplicado (cru e hasheado), o `select` ausente no CTE `renamed` e o `EXCEPT (id_aluno)`, que removeria o `id_aluno` hasheado
   - Chaves surrogate `id` e `id_aluno_ano_coc` calculadas com `to_hex(id_aluno)`, pois o `generate_surrogate_key` falha com `Invalid cast of bytes to UTF8 string` ao receber BYTES
   - Novas colunas: `lingua_estrangeira`, `artes` e `freq_acumulada`
   - A partição anual por `data_particao` dá lugar a partição por range em `ano` (2023 a 2030, intervalo 1)
   - Removido `unique_key="id"` do `config`, que não tem efeito em materialização `table`
   - O `.yml` passa a descrever as colunas reais do modelo, com descrições e os testes `unique` (`id`) e `between 0 e 100` (`frequencia` e `freq_acumulada`). Os nomes dos testes seguem o padrão `gestao_escolar__avaliacao__<coluna>__<teste>` (`id__unique`, `frequencia__between_0_100` e `freq_acumulada__between_0_100`), no lugar do prefixo `gestao_escolar_staging_vw_bi_avaliacao__`
3. **Testes singulares** (`freq_coc_fechados_igual` e `todos_alunos_presentes`)
   - `ref` passa de `gestao_escolar_vw_bi_avaliacao` para `gestao_escolar__avaliacao`, e o comentário do topo acompanha o novo nome
   - O SGA passa a expor `id_aluno` (hash) e `id_coc`; os testes usam essas colunas no lugar de `alu_id` e `coc`
   - O `id_aluno` do lake continua o `alu_id` cru. O CTE `lake` calcula `id_aluno_hash` com a mesma expressão do modelo (`SHA256` com `HASH_SEED`, `trim`, remoção de `.0` e `substr` 2 a 17)
   - O join antes comparava `cast(sga.alu_id as string) = cast(lake.id_aluno as string)`; agora é `sga.id_aluno = lake.id_aluno_hash`, e o COC compara `sga.id_coc` com `lake.id_tipo_calendario`
   - `freq_coc_fechados_igual`: `final` agrupa por `id_aluno, ano, id_coc` e mantém `having min(abs(freq_sga - freq_lake)) >= 0.1`
   - `todos_alunos_presentes`: `final` lista `distinct id_aluno, ano, id_coc` com `freq_lake is null`
   - O filtro (ano 2026, COC 1, 2 e 3) e os limites (`warn_if > 0`, `error_if > 5000`) não mudam. A saída dos testes passa a mostrar o `id_aluno` hasheado
4. **Particionamento**
   - `mart_frequencia__frq_frequencia`: particionado por `data_aula`, que passa de `DATETIME` para `DATE`
   - `gestao_escolar__turma`: particionado por range em `ano` (1997 a 2030)
5. **`gestao_escolar__vw_bi_aluno`**
   - Nova coluna `Data_mov`
6. **Teste singular `raw_sme_gestao_escolar__avaliacao__chaves_descartadas`**
   - Lista as chaves (`to_hex(id_aluno)`, `ano`, `coc`, `id_matricula_turma`) descartadas por `gestao_escolar__avaliacao`
   - Lê `brutos_gestao_escolar_staging.VW_BI_Avaliacao` com o mesmo filtro `ano >= 2023` e o mesmo cálculo da chave do modelo, e agrupa com `having count(*) > 1`
   - Limites: `warn_if > 0` e `error_if > 5`

**Impacto:**
- Consumidores de `gestao_escolar_vw_bi_avaliacao` precisam passar a usar `gestao_escolar__avaliacao`
- Chaves duplicadas na origem deixam de aparecer em `gestao_escolar__avaliacao`; antes, ficava a linha mais recente
- A tabela `gestao_escolar__avaliacao` passa a ser particionada por range em `ano`, e `_prefect_extracted_at` passa a fazer parte das colunas
- Os valores de `id` e `id_aluno_ano_coc` mudam, pois a chave passa a usar `to_hex(id_aluno)` (hash) no lugar do `alu_id` cru e o nome do COC (`tpc_nome`) no lugar do id numérico. O hash do `id_aluno` em si não muda
- O tipo de `data_aula` em `frq_frequencia` muda de `DATETIME` para `DATE`
- Nenhuma mudança na regra de cálculo da frequência acumulada


---

### 🗑️ Remoção

#### Commit: `bdcf0c4` - 17/11/2026
**chore(sme/frequencia): remove o modelo mart_frequencia__vw_alunos_frequencia_acumulada**

Remove o modelo `mart_frequencia__vw_alunos_frequencia_acumulada` (alias `frequencia_acumulada`), que não será mais atualizado. Foi alinhado com a SME que a tabela não é mais necessária: todas as referências do negócio foram migradas para a tabela `frequencia_acumulada_dias_letivos`.

**Arquivos modificados:**
- `models/mart/sme/frequencia/mart_frequencia__vw_alunos_frequencia_acumulada.sql` (removido)
- `models/mart/sme/frequencia/_mart_frequencia__schema.yml`

**Mudanças aplicadas:**
1. **Modelo removido**
   - Exclui o `.sql` e a entrada correspondente (descrição, colunas e teste `not_null`) do `_mart_frequencia__schema.yml`
2. **Tabela no BigQuery**
   - Já excluída manualmente

**Impacto:**
- Nenhum outro modelo ou teste fazia `ref` ao modelo removido
- Os modelos `*_dias_letivos` (`int_`, `mart_` e `_pivoted`) não são afetados

---

### 🔧 Correção

#### Commit: `c0878a7` - 10/11/2026
**fix(sme/frequencia): regras da SME para o EJA e COC 3 da EJA aberto**

Aplica ao EJA as regras validadas pela SME em 10/11 e passa a calcular o COC 3 da EJA, que ainda está aberto.

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`

**Mudanças aplicadas:**
1. **Par EJA** (CTE `aat_cocs_fechados`)
   - Um par aluno/COC é EJA quando todas as suas `aat` são de turma do calendário "Educação Jovens e Adultos" de cada ano
   - Cada par segue uma única regra: a do EJA ou a do regular
2. **Pares não-EJA** (CTE `frequencia_cocs_fechados_regular`)
   - Mesma regra de antes (matrícula ativa no fim do COC), sem mudança
3. **Pares EJA nos COCs fechados** (CTE `frequencia_cocs_fechados_eja`)
   - Ignora avaliação cancelada (`aat_situacao = 3`)
   - Vale a `aat` da matrícula de maior `mtu_id`
   - A frequência é a gravada no SGA (`aat_frequencia`); se for nula ou 0,00 (aula zero), vale a acumulada (`aat_frequenciaacumuladacalculada`)
   - Aulas e faltas continuam as da `aat`; pares EJA com aulas nulas e frequência gravada deixam de ser descartados
4. **COC 3 da EJA aberto** (CTEs `matriculas_eja`, `alunos_aulas` e `frequencia_coc_aberto`)
   - Antes: só o COC 4 era calculado pelas aulas
   - Agora: o COC 3 de 2026 também é calculado pelas aulas, só nas matrículas de turma da EJA (aluno + `mtu_id`), com comentário `-- ALTERAR EM TODA VIRADA DE COC`

**Impacto (dev × prod de 10/11):**
- Nenhuma linha não-EJA muda
- Falhas de EJA: de 559 para 0 em `freq_coc_fechados_igual` e de 2 para 0 em `todos_alunos_presentes`
- COC 3 aberto da EJA: 14.060 alunos

---

#### Commit: `2576dc0` - 10/11/2026
**fix(sme/frequencia): remove o filtro temporário de EJA/PROEJA**

Remove o filtro de EJA/PROEJA incluído em `5d5de0c` (22/10/2026), que descartava mais do que o EJA.

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`

**Mudanças aplicadas:**
1. **Filtro removido do modelo e do teste**
   - Antes: `left join` com `vw_bi_aluno` e `where grupamento not like 'EJA%' and grupamento not like 'PROEJA%'`
   - Agora: sem filtro; o modelo termina em `select * from correcao`

**Impacto (dev × prod de 10/11):**
- As linhas que já existiam em prod não mudam; entram 672.159 linhas (2024 a 2026)
- Das linhas que o filtro descartava, só 111.516 eram de turma EJA ou mista:
  - 584.978 eram de alunos fora da `vw_bi_aluno`, que só tem os alunos de 2026. O `left join` deixava o grupamento nulo, e `NULL not like ...` descartava a linha
  - 22.007 eram COCs em turma regular de alunos que hoje estão no EJA
- Prod deixava de fora 24,3% dos pares de 2024 e 11,3% dos de 2025

---

### 🔧 Correção

#### Commit: `18a0303` - 03/11/2026
**fix(sme): virada do COC 4 + atualização dos testes (#356)**

Passa o COC aberto para o COC 4, já que o COC 3 de 2026 está fechado, e atualiza os testes para a virada.

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`
- `models/raw/sme/gestao_escolar/gestao_escolar__cls_confirmacao_efetivacao.yml`
- `tests/singular/int__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql`
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`
- `tests/singular/mart_frequencia__freq_acumulada_dias_letivos__delta_alto_qtd_aulas.sql`

**Mudanças aplicadas:**
1. **COC aberto fixo no COC 4** (CTE `frequencia_coc_aberto`)
   - Antes: `where ano_calendario = 2026 and tpc_id = 3`
   - Agora: `where ano_calendario = 2026 and tpc_id = 4`, com comentário `-- ALTERAR EM TODA VIRADA DE COC`
   - A produção segue sem usar `cls_confirmacao_efetivacao` por ora (decisão de reunião com a SME)
2. **Testes de COC fechado**
   - `freq_coc_fechados_igual` e `todos_alunos_presentes`: o filtro de COC passa de `in ('1', '2')` para `in ('1', '2', '3')`, incluindo o COC 3 recém-fechado
3. **Teste de COC aberto**
   - `delta_alto_qtd_aulas`: passa a comparar o COC 4 com o COC 3 (`numero_aulas_4` / `numero_aulas_3`). Antes comparava COC 3 com COC 2
4. **Documentação da `cls_confirmacao_efetivacao`**
   - Descrição da tabela e testes `not_null` (`cal_id`, `cap_id`, `esc_id`, `cne_situacao`) e `accepted_values` em `cne_situacao`, todos com `severity: warn`

**Impacto:**
- O cálculo pelas aulas (COC aberto) passa a valer para o COC 4
- Os testes passam a validar o COC 3 como fechado

---

#### Commit: `1e862c8` - 03/11/2026
**fix: queys sme**

Corrige a tipagem de dados usados nos joins e filtros dos testes da frequência acumulada e de modelos vizinhos de `sme/frequencia` devido à mudança de esquema no BigQuery, decorrente da migração das tabelas do GCS para o formato Delta Lake.

**Arquivos modificados:**
- `tests/singular/int__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql`
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`
- `models/mart/sme/frequencia/mart_frequencia__carga_aluno_frequencia.sql`
- `models/mart/sme/frequencia/mart_frequencia__vw_alunos_aulas.sql`
- `models/raw/sme/gestao_escolar/` (`aluno_avaliacao_turma`, `turma`, `turma_aula_aluno` e `turma_disciplina_rel`)

**Impacto:**
- Nenhuma mudança de regra de negócio no cálculo da frequência acumulada

---

### 🔧 Correção

#### Commit: `e5f98d8` - 27/10/2026
**fix: uma única aat por aluno/COC nos COCs fechados (regra da matrícula ativa)**

Corrige as divergências SGA × lake apontadas pela CIT/SME, causadas por alunos com matrículas duplicadas.

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`
- `tests/singular/int__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql`
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`

**Mudanças aplicadas:**
1. **Uma `aat` por aluno/COC** (CTE `frequencia_cocs_fechados`)
   - Antes: aluno com mais de uma matrícula no calendário gerava mais de uma linha por COC
   - Agora: fica uma única `aat`, escolhida nesta ordem:
     1. a que tem aulas preenchidas;
     2. a de matrícula com situação 1 ou 5 (situação 3 só vale se for a única);
     3. a de matrícula ativa no fim do COC (`cap_datafim`);
     4. se nenhuma estiver ativa, a da última matrícula que saiu antes do fim
2. **Filtro `ava_tipo = 1`:** considera só avaliações de frequência
3. **Testes**
   - `freq_coc_fechados_igual`: o SGA tem uma linha por matrícula, então só há divergência se nenhuma linha bater com o lake. Passa a contar pares, e não linhas
   - `todos_alunos_presentes`: passa a contar pares distintos
4. **Dependência:** `gestao_escolar_vw_bi_avaliacao` entra no upstream do mart (`depends_on`), porque os testes dependem dela

**Impacto (dev × prod):**
- `id__unique`: de 1.020 chaves duplicadas para 0
- `freq_coc_fechados_igual`: de 994 para 780 registros
- `delta_alto_qtd_aulas`: de 2.537 para 2.465 alunos em alerta
- `todos_alunos_presentes`: sem mudança (2.226)

**Pendências:**
- Carga faltante de `aluno_avaliacao_turma` em 31/08 e 30/09 (ingestão)
- COC fechado/aberto por `CLS_ConfirmacaoEfetivacao.cne_situacao` (tabela ainda não ingerida) e remoção do COC 3/2026 fixo no COC aberto
- EJA/PROEJA seguem excluídos temporariamente

### 🔧 Correção

#### Commit: `5d5de0c` - 22/10/2026
**fix: corrige duplicação coc fechado + remove eja (temporário)**

Correção da lógica de acumulação de frequência para evitar duplicatas entre COCs fechados e abertos, além de tratamento temporário de alunos EJA.

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`

**Mudanças aplicadas:**
1. **Renomeação de CTE**
   - `freq_coc_atual` → `frequencia_coc_aberto`
   - Melhora na clareza e padronização de nomenclatura

2. **Refatoração da CTE `frequencia_acumulada_dias_letivos`**
   - Antes: UNION ALL direto entre `frequencia_cocs_fechados` e `frequencia_coc_aberto`
   - Depois: Adicionado LEFT JOIN para filtrar apenas registros de `frequencia_coc_aberto` que NÃO existem em `frequencia_cocs_fechados`
   - Chaves de junção: `alu_id`, `tpc_id`, `ano_calendario`
   - Cláusula: `WHERE fcf.alu_id is null`
   - Objetivo: Eliminar duplicatas entre períodos fechados e abertos

3. **Inclusão de filtro temporário para EJA**
   - Adicionada junção com `vw_bi_aluno` para filtrar alunos EJA
   - Exclusão de registros onde `Grupamento LIKE 'EJA%'` ou `Grupamento LIKE 'PROEJA%'`
   - Status: **TEMPORÁRIO** - Requer tratamento posterior para estes grupos

**Impacto:**
- Elimina duplicação de dados de frequência entre COCs fechados e abertos
- Garante que cada aluno/tipo de calendário/ano é contado apenas uma vez
- Melhora na integridade dos dados de frequência acumulada
- **ATENÇÃO**: Alunos EJA estão sendo removidos temporariamente até novo tratamento

### 🔧 Correção

#### Commit: `284ccc3` + `d325b91` - 25/09/2026
**fix: corrige cálculo de faltas abonadas considerando abono por dia**

Correção da lógica de abonação de faltas para considerar que o abono é sempre por dia e não por tempo individual

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`

**Mudanças aplicadas:**
1. **Modelo de frequência para COC aberto (freq_coc_atual)**
   - Campo: `numero_faltas`
   - Antes: `sum(falta) - countif(abonaFalta is true and falta > 0)`
   - Depois: `sum(case when abonaFalta is true then 0 else falta end)`

**Impacto:**
- O cálculo de frequência acumulada agora trata corretamente o abono como exclusão de faltas por dia inteiro
- Elimina a contagem de faltas em dias onde há abonação

---

#### Commit: `2e34761` - 24/09/2026
**fix(sme): exclude absences with abonaFalta flag from frequencia acumulada calculation**

Excluir ausências marcadas com flag `abonaFalta` do cálculo de frequência acumulada

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`

**Mudanças aplicadas:**
1. **Modelo de frequência por tempo de aula (tipo_frequencia_apurada = 2)**
   - Campo: `total_falta_tempo`
   - Antes: `sum(falta)`
   - Depois: `sum(case when abonaFalta is true then 0 else falta end)`
   - Descrição: Subtrai a quantidade de faltas justificadas do total de faltas por tempo

2. **Modelo de frequência por dia de aula (tipo_frequencia_apurada = 1)**
   - Campo: `numero_faltas`
   - Antes: `sum(falta)`
   - Depois: `sum(falta) - countif(abonaFalta is true and falta = 1)` (refatorado em commit posterior)
   - Descrição: Subtrai a quantidade de faltas justificadas do total de faltas por dia

**Impacto:**
- Os cálculos de frequência acumulada agora contabilizam corretamente apenas as faltas não justificadas
- Faltas com `abonaFalta = true` não são mais contadas como ausências no cálculo da frequência acumulada
- Melhora na precisão dos relatórios de frequência escolar

### 🧪 Melhoria

#### Commit: `29621e1` - 23/09/2026
**refact: movido o calculo da frequencia para modelo intermediario a fim de garantir o teste antes da materialização final**

Refatoração do cálculo de frequência acumulada para estrutura de modelo intermediário (ephemeral)

**Arquivos modificados:**
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql` (novo)
- `models/mart/sme/frequencia/intermediate/int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.yml` (movido)
- `models/mart/sme/frequencia/mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql` (refatorado)
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql` (renomeado)
- `tests/singular/int_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql` (renomeado)

**Mudanças aplicadas:**
1. **Criação do modelo intermediário para testes pré-build**
   - Movido toda lógica de cálculo para `int_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`
   - Configurado como modelo ephemeral para execução intermediária + testes
   - Testes movidos para a pasta correta com prefixo `int_`

2. **Refatoração da view principal**
   - View `mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos` agora consome apenas o modelo intermediário

**Impacto:**
- **Os testes agora validam o cálculo intermediário antes da materialização final**

### 🔧 Correção

#### Commit: `3b10990` - 23/09/2026
**fix: corrige o calculo da frequencia para coc em aberto e adiciona teste comparativo de coc aberta e fechado**

Correção da lógica de cálculo de frequência para COC aberto com teste comparativo

**Arquivos modificados:**
- `models/mart/sme/frequencia/mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos.sql`
- `models/mart/sme/frequencia/mart_frequencia__vw_alunos_frequencia_acumulada_dias_letivos_pivoted.sql`
- `models/raw/sme/educacao_basica/gestao_escolar_vw_bi_avaliacao.sql` (renomeado)
- `models/raw/sme/educacao_basica/gestao_escolar_vw_bi_avaliacao.yml`
- `tests/singular/mart_frequencia__freq_acumulada_dias_letivos__delta_alto_qtd_aulas.sql`
- `tests/singular/mart_frequencia__freq_acumulada_dias_letivos__freq_coc_fechados_igual.sql`
- `tests/singular/mart_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes.sql`

**Mudanças aplicadas:**
1. **Correção da lógica de frequência por COC aberto**
   - Refatorado CTE `frequencia_coc_atual` com dois modelos distintos:
     - **Tipo 2 (agrupa por dia)**: Calcula frequência agrupando por data de aula
       - Para cada dia, verifica se `total_falta_tempo < total_tempos`
       - Conta como falta apenas se houver ausência em todos os tempos do dia
     - **Tipo 1 (sem agrupar por dia)**: Soma diretamente tempos sem agrupação
   - Consolidação com UNION ALL dos dois tipos de frequência

2. **Aplicação de testes para validação do COC aberto x fechado**
    - **`mart_frequencia__freq_acumulada_dias_letivos__delta_alto_qtd_aulas`**: Valida que não há variação alta demais na quantidade de aulas (ajustado limiar de `abs(taxa_crescimento - 1) > 0.3` para `taxa_crescimento > 1.3`)
    - **`mart_frequencia__freq_acumulada_dias_letivos__freq_coc_fechados_igual`**: Valida se dados dos COCs fechados estão iguais ao o modelo `gestao_escolar_vw_bi_avaliacao`, com tolerência de até 5000 alunos.
    - **`mart_frequencia__freq_acumulada_dias_letivos__todos_alunos_presentes`**: Valida se todos os alunos do modelo `gestao_escolar_vw_bi_avaliacao` estão presentes em `frequencia_acumulada_dias_letivos`, com tolerência de até 5000 alunos.

3. **Limpeza do código**
   - Removido: `ORDER BY id_aluno, ano_calendario desc, id_tipo_calendario desc`
   - Justificativa: Ordenação desnecessária na transformação

**Impacto:**
- **Cálculo frequência para COCs abertos corrigidos em ambos os tipos de apuração**
- Validação com teste comparativo entre COCs abertos e fechados

{% docs czrm_salesforce__mart__mestre_andamento %}
Histórico de andamentos das ordens de serviço: 1 linha por andamento, para montar a timeline da OS.
{% enddocs %}

{% docs czrm_salesforce__mart__mestre_ordem_servico %}
Tabela mestra de ordens de serviço: 1 linha por OS, com o protocolo desnormalizado, o último andamento e as respostas do formulário agregadas.
{% enddocs %}

{% docs czrm_salesforce__mart__mestre_carta_servico %}
Carta de serviço do portal. 1 linha por artigo do tipo `Carta_de_Servico` (`Knowledge__kav`), só com a versão vigente (a última versão Online, sem duplicadas e sem registros deletados). Rascunhos (Draft), arquivados (Archived) e versões Online anteriores ficam apenas no raw `knowledge_article`. Datas e horas em horário de Brasília (America/Sao_Paulo), convertidas a partir do raw, que está em UTC.
{% enddocs %}

{% docs czrm_salesforce__mart__mestre_pesquisa_satisfacao %}
Pesquisa de satisfação quebrada por resposta. 1 linha por resposta (`CSAT_Answers__c`) não deletada, de pesquisas (`CSAT__c`) não deletadas cujo nome está em `czrm_csat_pesquisa` (um nome ou uma lista; padrão: CSAT 1746). Traz a pesquisa, o protocolo, a OS e o caso avaliados, o responsável pelo atendimento, a UO dona do serviço, a UO que atendeu a OS, a origem de cada uma das duas UOs e a pergunta respondida. Os campos da pesquisa se repetem em todas as respostas dela. Datas e horas em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__mestre_historico_ordem_servico %}
Histórico de mudanças de campo das ordens de serviço (`WorkOrderHistory`). 1 linha por OS, campo e instante da mudança: as duas linhas que o Salesforce grava para campos de lookup (`EntityId` com o ID e `Text` com o rótulo) viram uma só. Quando o mesmo campo muda mais de uma vez no mesmo instante, a linha traz o valor anterior da primeira troca e o valor novo da última, e o estado intermediário não aparece. Registros deletados ficam de fora. Datas e horas em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__andamento_id %}
Chave do andamento no Salesforce (`WorkOrderUpdate__c.Id`, 18 caracteres).
{% enddocs %}

{% docs czrm_salesforce__mart__col__atualizado_em %}
Data/hora da última alteração da OS (`SystemModstamp`), em horário de Brasília (America/Sao_Paulo). Muda a cada edição do registro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__bairro %}
Nome do bairro do local da ocorrência, obtido pela FK `neighborhood`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__canal_atendimento %}
Canal de atendimento da OS (valor de API de Case.Origin). Gravado na criação: copiado do chamado pelo WorkOrderTrigger (WorkOrderOriginService) quando a OS tem chamado e o campo vem vazio; OS sem chamado grava o próprio canal. Substitui a leitura da fórmula Origin__c, que continua existindo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__categoria_destino %}
Categoria de destino da transferência (ex.: Solicitação, Reclamação).
{% enddocs %}

{% docs czrm_salesforce__mart__col__config_categoria_destino_id %}
ID da configuração de categoria de serviço (Service_Category_Config__c) de destino da transferência. A categoria em si está em categoria_destino.
{% enddocs %}

{% docs czrm_salesforce__mart__col__categoria_origem %}
Categoria de origem da transferência (ex.: Solicitação, Reclamação).
{% enddocs %}

{% docs czrm_salesforce__mart__col__config_categoria_origem_id %}
ID da configuração de categoria de serviço (Service_Category_Config__c) vigente antes da transferência. A categoria em si está em categoria_origem.
{% enddocs %}

{% docs czrm_salesforce__mart__col__cep %}
CEP do local da ocorrência.
{% enddocs %}

{% docs czrm_salesforce__mart__col__cidade %}
Município do local da ocorrência.
{% enddocs %}

{% docs czrm_salesforce__mart__col__codigo_logradouro %}
Codigo do Logradouro (CL) IPP da via da ocorrencia. Preenchido via enriquecimento Apex apos confirmacao do endereco.
{% enddocs %}

{% docs czrm_salesforce__mart__col__complemento %}
Complemento do endereco da ocorrencia (apto, bloco, sala, casa, etc.).
{% enddocs %}

{% docs czrm_salesforce__mart__col__cpf %}
Campo de identificação única (CPF) do cidadão. Configurado como ID Externo para integração com sistemas externos. Possui Regra de Validação para garantir exatamente 11 dígitos numéricos.
{% enddocs %}

{% docs czrm_salesforce__mart__col__criado_em %}
Data/hora de criação da OS, em horário de Brasília (America/Sao_Paulo). É a coluna de partição da tabela.
{% enddocs %}

{% docs czrm_salesforce__mart__col__criado_por %}
Nome do usuário que criou o registro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__data_hora %}
Data do andamento: `coalesce(data_hora_andamento, created_date)`. Usa a data informada pelo órgão quando existe e a criação do registro quando não. Nunca nula. Quando o órgão informa a data sem hora, o valor fica à meia-noite do dia informado. Quando informa com hora, sai em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__descricao %}
Relato atual do andamento. Preenchido automaticamente na criação com o relato original e atualizado quando o Despachador Central aprova com modificação.
{% enddocs %}

{% docs czrm_salesforce__mart__col__descricao_wo %}
Texto livre com a descrição da solicitação/problema registrado na OS. Pode vir vazio ou com texto de teste.
{% enddocs %}

{% docs czrm_salesforce__mart__col__dono_nome %}
Nome de quem está com a OS: o usuário, quando atribuída a uma pessoa, ou a fila, quando atribuída a um grupo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__e_equivalencia %}
Indica que esta OS foi agrupada por uma OS agrupadora (e membro de um agrupamento de equivalencia). NAO indica que a OS e agrupadora: para isso usar Has_Equivalents__c. A agrupadora permanece com este campo false.
{% enddocs %}

{% docs czrm_salesforce__mart__col__email %}
E-mail do cidadão (conta do tipo pessoa).
{% enddocs %}

{% docs czrm_salesforce__mart__col__encerrada %}
Indica se a ordem de serviço está fechada considerando os status Fechado e Cancelado (o IsClosed nativo não trata Cancelado).
{% enddocs %}

{% docs czrm_salesforce__mart__col__evento_nome %}
Nome legível do evento de andamento (WorkOrderUpdate_Event__c.Name), ex.: Poda de árvore executada.
{% enddocs %}

{% docs czrm_salesforce__mart__col__favela %}
Nome da favela/comunidade onde a ocorrencia esta localizada. Preenchido do IPP Favelas_Urbanizacao ou GeoJSON local.
{% enddocs %}

{% docs czrm_salesforce__mart__col__fechada_em %}
Data/hora em que a WorkOrder foi fechada (status Fechado ou Cancelado). Gravado automaticamente no after insert/update. É a fonte da janela pós-fechamento de Ouvidoria (CZRM-2369). Não confundir com WorkOrder.EndDate, que não é populado nesta org. Em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__fila %}
Nome da fila responsável pela OS. Preenchido apenas quando o dono é um grupo; vazio quando a OS está com uma pessoa.
{% enddocs %}

{% docs czrm_salesforce__mart__col__informado_em %}
Data/hora informada pelo órgão (`Data_Hora_Andamento__c`). Nula nos andamentos criados no CRM. Quando o órgão informa a data sem hora, o valor fica à meia-noite do dia informado. Quando informa com hora, sai em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__latitude %}
Latitude do local da ocorrência, em graus decimais (WGS84).
{% enddocs %}

{% docs czrm_salesforce__mart__col__logradouro %}
Nome do logradouro sem o número (ex.: `Avenida Olegário Maciel`), extraído pelo enriquecimento de endereço (Google Places).
{% enddocs %}

{% docs czrm_salesforce__mart__col__longitude %}
Longitude do local da ocorrência, em graus decimais (WGS84).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_andamento__os_id %}
Relacionamento que vincula o andamento à OS correspondente (`WorkOrder__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_andamento__status %}
Status do órgão normalizado (`Status_Normalizado__c`). Só existe em andamentos que carregam status do órgão (~18%).
{% enddocs %}

{% docs czrm_salesforce__mart__col__motivo_encerramento %}
Motivo informado no encerramento da OS (ex.: `Fechado com solução`, `Cancelado`, `Não constatado`). Vem vazio na maioria das OSs.
{% enddocs %}

{% docs czrm_salesforce__mart__col__nome_completo %}
Campo fórmula para exibir o nome completo sem exibir o campo de tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__numero %}
Número da porta separado do logradouro (ex.: `37`, `700`). Compatibilidade com o SGRC.
{% enddocs %}

{% docs czrm_salesforce__mart__col__numero_os %}
Número da OS exibido ao cidadão e ao órgão (ex.: `00000009`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__numero_protocolo %}
Número do protocolo (`Case.CaseNumber`) ao qual a OS pertence. Um protocolo pode ter várias OSs.
{% enddocs %}

{% docs czrm_salesforce__mart__col__orgao_central %}
Órgão central responsável pelo serviço
{% enddocs %}

{% docs czrm_salesforce__mart__col__os_id %}
Chave da OS no Salesforce (`WorkOrder.Id`, 18 caracteres). Identifica a linha e serve de join com as demais tabelas.
{% enddocs %}

{% docs czrm_salesforce__mart__col__os_pai_numero %}
Número da OS pai, quando a OS é filha de outra (`parent_work_order_id`). Vazio nas OSs sem pai.
{% enddocs %}

{% docs czrm_salesforce__mart__col__precisao_geo %}
Indica se a geolocalizacao do endereco foi obtida com precisao ROOFTOP
{% enddocs %}

{% docs czrm_salesforce__mart__col__prioridade %}
Prioridade da OS traduzida para `Baixa`, `Média` e `Alta`. Qualquer outro valor de origem aparece sem tradução.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_assunto %}
Assunto do protocolo, como registrado no atendimento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_criado_em %}
Data/hora de abertura do protocolo, em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_fechado %}
Verdadeiro quando o protocolo está fechado.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_fechado_em %}
Data/hora de fechamento do protocolo (`ClosedDate`), em horário de Brasília (America/Sao_Paulo). Vazio enquanto o protocolo está aberto.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_origem %}
Canal de origem do protocolo (ex.: `App`, `Web`, `Telefone`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_prioridade %}
Prioridade do protocolo. Frequentemente vazia.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_status %}
Status atual do protocolo (`Case.Status`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__publicado_em %}
Data/hora em que o andamento virou oficial (`publication_datetime`). Pode ser posterior à criação; não usar para ordenar a timeline. Em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__qtd_andamentos %}
Quantidade de andamentos registrados para a OS (contagem em `work_order_update`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__qtd_equivalentes %}
Quantidade de WOs equivalentes vinculadas a esta WO agrupadora (vinculos com Tipo = Equivalencia).
{% enddocs %}

{% docs czrm_salesforce__mart__col__qtd_respostas %}
Quantidade de respostas do formulário de atributos vinculadas à OS (EAV em `work_order_attribute_answer`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__referencia %}
Ponto de referencia do local da ocorrencia para facilitar a localizacao (ex: proximo ao mercado, em frente a praca).
{% enddocs %}

{% docs czrm_salesforce__mart__col__regiao_administrativa %}
ID Salesforce do registro de recorte administrativo do tipo RA (`Administrative_Division__c`). O nome está em `regiao_administrativa_nome`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__regiao_administrativa_nome %}
Nome da Região Administrativa (RA) do bairro da OS, obtido pela divisão administrativa referenciada em regiao_administrativa.
{% enddocs %}

{% docs czrm_salesforce__mart__col__respostas_internas %}
Quantidade de respostas da OS que pertencem à seção interna (Atualização da OS), preenchidas pelo despachador e não visíveis ao cidadão. Zero quando não há respostas.
{% enddocs %}

{% docs czrm_salesforce__mart__col__respostas_json %}
Respostas do formulário em JSON, no formato `[{"campo": ..., "valor": ...}]`. Uma linha por OS; cada item corresponde a um atributo preenchido.
{% enddocs %}

{% docs czrm_salesforce__mart__col__sem_numero %}
Indica que o local da ocorrência não possui número. Quando marcado, o nome de via não oficial pode ser preenchido.
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico %}
Campo preenchido via flow com intuito de permitr gravar o nome do serviço com mais de 80 caracteres. Terceiro nível de classificação (N3), identificando especificamente o serviço que está sendo solicitado.
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_destino %}
Nome do serviço de destino da transferência (servico_nome da categoria de destino).
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_destino_id %}
Serviço de destino da transferência (service_id da categoria de destino).
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_origem %}
Nome do serviço de origem da transferência (servico_nome da categoria de origem).
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_origem_id %}
Serviço de origem da transferência (service_id da categoria de origem). Vazio quando o andamento não é transferência ou é anterior à gravação da categoria de origem.
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_subtema %}
Segundo nível de classificação (N2), que detalha a área do serviço vinculada ao Tema selecionado. Vem como texto (`Subtheme_formula__c`), não como ID.
{% enddocs %}

{% docs czrm_salesforce__mart__col__servico_tema %}
Primeiro nível de classificação (N1), agrupando serviços por grandes áreas temáticas da prefeitura. Vem como texto (`Theme_formula__c`), não como ID.
{% enddocs %}

{% docs czrm_salesforce__mart__col__situacao %}
Situação do andamento no CRM (`Status__c`): Publicado, Aguardando aprovação, Rejeitado, Cancelado, Rascunho etc. Sempre preenchida; é o que diferencia um andamento publicado de um rascunho.
{% enddocs %}

{% docs czrm_salesforce__mart__col__sla_prazo %}
Data/hora limite para atendimento da OS, calculada a partir do SLA do serviço. Pode aparecer preenchida em OSs já fechadas. Em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__solicitante_nome %}
Nome do solicitante do reverso (m14). Texto livre - sem Person Account/CPF.
{% enddocs %}

{% docs czrm_salesforce__mart__col__solicitante_telefone %}
Telefone do solicitante informado pelo orgao no reverso (m14).
{% enddocs %}

{% docs czrm_salesforce__mart__col__status %}
Status atual da OS (ex.: `Em andamento`, `Fechado`, `Cancelado`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__subprefeitura %}
ID Salesforce do registro de recorte administrativo do tipo Subprefeitura (`Administrative_Division__c`). O nome está em `subprefeitura_nome`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__subprefeitura_nome %}
Nome da Subprefeitura do bairro da OS, obtido pela divisão administrativa referenciada em subprefeitura.
{% enddocs %}

{% docs czrm_salesforce__mart__col__telefone_1 %}
Telefone principal do cidadao. Substitui o campo PersonMobilePhone. Formato hibrido: celular (55 + DDD + 9 + 8 digitos = 13) ou fixo (55 + DDD + 8 digitos = 12). Utilizado como primeiro canal de contato e para higienizacao de cadastro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__telefone_1_tipo %}
Identifica automaticamente o tipo do Telefone principal com base no numero de digitos: 13 digitos = Celular (55+DDD+9+8), 12 digitos = Fixo (55+DDD+8).
{% enddocs %}

{% docs czrm_salesforce__mart__col__telefone_2 %}
Telefone secundario do cidadao. Formato hibrido: celular (55+DDD+9+8 digitos) ou fixo (55+DDD+8 digitos). Utilizado no processo de higienizacao: se Phone_1__c falhar, Phone_2__c e promovido para Phone_1__c.
{% enddocs %}

{% docs czrm_salesforce__mart__col__telefone_3 %}
Telefone terciario do cidadao. Formato hibrido: celular (55+DDD+9+8 digitos) ou fixo (55+DDD+8 digitos). Utilizado no processo de higienizacao como terceira opcao apos Phone_1__c e Phone_2__c.
{% enddocs %}

{% docs czrm_salesforce__mart__col__tipo %}
Tipo do evento de andamento (`Event_Type__c`): `Close_WO`, `Partial_Update`, `Internal_Note`, `Change_Queue_UO`, `Integracao`, `External_Update`, `Transfer_WO`, `Cancel_WO`, `Change_Priority`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__tipo_categoria_servico %}
Indica a categoria do serviço associado a ordem do serviço
{% enddocs %}

{% docs czrm_salesforce__mart__col__tipo_solicitante %}
Tipo do solicitante do chamado. Preenchido no reverso da Defesa (m14); um protocolo pode ter chamados do cidadão e internos/servidor.
{% enddocs %}

{% docs czrm_salesforce__mart__col__titulo %}
Código do andamento (`WorkOrderUpdate__c.Name`, formato `AOS-00000`). Não é título nem resumo — o texto está em `descricao`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__uf %}
Unidade federativa (UF) do local da ocorrência.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento %}
Código do andamento mais recente (`WorkOrderUpdate__c.Name`, formato `AOS-00000`). Não é título nem resumo: o texto do andamento está em `descricao` da `mestre_andamento`. Nulo quando a OS não tem andamento fora de Rascunho.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_em %}
Data do andamento mais recente: `coalesce(data_hora_andamento, created_date)`. Usa a data informada pelo órgão quando existe e a criação do registro quando não. Nula quando a OS não tem andamento fora de Rascunho. Quando o órgão informa a data sem hora, o valor fica à meia-noite do dia informado. Quando informa com hora, sai em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_informado_em %}
Data/hora informada pelo órgão (`Data_Hora_Andamento__c`) no andamento mais recente. Nula nos andamentos criados no CRM. Quando o órgão informa a data sem hora, o valor fica à meia-noite do dia informado. Quando informa com hora, sai em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_publicado_em %}
Data/hora em que o andamento virou oficial (`publication_datetime`). Pode ser posterior à criação; não usar para ordenar a timeline. Em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_situacao %}
Situação do andamento mais recente no CRM (`Status__c`): Publicado, Aguardando aprovação, Rejeitado, Cancelado etc. Andamentos em Rascunho não entram no cálculo do último andamento. Nula quando a OS não tem andamento elegível.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_status %}
Status do órgão normalizado (`Status_Normalizado__c`). Só existe em andamentos que carregam status do órgão (~18%).
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_tipo %}
Tipo do evento de andamento (`Event_Type__c`): `Close_WO`, `Partial_Update`, `Internal_Note`, `Change_Queue_UO`, `Integracao`, `External_Update`, `Transfer_WO`, `Cancel_WO`, `Change_Priority`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__uo_nome %}
Nome da unidade organizacional (UO) responsável pela execução. Em muitas unidades operacionais o nome é o próprio código (ex.: `17aGC`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__uo_sigla %}
Nome reduzido da unidade organizacional, usado como identificador único para filas de atendimento. Máximo 40 caracteres.
{% enddocs %}

{% docs czrm_salesforce__mart__col__visivel_cidadao %}
Campo fórmula que verifica se a configuração do evento permite visibilidade para o cidadão e se o evento de andamento já encontra-se publicado.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__artigo_id %}
Id da versão do artigo (`Knowledge__kav.Id`). Chave da linha.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__knowledge_article_id %}
Id do artigo (`KnowledgeArticleId`), estável entre versões. Chave de negócio: há uma linha por artigo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__numero_artigo %}
Número do artigo (`ArticleNumber`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__versao %}
Número da versão (`VersionNumber`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__situacao %}
Sempre `Vigente`, pois a mart só traz a última versão Online. Mantida por compatibilidade.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__publish_status %}
Status de publicação no Salesforce (`PublishStatus`). Sempre `Online`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__vigente %}
Sempre verdadeiro, pois a mart só traz a versão vigente (última Online). Mantida por compatibilidade com consultas que filtram `where vigente`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__versao_anterior %}
Sempre falso: versões Online anteriores ficam só no raw. Mantida por compatibilidade.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__rascunho %}
Sempre falso: rascunhos (Draft) ficam só no raw. Mantida por compatibilidade.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__ordem_versao %}
Posição da versão vigente entre todas as versões do artigo (Online, Draft e Archived, sem duplicadas), em ordem decrescente de `versao`: 1 = maior número de versão. Maior que 1 quando existe rascunho ou versão arquivada mais nova que a vigente.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__idioma %}
Idioma do artigo (`Language`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__tipo_registro %}
Developer name do tipo de registro (`RecordType_Developer_Name__c`). Nesta mart é sempre `Carta_de_Servico`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__tipo_artigo %}
Tipo do artigo (`Article_Type__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__titulo %}
Título da versão do artigo (`Knowledge__kav.Title`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__resumo %}
`Service_Summary__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__resumo_html %}
`Service_Summary__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__descricao %}
`Full_Description__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__descricao_html %}
`Full_Description__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__como_solicitar %}
`How_To_Request__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__como_solicitar_html %}
`How_To_Request__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__documentos_exigidos %}
`Required_Docs__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__documentos_exigidos_html %}
`Required_Docs__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__resultado_servico %}
`Service_Result__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__resultado_servico_html %}
`Service_Result__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__exclusoes %}
`Service_Exclusions__c` em texto puro: tags HTML removidas (`<br>`, `</p>`, `</li>`, `</div>`, `</tr>` e `</h1>` a `</h6>` viram quebra de linha), `&nbsp;`, `&amp;`, `&quot;`, `&lt;` e `&gt;` convertidos e espaços repetidos reduzidos. Nulo quando fica vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__exclusoes_html %}
`Service_Exclusions__c` em HTML, sem tratamento.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__internal_script %}
Roteiro interno de atendimento da ouvidoria (`Internal_Script__c`), sem tratamento. Uso interno; não exibir ao cidadão.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__publico_alvo %}
Público-alvo (`Target_Audience__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__prazo_texto %}
Prazo de atendimento em texto livre (`Service_Time_Text__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__custo_tipo %}
Classificação do custo do serviço (`Cost_Type__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__custo_valor %}
Valor em reais (`Cost_Value__c`), preenchido apenas quando o custo é pago.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__custo_texto %}
Valor do custo em texto livre (`Cost_Value_Text__c`), quando não é um valor numérico fixo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__gratuito %}
`Is_Free_Formula__c`: fórmula do Salesforce que indica se o serviço é gratuito, derivada do tipo de custo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__legislacao %}
Lista de referências legislativas (`Legislation__c`, JSON) com titulo, descricao, numero_norma, link, ordem e habilitado. Vazia quando o JSON é nulo ou inválido.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__canais_atendimento %}
Lista de canais de atendimento (`Service_Channels__c`, JSON) com tipo, canal_tipo, titulo, endereco, url (campo `value` do JSON), mapa_url, horario, ordem e habilitado. Vazia quando o JSON é nulo ou inválido.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__links_externos %}
Lista de links externos (`External_Links__c`, JSON) com titulo, descricao, url, ordem e habilitado. Vazia quando o JSON é nulo ou inválido.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__service_catalog_id %}
Serviço do catálogo (`Service_Catalog__c`) ao qual a carta se refere.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__servico %}
Nome do serviço no catálogo (`Service_Catalog__c.Service_Name__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__servico_tema %}
Tema do serviço no catálogo (`Theme_formula__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__servico_subtema %}
Subtema do serviço no catálogo (`Subtheme_formula__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__theme_n1 %}
Tema (N1) informado na própria carta (`Theme_N1__c`), em texto. Pode diferir do tema do catálogo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__theme_n2 %}
Subtema (N2) informado na própria carta (`Theme_N2__c`), em texto. Pode diferir do subtema do catálogo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__orgao %}
Órgão central (`main_organizational_unit`) da UO responsável pelo serviço no catálogo (`Service_Catalog__c.Responsible_Org_Unit__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__orgao_sigla %}
Sigla (`Shortname__c`) da UO responsável pelo serviço no catálogo. É a sigla da UO, não do órgão central.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__autoservice_category_id %}
Categoria do serviço habilitada para abertura de chamado (`Autoservice_category__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__validation_status %}
Status de validação do artigo (`ValidationStatus`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__primeira_publicacao %}
Primeira publicação do artigo (`FirstPublishedDate`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__ultima_publicacao %}
Última publicação (`LastPublishedDate`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__publicacao_agendada %}
Publicação agendada (`Scheduled_Publication_Date__c`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__proxima_revisao %}
Próxima revisão do conteúdo (`NextReviewDate`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__validade_conteudo %}
Data (`Content_Valid_Until__c`) após a qual o conteúdo deixa de ser devolvido. Vazio = sem validade definida.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__verificado_em %}
Data (`Content_Verified_On__c`) em que os dados do conteúdo foram verificados pela fonte.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__created_date %}
Data de criação da versão (`CreatedDate`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico__last_modified_date %}
Data da última alteração da versão (`LastModifiedDate`) (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_carta_servico___airbyte_extracted_at %}
Data/hora da extração da linha no Airbyte (horário de Brasília).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__resposta_id %}
Id da resposta (`CSAT_Answers__c.Id`). Chave da linha.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__numero_resposta %}
Número da resposta (`CSAT_Answers__c.Name`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__pesquisa_id %}
Id da pesquisa (`CSAT__c.Id`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__numero_pesquisa %}
Número da pesquisa (`CSAT__c.Name`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__nome_pesquisa %}
Nome da pesquisa (`Nome_da_pesquisa__c`). A mart só traz os nomes definidos em `czrm_csat_pesquisa` (um nome ou uma lista; padrão: CSAT 1746).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__canal %}
Canal em que a pesquisa foi respondida (`Canal__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__data_resposta %}
Data/hora em que o cidadão respondeu a pesquisa (`Data_da_resposta__c`), em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__protocolo %}
Protocolo em texto, como informado na pesquisa (`Protocol__c`). Chega em dois formatos: o oficial (ex.: `RIO-2026-00087600`) e só o número. Pode vir vazio. Para juntar com as outras marts, use `numero_protocolo`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__caso_avaliado_id %}
Id do caso avaliado (`Caso_avaliado__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__numero_protocolo %}
Número do protocolo do caso avaliado (`Case.CaseNumber`), o mesmo conteúdo de `numero_protocolo` na `mestre_ordem_servico` e na `mestre_andamento`. Nulo se o caso não existe ou foi deletado.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__os_avaliada_id %}
Id da OS avaliada (`Servico_avaliado__c`, que aponta para `WorkOrder`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__numero_os %}
Número da OS avaliada (`WorkOrder.WorkOrderNumber`). Nulo se a OS não existe ou foi deletada.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__status_os %}
Status atual da OS avaliada (`WorkOrder.Status`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__servico_avaliado %}
Nome do serviço da OS avaliada (`Service_Catalog__c.Service_Name__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__sessao_mensagem_avaliada_id %}
Id da sessão de mensagem avaliada (`Sessao_de_mensagem_avaliada__c`). O objeto de sessão não está no sync, então só o id.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__responsavel_id %}
Id do usuário responsável pelo atendimento avaliado (`Responsavel_pelo_atendimento__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__responsavel %}
Nome do usuário responsável pelo atendimento (`User.Name`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_servico_origem %}
De onde veio a UO dona do serviço: `pesquisa`, quando o campo `Service_Unit__c` da pesquisa está preenchido, ou `catalogo`, quando vem da UO responsável pelo serviço da OS (`Service_Catalog__c.Responsible_Org_Unit__c`). Nulo quando a pesquisa não tem nenhuma das duas.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_servico_sigla %}
Sigla da UO dona do serviço (`Service_Unit__c`, N1). Nas pesquisas sem o campo preenchido, usa a UO responsável pelo serviço da OS no catálogo (`Service_Catalog__c.Responsible_Org_Unit__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_servico_nome %}
Nome da UO dona do serviço (`Service_Unit__c`, N1). Nas pesquisas sem o campo preenchido, usa a UO responsável pelo serviço da OS no catálogo (`Service_Catalog__c.Responsible_Org_Unit__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__orgao_servico %}
Órgão central (`main_organizational_unit`) da UO dona do serviço, com a mesma regra de `uo_servico_sigla`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_atendimento_origem %}
De onde veio a UO que atendeu: `pesquisa`, quando o campo `Attending_Unit__c` da pesquisa está preenchido, ou `os`, quando vem da UO atribuída à OS hoje (`WorkOrder.Assigned_UO__c`), que pode não ser a que atendeu na época. Nulo quando a pesquisa não tem nenhuma das duas.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_atendimento_sigla %}
Sigla da UO ou gerência que atendeu a OS (`Attending_Unit__c`). Nas pesquisas sem o campo preenchido, usa a UO atribuída à OS (`WorkOrder.Assigned_UO__c`), que é a atual e pode diferir da que atendeu na época.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__uo_atendimento_nome %}
Nome da UO ou gerência que atendeu a OS (`Attending_Unit__c`). Nas pesquisas sem o campo preenchido, usa a UO atribuída à OS (`WorkOrder.Assigned_UO__c`), que é a atual e pode diferir da que atendeu na época.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__orgao_atendimento %}
Órgão central (`main_organizational_unit`) da UO que atendeu a OS, com a mesma regra de `uo_atendimento_sigla`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__pergunta %}
Texto da pergunta (`Pergunta__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__tipo_resposta %}
Tipo da resposta (`Tipo_da_resposta__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__ordem_pergunta %}
Ordem da pergunta no formulário (`Ordem_da_pergunta__c`), convertida para inteiro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__nota %}
Nota numérica da resposta (`Nota__c`). Nulo nas perguntas sem nota.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__resposta_texto %}
Resposta em texto (`Resposta_Texto__c`), por exemplo o comentário discursivo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__resposta_multipicklist %}
Resposta de múltipla escolha (`Resposta_Multipicklist__c`), com os valores separados por ponto e vírgula.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__closing_event %}
Evento de fechamento que disparou a pesquisa (`Closing_Event__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_pesquisa_satisfacao__respondido_em %}
Data/hora de criação da resposta (`CSAT_Answers__c.CreatedDate`), em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__os_id %}
OS alterada (`WorkOrderId`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__numero_os %}
Número da OS (`WorkOrder.WorkOrderNumber`). Nulo se a OS foi deletada.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__protocolo_texto %}
Número do protocolo do caso da OS no formato oficial (`Case.Protocolo_Texto__c`, ex.: `RIO-2026-00087600`), o mesmo conteúdo de `protocolo_texto` na `mestre_ordem_servico`. Nulo se a OS ou o caso foram deletados.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__campo %}
Campo alterado (`Field` do `WorkOrderHistory`), por exemplo `Assigned_UO__c`, `Owner`, `SLA_Target_Date__c`, `Status`, `Data_Fechamento__c`, `Neighborhood__c`, `Last_Update_Status__c` ou `created`. Só aparecem os campos com histórico habilitado no Salesforce.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__tipo_valor %}
Natureza do valor: `Lookup` quando há linha `EntityId`, `Data` quando o valor é `DateTime` ou `Date`, e `Texto` nos demais casos (inclui números, booleanos e picklists).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__valor_anterior %}
Valor anterior sem tratamento, na ordem de prioridade: ID (lookup), texto, data em texto ou outro tipo. Com mais de uma troca do campo no mesmo instante, é o valor anterior da primeira.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__valor_novo %}
Valor novo sem tratamento, na mesma ordem de prioridade de `valor_anterior`. Com mais de uma troca do campo no mesmo instante, é o valor novo da última.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__nome_anterior %}
Nome do valor anterior: o texto gravado na linha `Text` do histórico (rótulo do lookup, com o nome da época, ou o próprio valor nos campos de texto). Quando não há linha `Text`, usa o nome atual da UO (`Assigned_UO__c`), do bairro (`Neighborhood__c`) ou do usuário ou fila (`Owner`) com aquele ID. Nulo nos demais casos.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__nome_novo %}
Nome do valor novo, com a mesma regra de `nome_anterior`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__orgao_anterior %}
Órgão central (`main_organizational_unit`) da UO anterior. Preenchido só quando o valor anterior é o ID de uma UO (campo `Assigned_UO__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__orgao_novo %}
Órgão central (`main_organizational_unit`) da UO nova. Preenchido só quando o valor novo é o ID de uma UO (campo `Assigned_UO__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__data_anterior %}
Valor anterior convertido para data/hora, nos campos `DateTime` e `Date`. O campo `DateTime` (ex.: `SLA_Target_Date__c`) sai em horário de Brasília (America/Sao_Paulo). O campo `Date` fica no dia gravado, à meia-noite. Nulo se não é data ou não converte.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__data_novo %}
Valor novo convertido para data/hora, com a mesma regra de `data_anterior`. Quando `campo` é `SLA_Target_Date__c`, é a previsão de fechamento. Nulo se não é data ou não converte.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__alterado_em %}
Data/hora da mudança (`CreatedDate` do histórico), em horário de Brasília (America/Sao_Paulo).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__alterado_por %}
Nome do usuário que fez a mudança (`User.Name` de `CreatedById`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__ordem %}
Posição da mudança na linha do tempo da OS, considerando todos os campos, ordenada por `alterado_em`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__estado_atual %}
Verdadeiro na última mudança do campo na OS, que é o estado em que o campo está agora.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__dias_estado %}
Dias de calendário em que o campo ficou neste estado: da mudança até a próxima mudança do mesmo campo na mesma OS. No estado atual (`estado_atual`), conta até o momento em que a tabela foi construída. Conta viradas de dia, e não períodos de 24 horas: para duração, use `horas_estado`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__mestre_historico_ordem_servico__horas_estado %}
Horas cheias em que o campo ficou neste estado, com a mesma regra de `dias_estado`. No estado atual (`estado_atual`), conta até o momento em que a tabela foi construída.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_texto %}
Número do protocolo no formato oficial (ex.: `RIO-2026-00087600`). Diferente de `numero_protocolo`, que é o `CaseNumber` puro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_tipo_registro %}
Tipo de registro do protocolo (`Case.Record_Type_Developer_Name__c`), por exemplo `Atendimento_1746`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_categoria %}
Categoria do protocolo (`Case.Categoria__c`). Usa vocabulário próprio (`Atendimento solicitado`). Não confundir com `tipo_categoria_servico`, que é a categoria da OS.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_subcategoria %}
Subcategoria do protocolo (`Case.Subcategoria__c`), por exemplo `Ordem de serviço ingressada`.
{% enddocs %}

{% docs czrm_salesforce__mart__col__uo_responsavel_sigla %}
Sigla da UO responsável pelo serviço (`Service_Catalog__c.Responsible_Org_Unit__c`). É a UO dona do serviço, não necessariamente a que executa a OS (`uo_sigla`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__uo_responsavel_nome %}
Nome da UO responsável pelo serviço (`Service_Catalog__c.Responsible_Org_Unit__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__orgao_responsavel %}
Órgão central (`main_organizational_unit`) da UO responsável pelo serviço. Serve para filtrar por órgão quando `orgao_central` vem nulo.
{% enddocs %}

{% docs czrm_salesforce__mart__col__cod_bairro %}
Código do bairro no IPP (`Neighborhood__c.CodBairro__c`).
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_evento %}
Nome do evento do último andamento fora de Rascunho (`WorkOrderUpdate_Event__c.Name`, ex.: `Fechado com solução`). Nulo quando o andamento não tem `Event_Name__c`; o campo foi replicado recentemente, então o histórico vem vazio.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_relato %}
Relato do último andamento fora de Rascunho (`Modified_comments__c`). Pode conter HTML.
{% enddocs %}

{% docs czrm_salesforce__mart__col__qtd_reiteracoes %}
Quantidade de reiterações da OS (`WorkOrder_Relationship__c` tipo `Reiteracao`). Reiteração: o cidadão fala da mesma OS e gera novo protocolo, sem OS nova. Zero quando não há.
{% enddocs %}

{% docs czrm_salesforce__mart__col__os_origem_numero %}
Número da OS que originou esta (vínculo em que esta OS é a `wo_relacionada` e o tipo não é `Equivalencia`). Nulo quando não há vínculo. Se houver mais de um vínculo, usa o mais recente.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_texto_origem %}
Número do protocolo da OS de origem no formato oficial (`Protocolo_Texto__c`, ex.: `RIO-2026-00087600`). Não confundir com `protocolo_origem`, que é o canal de origem do protocolo desta OS.
{% enddocs %}

{% docs czrm_salesforce__mart__col__descricao_os_origem %}
Descrição (`WorkOrder.Description`) da OS de origem.
{% enddocs %}

{% docs czrm_salesforce__mart__col__justificativa %}
Nome da justificativa do órgão (`Justification_Catalog__c.Name`), ligada pelo campo `Justification__c` do andamento. Nulo quando o andamento não tem justificativa.
{% enddocs %}

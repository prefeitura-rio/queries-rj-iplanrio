{% docs czrm_salesforce__mart__mestre_andamento %}
Histórico de andamentos das ordens de serviço: 1 linha por andamento, para montar a timeline da OS.
{% enddocs %}

{% docs czrm_salesforce__mart__mestre_ordem_servico %}
Tabela mestra de ordens de serviço: 1 linha por OS, com o protocolo desnormalizado, o último andamento e as respostas do formulário agregadas.
{% enddocs %}

{% docs czrm_salesforce__mart__col__andamento_id %}
Chave do andamento no Salesforce (`WorkOrderUpdate__c.Id`, 18 caracteres).
{% enddocs %}

{% docs czrm_salesforce__mart__col__atualizado_em %}
Data/hora da última alteração da OS (`SystemModstamp`), em UTC. Muda a cada edição do registro.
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
Data/hora de criação da OS, em UTC. É a coluna de partição da tabela.
{% enddocs %}

{% docs czrm_salesforce__mart__col__criado_por %}
Nome do usuário que criou o registro.
{% enddocs %}

{% docs czrm_salesforce__mart__col__data_hora %}
Data do andamento: `coalesce(data_hora_andamento, created_date)`. Usa a data informada pelo órgão quando existe e a criação do registro quando não. Nunca nula.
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
Data/hora em que a WorkOrder foi fechada (status Fechado ou Cancelado). Gravado automaticamente no after insert/update. É a fonte da janela pós-fechamento de Ouvidoria (CZRM-2369). Não confundir com WorkOrder.EndDate, que não é populado nesta org.
{% enddocs %}

{% docs czrm_salesforce__mart__col__fila %}
Nome da fila responsável pela OS. Preenchido apenas quando o dono é um grupo; vazio quando a OS está com uma pessoa.
{% enddocs %}

{% docs czrm_salesforce__mart__col__informado_em %}
Data/hora crua informada pelo órgão (`Data_Hora_Andamento__c`). Nula nos andamentos criados no CRM.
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
Data/hora de abertura do protocolo, em UTC.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_fechado %}
Verdadeiro quando o protocolo está fechado.
{% enddocs %}

{% docs czrm_salesforce__mart__col__protocolo_fechado_em %}
Data/hora de fechamento do protocolo (`ClosedDate`), em UTC. Vazio enquanto o protocolo está aberto.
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
Data/hora em que o andamento virou oficial (`publication_datetime`). Pode ser posterior à criação; não usar para ordenar a timeline.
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
Data/hora limite para atendimento da OS, calculada a partir do SLA do serviço. Pode aparecer preenchida em OSs já fechadas.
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
Data do andamento mais recente: `coalesce(data_hora_andamento, created_date)`. Usa a data informada pelo órgão quando existe e a criação do registro quando não. Nula quando a OS não tem andamento fora de Rascunho.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_informado_em %}
Data/hora crua informada pelo órgão (`Data_Hora_Andamento__c`). Nula nos andamentos criados no CRM.
{% enddocs %}

{% docs czrm_salesforce__mart__col__ultimo_andamento_publicado_em %}
Data/hora em que o andamento virou oficial (`publication_datetime`). Pode ser posterior à criação; não usar para ordenar a timeline.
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

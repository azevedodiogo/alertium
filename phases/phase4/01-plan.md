# Preparação da fase 4

## SubControl

- Transporte TCP e cabeçalho binário de um byte.
- Descodificação incremental de mensagens TCP fragmentadas ou agrupadas.
- Papéis de emissor e validação de campos, operações e estados.
- Pedidos, confirmações e negações com código de motivo.
- `OPEN` e `CLOSE`.
- Troca de identificadores e portas UDP na abertura.
- Deteção de identificadores e endereços UDP duplicados.
- Estados `CLOSED`, `OPENING`, `OPEN` e `CLOSING`.
- Um pedido pendente por sentido e processamento bidirecional.
- Tentativas de ligação e prazos de ligação, resposta e fecho.
- Fecho normal, simultâneo, por erro de protocolo ou por perda de TCP.
- `REGISTER` e `UNREGISTER`, com QoS no registo e um publicador por tópico.
- `SUBSCRIBE` e `UNSUBSCRIBE`, com QoS na subscrição.
- Subscrições iniciais e ações temporizadas com `at`.
- Filtros exatos e wildcards por região ou estação.
- Maior QoS para filtros repetidos.
- Limpeza de registos, subscrições e estado EventCast no fecho.
- Expulsão por `evict_after` e fecho automático por `duration`.
- Tratamento de `SIGTERM` e `SIGINT`.

## EventCast

- Transporte UDP, formato binário e validação de datagramas.
- `PUBLISH`, `DELIVER` e `ACK`.
- Identificador de publicação de ponta a ponta e sequência de transmissão por destino.
- Geração de fluxos em paralelo com `start_after`, `count` e `rate`.
- Filas FIFO e janelas independentes por destino.
- Janela deslizante de 32 posições.
- **Selective Repeat.**
- **ACKs cumulativos.**
- **ACKs seletivos com máscara de 32 bits.**
- **ACKs agrupados** por contagem ou prazo.
- ACKs imediatos para repetições, receções fora de ordem e fecho de lacunas.
- Confirmações por salto e validação da origem e das sequências dos ACKs.
- Estimativa de RTT e da sua variação.
- **RTO adaptativo.**
- **Regra de Karn.**
- **Backoff exponencial.**
- **Fast Retransmit.**
- **Slow Start.**
- **AIMD.**
- Recuperação por timeout com um reenvio pendente de cada vez por destino.
- Agendamento de envios, retransmissões e ACKs por prazo.
- Encaminhamento por índice de filtros, fan-out e uma entrega por subscritor com filtros sobrepostos.
- Preparação partilhada de datagramas por QoS.
- QoS efetivo por entrega, limitado pelo QoS do registo.
- **G1 (at-least-once)** com repetições.
- **G2 (exactly-once)** com deduplicação por tópico e identificador de publicação.
- Entregas fora de ordem.
- Remoção de entregas em fila após cancelamento e confirmação das já numeradas.
- Contagem de `evict_after` por subscritor com pendentes e reinício por progresso.
- `drain` do publicador e conclusão antecipada quando tudo é confirmado.
- Continuação das entregas aceites após o fecho do publicador.
- Envio dos ACKs agendados no fecho normal e descarte de filas por sessão.

**Contrato e ferramentas.** `run.sh` invocável de qualquer diretoria, configuração por papel, registos com timestamp Unix em milissegundos e flush por linha, validador de registos, configuração de perdas e atraso no CORE, lançamento coordenado, recolha de capturas, dissector Wireshark e criação do ZIP.

## O que temos de fazer na fase 4

Ligar três brokers em linha usando a topologia CORE existente. Cada broker conhece apenas os vizinhos imediatos configurados em `peer`. A proposta é propagar interesses e encaminhar publicações apenas para onde há subscritores.

- **Sessão entre brokers.** Uma sessão SubControl por par de vizinhos, usada nos dois sentidos. Com endereços concretos configurados nos dois lados, propõe-se que inicie o broker cujo par IP/porta TCP seja menor, comparado numericamente. O `OPEN` identifica o emissor como broker e permite trocar as portas UDP. Falta confirmar como tratar endereços de escuta genéricos ou configurações assimétricas.
- **Anúncio de interesses.** Anunciar filtros de subscrição com `ANNOUNCE` e retirá-los com `WITHDRAW`. Para cada filtro e vizinho, anunciar o maior QoS entre os interesses locais e os aprendidos pelos outros vizinhos. Anunciar novamente substitui o QoS anterior, inclusive quando desce. Retirar quando deixa de haver interesse naquela direção. Manter os filtros exatos e os wildcards tal como foram pedidos.
- **Encaminhamento.** Enviar um `FORWARD` por vizinho interessado, mesmo quando vários filtros correspondem. Excluir o vizinho de origem. A publicação conserva o tópico, o identificador de publicação e o QoS do registo. Cada salto atribui a sua sequência e usa a fiabilidade EventCast existente. O broker de destino calcula o QoS de cada entrega a partir dos filtros locais e do QoS original.
- **Fecho e falha.** Quando uma sessão termina, remover os interesses aprendidos por ela, atualizar os anúncios aos outros vizinhos e limpar as filas do vizinho. Falta escolher o prazo para declarar falha de um vizinho que deixa de confirmar e decidir se haverá reconexão durante o ensaio.

Uma subscrição distante passa a receber quando o anúncio chega ao broker que encaminha nessa direção. Convém explicitar se a confirmação local significa apenas que a subscrição foi instalada ou também que os anúncios já foram aplicados. As duas opções têm custos de latência diferentes.

### Ordem de implementação

1. Ligar dois brokers e testar uma única sessão, a troca das portas UDP e o fecho.
2. Propagar alterações de interesse pelos três brokers e verificar o estado antes e depois de um cancelamento.
3. Ligar o encaminhamento `FORWARD` à janela por vizinho e testar entregas locais e remotas com G1 e G2.
4. Ensaiar no CORE com subscrição tardia, cancelamento, filtros sobrepostos e perdas. Guardar logs e capturas e contar, por ligação lógica, o tráfego de controlo, os reencaminhamentos e as retransmissões. Comparar com o mínimo de saltos necessário e com o custo que teria o flooding.

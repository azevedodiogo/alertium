# Fiabilidade do EventCast

Esta fase acrescenta retransmissões nos dois saltos e expulsão de subscritores. Usa os [campos SubControl](../phase1/02-subcontrol_header.md), os [campos EventCast](../phase1/04-eventcast_header.md) e o contrato de execução.

## Janela e filas

Usa-se retransmissão seletiva (*selective repeat*) no emissor: ACKs cumulativos com máscara identificam o que chegou e retransmitem-se os pendentes cujo prazo expirou ou cuja perda é indicada por confirmações seletivas posteriores. O recetor guarda o número cumulativo e uma máscara de 32 bits; não guarda conteúdo para ordenar entregas, porque não se exige entrega por ordem.

- Podem existir **32 transmissões em trânsito por destinatário**. O limite é interno, definido por `WINDOW_SIZE` em `protocols/eventcast/reliability.py`.
- As novas mensagens ficam numa fila FIFO quando a janela está cheia. Só recebem número no primeiro envio. Para cada destino, a sequência enviada fica limitada às 32 posições seguintes à base cumulativa.
- A máscara permite retirar pendentes recebidos fora de ordem, mas não permite enviar além dessas 32 posições enquanto existir uma lacuna na base. Assim, o recetor consegue representar todo o estado numa máscara de 32 bits.
- A janela de congestionamento começa em um e cresce com Slow Start/AIMD, até 32. Novos envios também respeitam esse limite; as [decisões de congestionamento](05-congestion_control.md) definem as reduções e a recuperação.
- Cada destinatário tem fila, janela e estimativa de RTT próprias. Um destinatário sem ACKs não impede os restantes de progredir.
- Retransmitem-se pendentes por timeout ou por Fast Retransmit: três transmissões posteriores distintas confirmadas permitem uma tentativa antecipada. O datagrama é reenviado com os mesmos bytes e identificadores. As regras estão nas [decisões de Fast Retransmit](04-fast_retransmit.md).
- Não se preserva a ordem de entrega. Em QoS 1 não se eliminam repetições: o broker volta a encaminhar uma publicação repetida e o subscritor volta a registá-la.

A fila é guardada em memória, sem limite fixo de entradas. A janela limita o tráfego em trânsito, não o total de mensagens guardadas. Esta escolha mantém a geração à taxa configurada; a expulsão liberta as filas de subscritores que deixam de confirmar.

A janela de 32 permite várias mensagens em trânsito sem esperar por cada ACK. No cenário da fase 3, `sub1` recebe cerca de 40 publicações/s; com RTT de 100 ms, são aproximadamente quatro em trânsito (`taxa × RTT`). A janela tem margem para atrasos e retransmissões. Esta conta é uma estimativa, a confirmar nas capturas; caminhos com vários enlaces têm RTT superior.

## Temporizador adaptativo

Cada ACK fornece no máximo uma amostra, usando a transmissão de maior número entre as novas confirmações. Se alguma transmissão abrangida tiver sido retransmitida, não se recolhe amostra desse ACK, para evitar ambiguidade.

Cada destino mantém `SRTT`, uma estimativa do RTT, e `RTTVAR`, uma estimativa da sua variação. Só se usam ACKs de transmissões enviadas uma vez: após uma retransmissão não sabemos a que envio corresponde a confirmação.

Na primeira amostra `R`, inicializam-se `SRTT = R` e `RTTVAR = R / 2`. Nas seguintes:

```text
RTTVAR = 3/4 × RTTVAR + 1/4 × |SRTT - R|
SRTT   = 7/8 × SRTT + 1/8 × R
RTO    = SRTT + max(20 ms + 1 ms, 4 × RTTVAR)
```

A atualização usa o `SRTT` anterior no cálculo de `RTTVAR`. A estimativa e a exclusão das amostras ambíguas seguem o mecanismo descrito na [RFC 6298](https://www.rfc-editor.org/rfc/rfc6298.html#section-2). Na fase 4, acrescentou-se uma margem mínima para o agrupamento de ACKs. Uma amostra obtida a partir do último datagrama de um grupo pode medir um ACK imediato e subestimar o tempo de espera por um ACK isolado.

| Parâmetro | Valor | Justificação |
| --- | --- | --- |
| RTO inicial | 1 s | Permitir a primeira medição sem pressupor o RTT da rede. |
| RTO mínimo | 200 ms | Evitar retransmissões demasiado rápidas perante variações pequenas. |
| RTO máximo | 2 s | Manter tentativas regulares durante os testes e as pausas de subscritores. |
| Margem mínima usada no cálculo | 21 ms | Cobrir até 20 ms de agrupamento de ACKs mais 1 ms de granularidade. |
| Agendamento de envio e ACKs | Próximo prazo numa heap por destino | Acordar quando há trabalho ou quando expira um prazo, evitando percorrer destinos inativos. |

O mínimo de 200 ms dá margem sobre um RTT de 100 ms; num caminho com mais atraso, a estimativa aumenta o RTO. O máximo de 2 s permite novas tentativas antes de `evict_after=5` no cenário CORE. Sob RTT superior ao máximo podem ocorrer retransmissões desnecessárias: os valores devem ser revistos com medições.

Cada transmissão guarda o seu próprio prazo. Após timeout, recupera-se uma transmissão de cada vez nesse destino, evitando uma rajada de retransmissões após reduzir a janela; os outros destinos continuam a progredir. Ao retransmitir por timeout, duplica o intervalo dessa transmissão até ao máximo de 2 s. O Fast Retransmit mantém o intervalo e reinicia o prazo a partir do reenvio. ACKs posteriores sem retransmissão atualizam a estimativa para os novos envios. Não há um número máximo de tentativas: aplicam-se `drain`, `evict_after`, `duration` e o fecho das sessões.

## ACKs

- O broker confirma a publicação depois de guardar as entregas nas filas dos interessados. Essa confirmação transfere para o broker a responsabilidade pelas entregas aceites.
- O subscritor confirma depois de tratar a entrega e escrever o registo com flush. Também confirma repetições e datagramas atrasados que já não correspondam aos filtros ativos.
- Cada ACK confirma todas as sequências até ao número cumulativo e as posições indicadas na máscara. Só se aceitam confirmações do IP e porta esperados e de sequências já enviadas. ACKs repetidos não criam novo progresso.
- O recetor atualiza este estado depois do tratamento pela aplicação. Não elimina repetições G1: o histórico de receção serve para confirmar transmissões, não para suprimir registos.
- Os ACKs são agrupados por origem: duas receções consecutivas em ordem ou um prazo de 20 ms desde a primeira receção não confirmada. Repetições, receções fora de ordem e fecho de lacunas recebem ACK imediato. O prazo não é adiado por novas receções. Um ACK posterior também recupera confirmações anteriores perdidas.
- O temporizador usa a thread de envio existente. O fecho do EventCast envia as confirmações agendadas antes de fechar o socket; o descarte de uma sessão cancela o estado dessa origem.
- O ACK não recebe outro ACK. Se se perder, o emissor retransmite os dados e o recetor volta a confirmar.

## Expulsão

O broker verifica os subscritores a cada 50 ms, sujeito ao agendamento das threads:

1. A primeira entrega pendente inicia o prazo `evict_after`.
2. Um ACK válido que confirme uma entrega pendente reinicia o prazo, mesmo que existam outras entregas antigas por confirmar.
3. Quando já não há entregas pendentes, o prazo fica desativado. Uma entrega futura inicia um novo prazo.
4. Ao expirar, o broker descarta a fila e as transmissões em trânsito e fecha imediatamente a sessão TCP, sem esperar por uma confirmação de `CLOSE`.

Novas publicações e ACKs duplicados não reiniciam o prazo. A expiração é decidida com o mesmo lock usado na receção de ACKs. A remoção da sessão e a colocação de novas entregas em fila são coordenadas pelo lock do broker.

## Cancelamento e término

- As entregas pendentes mantêm o QoS original. Atualizações de subscrição só afetam novas entregas.
- Um cancelamento retira da fila as entregas ainda não enviadas que já não correspondam a nenhum filtro ativo. As transmissões já numeradas mantêm-se até confirmação: o subscritor confirma as que deixaram de interessar, sem as registar. Isto evita lacunas permanentes na sequência cumulativa.
- O publicador continua a enviar a fila e a retransmitir durante `drain`, contado após a última publicação. Termina antes se não houver pendentes; no fim do prazo deixa de retransmitir e fecha a sessão.
- Fechar o publicador não elimina as entregas já aceites pelo broker para os subscritores.
- O fecho de uma sessão de subscritor descarta a sua fila e janela. ACKs que cheguem depois são ignorados.

## Threads

Cada EventCast tem uma thread de receção e outra de envio e retransmissão. O broker tem ainda uma thread de verificação de `evict_after`.

`send()` apenas coloca a mensagem em fila; `send_many()` faz o mesmo para vários destinatários, partilhando a preparação dos bytes por QoS. A thread de envio consulta uma heap de prazos e só visita os destinos com trabalho ou temporizadores vencidos. O fecho acorda essa thread mesmo quando não há temporizadores. Assim, o broker consegue aceitar as entregas sob o seu lock sem fazer envios UDP nesse caminho. A thread de envio usa o lock do EventCast para impedir que um envio concorra com a remoção da mesma transmissão. Não mantém o lock global do broker.

## Exemplo de perda de um ACK

| Passo | Emissor → destino | Mensagem | Resultado |
| --- | --- | --- | --- |
| 1 | Publicador → broker | `PUBLISH`, transmissão 7, publicação 42 | Broker aceita e cria uma entrega. |
| 2 | Broker → publicador | `ACK C=7, máscara=0` | Confirma a aceitação no primeiro salto. |
| 3 | Broker → subscritor | `DELIVER`, transmissão 93, publicação 42, QoS 1 | Subscritor regista a publicação. |
| 4 | Subscritor → broker | `ACK C=93, máscara=0` | Perde-se na rede. |
| 5 | Broker → subscritor | Retransmissão de `DELIVER 93`, publicação 42 | O prazo expirou; o subscritor regista novamente em QoS 1. |
| 6 | Subscritor → broker | `ACK C=93, máscara=0` | Liberta a posição na janela. |

O exemplo pressupõe que as sequências anteriores já foram recebidas. Um ACK cumulativo posterior pode confirmar a transmissão antes de expirar o prazo, evitando a retransmissão.

Se se perder o ACK do primeiro salto e nenhum posterior o substituir, o publicador repete `PUBLISH 7`; em G1, o broker volta a encaminhar a publicação 42 numa nova transmissão para o subscritor.

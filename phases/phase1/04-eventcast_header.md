# Protocolo EventCast

Transporta publicações e entregas por UDP. Cada datagrama contém uma mensagem completa, com cabeçalho binário e conteúdo sintético.

## Cabeçalho de controlo

Cada mensagem começa por um byte de controlo:

| Tipo | QoS | Reservado |
| ---- | --- | --------- |
| 2 bits | 1 bit | 5 bits |

### Tipo

| Valor | Mensagem | Percurso |
| ----- | -------- | -------- |
| `00` | `PUBLISH` | Publicador → broker |
| `01` | `DELIVER` | Broker → subscritor |
| `10` | `ACK` | Confirmação ao emissor do datagrama |
| `11` | `FORWARD` | Broker → broker (fase 4) |

### QoS

`0` corresponde a QoS 1 (aceita repetidos) e `1` a QoS 2 (não aceita repetidos).

- `PUBLISH`: a garantia é obtida do fluxo registado por `REGISTER`; a flag é enviada a `0` e ignorada.
- `DELIVER`: a flag indica a garantia efetiva da entrega ao subscritor.
- `FORWARD`: a flag indica a garantia da transmissão entre brokers. O cálculo dessa garantia fica para a fase 4.
- `ACK`: a flag é enviada a `0` e ignorada; o identificador de transmissão permite consultar o QoS guardado pelo emissor.

### Reservado

Os cinco bits reservados são enviados a `0`.

## Publicações, entregas e encaminhamentos

`PUBLISH`, `DELIVER` e `FORWARD` usam os mesmos campos:

| Campo, pela ordem de transmissão | Tamanho |
| -------------------------------- | ------- |
| Controlo | 1 byte |
| Identificador de transmissão | 4 bytes |
| Identificador de publicação | 4 bytes |
| Comprimento do tópico | 2 bytes |
| Comprimento do conteúdo | 2 bytes |
| Tópico UTF-8 | N bytes |
| Conteúdo | M bytes |

O total é **13 + N + M bytes**, limitado a 65 507 bytes para caber num datagrama UDP/IPv4. Os inteiros usam big-endian e os comprimentos contam bytes.

O identificador de publicação mantém-se do publicador ao subscritor. O identificador de transmissão é atribuído pelo emissor de cada salto. Ambos começam em `1` e aumentam até `4 294 967 295`. Provisoriamente, se esgotarem o campo, o processo termina em vez de reutilizar identificadores. O mecanismo para continuar após o esgotamento fica por definir.

No `FORWARD`, o broker preserva o identificador da publicação original e atribui um novo identificador de transmissão para o salto seguinte.

## Confirmações

| Campo | Tamanho |
| ----- | ------- |
| Controlo (tipo `ACK`) | 1 byte |
| Identificador de transmissão confirmado | 4 bytes |

O total é **5 bytes**. Uma confirmação só é aceite do endereço e porta associados à transmissão pendente.

O broker confirma depois de encaminhar para os interessados locais. O subscritor confirma depois de tratar a entrega e, quando aplicável, escrever o registo. Um ACK é local ao salto e não prova entrega de ponta a ponta.

Estas confirmações permitem terminar o `drain` do publicador assim que o broker confirmou tudo. Nesta fase não há retransmissões: a fiabilidade sob perdas fica para a fase 2.

O código reconhece o formato de `FORWARD`, mas o encaminhamento entre brokers só será implementado na fase 4.

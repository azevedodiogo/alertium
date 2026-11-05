# Protocolo EventCast

Transporta publicações e entregas por UDP. Cada datagrama contém uma mensagem completa, com cabeçalho binário e conteúdo opaco. Nesta implementação, o conteúdo é sintético.

## Cabeçalho de controlo

Cada mensagem começa por um byte de controlo, apresentado dos bits mais significativos para os menos significativos:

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

- `PUBLISH`: a flag transporta o QoS do fluxo para permitir a sua leitura nas capturas. O broker usa sempre o valor registado por `REGISTER`, mesmo que a flag seja diferente.
- `DELIVER`: a flag indica a garantia efetiva da entrega ao subscritor.
- `FORWARD`: a flag indica a garantia da transmissão entre brokers. O cálculo dessa garantia fica para a fase 4.
- `ACK`: a flag é enviada a `0` e ignorada; o identificador de transmissão permite consultar o QoS guardado pelo emissor.

O QoS de `DELIVER` é `min(QoS do fluxo, max(QoS dos filtros correspondentes))`. Filtros sobrepostos originam uma só entrega por subscritor. Em QoS 1, publicações repetidas são registadas novamente; em QoS 2, o subscritor elimina repetições.

### Reservado

Os cinco bits reservados são enviados a `0`. Datagramas com algum desses bits a `1` são descartados.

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

O identificador de publicação é atribuído pelo publicador e mantém-se até ao subscritor. O par tópico/identificador de publicação permite comparar os registos e detetar repetições. O identificador de transmissão é atribuído pelo emissor de cada salto e associa o envio ao respetivo ACK. Ambos começam em `1` e aumentam até `4 294 967 295`. Se esgotarem o campo, o processo termina em vez de reutilizar identificadores. Não é exigido implementar um mecanismo para continuar após o esgotamento.

No `FORWARD`, o broker preserva o identificador da publicação original e atribui um novo identificador de transmissão para o salto seguinte.

## Confirmações

| Campo | Tamanho |
| ----- | ------- |
| Controlo (tipo `ACK`) | 1 byte |
| Identificador de transmissão confirmado | 4 bytes |

O total é **5 bytes**. Uma confirmação só remove uma transmissão pendente se o identificador corresponder e chegar do endereço e porta esperados. ACKs sem correspondência são ignorados.

O broker confirma depois de encaminhar para os interessados locais. O subscritor confirma depois de tratar a entrega e, quando aplicável, escrever o registo. Um ACK é local ao salto e não prova entrega de ponta a ponta.

Estas confirmações permitem terminar o `drain` do publicador assim que o broker confirmou tudo. A fase 1 apenas envia e confirma; a [fase 2](../phase2/01-reliability.md) acrescenta retransmissão adaptativa e filas, mantendo estes campos.

O código reconhece o formato de `FORWARD`, mas o encaminhamento entre brokers só será implementado na fase 4.

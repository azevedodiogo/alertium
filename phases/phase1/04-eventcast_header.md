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
- `FORWARD`: a flag transporta o QoS do registo original. A entrega ao subscritor aplica o QoS efetivo.
- `ACK`: a flag é enviada a `0` e ignorada; o ACK confirma transmissões desse destinatário, independentemente do QoS.

O QoS de `DELIVER` é `min(QoS do fluxo, max(QoS dos filtros correspondentes))`. Filtros sobrepostos originam uma só entrega por subscritor. Em QoS 1, publicações repetidas são registadas novamente; em QoS 2, o subscritor elimina repetições.

### Reservado

Os cinco bits abaixo do QoS são enviados a `0` no formato original. Na fase 4, o bit 4 indica a variante compacta de `FORWARD`; os quatro bits abaixo dele ficam reservados.

## Publicações, entregas e encaminhamentos

`PUBLISH`, `DELIVER` e `FORWARD` em texto usam os mesmos campos:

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

O identificador de publicação é atribuído pelo publicador e mantém-se até ao subscritor. O par tópico/identificador de publicação permite comparar os registos e detetar repetições. O identificador de transmissão é uma sequência por destinatário e por sessão, atribuída pelo emissor de cada salto apenas no primeiro envio. Destinatários diferentes podem ter o mesmo número; a identidade da transmissão inclui os extremos do salto. Ambos começam em `1` e aumentam até `4 294 967 295`. Se esgotarem o campo, o processo termina em vez de reutilizar identificadores. Não é exigido implementar um mecanismo para continuar após o esgotamento.

No `FORWARD`, o broker preserva o identificador da publicação original e atribui um novo identificador de transmissão para o salto seguinte.

## Confirmações

| Campo | Tamanho |
| ----- | ------- |
| Controlo (tipo `ACK`) | 1 byte |
| Número cumulativo C | 4 bytes |
| Máscara seletiva | 4 bytes |

O total é **9 bytes**. `C` confirma todas as transmissões de `1` até `C`; `C=0` significa que ainda falta a primeira. Na máscara, o bit `i`, contado de `0` no menos significativo, confirma a transmissão `C + 1 + i`. O campo usa big-endian; o bit 0 é o menos significativo do último byte. Por exemplo, `C=2` e máscara `0x00000006` confirmam `1`, `2`, `4` e `5`, mas não `3`.

Os ACKs são agrupados após duas receções consecutivas em ordem ou ao fim de 20 ms desde a primeira receção não confirmada. Repetições, receções fora de ordem e fecho de lacunas recebem confirmação imediata, sempre com o estado atual. O emissor só aceita confirmações do IP e porta esperados e rejeita números que ainda não enviou. Um ACK antigo pode confirmar pendentes pela máscara, mas nunca faz recuar a base. ACKs sem novo progresso não reiniciam `evict_after`.

O broker confirma depois de encaminhar para os interessados locais. O subscritor confirma depois de tratar a entrega e, quando aplicável, escrever o registo. Um ACK é local ao salto e não prova entrega de ponta a ponta.

Estas confirmações permitem terminar o `drain` do publicador assim que o broker confirmou tudo. A fase 1 apenas envia e confirma; a [fase 2](../phase2/01-reliability.md) acrescenta retransmissão adaptativa e filas. O formato atual incorpora a revisão de ACKs cumulativos de 2026-11-10 e substitui o ACK individual anterior de 5 bytes; não existe compatibilidade entre os dois formatos.

O formato compacto e a confirmação de retransmissões entre brokers estão nas [decisões da fase 4](../phase4/02-decisions.md).

# Decisões da fase 4

## Sessões entre brokers

- Cada broker liga-se aos endereços `peer` configurados. Cada vizinhança é configurada dos dois lados. Inicia a sessão quem tem o menor par IP/porta TCP, comparado numericamente. Com `bind=0.0.0.0`, usa-se o IP que a rota para o vizinho escolhe. Uma sessão serve os dois sentidos.
- O pedido `OPEN` de um broker acrescenta a sua porta TCP de escuta (2 bytes) após a porta UDP. Quem aceita verifica o IP do socket, a porta TCP anunciada na lista de vizinhos e a regra de eleição. O cliente já conhece o endereço TCP de destino. A resposta `OPEN` conserva o formato anterior, incluindo a porta UDP.
- As ligações iniciais são tentadas até o vizinho estar disponível ou o processo terminar. Depois do fecho de uma sessão estabelecida, a vizinhança fica inativa até novo ensaio. Cada sessão possui os seus interesses, dicionários e sequências UDP.

## Interesses e encaminhamento

- Cada filtro mantém o QoS máximo dos subscritores locais que o instalaram e o QoS anunciado por cada vizinho. Em cada direção anuncia-se o máximo das fontes restantes. Um anúncio substitui o valor anterior, mesmo quando desce. Se deixar de existir interesse nessa direção, envia-se `WITHDRAW`. Mantêm-se os filtros pedidos, incluindo os wildcards explícitos.
- `SUBSCRIBE` e `UNSUBSCRIBE` confirmam a alteração **local**. A propagação é assíncrona. Um worker por vizinho agrupa alterações ao mesmo filtro e envia só mudanças efetivas. Ao abrir uma sessão, sincroniza os interesses já existentes. O caminho remoto passa a aceitar novas publicações à medida que os anúncios são instalados.
- Para cada tópico consultam-se até três chaves no índice. Envia-se um `FORWARD` por vizinho interessado, excluindo a origem. O QoS do registo e o identificador da publicação seguem até ao destino. O broker final aplica o QoS efetivo por subscritor, incluindo filtros sobrepostos. O cancelamento retira da fila transmissões ainda por numerar que deixaram de ter interesse.
- A fiabilidade entre brokers reutiliza a janela, ACKs, RTO adaptativo, Fast Retransmit e controlo de congestionamento do EventCast. Confirmar um `FORWARD` depois de colocar as entregas e os próximos saltos nas filas. Um `FORWARD` repetido na mesma sessão é confirmado novamente pela sua sequência, sem voltar a criar esse trabalho. O tratamento G1/G2 mantém-se na entrega ao subscritor.
- O RTO adaptativo usa uma [margem mínima de 21 ms](../phase2/01-reliability.md#temporizador-adaptativo), correspondente ao prazo de agrupamento dos ACKs mais a granularidade do temporizador. A alteração responde aos timeouts prematuros observados no CORE.
- Cada vizinho tem um máximo de **8 192 transmissões pendentes ou 32 MiB de datagramas** e **10 s sem progresso** enquanto houver pendentes. Exceder um limite de fila ou atingir o prazo fecha o vizinho, descarta os seus pendentes e retira os interesses que vinham dele. Os restantes destinos mantêm as suas filas. O prazo `evict_after` pertence aos subscritores. Desligar um vizinho pode perder entregas pendentes nesse ramo.

## IDs e formatos binários

Cada sentido de uma sessão mantém um dicionário com até **16 384 prefixos e 2 MiB de nomes UTF-8**. Um ID de 2 bytes identifica o filho dentro do pai. Os tópicos têm três IDs positivos. Num filtro, `0` é o wildcard final, como `1/0` ou `1/7/0`. As associações ficam estáveis durante a sessão, incluindo após um cancelamento. Publicadores e subscritores continuam a usar os nomes completos.

Os pedidos `ANNOUNCE` e `WITHDRAW` de broker usam **controlo (1 byte), comprimento do corpo (2), subtipo (1), corpo**. O comprimento exclui o subtipo. Inteiros em *big endian*.

| Subtipo | Corpo | Operações |
|---|---|---|
| 0 — Filtro em texto | Filtro UTF-8 | `ANNOUNCE`, `WITHDRAW` |
| 1 — Filtro por IDs | 2 ou 3 IDs de 2 bytes, incluindo o zero quando aplicável | `ANNOUNCE`, `WITHDRAW` |
| 2 — Declaração | Profundidade (1), IDs (2 por nível), nome UTF-8 do tópico | `ANNOUNCE` |
| 3 — Declaração e interesse | Profundidade (1), IDs do prefixo sem o wildcard (2 por nível), filtro UTF-8 | `ANNOUNCE` |

A primeira subscrição pode declarar o prefixo e instalar o interesse no mesmo pedido. As atualizações seguintes podem usar os IDs já confirmados. Após quatro `FORWARD` enfileirados em texto para um tópico, agenda-se a declaração desse tópico. O envio continua em texto enquanto espera pelo sucesso. Usa-se texto também quando o dicionário está cheio ou a declaração não cabe. Guardam-se até 256 candidatos recentes e 256 declarações à espera por vizinho.

Num `FORWARD` compacto, o bit 4 do controlo está a 1. Depois vêm a sequência de transmissão (4 bytes), o identificador da publicação (4), o comprimento do conteúdo (2), os três IDs (6) e o conteúdo. O cabeçalho tem **17 bytes**, seguido do conteúdo. Com o bit a 0 usa-se o formato de tópico UTF-8 anterior. Os ACKs conservam os 9 bytes. IDs desconhecidos são rejeitados sem confirmar a publicação. Um broker intermédio resolve o nome e usa o dicionário da ligação seguinte.

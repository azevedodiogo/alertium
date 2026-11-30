# Validação da fase 3

Executar `python3 -B -m unittest discover -s tests -v`.

Em 2026-11-20 passaram **104 testes** em Linux: os 94 anteriores e dez da revisão de qualidade. As contagens nas fases anteriores são históricas.

Os testes de qualidade comparam o encaminhamento indexado com a pesquisa linear durante alterações de subscrição e a contagem de indícios de perda com a versão anterior, incluindo sequências próximas do máximo. Verificam também a agenda de prazos, as cópias de diagnóstico e a reutilização dos bytes no fan-out. A concorrência de publicadores é verificada com envio e confirmação reais de 200 transmissões. As alterações e o microensaio de eficiência estão em [qualidade do código](05-code_quality.md).

Os testes de congestionamento verificam Slow Start, crescimento linear, equivalência entre ACKs agrupados e individuais, limite de 32, reduções por Fast Retransmit e timeout, recuperação sem reduções repetidas, recuperação sem rajadas, independência por destino e janela inicial de um com perda de ACK. Os testes antigos que exigem uma janela de 32 representam uma ligação cuja janela já cresceu; os ensaios das aplicações usam o arranque real em um. As decisões estão em [controlo de congestionamento](../phase2/05-congestion_control.md).

Os oito testes de Fast Retransmit verificam recuperação antes do timeout nos dois saltos, bytes constantes e Karn, limiar de três confirmações distintas, um ACK com várias confirmações, proteção contra retransmissões contínuas, várias lacunas, isolamento por destino, ACKs inválidos, confirmação antes do reenvio e recuperação por timeout se o reenvio antecipado se perder. As decisões estão em [Fast Retransmit](../phase2/04-fast_retransmit.md).

Os três testes dos esclarecimentos verificam o maior QoS para filtros repetidos no arranque e nas ações temporizadas (incluindo cancelar e subscrever para baixar), um novo prazo de expulsão após 10 s sem pendentes e o registo de uma entrega G2 após uma G1 da mesma publicação. Os esclarecimentos estão em [respostas do professor](04-teacher_clarifications.md).

Os oito novos testes cobrem formato de 9 bytes, base zero e máscara, receções fora de ordem, janela limitada pela base cumulativa, ACKs inválidos ou repetidos, sequências por destino, cancelamentos, recuperação de uma confirmação perdida e retransmissão após perda do último ACK. Os sete testes de agrupamento verificam quantidade, temporizador para mensagens isoladas, prazo não adiado, exceções imediatas, independência por origem, fecho/descarte e redução dos datagramas ACK numa rajada sem retransmissões. As decisões estão em [ACKs cumulativos](../phase2/03-cumulative_ack.md).

Os testes usam sockets reais em loopback e descartam datagramas na saída para provocar retransmissões de forma reproduzível. Mantêm os testes das fases anteriores e do validador separado.

| Teste novo | Condições | Verificação |
| --- | --- | --- |
| Concorrência G2 | 100 entregas da mesma publicação por oito threads | Uma só linha no registo. |
| Identificadores iguais | Mesmo número de publicação em dois tópicos | As duas publicações são registadas. |
| Repetições G1 | 50 entregas repetidas | 50 linhas, sem guardar identificadores para deduplicação. |
| Falha de escrita | Escrita do registo falha antes de concluir | A publicação não fica marcada como entregue. |
| Fan-out sob perdas | Três publicadores, seis subscritores e fluxos G1/G2 | Todas as publicações esperadas chegam; G2 não repete registos. A aceitação de repetições G1 é verificada separadamente. |
| Subscritor sem ACKs | Janela cheia e fila num destino; outro subscritor G2 saudável | O saudável recebe antes da expulsão do outro e continua depois dela. |
| Validação após término | Processos separados, três subscritores e logs reais | A ferramenta separada valida os registos depois de todos terminarem. |
| Configurações CORE | Três publicadores e seis subscritores | Filtros, QoS, contagens e configurações válidos. |
| Timeout de ligação | Socket simulado cujo handshake exige 150 ms | A tentativa dispõe do prazo de ligação; só depois se aplica o polling de 100 ms. Não substitui um ensaio com atraso real. |

O ensaio de fan-out gera 57 publicações: 20 temperaturas G2 e 10 leituras de humidade G1 num publicador, 15 alertas G2 noutro e 12 temperaturas G2 num terceiro. Cada publicador perde o primeiro `PUBLISH` e o primeiro ACK; cada subscritor com interesse perde o primeiro `DELIVER` e o primeiro ACK.

Além dos registos, o teste observa os datagramas: verifica o QoS efetivo por destino, nenhuma entrega para o subscritor sem interesse, bytes constantes nas retransmissões e uma nova transmissão por subscritor interessado por cada receção aceite no broker. Assim, distingue repetições de fiabilidade de cópias causadas por filtros sobrepostos. Nos ACKs G2, confirma também que a linha já foi escrita e a publicação marcada como entregue.

O ensaio de independência publica 96 mensagens G2: o destino sem ACKs mantém uma transmissão inicial por confirmar e as restantes em fila, porque a janela de congestionamento só cresce com confirmações. O saudável recebe as 96 antes de o outro ser expulso. Depois da expulsão, recebe ainda três publicações de outro tópico.

## CORE em Docker

As configurações e o procedimento estão em [core-tests/phase-3](../../core-tests/phase-3/README.md), usando a topologia existente. Os dois ensaios foram realizados e estão arquivados nessa pasta. Foram geradas 520 publicações em cada ensaio.

| Subscritor | Esperadas | Fan-out: distintas / repetições | Independência: distintas / repetições |
|---|---:|---:|---:|
| sub1 | 400 | 400 / 1 | 400 / 3 |
| sub2 | 200 | 200 / 5 | 200 / 13 |
| sub3 | 200 | 200 / 0 | 76 / 0 |
| sub4 | 120 | 120 / 0 | 120 / 0 |
| sub5 | 100 | 100 / 11 | 100 / 11 |
| sub6 | 0 | 0 / 0 | 0 / 0 |

No fan-out chegaram as 1020 entregas distintas esperadas. Na independência, os destinos saudáveis receberam 820/820; o sub3 interrompido recebeu 76/200. Na captura do broker do fan-out, a publicação 49 de `north/station7/temperature` (frame 660) origina um único DELIVER para sub1 (frame 674, transmissão 79, G2), apesar dos filtros sobrepostos. Os frames 664 e 724 para sub3 têm a mesma transmissão 33, demonstrando uma retransmissão. A captura do emissor não prova, por si só, a chegada dos dois datagramas.

O resultado final dos testes automáticos está nos [resultados da fase 4](../phase4/03-results.md).

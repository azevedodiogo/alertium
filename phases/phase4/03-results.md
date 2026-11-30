# Resultados da fase 4

Ensaios arquivados em `core-tests/phase-4` na topologia do enunciado, no CORE em Docker. As quatro ligações entre routers tinham 5% de perdas e 50 ms de atraso por ligação, nos dois sentidos. A linha de brokers serviu três publicadores, seis subscritores e 600 publicações por ensaio.

## Testes locais

**114 testes passaram em 49,017 s**, na execução comunicada em 29 de novembro de 2026. Os ensaios com sockets reais verificaram a eleição de uma sessão por vizinhança, a rejeição de vizinhos não configurados, a sincronização de interesses já instalados, a propagação e a retirada de filtros, a recuperação de perdas, a limpeza de uma sessão sem progresso e a troca de nomes completos por IDs.

A perda deliberada de um ACK entre brokers fez repetir o `FORWARD` com a mesma sequência e com os mesmos bytes. O broker voltou a confirmar sem criar um novo encaminhamento. Com perdas de ACK no último salto, o subscritor G1 registou duas entregas e o G2 registou uma.

## Encaminhamento no CORE

No cenário estático final chegaram as **1 120 entregas distintas esperadas**, sem entregas inesperadas nem repetições G2. As 80 publicações em `east/station1/temperature` ficaram no broker de origem por falta de interesse.

| Subscritor | Entregas distintas | Repetições G1 |
|---|---:|---:|
| `sub1` | 400 | 4 |
| `sub2` | 200 | 6 |
| `sub3` | 120 | 0 |
| `sub4` | 100 | 7 |
| `sub5` | 300 | 5 |
| `sub6` | 0 | 0 |
| Total | 1 120 | 22 |

| Ligação lógica | Mínimo seletivo | Mínimo com flooding | Sequências `FORWARD` | Reenvios | `FORWARD` emitidos |
|---|---:|---:|---:|---:|---:|
| broker1–broker2 | 520 | 600 | 530 | 38 | 568 |
| broker2–broker3 | 400 | 600 | 407 | 30 | 437 |
| Total | 920 | 1 200 | 937 | 68 | 1 005 |

A redução teórica de datagramas FORWARD é de 23,3% (920 face a 1200); flooding é uma referência teórica, não uma implementação medida. Os mínimos contam sequências sem perdas nem repetições no primeiro salto. As capturas distinguem retransmissões, que preservam a sequência, de novas sequências geradas por repetições de `PUBLISH`. Conta-se cada datagrama no seu emissor.

| Ligação | Bytes de `FORWARD` | Estimativa com os mesmos envios em texto | ACKs UDP | Bytes de controlo TCP |
|---|---:|---:|---:|---:|
| broker1–broker2 | 14 922 | 26 241 | 381 | 399 |
| broker2–broker3 | 11 540 | 20 453 | 315 | 374 |
| Total | 26 462 | 46 694 | 696 | 773 |

Os IDs pouparam **20 232 bytes, cerca de 43,3% dos bytes de `FORWARD`** nesta captura. A comparação conserva o número de envios e substitui os IDs pelo tópico UTF-8 e respetivo comprimento. Os valores contam os bytes dos protocolos, sem os cabeçalhos IP, UDP ou TCP. O controlo inclui abertura, anúncios, declarações de IDs, retiradas, fecho e respostas observadas.

## Subscrição a dois saltos e ajuste do RTO

No cenário temporizado, `sub6` liga-se ao broker1 e pede `east/*` aos 12 s, cancelando aos 17 s. A origem está no broker3. Nos primeiros ensaios observou-se um problema no tráfego independente para `sub5`: o processo chegou a `duration` com 27 publicações em falta. Na captura, muitos reenvios começaram instantes antes do ACK original. O RTO passou a reservar pelo menos **21 ms** acima do RTT estimado para o agrupamento de ACKs e a granularidade.

Na execução atualmente arquivada, os cinco subscritores estáticos receberam todas as publicações distintas esperadas. O `sub6` recebeu 30 publicações distintas em G2, sem repetições. A comparação de reenvios entre versões anteriores do RTO é histórica e não foi revalidada nas capturas atuais.

| Subscritor | Entregas distintas | Repetições |
|---|---:|---:|
| sub1 | 400 | 3 |
| sub2 | 200 | 8 |
| sub3 | 120 | 0 |
| sub4 | 100 | 8 |
| sub5 | 300 | 6 |
| sub6 | 30 | 0 |
| Total | 1150 | 25 |

A análise integral das capturas dos emissores confirmou os limites temporais do interesse `east/*`. Os tempos seguintes são relativos ao início de cada captura, não a um relógio comum.

| Evento | Broker3 → Broker2 | Broker2 → Broker1 |
|---|---:|---:|
| Receção de ANNOUNCE | 12,055447 s (593) | 12,054823 s (586) |
| Primeiro FORWARD | 12,109016 s (599) | 12,280068 s (634) |
| Último FORWARD | 17,040630 s (1416) | 16,734316 s (1464) |
| Receção de WITHDRAW | 17,055725 s (1417) | 17,054915 s (1523) |
| FORWARD emitidos | 39 | 32 |
| Sequências distintas | 35 | 30 |
| Retransmissões | 4 | 2 |
| FORWARD antes do anúncio / depois da retirada | 0 / 0 | 0 / 0 |

O filtro `east/*` foi declarado com ID 4 e retirado como (4, 0). O tópico de dados corresponde aos IDs (2, 1, 1) no broker3 e (3, 1, 1) no broker2. Foram contabilizados também os FORWARD em texto (quatro por ligação). O broker3 recebeu 23, 39 e 18 datagramas PUBLISH do tópico antes, durante e depois do interesse, respetivamente. Após a retirada não se observou nenhum FORWARD do tópico em nenhum dos dois emissores. A contagem refere-se a datagramas, não a publicações distintas.

## Reproduzir

Consultar os [cenários CORE da fase 4](../../core-tests/phase-4/README.md). Os resultados estáticos estão em [01-three-brokers](../../core-tests/phase-4/01-three-brokers/) e os temporizados em [02-timed-subscription](../../core-tests/phase-4/02-timed-subscription/). Cada ensaio contém `results/`, `captures/` e `figures/`; as configurações estão em `core-tests/phase-4/config/`.

Para reproduzir as contagens no Wireshark, carregar `tools/protocols.lua`, filtrar os IPs dos brokers, contar cada datagrama na captura do emissor e agrupar por direção e Transmission ID. Para o cancelamento, identificar as declarações de IDs em SubControl e comparar todos os FORWARD em texto ou IDs com os instantes locais de ANNOUNCE e WITHDRAW. Os bytes TCP contam o payload dos segmentos observados, incluindo eventuais retransmissões, sem reconstrução integral do fluxo. Os scripts antigos em `context/phase4-results/` não estão presentes nesta distribuição.

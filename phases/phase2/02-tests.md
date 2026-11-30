# Validação da fase 2

Executar na raiz:

```sh
python3 -B -m unittest discover -s tests -v
```

Em 2026-11-03 passaram **39 testes** em Linux com Python 3.12.3: os 28 anteriores e 11 novos testes da fase 2.

| Teste novo | Condições | Resultado observado |
| --- | --- | --- |
| Estimativa de RTO | Amostras controladas de RTT e variação | Cálculo e limites de 200 ms a 2 s corretos. |
| Janela e fila | 35 mensagens para um destino sem ACKs | Com a janela de congestionamento previamente crescida até 32, saem 32; as restantes aguardam. Só um ACK válido de um envio pendente liberta uma posição. |
| Retransmissão seletiva | Cinco mensagens; perde-se o primeiro datagrama da publicação 2 | Só a transmissão 2 se repete, com os mesmos identificadores. |
| Regra de Karn | Confirmação após uma retransmissão e depois um envio sem perda | A primeira não fornece amostra de RTT; o envio seguinte fornece. |
| Destinos independentes | Um destino com a janela cheia e outro a confirmar | O segundo confirma todas as suas mensagens sem esperar pelo primeiro. |
| Limite de `drain` | Janela cheia e mensagens em fila, sem ACKs | Retransmite durante o prazo; após timeout, recupera uma mensagem de cada vez. O fecho para a thread e descarta todos os pendentes. |
| Prazo de expulsão | Tempos controlados e ACKs repetidos ou desconhecidos | Só o progresso efetivo reinicia o prazo; sem pendentes não há expiração. |
| Perdas nos dois saltos | 12 publicações G1; perda determinística de um `PUBLISH`, um `DELIVER` e um ACK em cada salto | Todas chegam; as retransmissões preservam os bytes. ACKs cumulativos podem evitar repetições causadas apenas por perda de ACKs. |
| Pausa curta | Subscritor parado 250 ms com `evict_after=1.2`; 40 publicações a 25/s | Mantém a sessão e recebe todas as publicações. |
| Pausa longa | Subscritor parado além de `evict_after=0.6`; 60 publicações a 30/s | O broker fecha a sessão próximo do prazo e não entrega publicações posteriores ao fecho. |
| Subscritor inativo | Sem publicações, com `evict_after=0.1` | Mantém a sessão enquanto não existem entregas pendentes. |

Os testes de perdas usam sockets reais em loopback e descartam datagramas na saída para tornar o resultado reproduzível. As pausas usam `SIGSTOP` e `SIGCONT` no processo do subscritor; todas as suas threads ficam paradas. Os processos do programa mantêm o grupo de processos original.

## Teste no CORE em Docker

Usar a [topologia e instruções](../../core-tests/README.md) existentes, com 5% de perdas e 50 ms de atraso nas quatro ligações entre routers, nos dois sentidos. As configurações publicam 200 mensagens G1 a 20/s.

Confirmar nos registos os pares tópico/identificador: todas as publicações devem aparecer no subscritor que permaneça ativo durante o teste; em G1 podem aparecer mais de uma vez. Na captura, confirmar a sessão antes dos dados, os ACKs por salto, várias mensagens em trânsito e a retransmissão seletiva dos pendentes por timeout ou Fast Retransmit.

Repetir com o subscritor parado por menos e por mais de `evict_after=5`. No primeiro caso, deve recuperar; no segundo, o broker deve fechar o TCP e deixar de lhe enviar novas publicações. Comparar também uma execução sem perdas.

Os quatro ensaios foram realizados no CORE em Docker e estão arquivados em [core-tests/phase-2](../../core-tests/phase-2/).

| Ensaio | Geradas | Recebidas distintas | Repetições G1 |
|---|---:|---:|---:|
| `01-delay-no-loss` | 200 | 200 | 0 |
| `02-delay-with-loss` | 200 | 200 | 5 |
| `03-short-pause` | 200 | 200 | 4 |
| `04-long-pause` | 200 | 17 | 2 |

A pausa curta permite recuperar todas as publicações; na pausa longa, o subscritor é expulso. Os registos, condições e capturas estão nas pastas `results/` e `captures/` de cada ensaio.

A contagem de testes acima é histórica, relativa ao fecho desta fase. O resultado final (114 testes aprovados) está nos [resultados da fase 4](../phase4/03-results.md).

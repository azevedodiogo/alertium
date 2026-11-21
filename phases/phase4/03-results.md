# Resultados da fase 4

Ensaios de 21 de novembro de 2026 na topologia do enunciado, no CORE em Docker. As quatro ligações entre routers tinham 5% de perdas e 50 ms de atraso por ligação, nos dois sentidos. A linha de brokers serviu três publicadores, seis subscritores e 600 publicações por ensaio.

## Testes locais

**114 testes passaram.** Os ensaios com sockets reais verificaram a eleição de uma sessão por vizinhança, a rejeição de vizinhos não configurados, a sincronização de interesses já instalados, a propagação e a retirada de filtros, a recuperação de perdas, a limpeza de uma sessão sem progresso e a troca de nomes completos por IDs.

A perda deliberada de um ACK entre brokers fez repetir o `FORWARD` com a mesma sequência e com os mesmos bytes. O broker voltou a confirmar sem criar um novo encaminhamento. Com perdas de ACK no último salto, o subscritor G1 registou duas entregas e o G2 registou uma.

## Encaminhamento no CORE

No cenário estático final chegaram as **1 120 entregas distintas esperadas**, sem entregas inesperadas nem repetições G2. As 80 publicações em `east/station1/temperature` ficaram no broker de origem por falta de interesse.

| Subscritor | Entregas distintas | Repetições G1 |
|---|---:|---:|
| `sub1` | 400 | 6 |
| `sub2` | 200 | 8 |
| `sub3` | 120 | 0 |
| `sub4` | 100 | 11 |
| `sub5` | 300 | 6 |
| `sub6` | 0 | 0 |
| Total | 1 120 | 31 |

| Ligação lógica | Mínimo seletivo | Mínimo com flooding | Sequências `FORWARD` | Reenvios | `FORWARD` emitidos |
|---|---:|---:|---:|---:|---:|
| broker1–broker2 | 520 | 600 | 532 | 35 | 567 |
| broker2–broker3 | 400 | 600 | 405 | 32 | 437 |
| Total | 920 | 1 200 | 937 | 67 | 1 004 |

Os mínimos contam sequências sem perdas nem repetições no primeiro salto. As capturas distinguem retransmissões, que preservam a sequência, de novas sequências geradas por repetições de `PUBLISH`. Conta-se cada datagrama no seu emissor.

| Ligação | Bytes de `FORWARD` | Estimativa com os mesmos envios em texto | ACKs UDP | Bytes de controlo TCP |
|---|---:|---:|---:|---:|
| broker1–broker2 | 14 870 | 26 186 | 378 | 371 |
| broker2–broker3 | 11 509 | 20 462 | 304 | 392 |
| Total | 26 379 | 46 648 | 682 | 763 |

Os IDs pouparam **20 269 bytes, cerca de 43% dos bytes de `FORWARD`** nesta captura. A comparação conserva o número de envios e substitui os IDs pelo tópico UTF-8 e respetivo comprimento. Os valores contam os bytes dos protocolos, sem os cabeçalhos IP, UDP ou TCP. O controlo inclui abertura, anúncios, declarações de IDs, retiradas, fecho e respostas observadas.

## Subscrição a dois saltos e ajuste do RTO

No cenário temporizado, `sub6` liga-se ao broker1 e pede `east/*` aos 12 s, cancelando aos 17 s. A origem está no broker3. Nos primeiros ensaios observou-se um problema no tráfego independente para `sub5`: o processo chegou a `duration` com 27 publicações em falta. Na captura, muitos reenvios começaram instantes antes do ACK original. O RTO passou a reservar pelo menos **21 ms** acima do RTT estimado para o agrupamento de ACKs e a granularidade.

Na repetição após o ajuste, os cinco subscritores com filtros estáticos passaram com **zero faltas, zero entregas inesperadas e zero repetições G2**. `sub5` recuperou as 300 publicações distintas. Na sua ligação, observaram-se 54 reenvios nessa repetição, face a 157 no ensaio anterior. As condições configuradas eram iguais e as perdas aleatórias variaram.

`sub6` registou **41 publicações distintas**, todas do tópico pedido e em G2. O anúncio e a retirada demoraram cerca de 102 ms e 422 ms, respetivamente, entre a chegada do pedido ao broker1 e a aplicação no broker3. A captura confirma que cada primeiro envio relativo a `east/*` ocorreu depois do anúncio e antes da retirada no respetivo broker emissor. Transmissões já em curso podem chegar depois do cancelamento local e ser confirmadas sem entrar no registo.

## Reproduzir

Executar os [cenários CORE da fase 4](../../core/phase4/README.md). Os registos, as condições, as capturas e os scripts usados na contagem estão em `context/phase4-results/` na cópia de trabalho.

```sh
PYTHONPATH=. python3 -B context/phase4-results/measure.py context/phase4-results/static
PYTHONPATH=. python3 -B context/phase4-results/verify_timed.py context/phase4-results/timed
```

A execução no CORE e a análise binária das capturas foram verificadas. O dissector Lua passou a verificação sintática.

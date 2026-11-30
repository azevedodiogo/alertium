# Teste da fase 4 no CORE

Usar a [topologia existente](../topology.xml). Os brokers em `10.0.3.20`, `10.0.4.20` e `10.0.5.20` formam a linha lógica definida por `peer`, com a porta TCP 7310 e UDP 7311.

Na mesma imagem Docker que executa a sessão CORE, com o projeto e os resultados acessíveis pelos nós:

```sh
python3 tools/core.py run --phase 4 --session-dir /tmp/pycore.1 --output /volume/phase4-static
python3 tools/core.py run --phase 4 --timed --session-dir /tmp/pycore.1 --output /volume/phase4-timed
```

Escolher o diretório real da sessão e caminhos de saída novos. O lançador arranca os três brokers, seis subscritores e três publicadores, recolhe capturas nas interfaces dos brokers e valida os registos estáticos.

## Resultados esperados

| Subscritor | Broker | Publicações distintas |
|---|---|---:|
| `sub1` | `broker3` | 400 |
| `sub2` | `broker3` | 200 |
| `sub3` | `broker1` | 120 |
| `sub4` | `broker1` | 100 |
| `sub5` | `broker2` | 300 |
| `sub6` | `broker3` | 0 |

São geradas 600 publicações. As 80 de `east/station1/temperature` ficam no broker de origem no cenário estático. Nos registos, G1 pode ter repetições e G2 deve ter zero.

Com `--timed`, `sub6` liga ao `broker1`, pede `east/*` aos 12 s e cancela aos 17 s. As publicações correspondentes vêm de `pub3` e atravessam os dois saltos. A confirmação local antecede a instalação do interesse no broker de origem. Comparar o registo de `sub6` com a janela efetiva de `ANNOUNCE`/`WITHDRAW` e com as publicações em trânsito no momento do cancelamento.

Para analisar encaminhamento, filtrar por pares de IPs dos brokers e contar sequências distintas e retransmissões em cada direção. As capturas de ambos os extremos mostram cópias do mesmo envio. Contar cada envio na captura do broker emissor.

As configurações de referência estão em `config/`. Os registos e condições de cada ensaio arquivado estão em `<nome-do-ensaio>/results/`.

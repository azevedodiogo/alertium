# Teste da fase 3 no CORE

Usar o mesmo [topology.xml](../topology.xml), no CORE em Docker, com as perdas e o atraso já configurados. Não são necessários novos nós ou ligações.

Montar o repositório e recolher os registos para validação numa pasta partilhada. As configurações usam `/tmp/tp2-<id>.log`; se `/tmp` estiver isolado por nó, substituir a chave `log` e os caminhos de validação pela pasta partilhada.

## Participantes

| Nó | Papel | Configuração |
| --- | --- | --- |
| `broker1` | `broker` | `broker.conf` |
| `pub1` | `publisher` | `publisher1.conf` |
| `pub2` | `publisher` | `publisher2.conf` |
| `pub3` | `publisher` | `publisher3.conf` |
| `sub1` | `subscriber` | `subscriber1.conf` |
| `sub2` | `subscriber` | `subscriber2.conf` |
| `sub3` | `subscriber` | `subscriber3.conf` |
| `sub4` | `subscriber` | `subscriber4.conf` |
| `sub5` | `subscriber` | `subscriber5.conf` |
| `sub6` | `subscriber` | `subscriber6.conf` |

Depois de iniciar a rede e confirmar a conectividade, preparar os comandos nos respetivos nós. Substituir `/caminho/TP2` pelo caminho dentro do contentor. Iniciar o broker, os seis subscritores e depois os três publicadores:

```sh
/caminho/TP2/run.sh <papel> --id <nó> --config /caminho/TP2/core-tests/phase-3/config/<configuração>
```

Os publicadores esperam 5 s após abrir a sessão e geram 520 publicações no total. O subscritor dura 35 s e o broker 40 s desde os respetivos arranques; iniciar os processos logo uns a seguir aos outros.

Aguardar o término de todos os participantes antes de executar a validação. O broker deve permanecer ativo durante as publicações e a recuperação das entregas pendentes.

## Resultados esperados

| Subscritor | Interesses | Publicações diferentes esperadas | Garantia efetiva |
| --- | --- | --- | --- |
| `sub1` | `north/*` e `north/station7/*` | 400 | G2 nas temperaturas; G1 na humidade, limitada pelo fluxo. |
| `sub2` | Temperatura de station7 | 200 | G1, apesar de o fluxo ser G2. |
| `sub3` | Temperatura de station7 | 200 | G2. |
| `sub4` | `south/*` | 120 | G2. |
| `sub5` | `north/station8/*` | 100 | G1. |
| `sub6` | `east/*` | 0 | Sem publicações correspondentes; não deve receber `DELIVER`. |

Em G1 podem existir mais linhas que publicações diferentes. Em G2, cada combinação de tópico e identificador aparece uma só vez. Comparar `sub2` e `sub3` mostra garantias diferentes para as mesmas publicações.

## Validação depois do ensaio

Depois de todos os participantes terminarem, executar a ferramenta separada onde os registos estejam acessíveis:

```sh
python3 /caminho/TP2/tools/validate.py \
  --validate-publisher pub1 /caminho/TP2/core-tests/phase-3/config/publisher1.conf /tmp/tp2-pub1.log \
  --validate-publisher pub2 /caminho/TP2/core-tests/phase-3/config/publisher2.conf /tmp/tp2-pub2.log \
  --validate-publisher pub3 /caminho/TP2/core-tests/phase-3/config/publisher3.conf /tmp/tp2-pub3.log \
  --validate-subscriber sub1 /caminho/TP2/core-tests/phase-3/config/subscriber1.conf /tmp/tp2-sub1.log \
  --validate-subscriber sub2 /caminho/TP2/core-tests/phase-3/config/subscriber2.conf /tmp/tp2-sub2.log \
  --validate-subscriber sub3 /caminho/TP2/core-tests/phase-3/config/subscriber3.conf /tmp/tp2-sub3.log \
  --validate-subscriber sub4 /caminho/TP2/core-tests/phase-3/config/subscriber4.conf /tmp/tp2-sub4.log \
  --validate-subscriber sub5 /caminho/TP2/core-tests/phase-3/config/subscriber5.conf /tmp/tp2-sub5.log \
  --validate-subscriber sub6 /caminho/TP2/core-tests/phase-3/config/subscriber6.conf /tmp/tp2-sub6.log
```

No ensaio normal, os seis subscritores devem apresentar `PASS`, com `missing=0`, `unexpected=0` e `G2_repeats=0`. Repetições G1 são contabilizadas e permitidas.

## Capturas e subscritor parado

Guardar uma captura na ligação r1–r2 com o filtro `tcp.port == 7310 || udp.port == 7311`. Verificar que os destinatários e o QoS correspondem à tabela. Para avaliar filtros sobrepostos, contar transmissões distintas e comparar com as receções de `PUBLISH` no broker: uma aceitação cria uma entrega por subscritor interessado. Uma retransmissão de `PUBLISH` por perda do seu ACK pode originar outra entrega com um novo identificador de transmissão; isso não é uma cópia causada por outro filtro. Retransmissões de `DELIVER` mantêm o mesmo identificador.

Num ensaio separado, parar `sub3` com `SIGSTOP` durante 7 s e retomar com `SIGCONT`, com publicações ainda em curso. Com `evict_after=5`, deve ser expulso; os restantes devem continuar a receber. O validador estático reportará mensagens em falta em `sub3`, o que deve ser interpretado com o instante de expulsão e a captura.

Os ensaios arquivados encontram-se nas pastas `01-fanout-guarantees/` e `02-independence/`; os registos e condições estão em `results/` dentro de cada ensaio.

O [lançador de ensaios](../../tools/README.md) coordena os dez participantes e recolhe as capturas na sessão CORE existente.

As configurações de referência estão em `config/`. Os registos e condições de cada ensaio arquivado estão em `<nome-do-ensaio>/results/`.

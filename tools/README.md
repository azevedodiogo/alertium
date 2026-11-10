# Ferramentas

Usam Python 3.10 ou superior. São ferramentas de ensaio e entrega; os três processos do projeto continuam a usar apenas `run.sh PAPEL --id ID --config CONFIG`.

## Registos

Depois de todos os participantes terminarem:

```sh
python3 /caminho/TP2/tools/validate.py --validate-publisher pub1 /caminho/pub.conf /caminho/pub.log --validate-subscriber sub1 /caminho/sub.conf /caminho/sub.log
```

Repetir as opções para incluir todos os participantes. A ferramenta aceita registos recolhidos noutra máquina e devolve `0` se passar, `1` se falhar ou `2` se os dados forem inválidos. A comparação automática exige subscrições estáticas e ativas durante todas as publicações. Não certifica ações `at`, expulsões ou fechos antecipados apenas pelos timestamps dos registos: é necessária evidência de quando o broker aceitou cada alteração.

## Condições da rede

Antes de abrir ou reiniciar a sessão CORE, editar as quatro ligações entre routers da mesma topologia:

```sh
python3 tools/core.py network --delay-ms 0 --loss 0
python3 tools/core.py network --delay-ms 50 --loss 0
python3 tools/core.py network --delay-ms 50 --loss 5
```

Cada comando substitui as condições do anterior em `core/topology.xml`; não cria outra topologia e não altera uma sessão já em execução. Atraso por sentido, em milissegundos; perdas em percentagem. Repetir o mesmo cenário nas três condições permite comparar ausência de perturbações, atraso e atraso com perdas. No fim, repor `50` e `5` se forem essas as condições pretendidas.

## Lançamento e capturas

Executar dentro do contentor CORE com uma sessão já iniciada, OSPF convergido, `vcmd`, `tcpdump`, `timeout` e Python disponíveis. O repositório e a pasta de resultados têm de estar montados no mesmo caminho absoluto em todos os nós e no terminal que lança o ensaio.

Confirmar os canais da sessão no contentor. O programa usa `<session-dir>/<nome-do-nó>`; se os sockets tiverem outros nomes, indicá-los com `--channel pub1=/caminho/socket`, repetindo para os restantes nós. A sintaxe segue o [comando vcmd do CORE](https://github.com/coreemu/core/blob/master/netns/vcmd_main.c).

```sh
python3 /caminho/TP2/tools/core.py run --phase 3 --session-dir /tmp/pycore.SESSAO --output /resultados/fase3-perdas --capture r1:eth0
```

Para as fases 1 e 2, usar `--phase 1` ou `--phase 2`: lançam broker1, sub1 e pub1 com as configurações de `core/`. A fase 3 usa os dez participantes de `core/phase3/`. As condições da rede são escolhidas antes, pelo comando `network`.

O lançador verifica acesso às configurações e conectividade, inicia as capturas antes das aplicações, lança broker/subscritores/publicadores sem intervenção manual e espera pelo término. Gera cópias das configurações com logs na pasta de resultados, valida-os no fim e guarda condições, PIDs e saídas de terminal. A pasta de resultados tem de ser nova para não misturar ensaios. As durações e `start_after` continuam a vir das configurações; os 5 s da fase 3 dão margem para estabelecer as subscrições, a confirmar na captura.

Repetir `--capture NÓ:INTERFACE` para recolher mais ligações, sobretudo na fase 4. A interface `r1:eth0` corresponde à ligação r1–r2 da topologia atual. Nos ensaios de pausas, usar os PIDs guardados para enviar `SIGSTOP`/`SIGCONT` no respetivo nó, ou os terminais CORE; interpretar as faltas com o instante de expulsão. O validador estático não transforma uma expulsão esperada num resultado positivo.

Estas ferramentas ainda precisam de ser executadas na instalação CORE em Docker do grupo. Ter o lançador preparado não constitui um ensaio realizado.

## Wireshark

Carregar `tools/protocols.lua` na pasta de plugins pessoais do Wireshark, ou usar:

```sh
tshark -X lua_script:tools/protocols.lua -r /resultados/fase3-perdas/r1-eth0.pcap -V
```

O dissector usa TCP 7310 e UDP 7311. Mostra operações, respostas, identificadores, comprimentos e QoS, incluindo o número cumulativo e a máscara dos ACKs de 9 bytes; trata fragmentação e várias mensagens SubControl no mesmo segmento. No `PUBLISH`, o QoS é informativo: o broker continua a confiar no `REGISTER`. Usar «Decode As» para portas diferentes. A validação no Wireshark/CORE permanece pendente.

## Entrega

```sh
python3 tools/package.py --turn 1 --group 1
python3 tools/package.py --turn 1 --group 1 --final
```

Substituir turno e grupo. O segundo comando exige `relatorio.pdf`. O ZIP contém `run.sh` e `src/` na raiz, além da documentação e ferramentas, sem `context/`, Git ou caches. Não substitui um arquivo existente. Os diagramas do dry run e os exemplos hexadecimais ficam para a preparação do relatório.

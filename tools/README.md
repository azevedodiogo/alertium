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

Cada comando substitui as condições do anterior em `core-tests/topology.xml`; não cria outra topologia e não altera uma sessão já em execução. Atraso por sentido, em milissegundos; perdas em percentagem. Repetir o mesmo cenário nas três condições permite comparar ausência de perturbações, atraso e atraso com perdas. No fim, repor `50` e `5` se forem essas as condições pretendidas.

## Lançamento e capturas

Executar dentro do contentor CORE com uma sessão já iniciada, OSPF convergido, `vcmd`, `tcpdump`, `timeout` e Python disponíveis. O repositório e a pasta de resultados têm de estar montados no mesmo caminho absoluto em todos os nós e no terminal que lança o ensaio.

Confirmar os canais da sessão no contentor. O programa usa `<session-dir>/<nome-do-nó>`; se os sockets tiverem outros nomes, indicá-los com `--channel pub1=/caminho/socket`, repetindo para os restantes nós. A sintaxe segue o [comando vcmd do CORE](https://github.com/coreemu/core/blob/master/netns/vcmd_main.c).

```sh
python3 /caminho/TP2/tools/core.py run --phase 3 --session-dir /tmp/pycore.SESSAO --output /resultados/fase3-perdas --capture r1:eth0
```

As fases 1 e 2 usam configurações próprias em `core-tests/phase-1/config/` e `core-tests/phase-2/config/`. A fase 3 usa `core-tests/phase-3/config/`. A [fase 4](../core-tests/phase-4/README.md) usa os três brokers e captura por omissão nas suas interfaces. Com `--phase 4 --timed`, o lançador valida os registos estáticos e deixa o registo de `sub6` para comparação com a captura. As condições da rede são escolhidas antes, pelo comando `network`.

O lançador verifica acesso às configurações e conectividade, inicia as capturas antes das aplicações, lança broker/subscritores/publicadores sem intervenção manual e espera pelo término. Gera cópias das configurações com logs na pasta de resultados, valida-os no fim e guarda condições, PIDs e saídas de terminal. A pasta de resultados tem de ser nova para não misturar ensaios. As durações e `start_after` continuam a vir das configurações; os 5 s da fase 3 dão margem para estabelecer as subscrições, a confirmar na captura.

Repetir `--capture NÓ:INTERFACE` para recolher mais ligações, sobretudo na fase 4. A interface `r1:eth0` corresponde à ligação r1–r2 da topologia atual. Nos ensaios de pausas, usar os PIDs guardados para enviar `SIGSTOP`/`SIGCONT` no respetivo nó, ou os terminais CORE; interpretar as faltas com o instante de expulsão. O validador estático não transforma uma expulsão esperada num resultado positivo.

## Gráficos Streamlit

A partir da raiz do repositório, com um ambiente virtual ativo:

```sh
python3 -m pip install -r tools/dashboard/requirements.txt
```

### Logs de entregas

```sh
python3 -m streamlit run tools/dashboard/logs_app.py --server.address 127.0.0.1
```

Indicar a pasta bruta de `tools/core.py run` ou a pasta `core-tests/phase-N/<ensaio>`. Neste último caso, as configurações vêm de `config/` na pasta da fase e os logs de `results/` dentro da pasta do ensaio. Mostra entregas esperadas e recebidas, faltas, entregas inesperadas e repetições G1/G2. Nos subscritores com ações `at`, apresenta as entregas distintas e as repetições observadas no log.

### Capturas entre brokers

```sh
python3 -m streamlit run tools/dashboard/app.py --server.address 127.0.0.1
```

Indicar a pasta do ensaio da fase 4 (capturas na raiz ou em `captures/`) com uma captura Ethernet IPv4 por broker, em `.pcap` ou `.pcapng`, com nomes como `broker1-eth0.pcap`. São usados os endereços e portas dos `brokerN.conf` do ensaio, ou os de `core-tests/phase-4/config/` quando esses ficheiros não estão presentes. Cada `FORWARD` é contado na captura do seu emissor e as sequências são comparadas no mesmo sentido da ligação.

Para estimar o tamanho dos mesmos envios em texto, a captura deve incluir as declarações TCP de IDs de tópicos. O mínimo seletivo é calculado quando estão disponíveis as configurações dos clientes de um ensaio estático. As medições de tráfego são lidas das capturas em ambos os casos.

As duas vistas preenchem a pasta `core-tests/phase-4/01-three-brokers` quando esta existe localmente. Os caminhos são locais à máquina que executa o Streamlit.

## Wireshark

Carregar `tools/protocols.lua` na pasta de plugins pessoais do Wireshark, ou usar:

```sh
tshark -X lua_script:tools/protocols.lua -r /resultados/fase3-perdas/r1-eth0.pcap -V
```

O dissector usa TCP 7310 e UDP 7311. Trata fragmentação e várias mensagens SubControl no mesmo segmento. Mostra a porta TCP anunciada por brokers, os subtipos de anúncio, `FORWARD` em texto e por IDs, e o número cumulativo e a máscara do ACK. Usar «Decode As» para portas diferentes.

## Entrega

```sh
python3 tools/package.py --turn 1 --group 1
python3 tools/package.py --turn 1 --group 1 --final
```

Substituir turno e grupo. O segundo comando inclui `report/report.pdf` como `relatorio.pdf` na raiz do ZIP. O ZIP contém `run.sh` e `src/` na raiz, além de `core-tests/` (topologia, configurações e evidências dos ensaios), documentação, ferramentas e testes automáticos, sem `context/`, Git ou caches. Não substitui um arquivo existente. Os diagramas de sequência e os exemplos de funcionamento dos protocolos encontram-se no relatório final.

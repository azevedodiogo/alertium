# Alertium

## Português

Este repositório destina-se ao Alertium, desenvolvido no âmbito da unidade curricular de Comunicações por Computador. O projeto consiste num sistema distribuído de publicação e subscrição de alertas ambientais, implementado em Python, que permite distribuir informação de várias estações de monitorização de acordo com os interesses de cada subscritor.

A arquitetura é composta por três tipos de participantes. O publicador (`publisher`) gera alertas e publica-os em tópicos. O subscritor (`subscriber`) indica os tópicos que pretende acompanhar. O `broker` recebe as publicações, identifica os subscritores interessados e encaminha os alertas para os respetivos destinos. Os brokers partilham entre si os filtros de subscrição para encaminhar cada alerta apenas pelos caminhos que conduzem a subscritores interessados.

A comunicação é feita através de dois protocolos desenvolvidos para o projeto. O SubControl utiliza TCP para estabelecer sessões, registar fluxos de publicação e gerir subscrições. O EventCast utiliza UDP para transportar os alertas e as confirmações de receção. Para recuperar de perdas, o sistema recorre a retransmissões e ajusta o número de mensagens em trânsito de forma independente para cada destinatário.

Os tópicos estão organizados por região, estação e grandeza medida. Por exemplo, um subscritor pode acompanhar apenas a temperatura da estação 7 da região norte através de `north/station7/temperature` ou receber todos os alertas da região através de `north/*`. As subscrições podem ser adicionadas ou canceladas durante a execução.

O Alertium suporta dois níveis de qualidade de serviço. Em QoS 1, a perda de uma confirmação pode levar o subscritor a registar a mesma publicação mais do que uma vez. Em QoS 2, o subscritor reconhece as repetições, volta a confirmar a receção e regista a publicação apenas uma vez durante a execução.

O projeto inclui uma bateria de testes automáticos, ensaios no emulador de redes CORE e duas aplicações em Streamlit para analisar os registos de entrega e o tráfego entre brokers.

Made with ❤️ by Diogo Azevedo, Bruno Magalhães & Vera Almeida

---

## English

This repository is intended for Alertium, developed as part of the Computer Communications course. The project is a distributed publish-subscribe system written in Python that delivers environmental alerts from multiple monitoring stations according to each subscriber’s interests.

The architecture consists of three types of participants. The `publisher` generates alerts and publishes them to topics. The `subscriber` selects the topics it wants to follow. The `broker` receives publications, identifies interested subscribers and forwards alerts to them. When multiple brokers are connected, they share subscription filters to forward alerts only along routes that lead to interested subscribers.

The system uses two protocols developed for the project. SubControl runs over TCP to establish sessions, register publication streams and manage subscriptions. EventCast carries alerts and acknowledgements over UDP. To recover from packet loss, the system retransmits messages and adjusts the number of messages in flight independently for each destination.

Topics are organised by region, station and measurement. For example, a subscriber can monitor temperature at station 7 in the northern region through `north/station7/temperature` or receive all alerts from that region through `north/*`. Subscribers can add or cancel subscriptions at runtime.

Alertium supports two quality of service levels. With QoS 1, a lost acknowledgement can cause a subscriber to log the same publication more than once. With QoS 2, the subscriber recognises duplicates, acknowledges them again and logs the publication only once during a run.

The project includes an automated test suite, experiments in the CORE network emulator and two Streamlit applications for analysing delivery logs and traffic between brokers.

Made with ❤️ by Diogo Azevedo, Bruno Magalhães & Vera Almeida

---

## Comandos - Commands

### Execução - Execution

[PT] O Alertium requer Linux e Python 3.10 ou superior. Pode executar o `broker`, o `subscriber` e o `publisher` através do `run.sh` na raiz do projeto. Os três programas utilizam apenas a biblioteca padrão do Python.

[EN] Alertium requires Linux and Python 3.10 or later. You can run the `broker`, `subscriber` and `publisher` using `run.sh` from the project root. All three programs use only the Python standard library.

```bash
./run.sh <broker|subscriber|publisher> --id <id> --config <config>
```

[PT] Para executar os exemplos seguintes, monte o repositório no contentor Docker do CORE, abra a [topologia](core-tests/topology.xml), inicie a sessão e aguarde pela convergência do OSPF. Prepare os comandos nos terminais dos respetivos nós e execute-os pela ordem indicada, com pouco intervalo entre eles, uma vez que os processos terminam automaticamente.

[EN] To run the following examples, mount the repository inside the CORE Docker container, open the [topology](core-tests/topology.xml), start the session and wait for OSPF to converge. Prepare the commands in the corresponding node terminals and run them in the order shown, one shortly after the other, as the processes stop automatically.

### Broker

[PT] Inicie o broker no nó `broker1`. O ficheiro de configuração define o endereço IP, as portas TCP e UDP, a duração da execução e o tempo que o broker aguarda por confirmações de entregas pendentes antes de desligar um subscritor.

[EN] Start the broker on node `broker1`. The configuration file specifies the IP address, TCP and UDP ports, runtime and the timeout for removing subscribers that stop acknowledging pending deliveries.

```bash
./run.sh broker --id broker1 --config core-tests/phase-1/config/broker.conf
```

### Subscritor - Subscriber

[PT] Com o broker em execução, inicie o subscritor no nó `sub1`. Neste exemplo, o subscritor utiliza o filtro `north/*` para receber todos os alertas da região norte e guarda as entregas em `/tmp/tp2-sub1.log`.

[EN] With the broker running, start the subscriber on node `sub1`. In this example, the subscriber uses the `north/*` filter to receive all alerts from the northern region and logs deliveries to `/tmp/tp2-sub1.log`.

```bash
./run.sh subscriber --id sub1 --config core-tests/phase-1/config/subscriber.conf
```

### Publicador - Publisher

[PT] Inicie o publicador no nó `pub1` logo após o arranque do subscritor. O publicador envia 200 alertas de temperatura no tópico `north/station7/temperature`, a um ritmo de 20 por segundo, e regista as publicações em `/tmp/tp2-pub1.log`.

[EN] Start the publisher on node `pub1` immediately after starting the subscriber. The publisher sends 200 temperature alerts to the `north/station7/temperature` topic at a rate of 20 per second and logs publications to `/tmp/tp2-pub1.log`.

```bash
./run.sh publisher --id pub1 --config core-tests/phase-1/config/publisher.conf
```

[PT] Consulte o [guia do CORE](core-tests/README.md) para configurar o atraso e as perdas ou executar o [cenário com três brokers](core-tests/phase-4/README.md).

[EN] See the [CORE guide](core-tests/README.md) to configure delay and packet loss or run the [three-broker scenario](core-tests/phase-4/README.md).

### Testes - Tests

[PT] Em Linux, pode executar os testes automáticos sem iniciar o CORE. Os testes de encaminhamento utilizam três endereços de loopback (`127.0.0.1`, `127.0.0.2` e `127.0.0.3`), um por broker.

[EN] On Linux, you can run the automated tests without starting CORE. The routing tests use three loopback addresses (`127.0.0.1`, `127.0.0.2` and `127.0.0.3`), one per broker.

```bash
python3 -B -m unittest discover -s tests -v
```

[PT] Para verificar as 200 entregas do ensaio sem perdas da fase 1, compare os registos do publicador e do subscritor incluídos no repositório.

[EN] To verify all 200 deliveries from the phase 1 experiment without packet loss, compare the publisher and subscriber logs included in the repository.

```bash
python3 -B tools/validate.py \
  --validate-publisher pub1 core-tests/phase-1/config/publisher.conf core-tests/phase-1/01-no-loss/results/pub1.log \
  --validate-subscriber sub1 core-tests/phase-1/config/subscriber.conf core-tests/phase-1/01-no-loss/results/sub1.log
```

### Análise de resultados - Results analysis

[PT] Para explorar os resultados em Streamlit, crie e ative um ambiente virtual e instale as dependências das duas aplicações.

[EN] To explore the results in Streamlit, create and activate a virtual environment and install the dependencies for both applications.

```bash
python3 -m venv .venv-dashboard
. .venv-dashboard/bin/activate
python3 -m pip install -r tools/dashboard/requirements.txt
```

[PT] Para comparar as entregas esperadas e recebidas e identificar publicações em falta ou repetidas, abra a aplicação de análise de registos.

[EN] To compare expected and actual deliveries and identify missing or duplicate publications, open the log analysis application.

```bash
python3 -m streamlit run tools/dashboard/logs_app.py --server.address 127.0.0.1
```

[PT] Para analisar o tráfego e as retransmissões entre brokers, abra a aplicação de análise de capturas. Pode usar a pasta `core-tests/phase-4/01-three-brokers` em ambas as aplicações.

[EN] To inspect traffic and retransmissions between brokers, open the packet capture analysis application. You can use the `core-tests/phase-4/01-three-brokers` directory in both applications.

```bash
python3 -m streamlit run tools/dashboard/app.py --server.address 127.0.0.1
```

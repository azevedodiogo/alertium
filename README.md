# Alertium

Sistema de publicação e subscrição de alertas ambientais. Requer Linux e Python 3.10 ou superior.

## Correr no CORE

Abrir a [topologia](core-tests/topology.xml) no CORE em Docker, iniciar a sessão e esperar pela convergência do OSPF. A partir da raiz do repositório, executar cada comando no terminal do nó indicado, pela ordem abaixo.

```sh
# broker1
./run.sh broker --id broker1 --config "$PWD/core-tests/phase-1/config/broker.conf"

# sub1
./run.sh subscriber --id sub1 --config "$PWD/core-tests/phase-1/config/subscriber.conf"

# pub1
./run.sh publisher --id pub1 --config "$PWD/core-tests/phase-1/config/publisher.conf"
```

Consultar o [guia do CORE](core-tests/README.md) para outros cenários, capturas e validação dos registos.

## Correr os testes

```sh
python3 -B -m unittest discover -s tests -v
```

## Ver os resultados em Streamlit

Instalar as dependências num ambiente virtual ativo.

```sh
python3 -m pip install -r tools/dashboard/requirements.txt
```

Executar o comando da vista pretendida e selecionar a pasta do ensaio na aplicação. [Formatos aceites](tools/README.md#gráficos-streamlit)

```sh
# Logs de entregas
python3 -m streamlit run tools/dashboard/logs_app.py --server.address 127.0.0.1

# Capturas entre brokers
python3 -m streamlit run tools/dashboard/app.py --server.address 127.0.0.1
```

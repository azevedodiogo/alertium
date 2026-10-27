# CC — TP2

Implementação da fase 1: um broker, sessões SubControl/TCP e publicações EventCast/UDP, com threads e sem dependências externas. Requer Python 3.10 ou superior num sistema Linux.

## Executar

Na raiz do projeto, abrir três terminais e executar os comandos pela ordem indicada:

```sh
./run.sh broker --id broker1 --config "$PWD/examples/phase1/broker.conf"
```

```sh
./run.sh subscriber --id sub1 --config "$PWD/examples/phase1/subscriber.conf"
```

```sh
./run.sh publisher --id pub1 --config "$PWD/examples/phase1/publisher.conf"
```

Iniciar os clientes logo após o broker. O exemplo publica cinco leituras. Os processos terminam automaticamente e escrevem `/tmp/tp2-pub1.log` e `/tmp/tp2-sub1.log`.

O `run.sh` pode ser invocado por caminho absoluto a partir de outra diretoria. O caminho passado a `--config` e o caminho `log` devem ser absolutos.

## Verificar

```sh
python3 -B -m unittest discover -s tests -v
```

Os testes usam apenas sockets locais e processos temporários. A topologia e as instruções para a VM estão em [examples/core](examples/core/README.md).

## Documentação

As decisões e os formatos dos protocolos estão em [phases](phases/README.md).

As retransmissões sob perdas e a expulsão por `evict_after` ficam para a fase 2. As ligações entre brokers ficam para a fase 4. A validação real no CORE ainda está pendente.

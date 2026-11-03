# CC — TP2

Implementação da fase 1: um broker, sessões SubControl/TCP e publicações EventCast/UDP, com threads e sem dependências externas. Requer Python 3.10 ou superior num sistema Linux.

## Executar

Executar os três papéis nos respetivos nós da topologia CORE, seguindo as [instruções e configurações](core/README.md). O exemplo publica dez leituras.

O `run.sh` pode ser invocado por caminho absoluto a partir de outra diretoria. O caminho passado a `--config` e o caminho `log` devem ser absolutos.

## Verificar

```sh
python3 -B -m unittest discover -s tests -v
```

Os testes automáticos usam apenas sockets locais e processos temporários. A validação na rede do enunciado é feita no CORE.

## Documentação

As decisões e os formatos dos protocolos estão em [phases](phases/README.md).

As retransmissões sob perdas e a expulsão por `evict_after` ficam para a fase 2. As ligações entre brokers ficam para a fase 4. A validação real no CORE ainda está pendente.

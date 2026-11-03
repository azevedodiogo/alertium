# CC — TP2

Implementação das fases 1 a 3: um broker, sessões SubControl/TCP e EventCast/UDP com retransmissões adaptativas, janela de 32 mensagens por destinatário, expulsão por `evict_after` e entregas G1/G2 para vários subscritores. Usa threads e não tem dependências externas. Requer Python 3.10 ou superior num sistema Linux.

## Executar

Executar os três papéis nos respetivos nós da topologia CORE, seguindo as [instruções e configurações](core/README.md). O exemplo publica 200 leituras G1 numa rede com perdas e atraso.

O cenário da [fase 3](core/phase3/README.md) usa os três publicadores e seis subscritores da mesma topologia, com filtros e garantias diferentes e validação no fim do broker.

O `run.sh` pode ser invocado por caminho absoluto a partir de outra diretoria. O caminho passado a `--config` e o caminho `log` devem ser absolutos.

## Verificar

```sh
python3 -B -m unittest discover -s tests -v
```

Os testes automáticos usam apenas sockets locais e processos temporários. A validação na rede do enunciado é feita no CORE.

## Documentação

As decisões e os formatos dos protocolos estão em [phases](phases/README.md).

As regras e os testes de fiabilidade estão na [fase 2](phases/phase2/01-reliability.md). As ligações entre brokers ficam para a fase 4. A validação real no CORE ainda está pendente.

# CC — TP2

Implementação das fases 1 a 3: um broker, sessões SubControl/TCP e EventCast/UDP com ACKs cumulativos agrupados e máscara seletiva, Fast Retransmit, retransmissões adaptativas, Slow Start e AIMD com janela até 32 mensagens por destinatário, expulsão por `evict_after` e entregas G1/G2 para vários subscritores. Usa threads e não tem dependências externas. Requer Python 3.10 ou superior num sistema Linux.

## Executar

Executar os três papéis nos respetivos nós da topologia CORE, seguindo as [instruções e configurações](core/README.md). O exemplo publica 200 leituras G1 numa rede com perdas e atraso.

O cenário da [fase 3](core/phase3/README.md) usa os três publicadores e seis subscritores da mesma topologia, com filtros e garantias diferentes. A validação dos registos corre depois do ensaio, através de `tools/validate.py`.

O `run.sh` pode ser invocado por caminho absoluto a partir de outra diretoria. O caminho passado a `--config` e o caminho `log` devem ser absolutos.

## Verificar

```sh
python3 -B -m unittest discover -s tests -v
```

Os testes automáticos usam apenas sockets locais e processos temporários. A validação na rede do enunciado é feita no CORE.

Em `tests/`, `unit/` cobre componentes isolados, `protocols/` testa o SubControl e o EventCast, `integration/` verifica os cenários com vários participantes e `tooling/` cobre a validação dos registos. Os auxiliares partilhados estão em `support/`.

## Documentação

As decisões e os formatos dos protocolos estão em [phases](phases/README.md).

As regras e os testes de fiabilidade estão na [fase 2](phases/phase2/01-reliability.md). As ligações entre brokers ficam para a fase 4. A validação real no CORE ainda está pendente.

## Entrega

Gerar o arquivo com `python3 tools/package.py --turn TURNO --group GRUPO`. Fica em `dist/CC-TP2-PL<TURNO>-G<GRUPO>.zip`, com `run.sh` e `src/` diretamente na raiz. Na entrega final, acrescentar `--final`: exige e inclui `relatorio.pdf`. A pasta `context/` não entra no arquivo.

As [ferramentas de ensaio](tools/README.md) permitem configurar as ligações da topologia existente, lançar os processos no CORE, recolher capturas e validar os registos.

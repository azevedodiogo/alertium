# CC — TP2

Sistema de publicação e subscrição com SubControl/TCP e EventCast/UDP. Suporta um broker ou três brokers em linha, encaminhamento seletivo por interesses, entregas G1/G2, retransmissão seletiva e controlo de congestionamento por destino. Usa threads da biblioteca padrão. Requer Python 3.10 ou superior num sistema Linux.

## Executar

Executar os três papéis nos respetivos nós da topologia CORE, seguindo as [instruções e configurações](core-tests/README.md). O exemplo publica 200 leituras G1 numa rede com perdas e atraso.

O cenário da [fase 3](core-tests/phase-3/README.md) usa os três publicadores e seis subscritores da mesma topologia, com filtros e garantias diferentes. A validação dos registos corre depois do ensaio, através de `tools/validate.py`.

O cenário da [fase 4](core-tests/phase-4/README.md) liga os três brokers que já existem na topologia e distribui os clientes pelos três.

O `run.sh` pode ser invocado por caminho absoluto a partir de outra diretoria. O caminho passado a `--config` e o caminho `log` devem ser absolutos.

## Verificar

```sh
python3 -B -m unittest discover -s tests -v
```

Os testes automáticos usam apenas sockets locais e processos temporários. A validação na rede do enunciado é feita no CORE.

Em `tests/`, `unit/` cobre componentes isolados, `protocols/` testa o SubControl e o EventCast, `integration/` verifica os cenários com vários participantes e `tooling/` cobre a validação dos registos. Os auxiliares partilhados estão em `support/`.

## Documentação

As decisões e os formatos dos protocolos estão em [phases](phases/README.md).

As regras de fiabilidade estão na [fase 2](phases/phase2/01-reliability.md) e o encaminhamento entre brokers nas [decisões da fase 4](phases/phase4/02-decisions.md). Os [resultados no CORE](phases/phase4/03-results.md) incluem os registos de entrega e o tráfego por vizinhança.

## Entrega

Gerar o arquivo com `python3 tools/package.py --turn TURNO --group GRUPO`. Fica em `dist/CC-TP2-PL<TURNO>-G<GRUPO>.zip`, com `run.sh` e `src/` diretamente na raiz. Na entrega final, acrescentar `--final`: exige e inclui `relatorio.pdf`. A pasta `context/` não entra no arquivo. Os ensaios arquivados em `core-tests/` são incluídos, com configurações por fase e resultados por execução.

As [ferramentas de ensaio](tools/README.md) permitem configurar as ligações da topologia existente, lançar os processos no CORE, recolher capturas e validar os registos.

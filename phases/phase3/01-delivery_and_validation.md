# Entregas e validação

## Identificação e duplicados

- Uma publicação pertence a um tópico. O par `(tópico, identificador de publicação)` identifica-a nos dois registos: publicadores diferentes podem usar o mesmo número em tópicos diferentes.
- O subscritor guarda os pares já registados em QoS 2 até terminar a execução. Em QoS 1 não elimina repetições.
- Uma entrega nova em QoS 2 é escrita com flush, marcada como entregue e confirmada com ACK. Uma repetição recebe outro ACK, sem nova escrita.
- Mantém-se a confirmação simples; não se acrescenta um handshake ao EventCast. A recuperação após reinícios fica para a melhoria de persistência, depois dos requisitos obrigatórios.
- As filas, janelas e os temporizadores por destinatário mantêm a independência entre subscritores.

O broker guarda os filtros num dicionário por sessão. Em cada receção de `PUBLISH`, percorre os subscritores e os seus filtros, calcula o maior QoS correspondente e coloca uma única entrega na fila de cada subscritor interessado. A correspondência usa o tópico completo ou o prefixo anterior ao `*`, incluindo a barra, para distinguir `north/*` de tópicos em `northern/`.

## Validação dos registos

A validação corre automaticamente no fim do broker, depois de fechar as sessões e as threads. Compara os registos de publicadores e subscritores com as configurações e imprime no terminal mensagens em falta, entregas inesperadas, repetições permitidas em G1 e repetições proibidas em G2. Usa o QoS efetivo, incluindo filtros sobrepostos e o limite do fluxo.

Indicar no arranque do broker os participantes e os caminhos dos registos, usando caminhos absolutos:

```sh
/caminho/TP2/run.sh broker --id broker1 --config /caminho/TP2/core/broker.conf --validate-publisher pub1 /caminho/TP2/core/publisher.conf /caminho/pub1.log --validate-subscriber sub1 /caminho/TP2/core/subscriber.conf /caminho/sub1.log
```

Cada opção recebe `ID CONFIG LOG` e pode repetir-se para incluir mais participantes. Os registos devem estar acessíveis ao broker, por exemplo numa pasta partilhada no CORE em Docker. Configurar os tempos para que os clientes terminem antes do broker. A lógica está em `src/common/Validation.py`, para poder ser reutilizada na futura visualização.

O código de saída é `0` se passar, `1` se houver falhas nos registos e `2` se os dados de entrada forem inválidos. Sem estas opções adicionais, o programa mantém a invocação obrigatória e não executa a validação.

Esta validação pressupõe subscrições estáticas, estabelecidas antes das publicações e mantidas durante o ensaio. Configurações com ações `at` são recusadas: os registos, por si só, não mostram os instantes de aceitação das alterações. Ensaios com expulsão, fecho antecipado ou cancelamentos precisam de interpretar também o estado das sessões e as capturas.

Uma validação sem repetições G1 não prova que o recetor as aceita: é preciso provocar perda de ACKs nos testes. Os registos também não provam a independência das filas nem o número de datagramas enviados; essas propriedades exigem testes e capturas.

Os testes específicos de deduplicação, fan-out, seletividade e independência estão descritos na [validação da fase 3](02-tests.md).

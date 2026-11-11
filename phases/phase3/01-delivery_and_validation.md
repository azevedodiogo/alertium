# Entregas e validação

## Identificação e duplicados

- Uma publicação pertence a um tópico. O par `(tópico, identificador de publicação)` identifica-a nos dois registos: publicadores diferentes podem usar o mesmo número em tópicos diferentes.
- O subscritor guarda os pares já registados em QoS 2 até terminar a execução. Em QoS 1 não elimina repetições.
- Uma entrega nova em QoS 2 é escrita com flush, marcada como entregue e confirmada com ACK. Uma repetição recebe outro ACK, sem nova escrita.
- O broker não elimina `PUBLISH` repetidos, mesmo de fluxos G2: cada receção pode criar novas entregas. A deduplicação G2 fica no subscritor. Assim, preserva-se o comportamento G1 dos destinos cuja garantia é limitada pela subscrição; a otimização no broker continua adiada.
- **Limitação conhecida, aceite pelo professor:** uma publicação registada em G1 pode gerar outra linha quando chega pela primeira vez em G2. Só as entregas G2 consultam e atualizam o histórico; as seguintes repetições G2 não geram novas linhas. Os testes do professor não usam este caso.
- Mantém-se a confirmação simples; não se acrescenta um handshake ao EventCast. A recuperação após reinícios fica para a melhoria de persistência, depois dos requisitos obrigatórios.
- As filas, janelas e os temporizadores por destinatário mantêm a independência entre subscritores.

O broker guarda os filtros num dicionário por sessão. Usa os filtros ativos no momento de cada receção de `PUBLISH`, incluindo retransmissões, conforme confirmado pelo professor. Percorre os subscritores e os seus filtros, calcula o maior QoS correspondente e coloca uma única entrega na fila de cada subscritor interessado. A pesquisa é linear no número de subscritores e filtros, suficiente para a dimensão atual e simples de verificar. Uma trie poderá ser avaliada na fase 4, sem decisão de a implementar agora. A correspondência usa o tópico completo ou o prefixo anterior ao `*`, incluindo a barra, para distinguir `north/*` de tópicos em `northern/`.

## Validação dos registos

A validação corre depois de todos os participantes terminarem, através de `tools/validate.py`. Compara os registos com as configurações e imprime mensagens em falta, entregas inesperadas, repetições permitidas em G1 e repetições proibidas em G2. Usa o QoS efetivo, incluindo filtros sobrepostos e o limite do fluxo.

```sh
python3 /caminho/TP2/tools/validate.py --validate-publisher pub1 /caminho/TP2/core/publisher.conf /caminho/pub1.log --validate-subscriber sub1 /caminho/TP2/core/subscriber.conf /caminho/sub1.log
```

Cada opção recebe `ID CONFIG LOG` e pode repetir-se. Os registos recolhidos têm de estar acessíveis à ferramenta; o broker não precisa de os ler nem de terminar depois dos clientes. A lógica está em `tools/Validation.py`, para futura reutilização na visualização.

O código de saída é `0` se passar, `1` se houver falhas nos registos e `2` se os dados de entrada forem inválidos. A invocação dos três papéis mantém apenas os argumentos do contrato.

Esta validação pressupõe subscrições estáticas, estabelecidas antes das publicações e mantidas durante o ensaio. Configurações com ações `at` são recusadas: os registos, por si só, não mostram os instantes de aceitação das alterações. Ensaios com expulsão, fecho antecipado ou cancelamentos precisam de interpretar também o estado das sessões e as capturas.

Uma validação sem repetições G1 não prova que o recetor as aceita: é preciso provocar uma retransmissão, por exemplo perdendo o último ACK. Com confirmações cumulativas, uma confirmação posterior pode recuperar a anterior sem repetição. Os registos também não provam a independência das filas nem o número de datagramas enviados; essas propriedades exigem testes e capturas.

Os testes específicos de deduplicação, fan-out, seletividade e independência estão descritos na [validação da fase 3](02-tests.md).

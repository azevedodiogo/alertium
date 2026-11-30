# Implementação da fase 1

Este ficheiro descreve a base implementada na fase 1. As alterações posteriores de filas, retransmissão e expulsão estão documentadas na [fase 2](../phase2/01-reliability.md).

O sistema arranca pelo `run.sh`, lê a configuração, estabelece sessões TCP e entrega publicações por UDP através de um broker. Os registos das duas pontas usam o mesmo tópico e identificador de publicação.

## Decisões de implementação

| Decisão | Justificação |
| ------- | ------------ |
| Biblioteca padrão, sockets diretos e threads | Seguir a orientação do professor e tratar comunicações concorrentes sem instalação de pacotes. |
| Python 3.10 ou superior | Suportar as anotações de tipos usadas no código. |
| Locks no estado partilhado e eventos para notificações e paragem | Proteger sessões, filtros, identificadores, confirmações e registos contra acessos concorrentes. |
| Threads não daemon e `join` durante a terminação | Fechar os recursos e aguardar pelo término das threads antes de sair do processo. |
| `run.sh` resolve a sua diretoria e usa `exec` | Funcionar a partir de qualquer diretoria e manter o grupo de processos original. |
| Estado guardado em memória | A fase 1 não exige persistência das sessões. |
| Porta UDP dos clientes atribuída pelo sistema e anunciada no `OPEN` | Evitar conflitos e permitir ao broker responder pelo EventCast. |
| Identificador de publicação sequencial por publicador | Obter identificadores únicos entre os seus fluxos e preservá-los no encaminhamento. |
| Identificadores EventCast de 4 bytes, sem reutilização durante a execução | Manter os campos compactos e impedir colisões com publicações ou confirmações antigas. Não é exigido recuperar do esgotamento dos identificadores; mantém-se a proteção que impede ultrapassar o limite. |
| Conteúdo sintético `value=<identificador>` | Exercer o transporte sem depender de sensores ou bibliotecas. |
| Um envio por subscritor, com o maior QoS dos filtros correspondentes limitado pelo QoS do fluxo | Evitar cópias causadas por filtros sobrepostos. |
| Deduplicação apenas nas entregas com QoS 2 | Preservar os registos repetidos exigidos por G1. Não substitui a retransmissão necessária sob perdas. |
| Tempo Unix em milissegundos e flush por linha | Cumprir o formato e preservar linhas já escritas mesmo após `SIGKILL`. |
| Abrir cada registo em modo de escrita | Não misturar publicações e entregas de execuções anteriores. |
| Relógio monótono para prazos e agendamento | Evitar que ajustes do relógio do sistema alterem os intervalos. |

## Estado dos processos

| Processo | Estado principal |
| -------- | ---------------- |
| Publicador | Sessão, fluxos, próximo identificador e transmissões por confirmar pelo broker. |
| Subscritor | Sessão, filtros ativos e publicações já registadas em QoS 2. |
| Broker | Sessões, identificadores, endereços UDP, fluxos, filtros e entregas por confirmar. |

O broker identifica um emissor UDP pelo IP da sessão TCP e pela porta anunciada no `OPEN`. A sessão tem de estar aberta e o fluxo registado antes de aceitar a publicação. A flag de `PUBLISH` transporta o QoS para leitura nas capturas, mas o broker usa o valor do registo. O formato de `FORWARD` é reconhecido, mas as sessões e o encaminhamento entre brokers ficam para a fase 4.

## Threads e sincronização

- O broker aceita ligações numa thread e cria uma thread de leitura por sessão TCP, além da thread de receção UDP.
- O publicador executa cada fluxo numa thread. Os clientes recebem TCP e UDP em threads separadas.
- Um lock protege os dados do broker. O encaminhamento usa uma cópia dos destinatários e realiza os envios fora desse lock.
- Cada sessão tem locks para o estado, a serialização de pedidos e a escrita TCP. A thread de leitura continua a responder enquanto outra espera pela confirmação de um pedido.
- O EventCast protege as janelas por destinatário e a agenda de prazos. Cada janela possui as suas filas e transmissões pendentes. O Logger protege a escrita e o flush de cada linha.
- A paragem usa eventos. O fecho TCP usa `shutdown` para desbloquear leituras. A thread UDP termina antes de o seu socket ser fechado.

## Configuração e execução

O contrato de execução é `./run.sh <broker|publisher|subscriber> --id <id> --config <caminho absoluto>`. O script pode ser invocado por caminho absoluto a partir de qualquer diretoria.

A configuração usa `chave = valor`, com comentários iniciados por `#`. As chaves obrigatórias não têm valores por omissão e as entradas repetidas formam listas. O caminho `log` também tem de ser absoluto e a sua diretoria já deve existir.

- `duration` e `at` contam desde o início do processo. `start_after` conta desde a aceitação da sessão.
- Os fluxos publicam independentemente à taxa `rate`, até atingir `count`.
- Depois da última publicação, o publicador espera confirmações até ao máximo de `drain`. Termina antes quando todas chegam.
- As entradas `at` são executadas por instante, preservando a ordem do ficheiro em caso de empate.
- Subscrições repetidas do mesmo filtro usam sempre o maior QoS, no arranque e durante a execução. Para baixar o QoS, é necessário cancelar e subscrever novamente; a regra afeta novas entregas.
- As entregas já pendentes mantêm o QoS original; atualizar uma subscrição não altera o QoS dessas entregas.
- Ao cancelar, o broker remove da fila as entregas ainda não enviadas sem correspondência nos filtros restantes. As já enviadas mantêm-se até confirmação para não deixar lacunas na sequência cumulativa. O subscritor também descarta datagramas atrasados sem interesse ativo.
- Retirar um fluxo ou fechar o publicador não elimina as entregas já aceites pelo broker para os subscritores.
- Um registo repetido com o mesmo QoS é aceite. Alterar o QoS de um fluxo registado é recusado; é necessário `UNREGISTER` antes de voltar a registar com outro QoS. Retirar um fluxo ou filtro já ausente é aceite.

## Registos

Publicador e subscritor escrevem uma linha por publicação ou entrega:

```text
<timestamp_ms> <id> <topico> <message_id>
```

`timestamp_ms` é o tempo Unix em milissegundos; `id` é o argumento `--id` de quem escreve. O tópico e o identificador de publicação mantêm-se entre as duas pontas. Cada linha é imediatamente escrita com flush. O broker não produz ficheiro de registo.

## Prazos e término

Estes valores são decisões da implementação, não valores impostos pelo enunciado. Estão definidos em `src/protocols/subcontrol/session.py`.

| Prazo interno | Valor | Justificação |
| ------------- | ----- | ------------ |
| Ligação inicial ao broker | 5 s | Dar margem ao arranque simultâneo dos processos e ao estabelecimento TCP numa rede com atraso e perdas, sem esperar indefinidamente. Todas as tentativas partilham este prazo. |
| Intervalo entre tentativas iniciais | 50 ms | Voltar a tentar rapidamente quando o broker ainda não está disponível, evitando um ciclo contínuo de tentativas. |
| Resposta a um pedido SubControl | 5 s | Permitir que o destino processe o pedido e que o TCP recupere perdas. É um prazo separado do estabelecimento TCP, incluindo para `OPEN`. |
| Espera máxima pelo fecho na terminação do processo | 1 s | Tentar o fecho ordenado sem prolongar a terminação se o outro participante não responder. Fica abaixo da margem de 5 s entre `SIGTERM` e `SIGKILL` prevista no contrato. |
| Polling de leitura, aceitação e envio após ligação | 100 ms | Limitar o bloqueio dos sockets para verificar regularmente a paragem, sem um ciclo contínuo de consultas. Não é um prazo de inatividade da sessão. |

Os valores exatos são escolhas iniciais, não resultados de uma medição que demonstre serem ótimos. A validação no CORE deve confirmar a sua adequação. Os prazos de ligação e resposta toleram esperas da rede; o de fecho limita a terminação; os intervalos curtos controlam a frequência de novas tentativas e verificações.

Uma leitura ou aceitação sem dados volta a esperar após os 100 ms. Esse intervalo permite verificar a paragem e não expira a sessão. No broker, as sessões são fechadas em paralelo para que o tempo de terminação não cresça um segundo por cliente.

As tentativas iniciais permitem arrancar os três papéis em paralelo. Não existe reconexão automática após uma sessão estabelecida ser perdida. Estes prazos são valores iniciais a avaliar nas fases seguintes.

Perante fecho TCP, falha ou prazo de resposta esgotado, a sessão é encerrada e o estado associado é removido. A confirmação de `CLOSE` também fecha o socket TCP e liberta o estado da sessão, incluindo no fecho simultâneo. Não se retransmitem pedidos SubControl. O TCP trata da fiabilidade dos bytes. Uma mensagem binária impossível de interpretar encerra a ligação. Um pedido inválido interpretável recebe negação.

`SIGTERM` e `SIGINT` desencadeiam a terminação com o mesmo limite de espera pelo fecho. Não são criados processos desligados nem grupos de processos novos.

## Validação

Executar `python3 -B -m unittest discover -s tests -v`.

Os testes verificam arranque a partir de outra diretoria, portas configuráveis, arranque paralelo, entrega e registos, filtros sobrepostos, vários publicadores e subscritores, ações temporizadas, fecho simultâneo, `SIGTERM`, flush perante `SIGKILL`, codificação binária e acessos concorrentes de threads.

Um broker de teste verifica os bytes enviados pelo publicador, anuncia uma porta UDP e só aceita `OPEN` e `REGISTER` após confirmar que ainda não recebeu publicações. Os testes dos cabeçalhos cobrem os bits de QoS, campos reservados, fragmentação e concatenação TCP, mensagens truncadas, comprimentos UTF-8, identificadores de 32 bits e o limite UDP.

Os testes de rede usam loopback. A topologia XML é verificada estruturalmente. A validação inclui identificadores e registos escritos por várias threads, confirmações UDP concorrentes e fecho durante o processamento de uma entrega.

Em 2026-11-03, os **28 testes passaram** em Linux com Python 3.12.3, incluindo o formato de `FORWARD` e o uso do QoS registado em vez da flag de `PUBLISH`.

A arquitetura pedida para a fase 1 na secção 6 do enunciado está descrita em [01-architecture.md](01-architecture.md) e no estado dos processos acima.

A topologia e as configurações estão em [core-tests](../../core-tests/README.md). O ensaio [sem perdas](../../core-tests/phase-1/01-no-loss/) foi realizado no CORE em Docker: 200 publicações geradas e 200 recebidas distintas, sem repetições. Os logs e as capturas estão em `results/` e `captures/` do ensaio.

## Limites históricos desta fase (antes das fases seguintes)

- Há ACKs UDP, mas ainda não há retransmissões sob perdas.
- `evict_after` é lido e validado. A expulsão por ausência de ACKs será implementada na fase 2.
- `peer` é lido. Configurações com vizinhos são recusadas explicitamente até à fase 4.
- Os resultados locais não demonstram ainda fiabilidade sob perdas nem concluem as fases 2 a 4.

## Melhorias futuras

- Implementar persistência apenas depois de concluir e validar os requisitos obrigatórios das quatro fases, conforme a orientação do professor.
- Usar Streamlit para apresentar gráficos de perdas e outros resultados dos testes, conforme a preferência do professor. A ferramenta de análise será separada do broker, publicador e subscritor, que continuam sem interface.

A contagem de testes acima é histórica, relativa ao fecho desta fase. O resultado final (114 testes aprovados) está nos [resultados da fase 4](../phase4/03-results.md).

# Arquitetura do código

O código separa os papéis em `nodes/`, os protocolos em `protocols/` e os serviços partilhados em `common/`. Os módulos usam nomes em `snake_case`, as classes usam `PascalCase` e o estado interno usa o prefixo `_`. Os identificadores estão em inglês. Cada classe, função e método tem um comentário breve em português com `#` antes da definição. Os registos de decisões estão em português.

| Módulo em `src/` | Responsabilidade |
|---|---|
| `__main__.py` | Ler argumentos, iniciar o papel e coordenar os sinais do processo. |
| `nodes/broker.py` | Gerir sessões e registos e encaminhar para os subscritores interessados. |
| `nodes/peering.py` e `nodes/peer_routes.py` | Gerir vizinhos, propagar alterações de interesse e escolher os próximos saltos. |
| `nodes/publisher.py` | Gerar publicações à taxa configurada e esperar pelo `drain`. |
| `nodes/subscriber.py` | Aplicar subscrições, registar entregas e eliminar repetições apenas em G2. |
| `common/config.py` | Ler e validar configurações imutáveis. |
| `protocols/subcontrol/messages.py` | Definir operações e mensagens SubControl e codificar/descodificar os seus bytes. |
| `protocols/subcontrol/peer_messages.py` | Codificar anúncios de interesse e declarações de IDs entre brokers. |
| `protocols/subcontrol/session.py` | Gerir sessões TCP e coordenar pedidos, respostas e fecho. |
| `protocols/eventcast/messages.py` | Codificar/descodificar datagramas EventCast e preparar dados reutilizáveis. |
| `protocols/eventcast/transport.py` | Gerir sockets UDP, threads, filas e execução dos prazos. |
| `protocols/eventcast/reliability.py` | Guardar janelas por destino, ACKs, RTO e congestionamento. |
| `protocols/eventcast/deadlines.py` | Agendar o próximo trabalho de cada destino através de uma heap. |
| `protocols/errors.py` | Definir o erro de protocolo partilhado pelos dois protocolos. |
| `common/topics.py` | Validar tópicos/filtros e indexar interesses para correspondência direta. |
| `common/topic_ids.py` | Manter associações hierárquicas entre IDs e tópicos por sentido de sessão. |
| `common/identifiers.py` | Validar identificadores de nó e segmentos de tópicos. |
| `common/logger.py` | Escrever o formato obrigatório, com flush por linha. |
| `common/runtime.py` | Supervisionar threads e coordenar a paragem. |

Cada processo usa threads da biblioteca padrão e sockets diretos. O broker tem uma thread de aceitação TCP, uma por sessão TCP e outra de expulsão. Cada EventCast tem uma thread de receção e outra de envio e temporizadores. O publicador acrescenta uma thread por fluxo.

O broker protege as alterações de encaminhamento e a inserção nas filas com o mesmo lock. Cada transporte protege o seu estado, mas chama a aplicação fora desse lock. As threads que esperam por confirmações não mantêm o lock global do broker. Os detalhes de fiabilidade estão na [fase 2](../phase2/01-reliability.md).

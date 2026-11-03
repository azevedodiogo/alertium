# Arquitetura do código

O código está organizado por papel, com os protocolos e utilitários partilhados em `common/` para evitar duplicação.

Os módulos de `src/` têm as seguintes responsabilidades:

| Ficheiro | Responsabilidade |
|---|---|
| `__main__.py` | Ler os argumentos e iniciar o papel escolhido com a configuração indicada. |
| `__init__.py` | Identificar os pacotes Python, tanto em `src/` como em `common/`. |
| `Broker.py` | Gerir sessões, fluxos e subscrições e encaminhar publicações. |
| `Publisher.py` | Gerar e enviar as publicações definidas na configuração. |
| `Subscriber.py` | Gerir subscrições e receber e registar entregas. |
| `common/Config.py` | Ler e validar os ficheiros de configuração. |
| `common/Messages.py` | Definir os campos comuns, validar tópicos e filtros e codificar e descodificar mensagens SubControl. |
| `common/SubControl.py` | Gerir as sessões, a comunicação de controlo sobre TCP e os prazos de resposta. |
| `common/EventCast.py` | Codificar e descodificar mensagens EventCast e transportar publicações e confirmações sobre UDP; a fase 2 acrescenta filas, retransmissões e RTO adaptativo. |
| `common/Logger.py` | Escrever os registos no formato obrigatório, com flush por linha. |
| `common/Runtime.py` | Coordenar a paragem, supervisionar as threads e aguardar o seu término. |

Cada processo usa threads da biblioteca padrão e sockets diretos.

- O broker tem uma thread para aceitar ligações TCP, uma por sessão TCP e outra para receber UDP.
- Cada cliente tem uma thread de receção TCP e outra de receção UDP.
- O publicador usa ainda uma thread por fluxo.

O estado partilhado é protegido por locks. As esperas por mensagens ou confirmações não mantêm o lock global do broker adquirido.

Na [fase 2](../phase2/01-reliability.md), cada EventCast passa a ter também uma thread de envio e retransmissão; o broker acrescenta uma thread de verificação de `evict_after`.

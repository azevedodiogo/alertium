# Validação da fase 3

Executar `python3 -B -m unittest discover -s tests -v`.

Em 2026-11-11 passaram **74 testes** em Linux: os 56 anteriores, oito dos ACKs cumulativos, sete do agrupamento de confirmações e três dos esclarecimentos do professor. As contagens nas fases anteriores são históricas.

Os três testes mais recentes verificam o maior QoS para filtros repetidos no arranque e nas ações temporizadas (incluindo cancelar e subscrever para baixar), um novo prazo de expulsão após 10 s sem pendentes e o registo de uma entrega G2 após uma G1 da mesma publicação. Os esclarecimentos estão em [respostas do professor](04-teacher_clarifications.md).

Os oito novos testes cobrem formato de 9 bytes, base zero e máscara, receções fora de ordem, janela limitada pela base cumulativa, ACKs inválidos ou repetidos, sequências por destino, cancelamentos, recuperação de uma confirmação perdida e retransmissão após perda do último ACK. Os sete testes de agrupamento verificam quantidade, temporizador para mensagens isoladas, prazo não adiado, exceções imediatas, independência por origem, fecho/descarte e redução dos datagramas ACK numa rajada sem retransmissões. As decisões estão em [ACKs cumulativos](../phase2/03-cumulative_ack.md).

Os testes usam sockets reais em loopback e descartam datagramas na saída para provocar retransmissões de forma reproduzível. Mantêm os testes das fases anteriores e do validador separado.

| Teste novo | Condições | Verificação |
| --- | --- | --- |
| Concorrência G2 | 100 entregas da mesma publicação por oito threads | Uma só linha no registo. |
| Identificadores iguais | Mesmo número de publicação em dois tópicos | As duas publicações são registadas. |
| Repetições G1 | 50 entregas repetidas | 50 linhas, sem guardar identificadores para deduplicação. |
| Falha de escrita | Escrita do registo falha antes de concluir | A publicação não fica marcada como entregue. |
| Fan-out sob perdas | Três publicadores, seis subscritores e fluxos G1/G2 | Todas as publicações esperadas chegam; G2 não repete registos. A aceitação de repetições G1 é verificada separadamente. |
| Subscritor sem ACKs | Janela cheia e fila num destino; outro subscritor G2 saudável | O saudável recebe antes da expulsão do outro e continua depois dela. |
| Validação após término | Processos separados, três subscritores e logs reais | A ferramenta separada valida os registos depois de todos terminarem. |
| Configurações CORE | Três publicadores e seis subscritores | Filtros, QoS, contagens e configurações válidos. |
| Timeout de ligação | Socket simulado cujo handshake exige 150 ms | A tentativa dispõe do prazo de ligação; só depois se aplica o polling de 100 ms. Não substitui um ensaio com atraso real. |

O ensaio de fan-out gera 57 publicações: 20 temperaturas G2 e 10 leituras de humidade G1 num publicador, 15 alertas G2 noutro e 12 temperaturas G2 num terceiro. Cada publicador perde o primeiro `PUBLISH` e o primeiro ACK; cada subscritor com interesse perde o primeiro `DELIVER` e o primeiro ACK.

Além dos registos, o teste observa os datagramas: verifica o QoS efetivo por destino, nenhuma entrega para o subscritor sem interesse, bytes constantes nas retransmissões e uma nova transmissão por subscritor interessado por cada receção aceite no broker. Assim, distingue repetições de fiabilidade de cópias causadas por filtros sobrepostos. Nos ACKs G2, confirma também que a linha já foi escrita e a publicação marcada como entregue.

O ensaio de independência publica 96 mensagens G2: o destino sem ACKs mantém 32 envios em trânsito e os restantes em fila. O saudável recebe as 96 antes de o outro ser expulso. Depois da expulsão, recebe ainda três publicações de outro tópico.

## CORE em Docker

As configurações e o procedimento estão em [core/phase3](../../core/phase3/README.md), usando a topologia existente. A validação real no CORE e as capturas permanecem pendentes; os testes locais não substituem essa evidência.

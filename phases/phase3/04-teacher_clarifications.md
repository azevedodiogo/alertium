# Esclarecimentos do professor

Respostas recebidas em 2026-11-11.

- **Fim de `drain`:** o publicador termina normalmente quando o prazo acaba, mesmo com pendentes. O broker mantém as entregas já aceites. A avaliação compara os registos: faltar um ACK não prova que a publicação não chegou, e a saída normal não justifica mensagens em falta. Os testes dão margem a um mecanismo correto.
- **`evict_after`:** conta apenas o tempo observado pelo broker, enquanto houver entregas pendentes. Se o ACK chegar depois do prazo, a expulsão é correta. Sem pendentes, o prazo fica desativado; a primeira entrega após um período inativo inicia um prazo novo. Nos testes, a diferença entre pausa e expulsão tem margem de segundos face ao RTT.
- **Mesmo filtro repetido:** mantém-se o maior QoS, limitado pelo fluxo na entrega, tanto nas entradas iniciais como nos pedidos durante a execução. Um novo `SUBSCRIBE` não reduz o QoS existente. Para baixar, é necessário `UNSUBSCRIBE` e depois `SUBSCRIBE`. Corrigiu-se esta regra no broker e nas ações temporizadas do subscritor.
- **G1 seguido de G2:** a garantia G2 só se aplica às entregas G2. Uma publicação registada em G1 pode voltar a ser registada na primeira entrega G2; as seguintes repetições G2 são eliminadas. Não se guarda histórico de publicações G1. O professor aceitou este comportamento como limitação conhecida a descrever no relatório.

Nos testes do professor, os QoS dos fluxos e dos filtros correspondentes são iguais. A implementação mantém a regra geral do enunciado, incluindo filtros repetidos e o limite do fluxo.

- **Publicações atrasadas e retransmissões:** contam os filtros ativos no momento em que o broker recebe a publicação. Aplica-se a mesma regra a cada receção, incluindo retransmissões. A implementação já segue este comportamento.
- **CORE em Docker:** aceite, mantendo a topologia e as condições pedidas no enunciado.
- **Comprimento total no SubControl:** o professor aceita acrescentar o campo de dois bytes proposto. Esta aprovação fica registada; o formato implementado continua sem comprimento total, até se decidir aplicar a alteração.
- **Python:** a versão mínima de Python 3.10 usada pelo projeto é aceite para a avaliação.

À data destes esclarecimentos, não restavam dúvidas pendentes.

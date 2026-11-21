### Fases

01. [Arquitetura do código](phase1/01-architecture.md): Organização dos módulos e da distribuição de responsabilidades na implementação.

02. [Cabeçalho do SubControl](phase1/02-subcontrol_header.md): Formato das mensagens de controlo, operações e respostas.

03. [Regras do SubControl](phase1/03-subcontrol_rules.md): Estados da sessão e fluxos normais entre clientes e um broker.

04. [Cabeçalho do EventCast](phase1/04-eventcast_header.md): Publicações, entregas e confirmações sobre UDP.

05. [Implementação da fase 1](phase1/05-implementation.md): Decisões de implementação, execução, testes e limitações.

06. [Fiabilidade da fase 2](phase2/01-reliability.md): Janela, filas, retransmissão adaptativa, ACKs e expulsão.

07. [Testes da fase 2](phase2/02-tests.md): Condições, resultados e validação pendente no CORE.

08. [Entregas e validação da fase 3](phase3/01-delivery_and_validation.md): Decisões de QoS 2 e comparação dos registos no fim do ensaio.

09. [Testes da fase 3](phase3/02-tests.md): Deduplicação, fan-out, seletividade e independência sob perdas.

10. [Revisão das fases 1 a 3](phase3/03-review.md): Correções e decisões após a revisão externa.

11. [ACKs cumulativos](phase2/03-cumulative_ack.md): Confirmação cumulativa, máscara seletiva e sequência por destinatário.

12. [Esclarecimentos do professor](phase3/04-teacher_clarifications.md): Regras de `drain`, expulsão, filtros repetidos e entregas G1/G2.

13. [Fast Retransmit](phase2/04-fast_retransmit.md): Deteção de lacunas por confirmações seletivas e retransmissão antes do timeout.

14. [Controlo de congestionamento](phase2/05-congestion_control.md): Slow Start, AIMD e recuperação independente por destinatário.

15. [Qualidade do código](phase3/05-code_quality.md): Nomenclatura, responsabilidades e eficiência sem mudar os mecanismos.

16. [Preparação da fase 4](phase4/01-plan.md): Sessões entre brokers, propagação de interesses e ensaios previstos.

17. [Decisões da fase 4](phase4/02-decisions.md): Encaminhamento, limites por vizinho, deduplicação e formatos entre brokers.

18. [Resultados da fase 4](phase4/03-results.md): Registos de entrega, capturas CORE e custo por ligação.

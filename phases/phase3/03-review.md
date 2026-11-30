# Revisão das fases 1 a 3

Decisões de 2026-11-05, após discussão da revisão externa.

- **Ligação TCP:** cada tentativa pode usar o tempo restante do prazo global de 5 s. O polling de 100 ms só começa depois de ligar. Um RTT de pelo menos 100 ms não pode ficar limitado por um timeout de ligação de 100 ms.
- **QoS em `PUBLISH`:** transporta o QoS do fluxo para permitir a leitura na captura. O broker continua a usar o `REGISTER` como autoridade, mesmo que o bit seja diferente.
- **Deduplicação G2:** mantém-se apenas no subscritor. Eliminar publicações à entrada do broker afetaria também destinos G1 de fluxos G2. Uma otimização por destinatário fica adiada. O comportamento G1 seguido de G2 foi aceite pelo professor em 2026-11-11, como limitação conhecida.
- **Validação:** passa para `tools/validate.py`, executado depois do ensaio. O broker deixa de conhecer os ficheiros dos clientes. Mantém-se a limitação explícita da validação estática; timestamps de logs não substituem instantes de aceitação das alterações no broker.
- **Justificações:** Documentam-se a retransmissão seletiva, a janela deslizante e o RTO. A pesquisa linear dos filtros foi posteriormente substituída por um índice de subscrições, permitindo identificar os destinatários através das três correspondências possíveis de cada tópico. Os identificadores de 32 bits chegam para os ensaios: a 1000/s esgotariam em cerca de 49,7 dias; não se acrescenta recuperação do esgotamento, conforme esclarecido com o professor. Na revisão de 2026-11-10, a sequência de transmissão passou a ser independente por destinatário, para permitir ACKs cumulativos.
- **Ensaios:** preparar comparação sem perturbações, com atraso e com atraso/perdas na topologia existente, lançamento coordenado, capturas por ligação e dissector. Os ensaios no CORE foram posteriormente realizados; ver os [resultados da fase 3](02-tests.md).
- **Entrega:** gerar o ZIP com `run.sh` e `src/` diretamente na raiz. O professor confirmou em 2026-11-11 que o requisito de Python 3.10 ou superior é aceite.
- **Relatório:** os diagramas de sequência e os exemplos de funcionamento dos protocolos encontram-se no relatório final. 
- **Persistência:** mantém-se como possibilidade de melhoria futura. A visualização dos resultados através de Streamlit foi posteriormente implementada em tools/dashboard/.

O professor aceitou em 2026-11-11 a proposta de acrescentar dois bytes de comprimento total ao SubControl. A aprovação está registada nos [esclarecimentos](04-teacher_clarifications.md); Na versão final, optou-se por manter o formato original, sem um campo de comprimento total.

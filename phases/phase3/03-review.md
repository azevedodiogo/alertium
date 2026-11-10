# Revisão das fases 1 a 3

Decisões de 2026-11-05, após discussão da revisão externa.

- **Ligação TCP:** cada tentativa pode usar o tempo restante do prazo global de 5 s. O polling de 100 ms só começa depois de ligar. Um RTT de pelo menos 100 ms não pode ficar limitado por um timeout de ligação de 100 ms.
- **QoS em `PUBLISH`:** transporta o QoS do fluxo para permitir a leitura na captura. O broker continua a usar o `REGISTER` como autoridade, mesmo que o bit seja diferente.
- **Deduplicação G2:** mantém-se apenas no subscritor. Eliminar publicações à entrada do broker afetaria também destinos G1 de fluxos G2. Uma otimização por destinatário exigiria esclarecer atualizações de subscrição; fica adiada.
- **Validação:** passa para `tools/validate.py`, executado depois do ensaio. O broker deixa de conhecer os ficheiros dos clientes. Mantém-se a limitação explícita da validação estática; timestamps de logs não substituem instantes de aceitação das alterações no broker.
- **Justificações:** documentam-se retransmissão seletiva, janela, RTO e pesquisa linear dos filtros. Os identificadores de 32 bits chegam para os ensaios: a 1000/s esgotariam em cerca de 49,7 dias; não se acrescenta recuperação do esgotamento, conforme esclarecido com o professor. Na revisão de 2026-11-10, a sequência de transmissão passou a ser independente por destinatário, para permitir ACKs cumulativos.
- **Ensaios:** preparar comparação sem perturbações, com atraso e com atraso/perdas na topologia existente, lançamento coordenado, capturas por ligação e dissector. A execução real no CORE continua pendente.
- **Entrega:** gerar o ZIP com `run.sh` e `src/` diretamente na raiz. Confirmar com o professor a disponibilidade de Python 3.10 ou superior.
- **Relatório:** diagramas de sequência e exemplos hexadecimais ficam para depois; as contagens antigas dos testes são históricas.
- **Persistência:** mantém-se como melhoria posterior aos requisitos obrigatórios, valorizada pelo professor. A visualização com Streamlit também fica para mais tarde.

A inclusão de comprimento total no SubControl fica registada em `context/doubts.md`, para esclarecer antes de alterar o formato.

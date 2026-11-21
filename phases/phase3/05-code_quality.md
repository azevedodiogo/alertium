# Qualidade do código

Revisão de 2026-11-20, preservando formatos binários, parâmetros, garantias e mecanismos dos protocolos.

## Nomes e responsabilidades

- Módulos Python em `snake_case` e classes em `PascalCase`. `publication_id` identifica os dados de ponta a ponta; `transmission_id` é a sequência por destinatário. O nome `message_id` mantém-se na especificação do registo obrigatório.
- Em `src/protocols/eventcast/`, `messages.py` trata os bytes, `reliability.py` trata as janelas e os estimadores, `transport.py` coordena o socket e as threads e `deadlines.py` agenda os prazos. A correspondência dos filtros fica em `src/common/topics.py`.
- Filas, sockets, locks e estado das sessões são internos. O transporte expõe operações como `send`, `send_many`, `acknowledge`, `drain` e `close`, além de contagens de leitura. O broker devolve cópias das subscrições para diagnóstico.
- Comentários breves em português descrevem as classes, funções e métodos. Dentro das definições, explicam sobretudo a sincronização e as regras menos evidentes no código.

## Eficiência

| Alteração | Efeito |
|---|---|
| Índice por filtro e por subscritor | Consultar apenas os três filtros possíveis de um tópico e percorrer os interessados, sem verificar todos os filtros de todos os clientes. O índice inverso permite limpar subscrições ao cancelar ou fechar. |
| Heap com um prazo ativo por destino | Visitar apenas destinos com trabalho; a thread pode esperar sem consultas periódicas quando está inativa. Entradas antigas são descartadas e compactadas para limitar a memória. |
| Filas e pendentes pertencem à janela do destino | Eliminar identificadores internos globais e consultas entre uma tabela global e conjuntos por destinatário. A sequência de transmissão continua atribuída apenas no primeiro envio. |
| Preparação única dos dados | Validar e codificar antes de enfileirar; no primeiro envio substituir apenas os quatro bytes da sequência. O fan-out partilha um modelo imutável por QoS, libertado depois da atribuição da sequência. |
| Contagem de confirmações com bits | Atualizar os indícios de Fast Retransmit em tempo linear na janela, em vez de comparar cada pendente com cada confirmação. Os deslocamentos são relativos à janela, mesmo perto do limite de 32 bits. |
| Correspondência partilhada | Subscritor e validador também consultam os três filtros possíveis, mantendo a mesma regra de maior QoS. |

O índice troca alguma memória adicional por encaminhamento mais barato e é limpo quando deixa de haver interesses. A agenda altera a forma de executar os prazos, não os seus valores. As regras de Slow Start, AIMD, ACKs, Karn, backoff, cancelamento e expulsão mantêm-se.

## Verificação

Mantêm-se os testes de bytes, sessões, perdas, pausas e G1/G2. Os testes adicionais comparam o índice com a pesquisa linear durante alterações de subscrição e a atualização dos ACKs com a versão por comparações, incluindo sequências perto do máximo. Verificam também isolamento das cópias de diagnóstico, reutilização de bytes no fan-out e cancelamento, substituição e memória da agenda.

Num microensaio local sem sockets, com 1 000 subscritores, oito filtros por subscritor e um interessado, 100 decisões de encaminhamento passaram de cerca de 138 ms para 0,16 ms (mediana de cinco execuções). Mede apenas a seleção de destinatários com um transporte simulado; não representa o desempenho de ponta a ponta nem substitui os ensaios no CORE.

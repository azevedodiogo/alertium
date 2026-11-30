# Fast Retransmit

Decisões de 2026-11-20, a partir do mecanismo apresentado nos slides de Transporte, página 48 do PDF (slide 47).

## Deteção de perdas

Uma transmissão ainda não confirmada pode ser retransmitida antes do timeout quando o destinatário confirma **três transmissões posteriores distintas**. O limiar é `FAST_RETRANSMIT_THRESHOLD=3` em `src/protocols/eventcast/reliability.py`.

Exemplo: chegaram `1`, `2`, `4`, `5` e `6`. As confirmações de `4`, `5` e `6` fornecem três indícios de que falta `3`, permitindo retransmiti-la sem esperar pelo seu prazo.

Os slides usam três ACKs duplicados para detetar a lacuna. Adaptámos a regra à máscara seletiva existente: contam novas transmissões confirmadas, não pacotes ACK. Um único ACK que confirme três transmissões posteriores pode ser suficiente. Repetir o mesmo ACK não acrescenta indícios nem provoca novos envios. A revisão de qualidade usa operações sobre uma máscara limitada às 32 posições para contar novas confirmações posteriores, preservando a regra e evitando comparar todos os pares de pendentes.

## Envio e proteção contra repetições

- O estado é independente por destino e por transmissão pendente. Cada nova confirmação conta uma vez para as lacunas anteriores desse destino. Várias lacunas podem ser detetadas no mesmo ACK.
- A thread de receção marca o pedido de retransmissão e acorda a thread de envio. Os dados continuam a ser enviados pela thread de envio existente, com os mesmos bytes e identificadores.
- Cada transmissão pode ter, no máximo, **uma retransmissão antecipada**: só se aplica enquanto ainda tem um único envio. Mais ACKs, mesmo com novos indícios, não repetem a tentativa antecipada. Depois de qualquer retransmissão, a recuperação seguinte depende do temporizador.
- Se a confirmação chegar antes de a thread executar a tentativa antecipada, o pendente é removido e não se retransmite. O fecho ou descarte também elimina o pedido.
- Mantém-se a validação do endereço do ACK e dos números já enviados. Confirmações inválidas não contam como indícios.

## Relação com os temporizadores

A retransmissão antecipada mantém o intervalo de espera dessa transmissão e inicia um novo prazo a partir do reenvio. Não altera o RTT estimado nem aplica backoff. Se esse prazo expirar, mantém-se a recuperação normal por timeout, duplicando o intervalo até ao limite de 2 s. Se o prazo já tiver expirado quando a thread trata o pendente, aplica-se a retransmissão por timeout.

A regra de Karn continua a excluir amostras ambíguas, incluindo confirmações de retransmissões antecipadas. A tentativa antecipada não reinicia `evict_after`: só novas confirmações de pendentes constituem progresso.

Não se altera o cabeçalho, a janela de 32 posições, o agrupamento de ACKs ou as regras G1/G2. Esta revisão não acrescentou Fast Recovery. A revisão seguinte adiciona [controlo de congestionamento](05-congestion_control.md): uma perda rápida reduz a janela e, se já existir recuperação por timeout nesse destino, o reenvio antecipado aguarda a confirmação da transmissão em recuperação.

## Limites e validação

Com menos de três confirmações posteriores, ou se os ACKs se perderem, continua a haver recuperação pelo timeout. Reordenação suficientemente grande também pode provocar uma retransmissão antecipada desnecessária; o limiar de três reduz esse risco, mas não o elimina. Em G1, uma repetição que chegue à aplicação é registada; em G2, mantém-se a deduplicação no subscritor.

Os testes em `tests/protocols/test_fast_retransmit.py` verificam recuperação antes do timeout nos dois saltos, Karn, bytes constantes, indícios distintos, um ACK com várias confirmações, proteção contra retransmissões contínuas, várias lacunas, isolamento por destino, ACKs inválidos, confirmação antes do reenvio e recuperação por timeout se a tentativa antecipada se perder. Os ensaios e as capturas no CORE estão disponíveis na [validação da fase 2](02-tests.md).

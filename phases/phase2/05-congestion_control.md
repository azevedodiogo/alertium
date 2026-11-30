# Controlo de congestionamento

Decisões de 2026-11-20, inspiradas em Slow Start e AIMD dos slides de Transporte, páginas 56–60 do PDF.

## Janela por destinatário

Cada `SendWindow` tem um `CongestionControl`, com janela `cwnd`, limiar `ssthresh` e limite da recuperação em curso. Os valores iniciais são `INITIAL_CWND=1` e `INITIAL_SSTHRESH=16` em `src/protocols/eventcast/reliability.py`.

A janela é medida em datagramas. Um datagrama inicial é uma escolha conservadora alinhada com o exemplo dos slides; o limiar inicial de 16 é metade da janela máxima de 32, permitindo crescimento rápido seguido de uma fase mais cautelosa. São valores internos definidos pela implementação, não valores impostos pelo enunciado.

Uma nova transmissão só pode sair da fila se houver lugar em ambos os limites:

- O número seguinte tem de caber nas 32 posições após a base cumulativa, para continuar representável na máscara seletiva.
- O número de transmissões ainda por confirmar tem de ser inferior à parte inteira de `cwnd`, com mínimo de um e máximo de 32.

As confirmações seletivas retiram pendentes do segundo limite, mas não permitem ultrapassar o primeiro. Cada destino tem estado independente. O descarte completo de uma sessão elimina também o seu estado de congestionamento.

## Crescimento e perdas

| Situação | Regra |
| --- | --- |
| Slow Start: `cwnd < ssthresh` | Aumentar `cwnd` em um por transmissão nova confirmada. Com a janela ocupada, o crescimento é aproximadamente exponencial por RTT. |
| Congestion Avoidance: `cwnd >= ssthresh` | Aumentar `cwnd` em `1/cwnd` por transmissão nova confirmada, aproximadamente um datagrama por RTT com a janela ocupada. |
| Primeira perda detetada por Fast Retransmit | Definir `ssthresh=max(2, cwnd/2)` e `cwnd=ssthresh`. |
| Primeira perda detetada por timeout | Definir `ssthresh=max(2, cwnd/2)` e voltar a `cwnd=1`. |

Contam as transmissões novas confirmadas, tanto cumulativamente como pela máscara, não a quantidade de pacotes ACK. Assim, agrupar ACKs não penaliza o crescimento. ACKs inválidos, repetidos ou sem novas confirmações não aumentam a janela. O crescimento fica limitado a 32.

Uma perda inicia um período de recuperação até ficar cumulativamente confirmado o maior número já enviado nesse momento. Durante esse período, não se aumenta `cwnd` nem se volta a reduzir o limiar por cada lacuna da mesma janela. Se ocorrer um timeout durante a recuperação, `cwnd` volta a um, mantendo o limiar. O ACK que conclui esse período não aumenta a janela; as confirmações seguintes retomam o crescimento.

Se a perda foi detetada por Fast Retransmit, a janela reduzida fica no limiar e retoma Congestion Avoidance depois da recuperação. Se houve timeout, retoma Slow Start a partir de um. É uma adaptação conservadora inspirada em Reno, sem inflação temporária da janela nem Fast Recovery completo.

## Retransmissões e prazos

Ao reduzir `cwnd`, mensagens já enviadas podem continuar a exceder o novo limite: não se retiram da rede. Suspende-se a saída de novas mensagens até haver espaço. Mantêm-se a retransmissão seletiva, os bytes originais, Karn e o backoff do RTO.

Após timeout, retransmite-se a mensagem de menor sequência entre as expiradas e espera-se pela sua confirmação ou pelo seu novo prazo. As restantes retransmissões e novos envios desse destino aguardam. Isto evita que a redução da janela seja seguida de uma rajada de retransmissões da janela inteira. As confirmações continuam a ser tratadas e os outros destinos continuam a progredir.

O Fast Retransmit pode reenviar as lacunas detetadas sem esperar pelo prazo, aplicando uma única redução por período de recuperação. Se houver recuperação por timeout em curso nesse destino, essas tentativas aguardam a confirmação da transmissão que está a ser recuperada.

## Relação com o contrato

A taxa `rate` continua a controlar a geração e o registo das publicações. O congestionamento limita a saída das filas para a rede; não altera a configuração nem bloqueia a geração. As filas continuam em memória, sem limite fixo de entradas. `drain`, `evict_after`, duração, filtros e QoS mantêm a sua função.

Uma perda aleatória também pode reduzir a janela, mesmo sem congestionamento real. Não se acrescenta janela anunciada pelo recetor, controlo de fluxo, pacing ou campos ao cabeçalho. Usar datagramas como unidade simplifica o projeto com conteúdos pequenos; não proporciona a mesma contabilização em bytes do TCP perante tamanhos muito diferentes.

## Verificação

`tests/protocols/test_congestion.py` verifica crescimento, ACKs agrupados, limite de 32, perdas rápidas e por timeout, redução única por período, recuperação sem rajadas, independência entre destinos, reinício após descarte e recuperação de um ACK perdido com janela inicial de um.

Os testes anteriores que precisam de uma janela cheia de 32 representam explicitamente uma conexão cuja janela já cresceu. Os ensaios das aplicações usam o arranque real em um: o subscritor que nunca confirma recebe uma transmissão inicial, mantém as restantes em fila e não impede o saudável de receber tudo.

Os ensaios de entrega sob atraso e perdas no CORE estão disponíveis na pasta [phase-2](../../core-tests/phase-2/).

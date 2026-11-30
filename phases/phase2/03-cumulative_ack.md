# ACKs cumulativos

Decisões de 2026-11-10, mantendo a retransmissão seletiva e a janela de 32.

## Formato

O ACK passa de 5 para **9 bytes**: controlo, número cumulativo de 4 bytes e máscara seletiva de 4 bytes, em big-endian. Todos os participantes têm de usar a mesma versão.

O número cumulativo `C` confirma tudo de `1` até `C`. Pode ser `0` quando falta a primeira transmissão. O bit `i` da máscara, a contar do menos significativo, confirma `C + 1 + i`. Por exemplo, `C=2` e máscara `0x00000006` significam que chegaram `1`, `2`, `4` e `5`; falta `3`.

## Sequências e janela

- A numeração de transmissão é independente por destinatário e por sessão, começando em `1`. O identificador de publicação mantém-se de ponta a ponta.
- Uma mensagem só recebe número de transmissão ao sair da fila pela primeira vez. Retransmissões preservam todos os bytes.
- O emissor envia apenas as 32 posições seguintes à base cumulativa e, desde 2026-11-20, respeita também a [janela de congestionamento](05-congestion_control.md), que começa em um. A máscara retira pendentes já recebidos, mas uma lacuna continua a limitar o avanço da janela, para não ultrapassar a capacidade da máscara do recetor.
- O recetor guarda o número cumulativo e a máscara depois de a aplicação tratar a mensagem. Não guarda conteúdos para reordenar entregas.
- Repetições continuam a chegar à aplicação: G1 volta a registar, enquanto G2 mantém a deduplicação de publicações no subscritor. O estado de confirmação de transmissões não elimina repetições G1.
- ACKs de outro endereço ou que afirmem confirmar sequências ainda não enviadas são ignorados. Uma confirmação antiga não faz recuar a base. Só novas confirmações de pendentes reiniciam `evict_after`.

## Cancelamentos e fecho

Um cancelamento remove da fila as entregas ainda não enviadas sem interesse restante. As já numeradas continuam até serem confirmadas, para não deixar lacunas permanentes. O subscritor confirma mensagens que já não correspondam aos seus filtros, sem as registar.

O fecho ou a expulsão descarta todo o estado da sessão, incluindo filas, pendentes e estado cumulativo. Enquanto a sessão se mantém, ficar sem pendentes não reinicia a sequência.

## Temporizadores e agrupamento de ACKs

Mantêm-se os temporizadores adaptativos. Além da recuperação por timeout, a revisão de 2026-11-20 acrescenta [Fast Retransmit](04-fast_retransmit.md), usando três transmissões posteriores distintas confirmadas para antecipar o reenvio de uma lacuna. Cada ACK fornece no máximo uma amostra de RTT; se abranger alguma nova confirmação de uma transmissão retransmitida, não se usa como amostra, pela ambiguidade da confirmação cumulativa.

Depois da versão inicial com ACK imediato, implementou-se o agrupamento, também em 2026-11-10:

- Enviar um ACK após **duas receções consecutivas em ordem**, por origem (`ACK_EVERY=2`). Reduz aproximadamente a metade os ACKs em rajadas, mantendo margem dentro da janela de 32.
- Confirmar uma receção isolada ao fim de **20 ms** (`ACK_DELAY=0.02`), sujeito ao agendamento das threads. O prazo começa na primeira receção não confirmada e não é adiado pelas seguintes. É dez vezes inferior ao RTO mínimo de 200 ms, para não provocar retransmissões apenas por esperar pelo agrupamento.
- Enviar imediatamente perante uma repetição, receção fora de ordem ou fecho de uma lacuna. A confirmação informa rapidamente o emissor sobre o estado seletivo e recupera ACKs perdidos.
- Um ACK imediato ou por quantidade também confirma as receções que estavam à espera do prazo e cancela esse temporizador. Cada origem mantém contador e prazo independentes.
- A thread de envio existente trata os prazos; não se cria uma thread por ACK. Ao fechar o EventCast, enviam-se as confirmações que ainda estavam agendadas antes de fechar o socket. Ao descartar uma sessão, cancela-se o seu estado de receção e o respetivo prazo.

O atraso de confirmação faz parte do RTT observado; não há um campo adicional para o descontar. Mantêm-se o formato de 9 bytes, a máscara e a janela. Perder um ACK continua a poder ser recuperado por uma confirmação cumulativa posterior, sem retransmissão.

## Verificação

Os testes cobrem codificação de 9 bytes, base zero, máscara, receções fora de ordem, lacunas, numeração por destino, cancelamentos, ACKs inválidos e repetidos, recuperação de ACK perdido e retransmissão quando se perde a última confirmação. Sete testes adicionais verificam agrupamento por quantidade, prazo de mensagens isoladas, prazo não adiado, exceções imediatas, independência por origem, fecho/descarte e redução de quatro receções para dois ACKs sem retransmissões. A suite mantém os ensaios de G1/G2, pausas, expulsão e vários subscritores.

O dissector Wireshark foi atualizado. Os ensaios e as capturas no CORE estão disponíveis na [validação da fase 2](02-tests.md).

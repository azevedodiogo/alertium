# Regras do SubControl

Descreve os fluxos normais das operações definidas no [cabeçalho](02-subcontrol_header.md), com um único broker e pedidos válidos e aceites. As regras de falha e os prazos da implementação estão no [05](05-implementation.md).

## Estados da sessão

| Estado | Significado |
| ------ | ----------- |
| `CLOSED` | Não existe uma sessão estabelecida. |
| `OPENING` | Foi enviado `OPEN` e aguarda-se a resposta. |
| `OPEN` | A sessão está estabelecida. |
| `CLOSING` | O fecho foi iniciado e está a concluir-se. |

Cada participante mantém o seu estado por ligação. Uma ligação TCP pode existir sem a sessão SubControl estar estabelecida.

## Abertura

1. O cliente estabelece a ligação TCP ao broker.
2. Envia `OPEN` e passa de `CLOSED` para `OPENING`.
3. O broker prepara a sessão, envia sucesso e passa de `CLOSED` para `OPEN`.
4. O cliente recebe a confirmação e passa para `OPEN`.

O `OPEN` troca identificadores e portas UDP. O IP é obtido pelo socket TCP e a identidade fica associada à sessão. O cliente só usa EventCast depois de receber a aceitação.

O broker recusa um ID que já esteja em uso por outra sessão ativa ou que coincida com o seu próprio ID. O fecho liberta o ID para uma nova sessão; não existe reconexão automática.

## Fecho

1. Quem inicia o fecho envia `CLOSE` e passa de `OPEN` para `CLOSING`.
2. O outro participante envia sucesso, fecha a ligação TCP e passa para `CLOSED`.
3. Quem iniciou o fecho recebe a confirmação, fecha a ligação TCP e passa para `CLOSED`.

Se um participante recebe `CLOSE` enquanto o seu pedido local ainda aguarda envio, cancela esse envio. Confirma o pedido recebido, fecha o TCP e dá o fecho local por concluído.

Quando os dois pedidos já foram enviados, cada lado confirma o pedido recebido. Depois de receber a confirmação do seu próprio pedido, fecha o TCP e passa para `CLOSED`.

## Pedidos e respostas

No estado `OPEN`, o publicador pode registar e retirar fluxos.
O subscritor pode subscrever e cancelar filtros. Repetir um filtro mantém o maior QoS pedido, tanto na configuração como nas ações `at`. Para reduzir o QoS, cancela-se o filtro e subscreve-se novamente.

- Uma confirmação significa que a operação já foi aplicada, não apenas que os bytes chegaram.
- Existe no máximo um pedido pendente por sentido da ligação. Esperar pela resposta não impede processar pedidos recebidos no sentido contrário.
- As respostas mantêm o tipo e a ação do pedido e não recebem outras respostas.

Os prazos e as decisões adicionais da implementação estão descritos na [implementação](05-implementation.md).

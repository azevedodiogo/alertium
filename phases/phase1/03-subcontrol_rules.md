# Regras do SubControl

Define o funcionamento das sessões e das operações descritas no [cabeçalho](02-subcontrol_header.md). Nesta fase, assumimos um único broker, pedidos válidos e aceites e ausência de falhas.

## Estados da sessão

| Estado | Significado |
| ------ | ----------- |
| `CLOSED` | Não existe uma sessão estabelecida. |
| `OPENING` | Foi enviado `OPEN` e aguarda-se a resposta. |
| `OPEN` | A sessão está estabelecida. |
| `CLOSING` | Foi enviado `CLOSE` e aguarda-se a resposta. |

Cada participante mantém o seu estado por ligação. Uma ligação TCP pode existir sem a sessão SubControl estar estabelecida.

## Abertura

1. O cliente estabelece a ligação TCP ao broker.
2. Envia `OPEN` e passa de `CLOSED` para `OPENING`.
3. O broker prepara a sessão, envia sucesso e passa de `CLOSED` para `OPEN`.
4. O cliente recebe a confirmação e passa para `OPEN`.

O `OPEN` troca identificadores e portas UDP. O IP é obtido pelo socket TCP e a identidade fica associada à sessão. O cliente só usa EventCast depois de receber a aceitação.

## Fecho

1. Quem inicia o fecho envia `CLOSE` e passa de `OPEN` para `CLOSING`.
2. O outro participante envia sucesso, fecha a ligação TCP e passa para `CLOSED`.
3. Quem iniciou o fecho recebe a confirmação, fecha a ligação TCP e passa para `CLOSED`.

**Simultâneo:** ambos enviam `CLOSE` e passam para `CLOSING`. Cada um responde com sucesso ao pedido recebido. Ao receber a confirmação do seu próprio pedido, fecha a ligação TCP e passa para `CLOSED`.

## Pedidos e respostas

No estado `OPEN`, o publicador pode registar e retirar fluxos.
O subscritor pode subscrever e cancelar filtros.

- Uma confirmação significa que a operação já foi aplicada, não apenas que os bytes chegaram.
- Existe no máximo um pedido pendente por sentido da ligação. Esperar pela resposta não impede processar pedidos recebidos no sentido contrário.
- As respostas mantêm o tipo e a ação do pedido e não recebem outras respostas.

Os prazos e as decisões adicionais da implementação estão descritos na [implementação](05-implementation.md).

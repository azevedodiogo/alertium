# Protocolo SubControl

O SubControl gere as sessões e as operações de controlo sobre TCP, tanto entre clientes e brokers como entre brokers.

## Cabeçalho

Cada mensagem começa por um byte de controlo, apresentado dos bits mais significativos para os menos significativos:

| Tipo   | Ação  | Função   | Emissor | QoS       |
| ------ | ----- | -------- | ------- | --------- |
| 2 bits | 1 bit | 2 bits   | 2 bits  | 1 bit     |

### Tipo

Identifica a família da operação.

| Valor | Família |
| ----- | ------- |
| `00` | Sessão |
| `01` | Registo |
| `10` | Subscrição |
| `11` | Anúncio |

### Ação

Define a operação dentro da família.

| Família | `0` | `1` |
| ------- | --- | --- |
| Sessão | `OPEN` | `CLOSE` |
| Registo | `REGISTER` | `UNREGISTER` |
| Subscrição | `SUBSCRIBE` | `UNSUBSCRIBE` |
| Anúncio | `ANNOUNCE` | `WITHDRAW` |

### Função

Indica se a mensagem é um pedido, uma resposta de sucesso ou uma negação.

| Valor | Significado |
| ----- | ----------- |
| `00` | Pedido |
| `01` | Sucesso |
| `10` | Negação |
| `11` | Reservado |

### Emissor

Identifica quem envia a mensagem, incluindo nas respostas.

| Valor | Papel |
| ----- | ----- |
| `00` | Publicador |
| `01` | Subscritor |
| `10` | Broker |
| `11` | Reservado |

### QoS

O último bit indica a garantia de entrega: `0` corresponde a QoS 1 (aceita repetidos) e `1` a QoS 2 (não aceita repetidos).

É usado nos pedidos `REGISTER`, `SUBSCRIBE` e `ANNOUNCE`. Nas restantes mensagens é enviado a `0` e ignorado. Não existe um byte adicional de QoS nos campos específicos.

## Campos específicos

Seguem o byte de controlo pela ordem indicada nas tabelas. `N` representa o tamanho do texto em bytes UTF-8.

Comprimentos e portas ocupam **2 bytes sem sinal, big-endian**. Os textos não têm terminador NUL. O comprimento máximo de um texto é 65 535 bytes e as portas válidas vão de 1 a 65 535.

O ID é o argumento `--id` do participante, por exemplo `pub1` ou `broker1`. É texto de tamanho variável, não o identificador de uma publicação nem o PID do sistema operativo.

### Pedidos

| Operação | Campos | Tamanho |
| -------- | ------ | ------- |
| `OPEN` | Comprimento ID + ID + porta UDP | N + 4 bytes |
| `CLOSE` | Nenhum | 0 bytes |
| `REGISTER` | Comprimento tópico + tópico | N + 2 bytes |
| `UNREGISTER` | Comprimento tópico + tópico | N + 2 bytes |
| `SUBSCRIBE` | Comprimento filtro + filtro | N + 2 bytes |
| `UNSUBSCRIBE` | Comprimento filtro + filtro | N + 2 bytes |
| `ANNOUNCE` | Comprimento filtro + filtro | N + 2 bytes |
| `WITHDRAW` | Comprimento filtro + filtro | N + 2 bytes |

`REGISTER` e `UNREGISTER` são pedidos do publicador.
`SUBSCRIBE` e `UNSUBSCRIBE` são pedidos do subscritor.
Os pedidos de broker `OPEN`, `ANNOUNCE` e `WITHDRAW` têm campos adicionais na [fase 4](../phase4/02-decisions.md).

### Respostas

| Resposta | Campos | Tamanho |
| -------- | ------ | ------- |
| Sucesso de `OPEN` | Comprimento ID + ID do broker + porta UDP | N + 4 bytes |
| Restantes sucessos | Nenhum | 0 bytes |
| Qualquer negação | Motivo da negação | 1 byte |

Toda a negação inclui um byte com o motivo.

| Motivo | Significado |
| ------ | ----------- |
| `0` | Não especificado |
| `1` | Operação incompatível com o estado da sessão |
| `2` | Operação não permitida para o papel do emissor |
| `3` | Campo inválido ou alteração do QoS de um fluxo já registado |
| `4` | Identificador já em uso |
| `5` | Tópico registado por outro publicador |
| `6` | Operação ainda não suportada nesta fase |

A resposta mantém o tipo e a ação do pedido.

## Notas

- Não existe comprimento geral: o formato de cada mensagem permite determinar onde termina. O tamanho total é **1 byte + campos específicos**.
- A função é considerada antes da operação: uma negação tem sempre um byte de motivo; um sucesso só tem campos adicionais no caso de `OPEN`.
- O TCP pode entregar parte de uma mensagem ou várias de uma vez. A implementação acumula os bytes, espera quando a mensagem está incompleta e conserva os bytes seguintes para interpretar a próxima mensagem.
- `UNREGISTER` é opcional no enunciado. `ANNOUNCE` e `WITHDRAW` permitem propagar interesses entre brokers.

Os estados, fluxos e prazos estão descritos nas [regras do SubControl](03-subcontrol_rules.md).

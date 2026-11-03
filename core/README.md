# Teste no CORE

O ficheiro `topology.xml` representa a topologia da secção 5.1: quatro routers em anel, cinco switches e os endereços fixados no enunciado. Os routers usam o modelo `router` e os restantes hosts o modelo `PC`, com os serviços por omissão do CORE.

Esta página descreve o cenário com um publicador e um subscritor. O cenário de vários publicadores e subscritores G1/G2 está em [phase3](phase3/README.md), usando a mesma topologia.

O formato segue o [leitor XML do CORE 7.5.2](https://github.com/coreemu/core/blob/release-7.5.2/daemon/core/xml/corexml.py). A topologia ainda não foi executada no CORE neste ambiente.

As quatro ligações entre routers estão configuradas para testes da fase 2: **5% de perdas e 50 ms de atraso por ligação, nos dois sentidos**. No XML, o atraso é indicado em microssegundos (`delay="50000"`) e a perda em percentagem (`loss="5.0"`). Para repetir a validação da fase 1 sem perdas nem atraso, colocar estes dois valores a `0`.

O CORE será executado em Docker. Montar o repositório numa pasta acessível dentro do contentor; os caminhos abaixo referem-se a essa pasta, não ao caminho no computador anfitrião. Guardar também os resultados numa pasta montada para os preservar fora do contentor.

1. Abrir `topology.xml` na GUI do CORE e iniciar a sessão.
2. Esperar pela convergência do OSPF e verificar `ping` e `traceroute` de `pub1` e `sub1` para `10.0.3.20`.
3. Nos terminais dos nós, substituir `/caminho/TP2` pelo caminho absoluto do repositório acessível dentro do contentor. Preparar os três comandos antes de os iniciar, pois os processos terminam automaticamente. Executar, pela ordem indicada e logo uns a seguir aos outros:

```sh
# broker1
/caminho/TP2/run.sh broker --id broker1 --config /caminho/TP2/core/broker.conf

# sub1
/caminho/TP2/run.sh subscriber --id sub1 --config /caminho/TP2/core/subscriber.conf

# pub1, logo após iniciar o subscritor
/caminho/TP2/run.sh publisher --id pub1 --config /caminho/TP2/core/publisher.conf
```

Os registos são `/tmp/tp2-pub1.log` e `/tmp/tp2-sub1.log`, nos respetivos nós. O publicador gera 200 publicações G1 a 20/s, após esperar 2 s pela preparação das subscrições. Continua a transmitir pendentes até 10 s após a última publicação; termina antes se tudo estiver confirmado. O subscritor dura 25 s e o broker 30 s, contados desde os respetivos arranques.

Todas as publicações devem chegar ao subscritor ativo dentro desses prazos. Comparar os pares tópico/identificador; em QoS 1, a perda de ACKs pode causar registos repetidos. As regras de retransmissão e expulsão estão na [fase 2](../phases/phase2/01-reliability.md).

Para testar a expulsão, parar o processo ou grupo de processos do subscritor com `SIGSTOP` e retomar com `SIGCONT`. Uma pausa de 2 s deve permitir recuperar; uma de 7 s, havendo entregas pendentes, deve causar expulsão, pois `evict_after=5`. Preparar o comando de retoma num terminal separado e confirmar que o PID ou grupo escolhido é apenas o do subscritor.

Uma captura na ligação r1–r2 deve mostrar a aceitação de `OPEN` antes do primeiro datagrama EventCast de cada cliente, as publicações, as entregas e os ACKs. O filtro `tcp.port == 7310 || udp.port == 7311` seleciona o tráfego dos protocolos com estas configurações. Guardar a captura e os dois registos depois de executar este teste.

A [validação no terminal](../phases/phase3/01-delivery_and_validation.md) pode correr automaticamente no fim do broker. Para a ativar no ensaio estático, iniciar o broker com este comando em vez do comando simples acima, garantindo que os dois registos ficam acessíveis nesse nó em `/tmp`:

```sh
/caminho/TP2/run.sh broker --id broker1 --config /caminho/TP2/core/broker.conf --validate-publisher pub1 /caminho/TP2/core/publisher.conf /tmp/tp2-pub1.log --validate-subscriber sub1 /caminho/TP2/core/subscriber.conf /tmp/tp2-sub1.log
```

Quando o broker terminar, imprime o resultado da validação. Se os registos estiverem isolados por nó, usar uma pasta partilhada e ajustar os caminhos da chave `log` nas configurações e das opções de validação. Nos ensaios com expulsão, a validação estática irá reportar as publicações em falta; é necessário interpretar esse resultado com a captura e o instante de fecho da sessão.

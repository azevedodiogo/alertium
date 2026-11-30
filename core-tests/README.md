# Teste no CORE

O ficheiro `topology.xml` representa a topologia da secção 5.1: quatro routers em anel, cinco switches e os endereços fixados no enunciado. Os routers usam o modelo `router` e os restantes hosts o modelo `PC`, com os serviços por omissão do CORE.

Esta página descreve o cenário com um publicador e um subscritor. A mesma topologia serve os cenários [com vários clientes](phase-3/README.md) e [com três brokers](phase-4/README.md).

O formato segue o [leitor XML do CORE 7.5.2](https://github.com/coreemu/core/blob/release-7.5.2/daemon/core/xml/corexml.py). A topologia foi usada no ensaio da fase 4 em Docker.

As quatro ligações entre routers estão configuradas para testes da fase 2: **5% de perdas e 50 ms de atraso por ligação, nos dois sentidos**. No XML, o atraso é indicado em microssegundos (`delay="50000"`) e a perda em percentagem (`loss="5.0"`). Para repetir a validação da fase 1 sem perdas nem atraso, colocar estes dois valores a `0`.

O CORE será executado em Docker. Montar o repositório numa pasta acessível dentro do contentor; os caminhos abaixo referem-se a essa pasta, não ao caminho no computador anfitrião. Guardar também os resultados numa pasta montada para os preservar fora do contentor.

1. Abrir `topology.xml` na GUI do CORE e iniciar a sessão.
2. Esperar pela convergência do OSPF e verificar `ping` e `traceroute` de `pub1` e `sub1` para `10.0.3.20`.
3. Nos terminais dos nós, substituir `/caminho/TP2` pelo caminho absoluto do repositório acessível dentro do contentor. Preparar os três comandos antes de os iniciar, pois os processos terminam automaticamente. Executar, pela ordem indicada e logo uns a seguir aos outros:

```sh
# broker1
/caminho/TP2/run.sh broker --id broker1 --config /caminho/TP2/core-tests/phase-1/config/broker.conf

# sub1
/caminho/TP2/run.sh subscriber --id sub1 --config /caminho/TP2/core-tests/phase-1/config/subscriber.conf

# pub1, logo após iniciar o subscritor
/caminho/TP2/run.sh publisher --id pub1 --config /caminho/TP2/core-tests/phase-1/config/publisher.conf
```

Os registos são `/tmp/tp2-pub1.log` e `/tmp/tp2-sub1.log`, nos respetivos nós. O publicador gera 200 publicações G1 a 20/s, após esperar 2 s pela preparação das subscrições. Continua a transmitir pendentes até 10 s após a última publicação; termina antes se tudo estiver confirmado. O subscritor dura 25 s e o broker 30 s, contados desde os respetivos arranques.

Todas as publicações devem chegar ao subscritor ativo dentro desses prazos. Comparar os pares tópico/identificador; em QoS 1, a perda de ACKs pode causar registos repetidos. As regras de retransmissão e expulsão estão na [fase 2](../phases/phase2/01-reliability.md).

Para testar a expulsão, parar o processo ou grupo de processos do subscritor com `SIGSTOP` e retomar com `SIGCONT`. Uma pausa de 2 s deve permitir recuperar; uma de 7 s, havendo entregas pendentes, deve causar expulsão, pois `evict_after=5`. Preparar o comando de retoma num terminal separado e confirmar que o PID ou grupo escolhido é apenas o do subscritor.

Uma captura na ligação r1–r2 deve mostrar a aceitação de `OPEN` antes do primeiro datagrama EventCast de cada cliente, as publicações, as entregas e os ACKs. O filtro `tcp.port == 7310 || udp.port == 7311` seleciona o tráfego dos protocolos com estas configurações. Guardar a captura e os dois registos depois de executar este teste.

A [validação dos registos](../phases/phase3/01-delivery_and_validation.md) corre depois do ensaio, numa máquina onde os dois ficheiros estejam acessíveis:

```sh
python3 /caminho/TP2/tools/validate.py --validate-publisher pub1 /caminho/TP2/core-tests/phase-1/config/publisher.conf /tmp/tp2-pub1.log --validate-subscriber sub1 /caminho/TP2/core-tests/phase-1/config/subscriber.conf /tmp/tp2-sub1.log
```

Se os registos estiverem isolados por nó, recolhê-los antes de validar ou usar uma pasta partilhada. Nos ensaios com expulsão, interpretar as mensagens em falta com a captura e o instante de fecho da sessão.

Para configurar as condições na mesma topologia, lançar os participantes e guardar as capturas, consultar as [ferramentas de ensaio](../tools/README.md).

## Organização dos ensaios arquivados

Cada fase tem as suas próprias configurações em `phase-N/config/`. As fases 1 e 2 têm cópias independentes intencionalmente. Na fase 4, `subscriber6-timed.conf` substitui `subscriber6.conf` apenas no ensaio temporizado. As configurações de referência usam os caminhos de log originais dos exemplos CORE (`/tmp/tp2-*.log`); o lançador substitui esses caminhos quando executa um ensaio novo.

Cada pasta de ensaio contém `figures/` (imagens originais), `captures/` (PCAPs) e `results/` (registos). Os logs aplicacionais, `conditions.json`, `pause.json` (quando existe), saídas de terminal não vazias e os caminhos de log originais ficam em `phase-N/<nome-do-ensaio>/results/`. Não se alterou o conteúdo dos logs nem dos PCAPs. Os PIDs e as saídas de terminal vazias não são necessários depois da execução.

Para analisar os ensaios arquivados no Streamlit, selecionar `core-tests/phase-N/<nome-do-ensaio>`; as ferramentas procuram automaticamente as configurações e os logs correspondentes. Também continuam a aceitar pastas brutas geradas pelo lançador.

- [Fase 1](phase-1/README.md)
- [Fase 2](phase-2/README.md)
- [Fase 3](phase-3/README.md)
- [Fase 4](phase-4/README.md)

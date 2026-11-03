# Teste no CORE

O ficheiro `topology.xml` representa a topologia da secção 5.1: quatro routers em anel, cinco switches e os endereços fixados no enunciado. Os routers usam o modelo `router` e os restantes hosts o modelo `PC`, com os serviços por omissão do CORE.

O formato segue o [leitor XML do CORE 7.5.2](https://github.com/coreemu/core/blob/release-7.5.2/daemon/core/xml/corexml.py). A topologia ainda não foi executada no CORE neste ambiente.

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

Os registos são `/tmp/tp2-pub1.log` e `/tmp/tp2-sub1.log`, nos respetivos nós. Devem conter dez publicações com os mesmos pares tópico/identificador.

Uma captura na ligação r1–r2 deve mostrar a aceitação de `OPEN` antes do primeiro datagrama EventCast de cada cliente, as publicações, as entregas e os ACKs. O filtro `tcp.port == 7310 || udp.port == 7311` seleciona o tráfego dos protocolos com estas configurações. Na fase 1, manter as ligações sem perdas. Guardar a captura e os dois registos depois de executar este teste.

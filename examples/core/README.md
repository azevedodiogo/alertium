# Teste no CORE

O ficheiro `topology.xml` representa a topologia da secção 5.1: quatro routers em anel, cinco switches e os endereços fixados no enunciado. Os routers usam o modelo `router` e os restantes hosts o modelo `PC`, com os serviços por omissão do CORE.

O formato segue o [leitor XML do CORE 7.5.2](https://github.com/coreemu/core/blob/release-7.5.2/daemon/core/xml/corexml.py). A topologia ainda não foi executada no CORE neste ambiente.

1. Abrir `topology.xml` na GUI do CORE e iniciar a sessão.
2. Esperar pela convergência do OSPF e verificar `ping` e `traceroute` de `pub1` e `sub1` para `10.0.3.20`.
3. Nos terminais dos nós, substituir `/caminho/TP2` pelo caminho absoluto do repositório acessível na VM e executar:

```sh
# broker1
/caminho/TP2/run.sh broker --id broker1 --config /caminho/TP2/examples/core/broker.conf

# sub1
/caminho/TP2/run.sh subscriber --id sub1 --config /caminho/TP2/examples/core/subscriber.conf

# pub1, logo após iniciar o subscritor
/caminho/TP2/run.sh publisher --id pub1 --config /caminho/TP2/examples/core/publisher.conf
```

Os registos são `/tmp/tp2-pub1.log` e `/tmp/tp2-sub1.log`, nos respetivos nós. Devem conter dez publicações com os mesmos pares tópico/identificador.

Uma captura na ligação r1–r2 deve mostrar a sessão SubControl antes das publicações EventCast. Na fase 1, manter as ligações sem perdas. Guardar a captura e os resultados depois de executar este teste.

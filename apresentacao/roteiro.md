# Roteiro da apresentação — 19 minutos, apresentação individual

## Antes de começar

- [ ] `docker compose up -d` já rodando, tópicos criados
- [ ] Terminal aberto na raiz do projeto, fonte grande
- [ ] Navegador com duas abas: `localhost:8000` (painel) e `localhost:8080` (Kafka UI)
- [ ] `./ensaio.sh` testado nesta máquina, nesta rede (feito em 30/09; repetir na véspera)
- [ ] Um `git status` limpo, caso peçam para ver o código
- [ ] `./escalabilidade.sh` testado (feito em 03/10) — só roda se perguntarem sobre cluster

## Tempo por bloco

antes da demonstração. O corte, se atrasar, é o bloco de contratos — não a demo.

| Min | Slides | Conteúdo |
|---|---|---|
| 0–2 | capa, bgp, problema | o que é BGP (AS, prefixo, anúncio); ninguém verifica; o caso de 2008 |
| 2–4 | porque-eventos, fontes | por que é problema de SOE; dados públicos medidos |
| 4–7 | arquitetura, topicos | a figura do sistema; chave = prefixo e particionamento |
| 7–10 | contratos, sequencia | os três contratos; o caminho de uma mensagem |
| 10–12 | simples, derivados | S1/S2/S3; D1 e D2 em janela, o evento composto |
| 12–14 | configuracao, serializacao | cluster KRaft, clientes, Streams, JSON |
| 14–17 | demo, resultado | `./ensaio.sh` ao vivo, números do caso |
| 17–19 | qualidade, propriedades, limites | TDD, propriedades de SOE, limitações |

O slide **escalabilidade** fica entre `propriedades` e `limites`, mas **não entra na corrida
normal**: ele é a resposta visual para as perguntas de escalabilidade, distribuição de carga e
tolerância a falhas. Pular na apresentação e voltar nele quando a pergunta vier. Se sobrar tempo
e a sala estiver interessada, o `./escalabilidade.sh` roda ao vivo em 4 minutos.

O slide `bgp` é contexto para quem nunca viu o protocolo: AS e ASN, prefixo, anúncio ao vizinho, e
o fato de que qualquer AS pode anunciar qualquer bloco. Sem ele, metade da sala não acompanha o
resto. Um minuto, sem se alongar — a história de 2008 é que fixa o conceito.

Marcos de controle: aos **7 min** tem que estar na arquitetura, aos **14 min** o `./ensaio.sh`
já tem que estar rodando. Se aos 12 min ainda estiver em contratos, pular direto para a demo —
ela roda sozinha enquanto você fala, e os slides de qualidade e propriedades cabem no fim.

Perguntas depois disso. Deixar o painel na tela.

## A demonstração, passo a passo

```bash
./ensaio.sh
```

Mostrar, nesta ordem:

1. **Painel** em `localhost:8000` — `208.65.153.0/24` marcado como confirmado, AS 17557 contra AS 36561, 6 coletores.
2. **Terminal** — a linha do consumidor de ações: `[!] SEQUESTRO CONFIRMADO ...`.
3. **Kafka UI** em `localhost:8080` — as três topicos com mensagens; abrir `bgp.derivados` e mostrar o JSON do evento composto.

Se sobrar tempo: matar o detector com Ctrl-C, republicar, e mostrar que ele retoma do offset onde parou. É desacoplamento no tempo ao vivo.

### Se perguntarem sobre cluster, replicação ou falha de broker

```bash
./escalabilidade.sh      # ~4 min, cluster de 3 brokers em outras portas
```

Não derruba o ambiente do ensaio: outro projeto do Compose, portas 9192/9194/9196, Kafka UI em
`localhost:8081` (a aba **Brokers** mostra os três — é a figura). Roda sozinho, com asserções;
se algo não bater ele falha alto em vez de fingir. Os números já medidos estão nas respostas
abaixo, então dá para responder sem rodar — rodar é só se houver tempo e pedirem para ver.

### Planos B

- **Sem rede:** nada na demonstração depende de internet; tudo vem de `testes/dados/`.
- **Docker falha:** rodar `.venv/bin/pytest` e `cd derivador && ./gradlew test` — 48 testes provam a lógica sem broker.
- **Projetor ruim:** o painel tem fundo claro e fonte grande; o Kafka UI não, então é o primeiro a cortar.

## Perguntas esperadas (o PDF avisa que virão)

**Escalabilidade.** 3 partições em `bgp.updates` permitem 3 detectores no mesmo `group.id` sem tocar em código — e isso não é teoria aqui: `./escalabilidade.sh` sobe um cluster de 3 brokers e mostra o `kafka-consumer-groups.sh --describe` com **uma partição por instância**. Com os três no ar, os 388 eventos de 2008 geraram **586 alertas, não 1.758**: cada evento foi processado por uma instância só. `bgp.alertas` e `bgp.derivados` têm 1 partição porque hoje precisam de ordem total; o custo é não escalar horizontalmente ali.

**Distribuição de carga.** O hash da chave decide a partição. Chave = prefixo, então cada prefixo fica numa partição só — isso compra **ordem por bloco**, não balanceamento. Medido: a fixture de 2008 tem 4 prefixos e cai **347 / 0 / 41**; os 2.015 eventos reais do RIS Live, de centenas de prefixos, caem **485 / 695 / 835**. Se perguntarem sobre o lote desbalanceado, a resposta é essa: a chave é escolhida pela correção da janela, e o balanceamento vem da cardinalidade do tráfego real.

**Rebalance.** `kill -9` numa das três instâncias: as duas restantes adotam as três partições em **47 s**, que é o `session.timeout.ms` — SIGKILL não manda `LeaveGroup`; saída limpa sai do grupo na hora. A partição órfã volta do último offset commitado, então o que estava em voo é reprocessado. É at-least-once de propósito.

**Tolerância a falhas.** `enable.auto.commit=false` e commit só depois do `flush()`: queda reprocessa, nunca perde. O `state store` do Streams tem changelog no próprio broker, então o derivador reconstrói a janela ao reiniciar. Entrega at-least-once; duplicata não muda o resultado porque D1 agrupa por (prefixo, origem). No cluster de 3 brokers, com `replication.factor=3` e `min.insync.replicas=2`, medido ao vivo: `docker stop` no líder da partição 0 → **líder migrou em 20 s**, ISR encolheu para 2, produtor e detectores continuaram (mais 388 eventos e mais 586 alertas com o broker fora), o tópico inteiro foi relido do início sem perda, e `docker start` devolveu o **ISR a 3 em 4 s**. Réplica 1 é limitação do `docker-compose.yml` da demo, não do desenho.

**Por que o cluster não prova vazão.** Três brokers no mesmo disco e na mesma CPU competem pelos mesmos recursos: somar brokers numa máquina só não soma throughput, divide. O que fica provado é replicação, eleição de líder, tolerância a falha e distribuição de partições. Escala horizontal de vazão exigiria máquinas separadas — dizer o contrário seria fácil de desmontar.

**Throughput e latência.** Detector a 7.360 eventos/s num processo; fonte ao vivo a 3.773/s — duas vezes a folga. Do replay à notificação, 1 segundo. O gargalo é a janela, não o broker.

**Desacoplamento tempo/espaço.** Espaço: Python e Java só conhecem nomes de tópico. Tempo: consumidor fora do ar processa depois, do offset onde parou.

**Síncrono ou assíncrono.** Tudo assíncrono, publish/subscribe. Ninguém espera resposta; não há request/reply em lugar nenhum do sistema.

**Middleware.** O Kafka é o middleware orientado a mensagens: desacopla no espaço, no tempo e no fluxo, e ainda persiste o histórico, o que um broker de mensagens tradicional não faz.

**Por que Kafka Streams e não outro consumidor.** Janela com estado, tolerante a falha, sem escrever gerenciamento de estado à mão. E obriga a parte JVM, que é o que prova o desacoplamento entre linguagens.

**Serializadores.** JSON em UTF-8 nos dois lados; chave `String`. Sem Avro nem schema registry: o custo seria mais um serviço e geração de código nos dois toolchains, e perderíamos a leitura direta no Kafka UI.

**E se um coletor mentir?** D1 exige três coletores independentes na mesma janela. Um coletor sozinho, ou o mesmo coletor repetindo, não confirma nada — tem teste para os dois casos.

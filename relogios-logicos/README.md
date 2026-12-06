# Relógios Lógicos de Lamport e Vetoriais em Microsserviços

Sistema distribuído com **3 processos independentes (P1, P2, P3)**, cada um em seu próprio contêiner, que trocam mensagens assíncronas por HTTP e mantêm **simultaneamente** um relógio de Lamport e um relógio vetorial. Um **monitor** (também em contêiner) coleta os eventos, valida as regras dos relógios e exibe tudo em um painel web.

- Linguagem: Python 3.12, **somente biblioteca padrão** (não há `pip install`).
- Comunicação: REST/HTTP + JSON. Nenhuma memória é compartilhada; cada processo só conhece os demais pela URL.
- Execução: Docker Compose.

## Como executar

```bash
docker compose up --build
```

Depois de ~5 segundos os processos começam a gerar eventos sozinhos.

| O quê | Onde |
|---|---|
| Painel web (relógios, diagrama, tabela, validação) | http://localhost:8080 |
| Logs estruturados no terminal | saída do `docker compose up` (ou `docker compose logs -f p1 p2 p3`) |
| API de cada processo | P1 `localhost:8001`, P2 `localhost:8002`, P3 `localhost:8003` |

Para encerrar: `Ctrl+C` e `docker compose down`.

**Sem Docker** (para depurar, requer só Python 3.9+): `./scripts/run_local.sh`.

### Cenário manual

Os botões do painel ou o script abaixo criam situações específicas (eventos concorrentes, causalidade, multicast):

```bash
./scripts/demo.sh
```

Para ter apenas eventos manuais, suba com `AUTO: "false"` no `docker-compose.yml` ou use o botão "Pausar automático" do painel.

## Arquitetura

```
                 HTTP (POST /message)
        ┌──────────────────────────────────────┐
        │                                      │
   ┌────▼───┐       ┌────────┐       ┌─────────┴┐
   │   P1   │◄─────►│   P2   │◄─────►│    P3    │     3 contêineres iguais (process/)
   │ L, V1  │       │ L, V2  │       │  L, V3   │     cada um com Lamport + vetor em memória
   └───┬────┘       └───┬────┘       └────┬─────┘
       │ POST /api/events (somente observação)
       └────────────────┼─────────────────┘
                   ┌────▼─────┐
                   │ monitor  │  valida regras, serve o painel, repassa comandos
                   └──────────┘
```

- **`process/`** – um único código (`node.py`), configurado por variáveis de ambiente; o `PROCESS_ID` define quem é Pi. A ordem dos processos em `PEERS` define o índice `i` de cada um no vetor.
- **`monitor/`** – observador passivo. Os processos **não dependem dele** para atualizar relógios; se ele cair, eles continuam e reenviam os eventos pendentes quando ele voltar.
- **Rede** `clocks` do Compose: os serviços se alcançam por nome (`http://p2:8000`).

## Eventos e regras dos relógios

Os três tipos de evento são registrados em cada processo:

| Evento | Quando | Lamport | Vetorial (processo `i`) |
|---|---|---|---|
| **INTERNO** | processamento local (ex.: "validar pedido") | `L = L + 1` | `V[i] = V[i] + 1` |
| **ENVIO** | unicast (1 destino) ou multicast (vários) | `L = L + 1`; a mensagem leva `L` | `V[i] = V[i] + 1`; a mensagem leva `V` |
| **RECEBIMENTO** | chegada de mensagem com `(Lm, Vm)` | `L = max(L, Lm) + 1` | `V[k] = max(V[k], Vm[k])` ∀k; depois `V[i] = V[i] + 1` |

Implementação: `process/clocks.py` (classes `LamportClock` e `VectorClock`). No multicast o relógio é incrementado **uma vez** e o mesmo carimbo vai para todos os destinos.

**Concorrência real.** Dois atrasos aleatórios são aplicados (configuráveis):

1. *atraso de rede* – depois do evento de envio, cada entrega espera `NET_DELAY_MIN..MAX` s; mensagens podem chegar fora da ordem em que saíram;
2. *atraso de processamento* – ao chegar, a mensagem espera `PROC_DELAY_MIN..MAX` s antes de ser consumida.

Em cada processo, um `lock` torna atômico o conjunto "atualizar Lamport + atualizar vetor + registrar evento", então a ordem do log local é exatamente a ordem dos eventos.

## Observabilidade

### Logs no terminal

```
21:54:42.378 P1 #1   ENVIO       msg=P1-m1    -> P3     L 0->1  V [0, 0, 0]->[1, 0, 0]  "pedido criado"
21:54:43.985 P1 #2   RECEBIMENTO msg=P3-m1    <- P3     L 1->2  V [1, 0, 0]->[2, 0, 1]  "pedido criado"
21:54:44.398 P1 #3   INTERNO     msg=-                  L 2->3  V [2, 0, 1]->[3, 0, 1]  "atualizar cache"
```

Cada linha traz: processo, número do evento, **tipo**, **ID da mensagem** (`msg=`), origem/destino, **Lamport antes→depois**, **vetor antes→depois** e o conteúdo. Com `LOG_FORMAT: json` o log sai em JSON (uma linha por evento, com `msg_lamport` e `msg_vector` também).

### Painel web (http://localhost:8080)

- **Processos** – valor atual de Lamport e do vetor de cada Pi, com botões para disparar eventos.
- **Diagrama espaço-tempo** – uma linha por processo, setas de envio → recebimento, valor de Lamport ao lado de cada evento.
- **Comparar dois eventos** – clique em dois eventos (no diagrama ou na tabela) e veja se `A → B`, `B → A` ou `A ∥ B` (concorrentes), junto com o que o Lamport diria.
- **Tabela de eventos** – processo, tipo, mensagem, Lamport antes→depois e vetor antes→depois (posições alteradas em destaque). Filtros por processo e tipo; ordenação por hora real ou por Lamport.
- **Validação automática** – ver abaixo.

### Lamport × vetorial na prática

Exemplo real da execução (cenário `demo.sh`):

```
P1#2 INTERNO   L=2  V=[2,0,0]
P2#2 INTERNO   L=2  V=[0,2,0]      ← vetores incomparáveis: concorrentes (∥), Lamport empata
P1#3 ENVIO     L=3  V=[3,0,0]
P2#3 RECEBIMENTO L=4 V=[3,3,0]     ← P1#3 → P2#3 (causalidade capturada pelos dois relógios)
```

O Lamport garante `a → b ⇒ L(a) < L(b)`, mas **não** o inverso: dois eventos concorrentes quase sempre recebem valores diferentes, que parecem uma ordem. O vetor distingue os casos. O painel contabiliza isso em *"Concorrentes que o Lamport ordena"* (nas execuções de teste, a grande maioria dos pares concorrentes).

## Validação

O monitor não confia nos processos: reaplica as regras a cada evento reportado (`monitor/verify.py`, endpoint `GET /api/verify`) e confere:

1. **Regra** – o estado "depois" é exatamente o previsto pelas fórmulas acima;
2. **Continuidade** – o "antes" de um evento é o "depois" do anterior no mesmo processo;
3. **Mensagens** – o carimbo recebido é igual ao enviado e o envio precede o recebimento no vetor;
4. **Condição de Lamport** – para todo par com `a → b` (vetor), `L(a) < L(b)`;
5. **Concorrência** – conta pares `a ∥ b` e quantos o Lamport ordena.

Testes unitários (regras dos relógios + validador, incluindo casos com defeito injetado):

```bash
python3 -m unittest discover -s tests -v
```

Resultado nas execuções de desenvolvimento (3 processos, ~25 s): todos os eventos conformes, **0 violações**, centenas de pares concorrentes detectados. Os números variam a cada execução.

> Nota: o ambiente em que o projeto foi desenvolvido não tinha Docker. Os serviços foram executados como processos locais (`scripts/run_local.sh`, mesma base de código) e o `docker-compose.yml` teve a sintaxe validada, mas o `docker compose up` em si não foi executado lá.

## API dos processos

| Método e rota | Corpo | Efeito |
|---|---|---|
| `POST /internal` | `{"content": "..."}` (opcional) | gera evento interno |
| `POST /send` | `{"to": "P2"}`, `{"to": ["P2","P3"]}` ou `{"to": "all"}`, `content` opcional | evento de envio (unicast/multicast) |
| `POST /message` | `{msg_id, sender, lamport, vector, content}` | uso interno entre processos: recebimento |
| `POST /auto` | `{"enabled": true\|false}` | liga/pausa os eventos automáticos |
| `GET /state` | – | Lamport, vetor e contagem de eventos atuais |
| `GET /events` | – | últimos 500 eventos do processo |
| `GET /health` | – | verificação de vida |

Exemplo: `curl -X POST localhost:8001/send -H 'Content-Type: application/json' -d '{"to":"P2","content":"olá"}'`

Monitor: `GET /api/events`, `GET /api/state`, `GET /api/verify`, `POST /api/trigger`.

## Configuração (variáveis de ambiente)

| Variável | Padrão | Descrição |
|---|---|---|
| `PROCESS_ID` | – | nome do processo (`P1`…); deve constar em `PEERS` |
| `PEERS` | – | `P1=http://p1:8000,P2=http://p2:8000,...` (a ordem define o índice no vetor) |
| `MONITOR_URL` | vazio | URL do monitor; vazio desativa o reporte |
| `AUTO` | `true` | gera eventos automáticos |
| `AUTO_INTERVAL_MIN/MAX` | `0.8` / `3.0` | intervalo entre eventos automáticos (s) |
| `P_INTERNAL`, `P_SEND` | `0.40`, `0.45` | probabilidades de interno e unicast; o restante vira multicast |
| `NET_DELAY_MIN/MAX` | `0.05` / `2.5` | atraso de rede por entrega (s) |
| `PROC_DELAY_MIN/MAX` | `0.0` / `0.6` | atraso de processamento antes de consumir a mensagem (s) |
| `STARTUP_DELAY` | `4` | espera antes do primeiro evento automático (s) |
| `DELIVERY_RETRIES` | `8` | tentativas de entrega se o destino ainda não subiu |
| `LOG_FORMAT` | `pretty` | `pretty` ou `json` |
| `SEED` | – | semente do gerador aleatório (reprodutibilidade parcial) |

### Adicionar mais processos

1. Em `docker-compose.yml`, copie o bloco `p3` como `p4` (`PROCESS_ID: P4`, porta publicada `8004:8000`).
2. Acrescente `,P4=http://p4:8000` em `x-peers`. O vetor passa a ter 4 posições automaticamente; o painel mostra o novo processo sem alterações.

## Estrutura

```
relogios-logicos/
├── docker-compose.yml
├── process/            # microsserviço Pi (imagem única para todos os processos)
│   ├── Dockerfile
│   ├── clocks.py       # LamportClock, VectorClock, compare_vectors
│   └── node.py         # eventos, API HTTP, entrega com atraso, reporte ao monitor
├── monitor/            # observabilidade
│   ├── Dockerfile
│   ├── monitor.py      # coleta de eventos, proxy de comandos, painel
│   ├── verify.py       # validação independente das regras e da causalidade
│   └── static/index.html
├── tests/test_clocks.py
└── scripts/            # run_local.sh, demo.sh
```

## Decisões de projeto

- **Dois relógios, um lock.** Atualizar Lamport, vetor e registrar o evento sob o mesmo `lock` evita que duas threads intercalem metade de uma atualização.
- **Atraso depois do evento de envio.** O carimbo é fixado no momento do envio; só a entrega é atrasada. Assim o atraso de rede não altera as regras e ainda produz chegadas fora de ordem.
- **Monitor fora do caminho causal.** Reportar eventos não gera eventos nem mexe em relógios; a hora real (`ts`) é usada apenas para exibição.
- **Sem dependências externas.** Facilita a reprodução e mantém as imagens pequenas.

## Limitações

- Estado e histórico ficam em memória: reiniciar um contêiner zera seus relógios.
- Se uma entrega falhar `DELIVERY_RETRIES` vezes, a mensagem é descartada (o envio já foi registrado).
- A validação global compara pares na janela dos últimos 500 eventos para limitar o custo O(n²).

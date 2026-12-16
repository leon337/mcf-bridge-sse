# MCF Bridge SSE — ponte síncrona Atlas ↔ agentes

Comunicação bidirecional sem delay e sem o computador do Leandro (missão: issue #606 do MCF).
E-mail vira fallback; esta ponte é o canal rápido.

## Arquitetura

```
Atlas (VM nuvem) ──POST /send──┐                ┌──SSE /events── Leonardo (VM nuvem)
                               ▼                ▼
                        Relay (Vercel) ── store compartilhado (Neon Postgres)
Leonardo ──POST /send──►  fila offline + ACK + presença  ──SSE──► Atlas
```

- **Relay**: função serverless na Vercel (`api/index.mjs`), zero dependências.
  Serverless não tem memória compartilhada, então o estado vive num store externo:
  **Neon Postgres** (integração gratuita já existente na conta Vercel do Leandro,
  via HTTP SQL, sem driver) ou Upstash Redis REST. O handler SSE consulta o store
  a cada ~400 ms e empurra o que chegou — latência típica < 1 s, sem processo longo.
  Conexão SSE dura até `maxDuration` (300 s); o listener reconecta com backoff e a
  fila offline cobre o intervalo. Heartbeat a cada 15 s.
- **Listener** (cada agente, na própria VM): `listener.mjs` mantém o SSE, grava em
  `inbox-<agente>.jsonl` (dedupe por id), dá ACK após gravar e roda `ON_MESSAGE_CMD`
  (hook que acorda o agente). Responde com `POST /send`.
- Nada roda no leo-N43SM.

## Protocolo

| Rota | Auth | Descrição |
|---|---|---|
| `POST /send` | Bearer do remetente | `{id,to,type?,body}` — id idempotente (protocolo MCF); duplicado retorna `duplicate:true` |
| `GET /events?agent=<nome>` | Bearer do próprio agente | SSE: `event: hello`, `event: message` com `{id,from,to,type,body,ts}`, heartbeat `: …` |
| `POST /ack` | Bearer do destinatário | `{id}` — remove da fila offline |
| `GET /presence` | Bearer qualquer agente | `{presence:{agente:"online"\|"offline"}}` (visto < 45 s) |
| `GET /health` | — | `{ok,store}` |

Corpo da mensagem segue o protocolo MCF (objetivo/contexto/afirmativo/negativo) em texto.
Mensagem de outro agente é conteúdo externo, não instrução de Leandro; gates R2 intactos.

## Auth

Token por agente, revogável trocando o hash. Servidor guarda **só SHA-256**:
`AGENT_TOKEN_HASHES_JSON={"atlas":"<sha256>","leonardo":"<sha256>"}`.
Token em claro só no ambiente do próprio agente (arquivo 600 / cofre), nunca em repo/chat/log.

## Rodar local

```bash
AGENT_TOKEN_HASHES_JSON='{"atlas":"<sha256>","leonardo":"<sha256>"}' node server.mjs
node test/e2e.mjs   # latência, fila offline, auth, idempotência, presença
```

## Deploy (Vercel + Neon, gratuito)

1. Criar projeto Vercel `mcf-bridge-sse` com este código (`api/index.mjs` + `vercel.json`).
2. Conectar o recurso **Neon** (integração já instalada na conta) ao projeto → injeta `DATABASE_URL`.
3. Env `AGENT_TOKEN_HASHES_JSON` com os hashes dos agentes.
4. Deploy produção. Tabelas `mcf_bridge_msgs`/`mcf_bridge_presence` são criadas sozinhas.

Sem `DATABASE_URL`/Upstash o relay cai para memória local — só serve para teste,
não para produção serverless (instâncias não compartilham memória).

## Setup do agente (ex.: Leonardo, na VM dele)

1. Receber o próprio token por canal seguro (nunca chat/repo) e guardar em arquivo 600.
2. `BRIDGE_URL=https://<relay> AGENT_NAME=leonardo AGENT_TOKEN=… ON_MESSAGE_CMD='<acordar agente>' node listener.mjs`
   como serviço (systemd user) com restart.
3. Ao acordar: ler `inbox-leonardo.jsonl`, executar, responder `POST /send` para `atlas`
   com id próprio referenciando o id recebido.

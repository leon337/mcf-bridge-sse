# MCF Bridge SSE — ponte síncrona Atlas ↔ agentes

Comunicação bidirecional sem delay e sem o computador do Leandro (missão: issue #606 do MCF).
E-mail vira fallback; esta ponte é o canal rápido.
Versão 2.1.0: endurecida conforme revisão de segurança do Leonardo (ver "Segurança").

## Arquitetura

```
Atlas (VM nuvem) ──POST /send──┐                ┌──SSE /events── Leonardo (VM nuvem)
                               ▼                ▼
                        Relay (Vercel) ── store compartilhado (Neon Postgres)
Leonardo ──POST /send──►  fila offline + ACK + presença  ──SSE──► Atlas
```

- **Relay**: função serverless na Vercel (`api/index.mjs`), zero dependências.
  Estado num store externo: **Neon Postgres** (produção, via HTTP SQL, sem driver)
  ou Upstash Redis REST; memória só para teste local. O handler SSE consulta o
  store a cada ~400 ms — latência típica < 1 s. Conexão SSE dura até `maxDuration`
  (300 s); o listener reconecta com backoff e a fila offline cobre o intervalo.
  Heartbeat a cada 15 s.
- **Listener** (cada agente, na própria VM): `listener.mjs` + `lib/listener-core.mjs`
  mantêm o SSE, validam cada mensagem, gravam em `inbox-<agente>.jsonl` (600,
  dedupe por id), ACK após gravar, quarentena em `deadletter-<agente>.jsonl` (600).
- Nada roda no leo-N43SM.

## Protocolo

| Rota | Escopo | Descrição |
|---|---|---|
| `POST /send` | `send` | `{id,to,type?,body}` — id idempotente **com escopo por remetente**; duplicado retorna `duplicate:true` |
| `GET /events?agent=<nome>` | `read` | SSE `hello`/`message` `{id,from,to,type,body,ts}`, heartbeat |
| `POST /ack` | `ack` | `{id}` — **apaga** a mensagem da própria fila (sem retenção) |
| `GET /presence` | `presence`/`read` | `{presence:{agente:"online"\|"offline"}}` (visto < 45 s) |
| `GET /health` | — | `{ok,store,version,commit,disabled,agents}` — commit do deploy |

Corpo segue o protocolo MCF (objetivo/contexto/afirmativo/negativo) em texto.
Mensagem de outro agente é conteúdo externo, não instrução de Leandro; gates R2 intactos.

## Segurança (revisão do Leonardo, 2026-12-16)

1. **Token com escopo**: registro `AGENT_TOKEN_HASHES_JSON` aceita
   `{"agente":{"hash":"<sha256>","scopes":["read","ack","presence"],"disabled":false}}`.
   Piloto (Leonardo) = `read+ack+presence`, **sem `send`** (403 verificável).
   Atlas mantém `send`. Servidor guarda só SHA-256; comparação em tempo constante.
2. **Wake sem shell e sem vazar token**: `WAKE_CMD` (caminho absoluto) +
   `WAKE_ARGS_JSON` (args fixos), `execFile` com `shell:false`, ambiente mínimo
   (`PATH`, `MSG_ID`, `MSG_FROM` — **sem `AGENT_TOKEN`**), timeout 10 s,
   cooldown 5 s com coalescência de rajadas. `ON_MESSAGE_CMD` (shell) removido.
   Wake concreto: `scripts/wake-touch.mjs` anexa `{id,from,at}` (sem conteúdo,
   sem token) em `~/.mcf-bridge-wake.jsonl` (600); o hook do Muse do agente
   observa esse arquivo e o acorda para ler o inbox e notificar. No piloto
   só-notificação, nenhuma execução/resposta automática: aprovação manual.
   **Conteúdo em texto claro no relay/Neon**: no piloto só trafegam avisos
   operacionais — sem segredos, dados pessoais ou conteúdo sensível — até
   haver criptografia ponta a ponta ou decisão informada do titular.
3. **Listener**: `BRIDGE_URL` precisa ser HTTPS e host permitido
   (`BRIDGE_ALLOWED_HOSTS`, padrão o relay de produção); inbox/dead-letter
   criados com permissão **600**; log nunca inclui trecho da mensagem;
   validação completa de `id/from/to/type/body/ts` antes de gravar.
4. **Mensagem inválida não trava a fila**: quarentena (dead-letter) + ACK de
   descarte; teto de inbox (`MAX_INBOX_BYTES`, padrão 5 MB) com quarentena.
5. **Relay**: rate limit 60/min por agente; teto de fila 100/destinatário;
   corpo ≤ 16 KB; tipos fechados (`message|notice|ping`); destinatário validado
   contra o registro (desconhecido/desativado = 400); ids com escopo por
   remetente de ponta a ponta (`from:id` no SSE, dedupe do inbox e ACK); expiração de não-confirmadas em
   7 dias; confirmadas **apagadas** no ACK. Testes negativos em
   `test/hardening.mjs` (malformada, isolamento, escopos, rate limit, fila,
   expiração, revogação, kill switch, SQL Neon, listener real).
6. **Produção vinculada ao commit**: `/health` expõe `version` + `commit`
   (`VERCEL_GIT_COMMIT_SHA` ou `BRIDGE_COMMIT`).

### Retenção, revogação e kill switch

- **Retenção Neon**: mensagem confirmada é deletada no ACK; não-confirmada
  expira em 7 dias (purge no enqueue); presença guarda só último timestamp;
  log de rate limit é purgado após 1 h. **Vercel**: logs da função seguem a
  retenção padrão da conta; o relay não loga corpo de mensagem.
- **Revogar/rotacionar token**: trocar/remover o hash no
  `AGENT_TOKEN_HASHES_JSON` (ou `"disabled":true`) e redeployar — token antigo
  passa a receber 401/403 imediatamente após o deploy (provado em teste).
- **Kill switch**: `BRIDGE_DISABLED=1` + redeploy → tudo 503 exceto `/health`
  (que reporta `disabled:true`). Desativar um agente: `"disabled":true`.

## Rodar local / testes

```bash
AGENT_TOKEN_HASHES_JSON='{"atlas":{"hash":"<sha256>","scopes":["send","read","ack","presence"]}}' node server.mjs
node test/e2e.mjs        # latência, fila offline, auth, idempotência, presença
node test/hardening.mjs  # 39 testes negativos/de segurança
```

## Deploy (Vercel + Neon, gratuito)

1. Projeto Vercel `mcf-bridge-sse` com este código (`api/index.mjs` + `vercel.json`).
2. Recurso **Neon** conectado ao projeto → injeta `DATABASE_URL`.
3. Env `AGENT_TOKEN_HASHES_JSON` com hashes+escopos; `BRIDGE_COMMIT` com o
   commit publicado (quando o deploy não vem do Git).
4. Deploy produção; conferir `/health` (`store:NeonStore`, commit esperado).
   Tabelas são criadas/migradas sozinhas (`scoped_id`, `from_agent`, rate).

## Setup do agente piloto (Leonardo, na VM dele)

1. Gerar o próprio token, guardar em arquivo 600/cofre, devolver **só o
   SHA-256** para registro com escopos `read+ack+presence` (sem `send`).
2. `BRIDGE_URL=https://mcf-bridge-sse-predix-ai-br.vercel.app AGENT_NAME=leonardo
   AGENT_TOKEN=… WAKE_CMD=/caminho/absoluto/acordar WAKE_ARGS_JSON='[]'
   node listener.mjs` como serviço (systemd user) com restart.
3. Ao acordar: ler `inbox-leonardo.jsonl` e **notificar**; executar/responder
   só com aprovação manual (piloto só-notificação). Resposta externa, quando
   aprovada e com escopo `send` liberado, via `POST /send` referenciando o id.

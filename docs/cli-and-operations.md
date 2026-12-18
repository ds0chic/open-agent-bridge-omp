# CLI y Operación

> **Archivo de V1 (Node/TypeScript).** No uses estas instrucciones para instalar o arrancar el Hub Rust. Consulta la [guía actual](../README.md) y las [operaciones del Hub](hub-upgrade.md).

## Resumen

La CLI pública se registra en [`src/cli/index.ts`](../src/cli/index.ts) y se distribuye bajo los binarios `open-agent-bridge` y su alias corto `oab`.

En desarrollo, los ejemplos de este documento usan:

```bash
pnpm run dev -- <comando>
```

Con build compilado e instalada globalmente (`bash bin/install.sh` o `npm install -g .`), el equivalente es:

```bash
open-agent-bridge <comando>
oab <comando>                 # alias corto, idéntico
```

## Instalación (poner `oab` en el PATH)

Dos rutas según el punto de partida:

```bash
# Ruta A — desde cero
git clone <repo-url> && cd open-agent-bridge
bash bin/install.sh            # pnpm install + build:all + npm install -g .
oab doctor

# Ruta B — repo ya clonado
cd open-agent-bridge
pnpm install && pnpm run build:all && npm install -g .
```

`bin/install.sh` verifica que `oab` quede en el PATH; si no, imprime la línea `export PATH=...` a agregar en tu `~/.bashrc`/`~/.zshrc`. En modo contributor podés seguir usando `pnpm run dev -- <comando>` sin instalar global.

## Comandos de baja fricción (setup y ciclo de vida)

### `init`

Wizard de configuración para un proyecto. Detecta el cwd, pregunta `identity` y clientes, escribe/mergea `.mcp.json` (inyectando `AGENT_BRIDGE_IDENTITY`), levanta el registry como daemon, instala la pieza de cada cliente (OpenCode → `opencode install-plugin --project`; OMP → `omp install-extension --project`; Antigravity → `antigravity install-plugin`) y registra el MCP en Codex (`codex mcp add` global sin proyecto ni identity; la identity va al `.codex/config.toml` del proyecto). Después alcanza con el comando a secas — `claude`, `codex`, `opencode`, `omp`, `agy`: todos reciben los mensajes como turno nuevo en la sesión viva (ver [Entrega nativa por cliente](./cli-reference.md#entrega-nativa-por-cliente)).

Opciones: `--identity <id>`, `--client <claude|codex|opencode|antigravity|omp>` (repetible o separado por comas), `--project <path>`, `-p, --port <number>`, `--mode <linked|local>`, `-y, --yes` (no interactivo).

```bash
oab init                                  # interactivo
oab init --yes --identity dev --client claude   # scripting/CI
oab init --yes --client opencode,omp,antigravity # plugin de OpenCode + extensión de OMP + plugin de agy
```

### Instaladores por cliente

`init` los llama solo; se pueden correr a mano para reinstalar o actualizar.

```bash
oab opencode install-plugin [--project <path>] [--global]  # OpenCode 2: <plugins>/open-agent-bridge/{index.ts,tui.ts}; OpenCode 1: agent-bridge.ts
oab omp install-extension [--project <path>]               # extensión + .omp/mcp.json (o <path>/.omp/)
oab antigravity install-plugin                             # agy plugin install <repo>/plugins/open-agent-bridge (MCP + hooks + skill)
```

Si un manifiesto JSON existente no se puede parsear (`.mcp.json` en `init`, `mcp config --write` y `omp`; `.opencode/package.json` en `opencode install-plugin`), el comando aborta con código ≠ 0, informa la ruta y el error de parseo, y deja el archivo intacto: no lo sobrescribe ni crea backup. Lo mismo vale para `.mcp.json` con forma inválida (raíz que no sea un objeto JSON, o `mcpServers` que no sea un objeto): falla con ruta y error antes de escribir. `oab claude` aplica el mismo contrato al leer un `.mcp.json` existente para fijar el `--registry-url`: si no puede parsearlo, aborta antes de lanzar Claude con la ruta y el error, sin escribir el archivo. En `.codex/config.toml`, el servidor solo se considera declarado si existe una cabecera real `[mcp_servers.<nombre>]` en su propia línea: una mención en un comentario o dentro de un valor string no cuenta y el bloque se agrega.

Reiniciá el agente después de instalar. En agy, el hook `SessionStart` le pide al agente que corra `open-agent-bridge antigravity attach` una vez por sesión de agy: es lo que habilita la entrega en vivo (agy solo da el token de su language server a los comandos de su agente). Sin `attach`, agy no recibe en vivo: el adapter deja los mensajes pendientes y el hook `Stop` los entrega al terminar el turno.

### `up` / `down` / `status`

Gestionan el registry como **daemon en background** (reemplaza tener una terminal dedicada). El PID y el puerto se guardan en `.open-agent-bridge/registry.json`. `up` es idempotente (health-first: reusa un registry ya levantado). `down` apunta al puerto persistido y limpia PID stale.

```bash
oab up [--port 4999]      # arranca en background (idempotente)
oab status                # salud + agentes + .mcp.json
oab down                  # detiene el daemon
```

### `claude`

Atajo opcional (con Claude Code ≥ 2.1.224 alcanza `claude` a secas). Lanza Claude Code cableado al bridge: asegura registry + `.mcp.json`, setea `AGENT_BRIDGE_IDENTITY`/`AGENT_BRIDGE_PROJECT`, y hace `spawn` de `claude` (sin flag dangerous: la entrega usa el inbox socket nativo de Claude Code ≥ 2.1.224; `--legacy-channels` fuerza `--dangerously-load-development-channels server:open-agent-bridge`). Flags extra se pasan tal cual a `claude`.

```bash
oab claude --identity dev [--project <path>] [--port 4999] [-- <flags de claude>]
```

### `doctor`

Diagnóstico sin abortar: Node ≥ 22, `oab` en PATH, registry alcanzable, `.mcp.json` presente + identity, binarios de cliente (`claude`/`codex`/`opencode`/`agy`/`omp`), entrega nativa por versión (Claude Code ≥ 2.1.224; Codex 0.142+ con binding exacto), la pieza instalada en cada agente que la necesita (plugin de OpenCode — *outdated* si es el archivo suelto `agent-bridge.ts` o le falta `tui.ts` —, extensión + registro MCP de OMP, plugin `oab` de agy vía `agy plugin list --json`) y registro del MCP en Codex, incluido el aviso de un `AGENT_BRIDGE_PROJECT` fijado en el config global. Soporta `--json`.

```bash
oab doctor
```

## Comandos principales

### `start [path]`

Arranca un agente para el directorio indicado.

Opciones:

- `-p, --port <number>`: puerto deseado
- `--registry`: arranca el registry en lugar de un agente
- `--mcp`: arranca el adaptador MCP en `stdio`
- `--registry-url <url>`: URL del registry

Ejemplos:

```bash
pnpm run dev -- start .
pnpm run dev -- start /ruta/al/proyecto --port 5007
pnpm run dev -- start . --registry-url http://localhost:4999
```

Comportamiento:

- si `--registry` esta activo, crea `RegistryServer`
- si `--mcp` esta activo, crea `McpAgentBridge`
- si no, crea `AgentServer`

### `registry start`

Arranca el registry HTTP/WS.

Opciones:

- `-p, --port <number>`: puerto del registry, default `4999`
- `-d, --daemon`: corre detached en background y retorna de inmediato (equivalente a `oab up`)

Ejemplo:

```bash
pnpm run dev -- registry start
oab registry start --daemon
```

### `registry stop`

Detiene el daemon del registry (lee `.open-agent-bridge/registry.json`). Equivalente a `oab down`.

```bash
oab registry stop
```

### `registry status`

Consulta `GET /health` del registry.

Opciones:

- `--registry-url <url>`: default `http://localhost:4999`

Ejemplo:

```bash
pnpm run dev -- registry status
```

### `list`

Lista los agentes activos.

Opciones:

- `--skill <tag>`: filtra por tag o `skill.id`
- `--project <path>`: filtra por nombre o path de proyecto
- `--json`: salida JSON
- `--registry-url <url>`

Ejemplos:

```bash
pnpm run dev -- list
pnpm run dev -- list --skill endpoint-find
pnpm run dev -- list --project billing
pnpm run dev -- list --json
```

### `health [agent-id]`

Verifica salud de un agente concreto o de todos.

Opciones:

- `--json`
- `--registry-url <url>`

Ejemplos:

```bash
pnpm run dev -- health
pnpm run dev -- health 7c3cc0aa
```

Comportamiento:

- primero consulta el registry
- luego llama `GET /health` de cada agente
- marca como `unreachable` si el agente no responde

### `ask <agent-id> <message>`

Envia una tarea a un agente.

Opciones:

- `--skill <id>`: fuerza una skill concreta
- `--json`
- `--stream`: declarado en CLI, pero el flujo streaming no esta implementado end-to-end
- `--registry-url <url>`

Ejemplos:

```bash
pnpm run dev -- ask billing-api "find payment endpoint"
pnpm run dev -- ask billing-api "list files" --skill file-search
pnpm run dev -- ask 7c3cc0aa "auth route" --skill endpoint-find
```

Resolución del agente:

- intenta `registry.getAgent(agentId)`
- si falla, busca por nombre parcial o prefijo de `agentId`

### `find <query>`

Busca agentes por skill o proyecto.

Opciones:

- `--json`
- `--registry-url <url>`

Ejemplos:

```bash
pnpm run dev -- find endpoint-find
pnpm run dev -- find billing
```

### `delegate <skill-id> <message>`

Busca agentes saludables con una skill y usa el primero disponible.

Opciones:

- `--json`
- `--registry-url <url>`

Ejemplo:

```bash
pnpm run dev -- delegate code-query "search for paymentRetry"
```

Comportamiento actual:

- filtra por `healthy: true`
- toma `agents[0]`
- no aplica ranking adicional

### `broadcast <message>`

Envia la misma tarea a todos los agentes saludables.

Opciones:

- `--json`
- `--registry-url <url>`

Ejemplo:

```bash
pnpm run dev -- broadcast "project info"
```

La salida usa `Promise.allSettled`, por lo que cada agente puede fallar sin abortar todo el broadcast.

## MCP

### `mcp start`

Arranca `McpAgentBridge` en `stdio`.

Opciones:

- `--registry-url <url>`
- `--project <path>`
- `--no-auto`
- `--no-skill-tools`

Ejemplo:

```bash
pnpm run dev -- mcp start
```

Auto mode actual:

- si no hay registry en `localhost:4999`, arranca uno embebido
- si no hay agentes saludables, arranca un agente local para `cwd` o `AGENT_BRIDGE_PROJECT`

### `mcp server`

Arranca el adaptador MCP en HTTP/SSE.

Opciones:

- `-p, --port <number>`: default `6000`
- `--registry-url <url>`

Ejemplo:

```bash
pnpm run dev -- mcp server --port 6000
```

Endpoints expuestos:

- `GET /`
- `GET /mcp`
- `POST /mcp/message`

### `mcp config`

Imprime o escribe/mergea la entrada `.mcp.json`. El merge es no destructivo (preserva otros `mcpServers` y claves). Si el archivo existe pero no es JSON válido, o parsea pero su raíz no es un objeto JSON / `mcpServers` no es un objeto, falla con código ≠ 0 indicando la ruta y el error; el archivo queda byte a byte intacto y no se imprime `written`/`updated`.

Opciones:

- `--write`: escribe/mergea `.mcp.json` en el cwd
- `--identity <id>`: inyecta `AGENT_BRIDGE_IDENTITY` en `env` (default `global`, que se omite)
- `--global`: invoca el binario por nombre (`open-agent-bridge`) — para instalación global/linked
- `--local`: invoca `node <dist>/cli/index.js` — sin instalación global

Si no se pasa `--global` ni `--local`, se autodetecta: `linked` si `oab`/`open-agent-bridge` está en el PATH, si no `local`.

Ejemplos:

```bash
oab mcp config                              # imprime (autodetecta modo)
oab mcp config --write --identity dev       # escribe/mergea con identity
oab mcp config --write --global             # fuerza comando por nombre de binario
```

### `mcp status`

Muestra:

- agentes saludables conectados
- meta-tools MCP
- tools por agente/skill
- resources disponibles

Ejemplo:

```bash
pnpm run dev -- mcp status
```

## Dashboard

### `dashboard`

Imprime la URL del dashboard y, salvo que se desactive, intenta abrir el navegador.

Opciones:

- `--no-open`
- `--port <number>`: default `4999`

Ejemplo:

```bash
pnpm run dev -- dashboard --no-open
```

## Operación típica

### Flujo mínimo

```bash
pnpm run dev -- registry start
pnpm run dev -- start .
pnpm run dev -- list
pnpm run dev -- ask <agent-id> "project info"
```

### Flujo con dashboard

Terminal 1:

```bash
pnpm run dev -- registry start
```

Terminal 2:

```bash
pnpm run dev -- start .
```

Terminal 3:

```bash
pnpm run dev:dashboard
```

## Herdr: Claude Code, Codex y OMP en terminales nativas

Herdr es el punto de entrada principal del producto. La regla de convivencia es **una sesión de cliente por terminal nativa de Herdr**, todas con la misma `identity`:

```text
Herdr workspace
├─ terminal 1  oab up
├─ terminal 2  oab claude --launcher ccr
├─ terminal 3  oab codex start
└─ terminal 4  omp        (extensión de OMP instalada)
```

El hub direcciona cada mensaje por el **session id nativo** del cliente (uuid de Claude Code, thread id de Codex, session id de OMP). El id de terminal/pane que asigna Herdr es solo UI/transporte: nunca se usa para rutear, ni se deriva un target del directorio, del PID o de la hora de creación. Dos sesiones en el mismo directorio siguen siendo targets distintos.

### Preparación única

```bash
cd <proyecto>
oab up                                             # registry daemon en :4999 (idempotente)
oab init --yes --client codex,omp --identity dev --project .
```

Eso deja el registro MCP de Codex (`.codex/config.toml` del proyecto), la extensión + `.omp/mcp.json` de OMP y también un `.mcp.json` para Claude Code (el wizard lo escribe siempre). Para Claude elegí **una sola** declaración MCP:

- **Instalación local del fork en este host**: una sola entrada global `open-agent-bridge` en `~/.claude.json`, con `node C:/Users/Colby/work/open-agent-bridge-omp/dist/cli/index.js mcp start`. No hace falta ningún hook: el adapter lee `~/.claude/sessions/<pid>.json` (o `$CLAUDE_CONFIG_DIR/sessions/<pid>.json`) y valida el PID vivo contra el `procStart` y el `pidDomain` del record. No instales además el plugin ni dupliques la entrada en `.mcp.json`.
- **Setup por proyecto en otra máquina**: usá la entrada `.mcp.json` que escribió `init`. Para usar el plugin, cargá el de este checkout; no instales el marketplace upstream suponiendo que contiene los cambios de este fork. Elegí siempre una sola declaración MCP. No hacen falta hooks de sesión: `/clear`, `/resume` y `--fork-session` reescriben `sessions/<pid>.json` y el adapter rebindea en el siguiente límite de entrega; si el record desaparece (la sesión terminó) la entrada se da de baja en vez de quedar anunciada como sana.

El modelo no lo configura `oab`: cada cliente usa el suyo (en la aceptación, `ccr`, Codex y OMP apuntaron a `commandcode/deepseek/deepseek-v4.1-flash`).

### Terminal de Claude Code (ccr)

`oab claude` es el punto de entrada: asegura el registry, escribe `.mcp.json` con el `--registry-url` del puerto elegido (si ya existe, solo ajusta ese flag sin tocar el resto de la entrada), fija `AGENT_BRIDGE_PROJECT` y `AGENT_BRIDGE_IDENTITY`, y lanza Claude. Por defecto usa el binario `claude`; para pasar por **Claude Code Router**:

```bash
oab claude --launcher ccr --identity dev
```

Descubrimiento del wrapper, en orden: `--ccr-script <ruta>` → `OAB_CCR_SCRIPT` → `ccr.ps1` en PATH (Windows) → `ccr` en PATH. Si no está en PATH:

```bash
oab claude --launcher ccr --ccr-script C:/ruta/a/claude-router/ccr.ps1 --identity dev
```

Un `.ps1` se ejecuta como `powershell -NoProfile -ExecutionPolicy Bypass -File <ccr.ps1> <args de Claude>` con argumentos separados y `shell: false`; nunca se concatena una línea de comando. En sistemas no Windows el script se ejecuta directo (con `pwsh` para `.ps1`). Un `.cmd`/`.bat` se rechaza a propósito: cmd volvería a parsear los flags de Claude.

El proceso ccr hereda el entorno anterior, así que Claude y el servidor MCP comparten el mismo entorno. La identidad de sesión no viaja por el entorno: la escribe el propio Claude en `$CLAUDE_CONFIG_DIR/sessions/<pid>.json` (por defecto `~/.claude/sessions/`), y el adapter la lee por `process.ppid`, valida el PID vivo y rebindea en cada límite de entrega. Si lanzás `ccr` a mano en vez de `oab claude --launcher ccr`, exportá solo `AGENT_BRIDGE_PROJECT` y `AGENT_BRIDGE_IDENTITY` por terminal. El modelo y las rutas de ccr se configuran en el `router.config.json` de ccr; `oab` no los modifica. Flags extra después de `--` se pasan tal cual a Claude.

La primera ejecución de `ccr`/Claude Code muestra el prompt de confianza del proveedor: **hay que aprobarlo explícitamente**. No lo saltees con flags de bypass, y no documentes ni automatices esa aprobación.

### Terminal de Codex

```bash
oab codex start --project . --identity dev
```

`oab codex start` levanta el registry si falta, arranca el app-server (`ws://127.0.0.1:4500+`, autoincrementa si está ocupado), lanza la TUI normal de Codex contra el proxy por-TUI y adopta el thread exacto que la propia TUI crea o reanuda. No agregues `--remote` a mano. `/new` en la TUI emite un thread nuevo y reenlaza; el id anterior deja de ser direccionable.

### Terminal de OMP

```bash
oab omp install-extension --project . --identity dev   # una vez
omp
```

El instalador copia la extensión a `.omp/extensions/` y el comando MCP a `.omp/mcp.json` con `enabled: false`, para evitar el arranque duplicado del administrador diferido. En `session_start`, la extensión lanza el comando como hijo del host y registra sus herramientas antes del primer turno; también publica el session id nativo y acepta mensajes por el host inbox. Reiniciá `omp` después de instalar.

La extensión lee `sessionManager.getCwd()` una vez al iniciar o reiniciar la sesión y publica ese proyecto con su binding nativo. No hay polling del directorio; un cambio de ubicación mientras OMP sigue abierto se aplica al reiniciar la sesión. El adaptador resuelve el proyecto publicado al inicializarse, aunque los MCP roots conserven el directorio de arranque, y reutiliza el registro al reconectar el registry. El directorio es metadata de presentación: reanudar la misma sesión nativa desde otro directorio conserva su dirección. Los eventos de ciclo de vida siguen publicando los cambios de id nativo y la entrega valida el id exacto de sesión.

### Terminal de Grok Build

```powershell
grok mcp add open-agent-bridge -- node <repo>/dist/cli/index.js mcp start   # una vez
# ~/.grok/config.toml
# [cli]
# use_leader = true
grok
```

Grok lanza un MCP por sesión con `GROK_SESSION_ID`; ese id es la dirección exacta y `/new` o fork dan uno nuevo. La entrega necesita el modo leader: un único proceso `grok agent leader` hospeda las sesiones de todos los frontends (TUI, IDE, escritorio) y es el padre de sus MCP. El adapter verifica que su padre sea el pid de `~/.grok/leader*.lock` y manda el mensaje como `session/prompt` por `grok agent --leader stdio`; queda aceptado cuando `_x.ai/queue/changed` lo muestra en cola o en curso. Sin leader la sesión no tiene canal de entrada y la entrega falla visible (`pre_native`). Cambiar `use_leader` requiere reiniciar `grok`.

### Nombre y remarks

Dentro de cada sesión, `session_info` muestra el binding exacto y acepta `name`/`remarks` opcionales. Se persisten en `registry.sqlite` por `(client, identity, session id)`: reanudar la misma sesión restaura nombre y remarks; fork, sesión nueva o `/clear` obtienen un id nuevo y no heredan metadata. Los tokens y rutas de socket de transporte nunca se guardan como metadata pública.

### Direccionamiento

Desde otra sesión, `message_client_session(sessionId="<id nativo>")` (o `clientId=<agentId exacto>`) es el camino correcto. `project=` está deshabilitado para Claude/Codex/OMP/Grok: un mismo directorio puede tener varias sesiones y el hub no elige un peer. Un target offline, desenlazado o cambiado devuelve error visible (`409` en HTTP / `isError` en MCP), no se guarda para replay y no se redirige. Para inspeccionar el estado de una entrega usá `message_status(messageId=...)` (o `GET /channel/messages/:conversationId/:messageId/status` desde un panel) y, si corresponde, `resend_message`.

## Contrato HTTP/WS existente para un panel futuro

Estas son las superficies reales que el registry ya expone; no hay que inventar rutas. El panel puede consumirlas tal cual. Base: `http://localhost:4999` (bind solo local, sin auth; tratalo como API local). WebSocket: `ws://localhost:4999/ws`.

### Lectura

| Método y ruta | Uso |
| :--- | :--- |
| `GET /health` | `{ status, agents, wsConnections, wsDashboardClients, timestamp }`. |
| `GET /agents?entryType=client&identity=<id>` | Sesiones registradas. Cada `RegistryEntry` trae `agentId`, `name`, `projectPath`, `identity`, `healthy`, `lastHeartbeat`, `clientInfo`, `session` (`{ client, id, name?, remarks?, transport? }`) o `sessionStatus: "unbound"`, y `wsConnected`. Para `entryType: "client"` la entrada solo es `healthy` si además tiene su WS identificado abierto; `?healthy=` filtra sobre ese valor derivado, no sobre el booleano almacenado. `identity` y `entryType` se filtran en el servidor. |
| `GET /agents/:id` | Una entrada exacta por `agentId`; `404` si no existe. Incluye `wsConnected` y aplica la misma derivación de `healthy` que el listado. |
| `GET /channel/conversations?pending=true` | Lista de conversaciones con `lastMessage`, `pendingReply`, `expired`, `lastAckState` y `status`. |
| `GET /channel/conversations/:id` | Snapshot completo `{ conversationId, messages, acknowledgements }`. |
| `GET /channel/messages/:conversationId/:messageId/status` | Estado exacto de un mensaje (misma clasificación pura que `message_status` y el guard de retry). `200` con `{ conversationId, messageId, state: "delivered"\|"failed"\|"unknown", lastAckState?, lastAckDetail?, lastAckAt?, fromAgentId, toAgentId?, targetSessionId?, attemptCount, createdAt, expiresAt?, contentPreview, deliveredEarlier, targetLive?, resendable, resendBlockReason?, acks: [{ state, actorId, detail?, timestamp, attemptCount? }] (últimos 5) }`; `404` si el mensaje no pertenece a esa conversación. |
| `GET /dashboard` | Dashboard estático si `dashboard/dist` existe; si no, `503` con el comando de build. |

### Escritura

| Método y ruta | Uso |
| :--- | :--- |
| `POST /channel/messages` | Crea un mensaje. Requeridos: `fromAgentId`, `kind`, `content`; para target exacto, `toAgentId` + `identity`. Responde `201` (creado), `200` con `deduplicated: true` (mismo `messageId`) o `409` si el target exacto está offline/desenlazado/reconectando — en `409` no se persiste nada. |
| `POST /channel/acks` | Registra un ACK: `conversationId`, `messageId`, `state`, `actorId`, `actorType`, `timestamp?`, `detail?`, `attemptCount?`. |
| `POST /channel/messages/:conversationId/:messageId/retry` | Reenvío explícito solo con prueba de fallo antes de entrega nativa (`resendable: true`); rechaza `unknown`, entregados y targets cambiados u offline. |
| `POST /channel/conversations/:id/suppress` | Oculta la conversación. |
| `DELETE /channel/conversations/:id/suppress` | La reactiva. |
| `POST /sessions/metadata` | Único escritor de `name`/`remarks`: `{ client, sessionId, identity?, name?, remarks? }`. No acepta transporte ni credenciales. |
| `POST /agents` · `DELETE /agents/:id` · `POST /agents/:id/heartbeat` | Registro, baja y heartbeat de agentes. |
| `POST /agents/:id/message` | Relay `agent.message` por WS; devuelve `delivered: true/false` (`event-only` si no hay WS). |
| `POST /agents/:id/ag-ui` | Proxy SSE del streaming AG-UI del agente. |
| `POST /events` | Eventos de tarea de los agentes; se reemiten al dashboard por WS. |

### WebSocket `/ws`

Al conectar, el servidor manda `{ type: "snapshot", agents: [...] }` y después los eventos del bus. Un panel/dashboard puede conectarse **sin** `identify` y solo observar. Un cliente que quiera entrega dirigida manda `{ type: "identify", agentId }` y recibe `{ type: "identified", agentId }`; también puede relayar `{ type: "agent.message", data }`.

Eventos emitidos:

```text
snapshot
agent.registered | agent.deregistered | agent.heartbeat | agent.updated
agent.unhealthy | agent.removed
agent.message
channel.message | channel.ack
channel.conversation.suppressed | channel.conversation.revived
task.update | claude.notify
```

Payload de evento: `{ type, timestamp, data }` (salvo `snapshot`). El keepalive es ping/pong cada 15 s.

### Reglas que el panel debe respetar

- Mostrar y direccionar por `session.id`/`agentId`, nunca por proyecto, directorio, PID ni pane de Herdr. `sessionStatus: "unbound"` significa visible pero **no direccionable**.
- No reintentar automáticamente un `409`: el mensaje no quedó guardado. El reenvío explícito va por `retry` y el registry lo rechaza si el target cambió.
- No asumir que un ACK `delivered_to_bridge` significa que el agente leyó: esperar `displayed_to_client` o `answered`.
- Para el estado por mensaje usá `GET /channel/messages/:conversationId/:messageId/status`, que comparte clasificador con la tool MCP `message_status` y con el guard de retry. No derives el estado del último ACK global de la conversación. `unknown` no es reintentable (la entrega pudo haber ocurrido); `failed` solo si `resendable: true`; `delivered` es terminal. `targetLive` exige el mismo `agentId` registrado y healthy, con el mismo session id nativo y su WS identificado; si no, es `false` con `resendBlockReason`.

## Señales operativas importantes

- Autorrecuperación: activación y ACKs terminales tienen presupuesto rápido (≈7.7 s de registro; 30×2 s de ACK) y después slow probes cada 10 s sin límite. La activación recupera registro + identify cuando el registry vuelve; los ACKs pendientes se coalescen por identidad semántica y se reenvían con su payload exacto en cada `identified`. Desactivar/cerrar cancela timers y limpia la cola; es recuperación en proceso (at-least-once), no una cola durable entre procesos.
- El registry y los agentes hacen bind en `localhost`.
- La entrega a OpenCode y OMP pasa por host inbox sockets en `$XDG_RUNTIME_DIR/open-agent-bridge/` (0700/0600); la de agy, por `agy-<pid>.json` en el mismo directorio. Claude Code, Codex y OMP se direccionan por su **session id nativo exacto** (uuid de Claude, thread id de Codex, session id de OMP): un target offline, limpiado o cambiado se rechaza con `failed` y **no** se guarda para replay ni se redirige a un peer del mismo directorio. `session_info` permite fijar `name`/`remarks`, que se persisten por identidad nativa en `registry.sqlite`. Codex necesita `oab codex start` para publicar su thread id y endpoint WS exactos; sin binding falla cerrado.
- El registry no persiste datos; reiniciar el proceso limpia el estado.
- El dashboard servido por el registry requiere que exista `dashboard/dist`.
- `build:all` copia `dashboard/dist` a `dist/dashboard`, pero el registry en runtime consulta `../../dashboard/dist` relativo al archivo compilado. En la práctica conviene compilar el dashboard en su carpeta original antes de usar `/dashboard`.

## Errores y limitaciones frecuentes

- Si `list`, `find`, `health`, `delegate` o `broadcast` fallan, primero valida que el registry este arriba.
- Si un agente aparece en el registry pero `health` lo marca como `unreachable`, valida que siga escuchando en su puerto.
- `ask --stream` no debe documentarse como funcional; hoy solo existe la bandera en la CLI.
- No hay selección inteligente de agente en `delegate`; solo usa el primer match saludable.

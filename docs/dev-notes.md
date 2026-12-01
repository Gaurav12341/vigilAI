# Developer notes

Environment quirks, framework gotchas and LLM-provider findings collected while building Vigil.
[Phases.md](../Phases.md) links here; read the section you need, not the whole file.

## Environment and framework gotchas

- **Image builds in Codespaces:** `tcp_mtu_probing` is per network namespace, so BuildKit's build
  containers don't get it and PyPI/NuGet downloads stall ("Failed to download … after 3 retries").
  `make images` (run by `make up`) builds with `docker build --network host`. Compose's own
  builder refuses `network: host` without an `--allow=network.host` grant, so it isn't used for builds.

- **Codespaces network quirk:** TLS handshakes with post-quantum key shares hang unless
  `net.ipv4.tcp_mtu_probing=1` is set. `.devcontainer/post-start.sh` sets it. If `uv sync` or
  Docker pulls hang in the default image, run `sudo sysctl -w net.ipv4.tcp_mtu_probing=1`.
- **Eval integrity:** shopflow fault state must never be visible to agents. No fault metrics, no
  toggle logs, `/admin` and `/health` excluded from traces and HTTP metrics, symptom-only alerts.
  Keep it that way. mcp-tools must not expose shopflow's `/admin` API to agents. The rca-agent
  prompt describes what each category looks like in telemetry, never which fault is injected.
- Contracts: edit `contracts/schemas`, run `make contracts`; never hand-edit generated code.
- xunit.v3 runs on Microsoft.Testing.Platform (`dotnet test --solution Vigil.slnx`).
- TypeScript is pinned to 6.0.x until typescript-eslint supports TS 7.
- **Memory on the 2-core Codespace (7.7 GB):** with the full lite stack up, type-aware ESLint gets
  SIGTERMed (exit 143) during `make lint`. Run `make down` before `make ci`, then `make up`.
  Interrupted test runs can leave Testcontainers behind; `docker ps` and remove non-`vigil-*` ones.
- **Disk space:** the Codespace disk is 32 GB. It was 87% at the start of Phase 3. At ≥ 90% Loki
  silently drops logs (see Phase 2). Each image build regrows ~1–2 GB of build cache:
  `docker builder prune -af` after building.
- **npm 11 `allowScripts`:** install scripts are opt-in (root `package.json`). Only
  `@confluentinc/kafka-javascript` is allowed; a new native dependency needs `npm install-scripts approve <pkg>`.
- **OTel JS SDK 3.x** (`sdk-node` 0.301.x): `SimpleSpanProcessor({ exporter })` takes an options
  object, and logs live in `@opentelemetry/api` (`logs`), not `api-logs`.
- mcp-tools is consumed over MCP Streamable HTTP at `http://mcp-tools:8003/mcp` (compose network) or
  `http://localhost:8003/mcp`. The Host allow-list (`MCP_ALLOWED_HOSTS`) must include the name the agents use.
- **Phase 3 gotchas (all handled in code, keep them in mind):**
  - Agent Framework checkpoints must be stored **verbatim** (`text`, not `jsonb`): jsonb reorders
    keys and System.Text.Json polymorphism needs `$type` first.
  - The framework reports a cancelled executor as an `ExecutorFailedEvent`, not an exception;
    `IncidentRunner` rethrows on cancellation so a shutdown is never mistaken for a failure.
  - A2A data parts are protobuf `Value`s: **every number arrives as a double** (`4000.0`). The
    orchestrator reads token counts with `GetDouble()`; Pydantic (lax) turns `10.0` back into `10`.
  - mcp 2.x uses **httpx2**, not httpx: the OTel httpx instrumentation doesn't see MCP requests,
    so `McpToolbox` injects `traceparent` with an httpx2 request hook.
  - The MCP client's anyio task group wraps errors raised inside `async with` in an
    `ExceptionGroup`; `McpToolbox.__aexit__` unwraps the caller's own exception.
  - Generated C# enums carry their JSON converter on properties, not the type: use
    `IncidentStore.Wire()` for wire strings.
  - The A2A Python SDK traces its own internals (~200 spans per task);
    `OTEL_INSTRUMENTATION_A2A_SDK_ENABLED=false` turns that off.
  - Npgsql probes for Kerberos (`libgssapi_krb5`), which the chiseled image lacks: the connection
    string sets `GSS Encryption Mode=Disable`.
  - Python `urllib` to `localhost` can hang on IPv6; scripts use `127.0.0.1`.

- **Phase 4 gotchas (handled in code):**
  - Agent Framework `RequestPort`: with `WatchStreamAsync(blockOnPendingRequest: false)`, a response
    sent *while* watching is processed only by the **next** watch. `IncidentRunner` watches again
    after answering the port. Resuming a checkpoint re-emits the pending `RequestInfoEvent`.
  - Resuming a checkpoint from a different graph throws `InvalidDataException` ("not compatible");
    the runner escalates such incidents instead of retrying.
  - Docker Engine API wants PascalCase (`Memory`, `NanoCpus`); `JsonContent.Create` camel-cases by
    default, so `DockerAdapter` passes plain `JsonSerializerOptions`. Compose `mem_limit` sets swap
    to 2× memory; `docker update` keeps that ratio.
  - socket-proxy runs as `65534:$DOCKER_GID` (the Makefile exports the socket's group). Its allow-list
    regexes are anchored automatically; requests from anything but the `orchestrator` host get 403.
  - The test fixture's AUTO_APPROVE is a mutable `OrchestratorOptions` the auto-approve test flips
    (and resets); everything else waits for a human.
  - `DOCKER_GID` lives in `.env` (990 on Codespaces). A plain `docker compose up` without it starts
    socket-proxy with gid 0 → "permission denied" on the socket; the demo scripts export it too.
  - Console: `@confluentinc/kafka-javascript` is a native addon; Next's standalone trace misses it,
    so the Dockerfile copies it (+ `bindings`, `file-uri-to-path`) explicitly and `next.config.ts`
    marks it and `pg` as `serverExternalPackages`. Kafka/outbox loops start in `instrumentation.ts`.
  - Playwright on the Codespace needs `sudo npx playwright install-deps chromium` once (libatk etc.).
  - ESLint must ignore `.claude/**` (installed UI skills ship their own JS).
  - Disk: image builds fill the 32 GB Codespace disk; `docker builder prune -af` and removing
    dangling volumes brought it from 96% to 85%. `make smoke` warns at 90%.
    `make up` rebuilds every image; on the 32 GB disk that can reach 100%. If the images already exist,
    start them without a rebuild: `DOCKER_GID=$(stat -c %g /var/run/docker.sock) docker compose -f
    deploy/compose/compose.yaml --env-file .env up -d --wait`, and prune the build cache after builds.

- **Phase 5 gotchas (handled in code):**
  - A2A .NET server: with `ReturnImmediately` the SDK runs `IAgentHandler.ExecuteAsync` detached from
    the HTTP request (`A2AServer.MaterializeReturnImmediatelyResponseAsync` → `execution.Detach()`), so a
    long triage survives the send; tasks live in `InMemoryTaskStore` (restart → orchestrator re-sends).
  - Test projects that reference both shopflow and a service host get two global `Program` types:
    shopflow is referenced with `Aliases="shopflow"` and `SHOPFLOW_ALIAS` switches the shared
    `DlqTestData.cs` to `extern alias`.
  - Generated C# enums need `JsonStringEnumConverter` in the options when parsed outside a contract
    property (e.g. the LLM's `classification`); `allowIntegerValues: false` so `0` is not a valid answer.
  - The OpenAI .NET client appends `chat/completions` to its endpoint: LiteLLM is `LLM_BASE_URL + /v1`.
  - `IncidentStore.AcceptSignalAsync` parsed `Signal.source` with `Enum.Parse` (`dlq_watcher` failed);
    it now uses the wire names.
  - Prometheus `increase()` misses a counter series' first value, so the replay check uses a per-incident
    label (`replay_incident`) with `max_over_time` instead.

- **Phase 5b gotchas:**
  - `DownstreamTimeoutException : TimeoutException` made shopflow's consumer treat a timeout as an
    outage (2 s backoff, retried forever before the change); `IsTransient` excludes it explicitly.
  - DLQ scenarios contaminate each other through the consumer: messages still queued when a fault is
    turned off are processed under the next scenario. `demo-phase5.py` waits for consumer lag 0 and
    clears backlog incidents before each scenario.
  - The watcher's claim needs a quiet DLQ; a steady trickle is claimed after 5 min (`DlqWatcher.MaxWait`).
  - The verification query only sees a replay that fails again when shopflow labels the dead letter
    with `replay_incident`; replays are verified by Kafka header + metric, not by restarts.
  - The 32 GB Codespace disk: `dotnet clean` (Debug + Release) frees ~1.6 GB of bin/obj before image builds.

## LLM providers (measured 2026-11-28)

- **LLM free tiers (measured 2026-11-28, see `deploy/litellm/config.yaml`):** Groq 1,000 req/day and
  **8,000 tokens/min** per model (headers `x-ratelimit-*`), ~200K tokens/day. OpenRouter `:free`:
  20 req/min, **50 req/day** (1,000 after $10 of credits ever). One RCA investigation used **~42K
  tokens and 21 LLM calls**, so Groq alone allows ~4–5 investigations/day: plan Phase 9 eval runs
  over several days, with response caching, and record the model that actually answered.
  Groq removed `llama-3.3-70b-versatile` (404); the Groq fallback is `qwen/qwen3.8-27b`. OpenRouter's
  free Gemma is often 429 upstream; `nemotron-3.5-super-vl:free` is the next fallback.
  NVIDIA build API (`NVIDIA_API_KEY`): `nemotron-3.5-super-vl-120b-a12b` works (~2–5 s); Kimi K3.1 and
  GLM 5.3 timed out at 120 s, Mistral Large 4 took 60 s. Free credits are finite (no headers expose
  them; check build.nvidia.com). Gemini (`GEMINI_API_KEY`): free-tier Flash 3.6–3.8 returned 503
  "high demand"; `gemini-3.5-flash-lite` works (~1 s); 2.5 Flash is retired for new keys. Gemini
  limits are per project and only visible in AI Studio (aistudio.google.com/rate-limit).
  Fallback order: Groq gpt-oss-120b → Groq Qwen → OpenRouter Gemma → OpenRouter Nemotron → NVIDIA
  Nemotron → Gemini Flash-Lite. Evals (Phase 9) run Groq-only with fallbacks off.
- **Owner decision (2026-11-28): stay on Groq's free tier; no paid credits.** Phase 9 runs real-LLM
  evals within that budget: ~4–5 investigations/day, about **10 over 2 days**. Real-LLM numbers
  must be reported with their n; the full scenario suite still runs with a mocked LLM (CI).
  CLAUDE.md §9 was updated accordingly.
- **LiteLLM was SIGTERMed** once under memory pressure (like ESLint): it now has `restart: unless-stopped`.
- Shared contracts gained `InvestigationRequest` (+ `AlertContext`, `InvestigationBudget`): the A2A
  input to rca-agent. No §5 Kafka contract changed.


# Copilot Studio → LangSmith — a reference ingestion pattern

A single-file Python script that backfills [Microsoft Copilot Studio](https://learn.microsoft.com/microsoft-copilot-studio/) telemetry from [Azure Application Insights](https://learn.microsoft.com/azure/azure-monitor/app/app-insights-overview) into [LangSmith](https://docs.langchain.com/langsmith) traces. It is **a reference pattern, not a productized integration** — copy it into your own repo, adjust 1–2 extension points for your agent, and run it on a schedule.

It targets the second-class observability gap many teams hit with Copilot Studio: the built-in Analytics dashboard is shallow, Application Insights gives you raw events but no agent-tree visualization, and Dataverse `conversationtranscript` is rich but requires elevated permissions and shows up ~30 minutes late. This script reads what you already have in Application Insights (near-real-time, no extra config) and produces a LangSmith trace tree where every run links back to the originating App Insights row.

---

## Prerequisites

This script *consumes* telemetry; it doesn't generate it. Before running, you need:

1. **A Copilot Studio agent.** Any agent will do — topics-only, generative-orchestration with knowledge/tools/subagents, or a mix. The richer the agent, the more interesting the resulting trace.
2. **An Azure Application Insights resource.** Create one in the Azure Portal (free tier works for development). You'll need its full resource ID and a principal with `Reader` on it.
3. **The agent wired to App Insights.** In Copilot Studio, open the agent's **Settings → Advanced**, paste the App Insights **Connection string** into the *Application Insights* section, and enable *Log activities* (and optionally *Log sensitive Activity properties* so user/bot message text is included). Microsoft's walkthrough: [Capture telemetry with Application Insights](https://learn.microsoft.com/microsoft-copilot-studio/advanced-bot-framework-composer-capture-telemetry).
4. **A LangSmith account.** Grab an API key from the [LangSmith UI](https://smith.langchain.com) → *Settings*.

Once those are in place, exercise the agent a few times (canvas test or a deployed channel) so there's something to ingest, then continue below.

---

## Quick run

```bash
# 1. Install deps (one-time)
uv sync

# 2. Configure
cp .env.example .env
#    then fill in LANGSMITH_API_KEY and APPINSIGHTS_RESOURCE_ID
az login                       # so DefaultAzureCredential can reach App Insights

# 3. Inspect what would be ingested (no LangSmith write)
uv run copilot_studio_to_langsmith.py --dry-run --lookback-minutes 60

# 4. Actually ingest
uv run copilot_studio_to_langsmith.py --lookback-minutes 60
```

If your test-canvas conversations aren't showing up, add `INCLUDE_DESIGN_MODE=true` to `.env` — production-channel-only is the default. See [Running it](#running-it) for the full reference.

---

## What you'll see in LangSmith

![LangSmith trace view after ingestion — copilot-studio project showing a crc5b_testagent thread with nested langchain-mcp-tool children and the user/bot turn panel](assets/copilotstudio-langsmith-ingest.png)

Per user turn (one root run with `session_id = conversationId` so all turns of a conversation land in one LangSmith **thread**):

```
copilot-studio-agent  (chain)                      ← root, named after the agent
├─ langchain-mcp-tool   (tool)        ← from `dependencies` table
├─ langchain-mcp-tool   (tool)
├─ knowledge-source     (retriever)   ← parsed from citation markers in response
└─ Agent                (chain, *.agent.*)
   └─ subagent          (chain)       ← paired AgentStarted/AgentCompleted
       inputs.Task = "<the full subagent task prompt>"
       outputs.summary = "<the bot reply text that immediately followed>"
```

Custom topics nest the same way:

```
copilot-studio-agent  (chain)
└─ langchain-alternatives  (chain, *.topic.*)
   └─ SendActivity_abc     (tool, TopicAction)
```

---

## Telemetry mapping (what is and isn't captured)

| Copilot Studio signal | App Insights table | LangSmith mapping | Payload completeness |
|---|---|---|---|
| `BotMessageReceived` / `BotMessageSend` | customEvents | Root `chain` run per turn — inputs from received text, outputs from sent text/speak | Full |
| `TopicStart` / `TopicEnd` | customEvents | `chain` run (display name stripped of `<agent>.topic.` prefix) | Full |
| `TopicAction` | customEvents | `tool` run nested under its topic | Full |
| `AgentStarted` / `AgentCompleted` | customEvents | `chain` run tagged `subagent`, parented under the `*.agent.*` dispatching topic | Inputs full. **Outputs inferred** from next `BotMessageSend` (metadata flag: `output_inferred = "next_bot_message_send"`). |
| Connector calls (MCP, Power Automate, HTTP) | **dependencies** (`type=='Connector'`) | `tool` run with `name=connector_name`, parented under the topic active at call time | Skeleton only — timing + status + HTTP code. **No input args, no output payload** (those live in Dataverse `conversationtranscript`). |
| Knowledge source queries | **none** | Synthetic `retriever` run named `knowledge-source` with parsed citations as documents | **Inferred** from `[N]: URL "title"` markdown-footnote citations in `BotMessageSend.text` (metadata flag: `inferred_from = "footnote_citations"`). Inline `[start_cite]URL[end_cite]` markers are kept on the root's `outputs.citations` but do NOT trigger a retriever — those come from tool output, not retrieval. |
| `GenerativeAnswers` (classic topics) | customEvents | Included in `EVENT_NAMES` defensively — emit a custom shape if your agent uses classic Generative Answers nodes | Whatever the event carries |
| Token / cost metrics | **none** | n/a | Copilot Studio bills in [Copilot Credits](https://learn.microsoft.com/microsoft-copilot-studio/requirements-messages-management), not tokens. LangSmith cost dashboards will be empty unless you use BYO-LLM. |

---

## Linking back to Copilot Studio

Every run gets traceability metadata in three tiers so you can pivot from a LangSmith trace back to the originating Application Insights row, the conversation, or the channel:

**Thread-level fields** (set identically on every root in the same `conversationId`, surface in the LangSmith Threads UI):

| Field | Source |
|---|---|
| `session_id` | `customDimensions.conversationId` |
| `copilot_conversation_id` | same — explicit copy for readability |
| `copilot_channel_id` | `customDimensions.channelId` (`pva-studio`, `msteams`, `webchat`, …) |
| `copilot_recipient_id` / `copilot_recipient_name` | Agent's runtime ID and human-readable name |
| `copilot_locale` | `en-US`, etc. |
| `copilot_design_mode` | `"True"` if from the test canvas; `"False"` in production — filter test traffic with this |
| `copilot_user_id` | `customDimensions.fromId` |
| `app_insights_resource_id` | Full Azure resource ID of the App Insights component |
| `app_insights_conversation_url` | **Deep-link** into the Azure Portal Logs blade, pre-filtered to this conversation |

**Per-turn (root run) fields** — turn-specific identifiers:

| Field | Source |
|---|---|
| `copilot_activity_id` | The bot reply's Bot Framework activity ID |
| `copilot_reply_to_activity_id` | The user message this reply answers |
| `copilot_user_message_activity_id` | Same as above when paired |
| `copilot_message_type` | `message` / `event` / `invoke` |
| `app_insights_item_id` | App Insights row ID of the originating `BotMessageSend` |

**Per-child fields** — every child run (topic, action, MCP tool, subagent, retriever) carries the thread metadata block plus `app_insights_item_id` pointing at the *specific* row that produced it. So you can read any run anywhere and answer "what raw row in App Insights generated this?".

**Tags** — namespaced tags on every run let the LangSmith filter bar isolate one conversation across the whole workspace without a metadata query:

```
copilot-studio   channel:pva-studio   conv:05ff1b21-fe18-4b5b-b030-8aef4011d826
```

Plus `design-mode` when applicable, and per-run-type tags like `topic`, `topic-action`, `connector`, `subagent`, `subagent-dispatcher`, `knowledge-source`.

---

## Architecture (60 seconds)

![Copilot Studio → LangSmith ingestion architecture](assets/copilotstudio-langsmith-arch.png)

Three stages, one file (`copilot_studio_to_langsmith.py`):

1. **Source** — `load_from_app_insights` runs one KQL query that `union`s `customEvents` with `dependencies | where type=='Connector'`. Auth is `DefaultAzureCredential` (Azure CLI → Managed Identity → env vars). Each row becomes a `CopilotEvent` dataclass; the `src` field tells the transform layer which table it came from.
2. **Transform** — `build_runs` groups events by `conversationId`. `_build_conversation_runs` walks one conversation, identifies user turns by pairing `BotMessageReceived`/`BotMessageSend` on `replyActivityId`, then emits `LSRun` records for: the root, topics + actions, connector calls, subagents, and synthetic retriever runs from parsed citations. Helpers handle the heuristic parts (`_extract_inline_citations`, `_extract_footnote_citations`, `_innermost_topic_at`, `_short_topic_name`, `_safe_json`, `_build_traceability_metadata`).
3. **Sink** — `ingest` posts via `langsmith.run_trees.RunTree`, with `Client(tracing_error_callback=...)` + `client.flush()` so silent server rejections (e.g. LangSmith's ±24h `start_time` limit) surface as a non-zero exit instead of getting swallowed by the async tracing queue.

Run IDs are `uuid5(namespace, ...itemIds...)` — re-ingesting the same telemetry produces the same LangSmith run IDs, so cron retries are idempotent and (per the diagram) the optional second-stage Dataverse enrichment can `update_run` / `create_feedback` against the same IDs without round-tripping LangSmith to find them.

---

## Running it

### One-time bootstrap

This is a [uv](https://docs.astral.sh/uv/) project — dependencies are declared in `pyproject.toml` and pinned by `uv.lock`.

```bash
uv sync
```

That single command resolves the lockfile, creates a local `.venv/`, and installs `langsmith`, `azure-identity`, `azure-monitor-query`, and `python-dotenv`. From here on, `uv run` will pick up that `.venv/` automatically.

> **Why this step matters**: the script auto-loads `.env` via `python-dotenv`, but wraps the import in `try/except ImportError` so the file stays runnable without it. Without the bootstrap, `python-dotenv` isn't installed, `.env` is silently skipped, and `APPINSIGHTS_RESOURCE_ID` won't be set. `uv sync` fixes that and pins exact versions for reproducibility.

If you don't have uv installed: `brew install uv` on macOS, `curl -LsSf https://astral.sh/uv/install.sh | sh` elsewhere.

### Environment

In `.env` (a sample is in `.env.example`) or directly in your shell:

```bash
LANGSMITH_API_KEY=...
LANGSMITH_PROJECT=copilot-studio
APPINSIGHTS_RESOURCE_ID=/subscriptions/.../microsoft.insights/components/your-app-insights
# Optional. Set only for self-hosted or non-default regional LangSmith endpoints.
# LANGSMITH_ENDPOINT=https://api.smith.langchain.com
# Optional. Set to "true" to include test-canvas (DesignMode=True) conversations.
# INCLUDE_DESIGN_MODE=true
```

Auth: `DefaultAzureCredential` reads, in order, an interactive `az login`, then a managed identity, then env vars (`AZURE_CLIENT_ID` / `AZURE_TENANT_ID` / `AZURE_CLIENT_SECRET`). Whichever principal you use needs `Reader` on the App Insights resource.

### Invocation

Pick whichever feels natural; both go through the same `.venv`:

```bash
# uv (preferred)
uv run copilot_studio_to_langsmith.py --lookback-minutes 60

# or direct
.venv/bin/python copilot_studio_to_langsmith.py --lookback-minutes 60
```

Dry-run (no LangSmith write — prints NDJSON to stdout for inspection):

```bash
uv run copilot_studio_to_langsmith.py --dry-run --lookback-minutes 120
```

Real ingest (hourly cron is a sensible default):

```bash
uv run copilot_studio_to_langsmith.py --lookback-minutes 60
```

> **Note:** LangSmith's ingest API only accepts runs with a `start_time` within ±24 hours of the current time. Pick your `--lookback-minutes` (or `--since`) accordingly — a 60-minute lookback on an hourly schedule sits comfortably inside the window; backfills older than ~24 hours will be rejected.

Useful flags:

| Flag | Use |
|---|---|
| `--lookback-minutes N` | Default 60. How far back to read. |
| `--since ISO --until ISO` | Explicit time window (overrides `--lookback-minutes`). |
| `--project NAME` | LangSmith project name (or `LANGSMITH_PROJECT`). |
| `--agent-name NAME` | Display name for the root run. If left at default, falls back to telemetry `recipientName`. |
| `--include-design-mode` | Include test-canvas conversations (excluded by default). |
| `--dry-run` | Print NDJSON instead of posting. |
| `--shift-to-now` | TEST ONLY. Rebase event timestamps so `max(timestamp)==now` so historical sample data can be validated against LangSmith's ±24h ingest window. |

---

## Adapting this for your agent

Five extension points, in increasing order of effort:

### 1. New connector type → `DEPENDENCY_HANDLERS`

`dependencies | where type=='Connector'` catches every Copilot Studio connector — MCP, Power Automate, HTTP, custom. By default they all render as `tool` runs named after the connector. To customize how a specific connector appears (display name, additional fields from `dep.dims`, custom tags), add an entry to `DEPENDENCY_HANDLERS`:

```python
DEPENDENCY_HANDLERS["my-power-automate-flow"] = lambda dep: {
    "name": "approval-flow",
    "inputs": {"target": dep.target, "result_code": dep.result_code},
    "outputs": {"success": dep.success, "duration_ms": dep.duration_ms},
    "extra_tags": ["power-automate", "approval"],
}
```

### 2. Different citation format → `_extract_*_citations` + `_all_citations`

If your knowledge source emits citations in a different shape (custom adaptive cards, SharePoint Doc IDs, internal `<cite>` tags), add a new regex constant near `_RE_CITE_INLINE` / `_RE_CITE_FOOTNOTE`, write a sibling `_extract_*_citations` function returning `{source, format, title?}` dicts, and merge it into `_all_citations`. Then decide whether your new format triggers the synthetic `knowledge-source` retriever — currently only `_extract_footnote_citations` does, because that's Copilot Studio's native knowledge-source rendering.

### 3. Different topic-naming convention → `_short_topic_name`

The default assumes `<agent-id>.topic.NAME` / `<agent-id>.agent.NAME`. If your team has renamed or restructured, edit `_short_topic_name` to return the right `(display_name, kind)` tuple — the rest of the code keys off the `kind` value (`topic` vs `agent` vs `unknown`).

### 4. Additional customEvent type → `EVENT_NAMES` + emission block

If you log custom telemetry events via Copilot Studio's "Log custom telemetry event" node, add the event name to `EVENT_NAMES` and add a small emission block inside `_build_conversation_runs`. Use the existing topic/action/dep blocks as templates.

### 5. Additional traceability attributes → `_build_traceability_metadata`

Add a field there and it propagates to every emitted run automatically, plus the thread-level surface in the LangSmith UI.

---

## Optional second stage: enriching from Dataverse

Application Insights is the *near-real-time skeleton*. The *full* Copilot Studio conversation record lives in Dataverse, in the **[`conversationtranscript`](https://learn.microsoft.com/microsoft-copilot-studio/analytics-conversation-transcript)** table. It surfaces ~30 minutes after the conversation ends and requires elevated permissions (`System Customizer` security role or the `Bot Transcript Viewer` role for the feedback columns), but it carries everything App Insights leaves out.

### What Dataverse adds that App Insights doesn't

| Signal | Where in Dataverse | What this script currently does | What enrichment would do |
|---|---|---|---|
| **Real input args + output payloads for connector / MCP tool calls** | `conversationtranscript.Content` (Bot Framework activity array) — look for `valueType` of `Activity` + tool invocation/result activities | Skeleton tool runs (timing + status only) | Populate `inputs` and `outputs` with the actual JSON args and returned payload |
| **Actual generated text for subagents** | `conversationtranscript.Content` — full subagent activity stream | `outputs.summary` heuristically paired from next `BotMessageSend` (`metadata.output_inferred = "next_bot_message_send"`) | Replace with the canonical `AgentOutputs.Summary` value; clear the inferred flag |
| **Knowledge-source query and retrieved chunks** | `conversationtranscript.Content` — Enhanced Transcripts adds `valueType=NodeTraceData` activities per node with retrieval scores and chunk IDs | Synthetic retriever reconstructed from footnote citations in response text (`metadata.inferred_from = "footnote_citations"`) | Replace `documents[]` with the real retrieved chunks (page_content = actual chunk text, metadata.score, chunk_id, source) |
| **Thumbs up/down feedback + free-text comments** | `conversationtranscript.Content` — activities of `valueType=Reaction` with `value.reactionType` (`ThumbsUp` / `ThumbsDown`) and an optional comment | Not captured at all | Post via LangSmith's [`client.create_feedback()`](https://docs.langchain.com/langsmith/manage-feedback) API, keyed off the root run's `copilot_activity_id` |
| **CSAT scores** | `conversationtranscript.CustomerSatisfaction` and end-of-session survey activities | Not captured | Post as `key="csat"` feedback on the thread's last root run |
| **Agent definition** (system prompt, knowledge sources, available tools, topics) | `bot` and `botcomponent` tables — `ComponentType` enum distinguishes topics (0/9), custom GPT instructions (15), knowledge sources (16), and Copilot settings (18) | Not captured | Attach the agent's system prompt + tool/topic catalog as thread-level metadata on every root run, so you can see *what the agent was allowed to do* alongside what it *actually* did |
| **Full `nodeTraceData` per node** (Enhanced Transcripts) | `conversationtranscript.Content` — one `Activity` per executed node with timing, variables read/written, LLM prompts (when applicable) | Not captured (we don't break a topic into per-node runs today) | Could decompose topics into per-node child runs for full step-by-step visibility |

### Recommended pattern: two-stage pipeline

Run **this script** on a fast cadence (hourly, 60-minute lookback) to get the near-real-time skeleton into LangSmith. Then run a **separate `enrich_from_dataverse.py`** on a slower cadence (every few hours, looking back ~24h) that:

1. Queries the Dataverse Web API: `GET /api/data/v9.2/conversationtranscripts?$filter=createdon ge {{since}} and conversationtranscriptid eq '...'`.
2. Walks each transcript's `Content` JSON array.
3. For each enrichable activity, computes the **same `uuid5`** this script used (the recipe is stable: `_det_uuid("dep" | "subagent" | "knowledge" | "turn", conversationId, itemId)` — and the activity IDs in Dataverse match the App Insights `replyActivityId` / `activityId`, so you can recover the same IDs without a round-trip to LangSmith).
4. Posts the enrichment via the LangSmith SDK:

```python
from langsmith import Client
client = Client()

# Replace a skeleton MCP run's inputs/outputs with the real payload:
client.update_run(
    run_id=existing_run_id,           # same uuid5 this script generated
    inputs={"args": tool_call.args},  # from Dataverse activity
    outputs={"result": tool_call.result},
)

# Attach thumbs-up/down feedback to the root run that produced the reacted message:
client.create_feedback(
    run_id=root_run_id,                # uuid5 over the BotMessageSend activityId
    key="user_score",
    score=1.0 if reaction.value == "ThumbsUp" else 0.0,
    comment=reaction.comment,
    source_info={"channel": reaction.channel},
)
```

Because the run IDs are deterministic, the second stage **never has to look anything up in LangSmith** to find the right run — it computes the ID and updates by ID. That's the whole point of the uuid5 namespace + idempotency design in stage 1.

### Caveats

- **Permissions matter.** Dataverse access is not a "set it and forget it" reader role like App Insights — `System Customizer` or `Bot Transcript Viewer` (for feedback specifically) typically requires a paid Power Platform tenant; an MSA / personal tenant won't have them.
- **Latency.** Conversation transcripts land ~30 minutes after a conversation ends. Don't expect real-time feedback signals.
- **Schema specificity.** The `Content` column's JSON shape changes when [Enhanced Transcripts](https://learn.microsoft.com/microsoft-copilot-studio/analytics-conversation-transcript#enhanced-transcripts) is enabled per agent. Test against your agent's actual output before assuming `nodeTraceData` is present.
- **Volume.** Transcripts are heavyweight. Page through them and apply the same `--lookback-minutes` discipline as stage 1.

A skeleton for stage 2 isn't in this repo yet — when you build it, keep the design symmetric: read from Dataverse via `requests` + an `azure-identity` token (`https://<your-org>.crm.dynamics.com/.default` scope), transform into LangSmith updates the same way this script transforms into LangSmith creates, and reuse the same `_det_uuid` / `_NS` from this file so the IDs line up.

---

## Design tradeoffs & known limitations

- **MCP / connector tool runs are skeleton-only.** App Insights `dependencies` doesn't carry the tool's input args or output payload — those live in Dataverse `conversationtranscript`. You see *that* a connector fired, *how slow* it was, and *whether* it succeeded, but not what was sent. If you need payload depth, the two-stage pattern is: this script for the near-real-time skeleton + a second job that reads `conversationtranscript` ~30 min later and enriches the same LangSmith runs.
- **Knowledge-source retriever runs are reconstructed from response text.** Copilot Studio doesn't emit a discrete event for knowledge queries in agent-orchestration mode; we infer the query (the user's message) and the documents (footnote citation URLs in the response). `metadata.inferred_from = "footnote_citations"` flags this clearly. Inline `[start_cite]URL[end_cite]` markers — which come from tool output, not retrieval — do NOT produce a retriever run; they only appear in the root's `outputs.citations`.
- **Subagent output is paired heuristically.** `AgentCompleted.AgentOutputs` only contains the output *schema*, not the generated value. The next `BotMessageSend` (empirically ~3ms later) is used as the subagent's output. `metadata.output_inferred = "next_bot_message_send"` flags this.
- **LangSmith's ±24h `start_time` ingest limit.** Multipart trace ingest hard-rejects runs older than 24h. The `--shift-to-now` test flag works around this for one-shot validation against historical sample data; do **not** use it in production. Hourly cron with 60-minute lookback stays comfortably inside the limit.
- **No token / cost metrics.** Copilot Studio bills in Copilot Credits, not tokens. LangSmith cost dashboards will stay empty unless your agent uses BYO-LLM (where the LLM provider emits token telemetry on its own).
- **App Insights `operation_Id` correlation isn't used.** Copilot Studio doesn't populate it. We correlate via `customDimensions.conversationId` + temporal ordering instead.

---

## Operational notes

- **Idempotency.** Run IDs are `uuid5(namespace, conversationId, itemId)` — re-ingesting the same App Insights data produces the same LangSmith run IDs. Cron retries after a transient failure are safe. The `ingest` function catches `409 Conflict` responses and counts them as successful skips.
- **Async error handling.** LangSmith's SDK enqueues ingest in a background thread and historically swallowed rejections as `warning`-level log lines. The script wires up `Client(tracing_error_callback=...)` + a `client.flush()` barrier so rejections surface in the exit code. If `success == 0 and failed > 0`, the script exits 1.
- **Time window strategy.** App Insights has 2–5 minute ingestion lag. Default `--lookback-minutes 60` smooths over that. If you reduce lookback for lower latency, accept some events will be missed on edge boundaries; the next run will pick them up (idempotency handles dupes).
- **Excluding test canvas runs.** `DesignMode=='True'` is excluded by default. The `copilot_design_mode` metadata field is preserved on every run anyway, so you can filter the inverse in LangSmith if you need to.
"""Backfill Copilot Studio Application Insights telemetry into LangSmith traces.

This is a **reference pattern** for ingesting Microsoft Copilot Studio telemetry from
Azure Application Insights into LangSmith. See README.md for the full mapping table,
design tradeoffs, and adaptation notes. The script is structured so adopters can plug
in their own connectors, citation formats, topic conventions, and traceability fields
at four well-marked extension points.

Pipeline (three stages, one file):
  1. Source  — `load_from_app_insights`: KQL union of customEvents + dependencies
               via Azure Monitor LogsQueryClient with DefaultAzureCredential.
  2. Transform — `build_runs` → `_build_conversation_runs`: groups per conversation,
               emits LSRun records for root turn, topics/actions, connector tool
               calls (from `dependencies`), subagent runs (from AgentStarted/Completed),
               and synthetic retriever runs (from citations parsed out of response text).
  3. Sink    — `ingest`: posts via LangSmith RunTree with async-error capture and a
               flush() barrier so silent server rejections surface as a non-zero exit.

Model:
- One LangSmith trace per user turn. session_id=conversationId groups turns into one
  thread.
- uuid5 deterministic run IDs (over App Insights itemId / activityId) make re-runs
  idempotent — same telemetry → same LangSmith run IDs.
- Every run carries traceability metadata (copilot_*, app_insights_*) and namespaced
  tags (channel:*, conv:*) so a reader of a LangSmith trace can pivot back to the raw
  Application Insights row in one click.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import urllib.parse
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable, Iterator, Optional

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

logger = logging.getLogger("copilot_studio_to_langsmith")

# uuid5 namespace — keep stable across runs so re-ingesting the same App Insights
# events deterministically resolves to the same LangSmith run IDs (409s are then expected).
_NS = uuid.UUID("08048384-a7f0-4e29-b79e-f18f4f0fc036")

# Custom events emitted by Copilot Studio. GenerativeAnswers is documented but only
# fires for classic-topic Generative Answers nodes; agent-orchestration agents inline
# knowledge results into BotMessageSend text instead (we recover those via citation
# parsing — see _extract_citations). Listed here defensively so adopters using the
# classic pattern get them for free.
EVENT_NAMES = {
    "TopicStart",
    "TopicEnd",
    "TopicAction",
    "BotMessageReceived",
    "BotMessageSend",
    "AgentStarted",
    "AgentCompleted",
    "GenerativeAnswers",
}

# Extension point: per-connector run shapes. Key = name from `dependencies.name`,
# value = function(dep) -> dict(name, inputs, outputs, extra_tags). Adopters add
# entries here to customize specific connectors; `_default_dep_shape` handles the rest.
DEPENDENCY_HANDLERS: dict[str, Callable[["CopilotEvent"], dict]] = {}


@dataclass
class CopilotEvent:
    """Unified record for both `customEvents` and `dependencies` rows. `src` is
    `"event"` or `"dep"`; the dep-only fields default to empty so customEvent
    rows look identical to the rest of the pipeline."""

    timestamp: datetime
    name: str
    item_id: str
    conversation_id: str
    dims: dict[str, Any]
    src: str = "event"
    target: str = ""
    duration_ms: float = 0.0
    success: bool = True
    result_code: str = ""


@dataclass
class LSRun:
    id: uuid.UUID
    trace_id: uuid.UUID
    parent_run_id: Optional[uuid.UUID]
    name: str
    run_type: str
    inputs: dict[str, Any]
    outputs: dict[str, Any]
    start_time: datetime
    end_time: datetime
    metadata: dict[str, Any]
    tags: list[str] = field(default_factory=list)


def _det_uuid(*parts: str) -> uuid.UUID:
    return uuid.uuid5(_NS, "|".join(parts))


# ---------- Source ----------


def load_from_app_insights(
    resource_id: str,
    *,
    since: datetime,
    until: datetime,
    include_design_mode: bool = False,
) -> Iterator[CopilotEvent]:
    """Stream Copilot Studio telemetry from an App Insights component.

    We union two tables in one query:
      - customEvents  — orchestration signals (topics, messages, agent dispatch)
      - dependencies  — every Connector call (MCP, Power Automate, HTTP)

    We do NOT use Application Insights' built-in operation_Id correlation because
    Copilot Studio doesn't populate it (always empty). Correlation is done in the
    transform stage via `customDimensions.conversationId` + temporal ordering.
    """
    from azure.identity import DefaultAzureCredential
    from azure.monitor.query import LogsQueryClient, LogsQueryStatus

    client = LogsQueryClient(DefaultAzureCredential())
    event_list = ",".join(f"'{n}'" for n in sorted(EVENT_NAMES))
    dm_clause = (
        ""
        if include_design_mode
        else "| extend _dm = tostring(customDimensions['DesignMode']) | where _dm != 'True'\n"
    )
    kql = f"""
union
  (customEvents
   | where name in ({event_list})
   | extend src='event', _target='', _duration=real(0), _success='', _resultCode=''),
  (dependencies
   | where type == 'Connector'
   | extend src='dep', _target=target, _duration=duration,
            _success=tostring(success), _resultCode=resultCode)
| extend convId = tostring(customDimensions['conversationId'])
| where isnotempty(convId)
{dm_clause}| project timestamp, name, itemId, customDimensions, src, _target, _duration, _success, _resultCode
| order by timestamp asc
"""

    response = client.query_resource(resource_id, kql, timespan=(since, until))
    if response.status != LogsQueryStatus.SUCCESS:
        raise RuntimeError(f"App Insights query failed: {getattr(response, 'partial_error', response)}")

    table = response.tables[0]
    # azure-monitor-query >= 2.0 returns `table.columns` as list[str]; older versions
    # returned column objects with a `.name` attribute.
    col_idx = {
        (c if isinstance(c, str) else c.name): i
        for i, c in enumerate(table.columns)
    }
    for row in table.rows:
        ts = row[col_idx["timestamp"]]
        if isinstance(ts, str):
            ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        raw_dims = row[col_idx["customDimensions"]]
        if isinstance(raw_dims, str):
            try:
                dims = json.loads(raw_dims)
            except json.JSONDecodeError:
                continue
        else:
            dims = raw_dims or {}
        conv = dims.get("conversationId")
        if not conv:
            continue
        src = row[col_idx["src"]] or "event"
        duration_raw = row[col_idx["_duration"]] or 0
        try:
            duration_ms = float(duration_raw)
        except (TypeError, ValueError):
            duration_ms = 0.0
        success_raw = (row[col_idx["_success"]] or "").lower()
        yield CopilotEvent(
            timestamp=ts,
            name=row[col_idx["name"]],
            item_id=row[col_idx["itemId"]],
            conversation_id=conv,
            dims=dims,
            src=src,
            target=row[col_idx["_target"]] or "",
            duration_ms=duration_ms,
            # Azure returns "True"/"False" strings for `tostring(success)`; default to True
            # for non-dep rows where the field is empty.
            success=success_raw != "false",
            result_code=row[col_idx["_resultCode"]] or "",
        )


# ---------- Transform ----------


def build_runs(
    events: Iterable[CopilotEvent],
    *,
    agent_name: str,
    resource_id: str = "",
) -> list[LSRun]:
    """Group events by conversation and emit LangSmith run records for each."""
    by_conv: dict[str, list[CopilotEvent]] = defaultdict(list)
    for ev in events:
        by_conv[ev.conversation_id].append(ev)

    runs: list[LSRun] = []
    for conv_id, conv_events in by_conv.items():
        conv_events.sort(key=lambda e: e.timestamp)
        runs.extend(
            _build_conversation_runs(
                conv_id, conv_events, agent_name=agent_name, resource_id=resource_id
            )
        )
    return runs


@dataclass
class TopicPair:
    start: CopilotEvent
    end: CopilotEvent
    actions: list[CopilotEvent]
    parent_topic_item_id: Optional[str]  # itemId of the topic open when this one started


def _pair_topics(events: list[CopilotEvent]) -> list[TopicPair]:
    """Stack-pair TopicStart/TopicEnd. Records each topic's parent topic (if any)
    so nested topics (PowerVirtualAgentRoot → Goodbye) render as a tree, and
    attributes actions to whichever topic was innermost when the action fired."""
    pairs: list[TopicPair] = []
    open_stack: list[tuple[CopilotEvent, list[CopilotEvent], Optional[str]]] = []
    for ev in events:
        if ev.name == "TopicStart":
            parent_item = open_stack[-1][0].item_id if open_stack else None
            open_stack.append((ev, [], parent_item))
        elif ev.name == "TopicAction":
            if open_stack:
                open_stack[-1][1].append(ev)
        elif ev.name == "TopicEnd":
            if not open_stack:
                continue
            target = ev.dims.get("TopicName")
            for i in range(len(open_stack) - 1, -1, -1):
                start, actions, parent_item = open_stack[i]
                if start.dims.get("TopicName") == target:
                    pairs.append(TopicPair(start, ev, actions, parent_item))
                    open_stack.pop(i)
                    break
            else:
                start, actions, parent_item = open_stack.pop()
                pairs.append(TopicPair(start, ev, actions, parent_item))

    if open_stack:
        last_ts = events[-1].timestamp
        # Subagent dispatcher topics (`<agent>.agent.*`) never emit TopicEnd —
        # they're bounded by AgentCompleted instead. Use that timestamp so the
        # synthetic end is tight rather than stretching to end-of-conversation.
        agent_completed_after = [
            e for e in events if e.name == "AgentCompleted"
        ]
        for start, actions, parent_item in open_stack:
            end_ts = last_ts
            name = start.dims.get("TopicName") or ""
            if ".agent." in name:
                later = [
                    c.timestamp
                    for c in agent_completed_after
                    if c.timestamp >= start.timestamp
                ]
                if later:
                    end_ts = min(later)
            synthetic = CopilotEvent(
                timestamp=end_ts,
                name="TopicEnd",
                item_id=f"{start.item_id}:open",
                conversation_id=start.conversation_id,
                dims={"TopicName": name, "_synthetic": True},
            )
            pairs.append(TopicPair(start, synthetic, actions, parent_item))
    return pairs


# ---------- Helpers: heuristic extraction & traceability ----------

# Citation patterns come from two distinct sources:
#   - `[start_cite]URL[end_cite]` (inline) — emitted by tools (MCP servers, connectors)
#     inside their response text. NOT a knowledge-source signal.
#   - `[N]: URL "title"` (footnote) — Copilot Studio's native knowledge-source
#     citation rendering. This IS the signal for emitting a retriever run.
# Bounded character classes keep these ReDoS-safe.
_RE_CITE_INLINE = re.compile(r"\[start_cite\](https?://[^\[\]\s]+?)\[end_cite\]")
_RE_CITE_FOOTNOTE = re.compile(
    r'^\[(\d+)\]:\s+(https?://\S+?)(?:\s+"([^"]*)")?\s*$', re.MULTILINE
)


def _extract_inline_citations(text: str) -> list[dict]:
    if not text:
        return []
    seen: dict[str, dict[str, str]] = {}
    for url in _RE_CITE_INLINE.findall(text):
        seen.setdefault(url, {"source": url, "format": "inline"})
    return list(seen.values())


def _extract_footnote_citations(text: str) -> list[dict]:
    if not text:
        return []
    seen: dict[str, dict[str, str]] = {}
    for _, url, title in _RE_CITE_FOOTNOTE.findall(text):
        d = seen.setdefault(url, {"source": url, "format": "footnote"})
        if title:
            d["title"] = title
    return list(seen.values())


def _all_citations(text: str) -> list[dict]:
    """Both formats combined for root-run visibility. Footnote takes precedence
    on dedup (carries title). Adopters with new citation shapes (adaptive cards,
    SharePoint Doc IDs, …) add their regex above and call it here."""
    inline = _extract_inline_citations(text)
    footnote = _extract_footnote_citations(text)
    by_url: dict[str, dict[str, str]] = {}
    for c in inline + footnote:
        existing = by_url.get(c["source"])
        if existing is None or c["format"] == "footnote":
            by_url[c["source"]] = c
    return list(by_url.values())


def _short_topic_name(full: Optional[str]) -> tuple[str, str]:
    """`<agent-id>.topic.NAME` → ("NAME", "topic"); `<agent-id>.agent.NAME` →
    ("NAME", "agent"). Adopters with a different naming convention edit here."""
    if not full:
        return ("Topic", "unknown")
    parts = full.split(".")
    if len(parts) >= 3 and parts[-2] in {"topic", "agent"}:
        return (parts[-1], parts[-2])
    return (full, "unknown")


def _safe_json(raw: Any) -> Any:
    """`json.loads` that returns the input unchanged on failure or non-string types."""
    if raw is None or raw == "":
        return None
    if isinstance(raw, (dict, list)):
        return raw
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw
    return raw


def _innermost_topic_at(
    timestamp: datetime, topic_pairs: list[TopicPair]
) -> Optional[TopicPair]:
    """Deepest topic open at `timestamp`, or None — used to parent connector
    calls under whichever topic was running when they fired."""
    matching = [
        tp
        for tp in topic_pairs
        if tp.start.timestamp <= timestamp <= tp.end.timestamp
    ]
    if not matching:
        return None
    return max(matching, key=lambda tp: tp.start.timestamp)


def _app_insights_conversation_url(resource_id: str, conversation_id: str) -> str:
    """Azure Portal deep-link to Logs pre-filtered to one conversation. The URL
    is stored as a string in run metadata; this script never fetches it."""
    if not resource_id or not conversation_id:
        return ""
    kql = (
        "union customEvents, dependencies\n"
        f"| where customDimensions.conversationId == '{conversation_id}'\n"
        "| order by timestamp asc"
    )
    encoded = urllib.parse.quote(kql, safe="")
    return f"https://portal.azure.com/#@/resource{resource_id}/logs?query={encoded}"


def _build_traceability_metadata(
    conv_events: list[CopilotEvent], resource_id: str
) -> dict[str, Any]:
    """Per-conversation metadata block applied to every run. Surfaces in the
    LangSmith Threads UI and lets child-run filters reveal the originating
    Copilot Studio conversation. Adopters: add fields here to propagate them
    everywhere automatically."""
    conv_id = conv_events[0].conversation_id if conv_events else ""
    first_received = next(
        (e for e in conv_events if e.name == "BotMessageReceived"), None
    )
    first_send = next((e for e in conv_events if e.name == "BotMessageSend"), None)
    dims_source = first_received or first_send or (conv_events[0] if conv_events else None)
    dims: dict[str, Any] = dims_source.dims if dims_source else {}

    meta = {
        "session_id": conv_id,
        "copilot_conversation_id": conv_id,
        "copilot_channel_id": dims.get("channelId"),
        "copilot_recipient_id": dims.get("recipientId"),
        "copilot_recipient_name": dims.get("recipientName"),
        "copilot_locale": dims.get("locale"),
        "copilot_design_mode": dims.get("DesignMode"),
        "copilot_user_id": dims.get("fromId"),
        "app_insights_resource_id": resource_id or None,
        "app_insights_conversation_url": (
            _app_insights_conversation_url(resource_id, conv_id) if resource_id else None
        ),
        "ls_provider": "microsoft-copilot-studio",
    }
    return {k: v for k, v in meta.items() if v is not None and v != ""}


def _default_dep_shape(dep: CopilotEvent) -> dict[str, Any]:
    """Default representation for a Connector call. See DEPENDENCY_HANDLERS."""
    return {
        "name": dep.name or "connector",
        "inputs": {"target": dep.target, "connector": dep.name},
        "outputs": {
            "success": dep.success,
            "duration_ms": dep.duration_ms,
            "result_code": dep.result_code,
        },
        "extra_tags": [],
    }


def _trace_tags(thread_meta: dict[str, Any]) -> list[str]:
    """Namespaced tags so the LangSmith filter bar can isolate one conversation
    across the workspace without writing a metadata query."""
    tags = ["copilot-studio"]
    if thread_meta.get("copilot_channel_id"):
        tags.append(f"channel:{thread_meta['copilot_channel_id']}")
    if thread_meta.get("copilot_conversation_id"):
        tags.append(f"conv:{thread_meta['copilot_conversation_id']}")
    if thread_meta.get("copilot_design_mode") == "True":
        tags.append("design-mode")
    return tags


def _build_conversation_runs(
    conv_id: str,
    events: list[CopilotEvent],
    *,
    agent_name: str,
    resource_id: str = "",
) -> list[LSRun]:
    """Emit LangSmith runs for one conversation.

    Run hierarchy per user turn:
        root (chain, "<agent name>")
        ├─ connector tool calls (`src=='dep'` in turn window)
        ├─ knowledge-source retriever (parsed from BotMessageSend citations)
        └─ topic (chain)
            ├─ topic action (tool)
            └─ subagent (chain, paired AgentStarted/AgentCompleted)
    """
    runs: list[LSRun] = []
    thread_meta = _build_traceability_metadata(events, resource_id)
    base_tags = _trace_tags(thread_meta)

    # Fall back to the telemetry-reported agent name when the caller left the
    # default — lets the script work with no flags.
    if agent_name in ("", "copilot-studio-agent"):
        agent_name = thread_meta.get("copilot_recipient_name") or agent_name or "copilot-studio-agent"

    received_by_activity = {
        e.dims["activityId"]: e
        for e in events
        if e.name == "BotMessageReceived" and e.dims.get("activityId")
    }
    # `events` is already sorted by timestamp (see build_runs), so derived lists inherit ordering.
    sends = [e for e in events if e.name == "BotMessageSend"]
    deps = [e for e in events if e.src == "dep"]
    agent_starts = [e for e in events if e.name == "AgentStarted"]
    agent_completes = [e for e in events if e.name == "AgentCompleted"]
    topic_pairs = _pair_topics([e for e in events if e.src == "event"])

    def _meta(extra: dict[str, Any], item_id: Optional[str] = None) -> dict[str, Any]:
        m = {**thread_meta, **extra}
        if item_id:
            m["app_insights_item_id"] = item_id
        return {k: v for k, v in m.items() if v is not None and v != ""}

    for send in sends:
        send_text = send.dims.get("text") or send.dims.get("speak")
        if not send_text:
            continue

        reply_to = send.dims.get("replyActivityId")
        received = received_by_activity.get(reply_to) if reply_to else None

        turn_start = received.timestamp if received else send.timestamp
        turn_end = send.timestamp
        if turn_end < turn_start:
            turn_end = turn_start

        # Include the send's own activityId so streamed/split bot replies that share
        # a replyActivityId still produce distinct trace roots (no 409 collisions).
        root_key = f"{reply_to or ''}::{send.dims.get('activityId') or send.item_id}"
        root_id = _det_uuid("turn", conv_id, root_key)

        if received and received.dims.get("type") == "message" and received.dims.get("text"):
            inputs: dict[str, Any] = {
                "messages": [{"role": "user", "content": received.dims["text"]}]
            }
        elif received:
            # `event`/`invoke` activities — surface the trigger shape so adopters
            # can filter them out by `copilot_message_type` in metadata.
            inputs = {
                "trigger": {
                    "type": received.dims.get("type"),
                    "activityId": received.dims.get("activityId"),
                }
            }
        else:
            inputs = {}

        send_raw_text = send.dims.get("text") or ""
        all_citations = _all_citations(send_raw_text)
        footnote_citations = _extract_footnote_citations(send_raw_text)
        outputs: dict[str, Any] = {
            "messages": [{"role": "assistant", "content": send_text}],
        }
        speak = send.dims.get("speak")
        if speak and speak != send.dims.get("text"):
            outputs["speak"] = speak
        if all_citations:
            outputs["citations"] = all_citations

        runs.append(
            LSRun(
                id=root_id,
                trace_id=root_id,
                parent_run_id=None,
                name=agent_name,
                run_type="chain",
                inputs=inputs,
                outputs=outputs,
                start_time=turn_start,
                end_time=turn_end,
                metadata=_meta(
                    {
                        "copilot_activity_id": send.dims.get("activityId"),
                        "copilot_reply_to_activity_id": reply_to,
                        "copilot_user_message_activity_id": (
                            received.dims.get("activityId") if received else None
                        ),
                        "copilot_message_type": (
                            received.dims.get("type") if received else None
                        ),
                    },
                    item_id=send.item_id,
                ),
                tags=base_tags,
            )
        )

        # --- Topic + action runs (existing) ---
        # Filter to topics that began inside this turn's window, then attach by
        # parent: child topics nest under their parent topic; root topics under the turn.
        in_turn = [
            tp for tp in topic_pairs if turn_start <= tp.start.timestamp <= turn_end
        ]
        topic_uuid_by_item: dict[str, uuid.UUID] = {}
        for tp in in_turn:
            topic_name_raw = tp.start.dims.get("TopicName") or "Topic"
            topic_uuid_by_item[tp.start.item_id] = _det_uuid(
                "topic", conv_id, topic_name_raw, tp.start.item_id
            )

        for tp in in_turn:
            topic_name_raw = tp.start.dims.get("TopicName") or "Topic"
            display_name, topic_kind = _short_topic_name(topic_name_raw)
            topic_id = topic_uuid_by_item[tp.start.item_id]
            parent_id = (
                topic_uuid_by_item.get(tp.parent_topic_item_id)
                if tp.parent_topic_item_id
                else None
            ) or root_id
            topic_tags = [*base_tags, "topic"]
            if topic_kind == "agent":
                topic_tags.append("subagent-dispatcher")
            runs.append(
                LSRun(
                    id=topic_id,
                    trace_id=root_id,
                    parent_run_id=parent_id,
                    name=display_name,
                    run_type="chain",
                    inputs={
                        "topicName": topic_name_raw,
                        "trigger": tp.start.dims.get("Trigger"),
                        "action": tp.start.dims.get("Action"),
                    },
                    outputs={},
                    start_time=tp.start.timestamp,
                    end_time=tp.end.timestamp,
                    metadata=_meta(
                        {
                            "topic_full_name": topic_name_raw,
                            "topic_kind": topic_kind,
                            "synthetic_end": bool(tp.end.dims.get("_synthetic")),
                        },
                        item_id=tp.start.item_id,
                    ),
                    tags=topic_tags,
                )
            )

            for action in tp.actions:
                action_name = (
                    action.dims.get("ActionId") or action.dims.get("Kind") or "Action"
                )
                action_id = _det_uuid("action", conv_id, action.item_id)
                runs.append(
                    LSRun(
                        id=action_id,
                        trace_id=root_id,
                        parent_run_id=topic_id,
                        name=action_name,
                        run_type="tool",
                        inputs={
                            "actionId": action.dims.get("ActionId"),
                            "kind": action.dims.get("Kind"),
                            "topicId": action.dims.get("TopicId"),
                        },
                        outputs={},
                        start_time=action.timestamp,
                        end_time=action.timestamp,
                        metadata=_meta(
                            {"kind": action.dims.get("Kind")},
                            item_id=action.item_id,
                        ),
                        tags=[*base_tags, "topic-action"],
                    )
                )

        # Skeleton tool runs for each connector call in the turn window. Payload
        # (real inputs/outputs) lives in Dataverse `conversationtranscript`, not here.
        for dep in deps:
            if not (turn_start <= dep.timestamp <= turn_end):
                continue
            shape = DEPENDENCY_HANDLERS.get(dep.name, _default_dep_shape)(dep)
            innermost = _innermost_topic_at(dep.timestamp, in_turn)
            parent = topic_uuid_by_item[innermost.start.item_id] if innermost else root_id
            dep_end = dep.timestamp + timedelta(milliseconds=dep.duration_ms)
            runs.append(
                LSRun(
                    id=_det_uuid("dep", conv_id, dep.item_id),
                    trace_id=root_id,
                    parent_run_id=parent,
                    name=shape["name"],
                    run_type="tool",
                    inputs=shape.get("inputs", {}),
                    outputs=shape.get("outputs", {}),
                    start_time=dep.timestamp,
                    end_time=dep_end if dep_end >= dep.timestamp else dep.timestamp,
                    metadata=_meta(
                        {
                            "kind": "connector",
                            "connector": dep.name,
                            "result_code": dep.result_code,
                        },
                        item_id=dep.item_id,
                    ),
                    tags=[*base_tags, "connector", *shape.get("extra_tags", [])],
                )
            )

        # AgentStarted/AgentCompleted pairs. AgentOutputs carries only the output
        # schema; the real generated text is in the next BotMessageSend (~3ms gap),
        # which we use as `outputs.summary` with `metadata.output_inferred` flagged.
        for started in agent_starts:
            if not (turn_start <= started.timestamp <= turn_end):
                continue
            completed = next(
                (
                    c
                    for c in agent_completes
                    if started.timestamp <= c.timestamp <= turn_end
                ),
                None,
            )
            if completed is None:
                continue
            next_send = next(
                (
                    s
                    for s in sends
                    if completed.timestamp <= s.timestamp <= turn_end
                ),
                None,
            )
            agent_topic = next(
                (
                    tp
                    for tp in in_turn
                    if _short_topic_name(tp.start.dims.get("TopicName"))[1] == "agent"
                    and tp.start.timestamp <= started.timestamp <= tp.end.timestamp
                ),
                None,
            )
            agent_topic_run_id = (
                topic_uuid_by_item[agent_topic.start.item_id] if agent_topic else None
            )
            agent_topic_name = (
                _short_topic_name(agent_topic.start.dims.get("TopicName"))[0]
                if agent_topic
                else "subagent"
            )

            agent_inputs = _safe_json(started.dims.get("AgentInputs")) or {}
            if isinstance(agent_inputs, str):
                agent_inputs = {"raw": agent_inputs}
            agent_outputs: dict[str, Any] = {}
            if next_send:
                agent_outputs = {
                    "summary": next_send.dims.get("text") or next_send.dims.get("speak"),
                }
            runs.append(
                LSRun(
                    id=_det_uuid("subagent", conv_id, started.item_id),
                    trace_id=root_id,
                    parent_run_id=agent_topic_run_id or root_id,
                    name=agent_topic_name,
                    # LangSmith has no `agent` run_type — subagents render as nested
                    # `chain` runs (same pattern as LangGraph subgraphs). The
                    # "subagent" tag is what makes them visually distinct.
                    run_type="chain",
                    inputs=agent_inputs,
                    outputs=agent_outputs,
                    start_time=started.timestamp,
                    end_time=completed.timestamp,
                    metadata=_meta(
                        {
                            "agent_type": started.dims.get("AgentType"),
                            "output_schema": _safe_json(
                                completed.dims.get("AgentOutputs")
                            ),
                            "output_inferred": (
                                "next_bot_message_send" if next_send else None
                            ),
                        },
                        item_id=started.item_id,
                    ),
                    tags=[*base_tags, "subagent"],
                )
            )

        # Synthetic retriever, gated on footnote citations only — see _RE_CITE_*
        # for why inline markers are excluded.
        if footnote_citations:
            retriever_id = _det_uuid("knowledge", conv_id, send.item_id)
            user_query = (
                received.dims.get("text", "")
                if received and received.dims.get("type") == "message"
                else ""
            )
            runs.append(
                LSRun(
                    id=retriever_id,
                    trace_id=root_id,
                    parent_run_id=root_id,
                    name="knowledge-source",
                    run_type="retriever",
                    inputs={"query": user_query},
                    # LangSmith retriever rendering requires this exact shape; see
                    # https://docs.langchain.com/langsmith/log-retriever-trace
                    outputs={
                        "documents": [
                            {
                                "page_content": c.get("title") or c["source"],
                                "type": "Document",
                                "metadata": {
                                    "source": c["source"],
                                    **({"title": c["title"]} if c.get("title") else {}),
                                },
                            }
                            for c in footnote_citations
                        ]
                    },
                    start_time=turn_start,
                    end_time=turn_end,
                    metadata=_meta(
                        {
                            "citation_count": len(footnote_citations),
                            "inferred_from": "footnote_citations",
                        },
                        item_id=send.item_id,
                    ),
                    tags=[*base_tags, "knowledge-source"],
                )
            )

    return runs


# ---------- Sink ----------


def ingest(runs: list[LSRun], *, project: str, dry_run: bool) -> tuple[int, int]:
    if dry_run:
        for r in runs:
            print(
                json.dumps(
                    {
                        "id": str(r.id),
                        "trace_id": str(r.trace_id),
                        "parent_run_id": str(r.parent_run_id) if r.parent_run_id else None,
                        "name": r.name,
                        "run_type": r.run_type,
                        "start_time": r.start_time.isoformat(),
                        "end_time": r.end_time.isoformat(),
                        "inputs": r.inputs,
                        "outputs": r.outputs,
                        "metadata": r.metadata,
                        "tags": r.tags,
                    },
                    default=str,
                )
            )
        return len(runs), 0

    from langsmith import Client
    from langsmith.run_trees import RunTree

    # Async tracing queue swallows server-side rejections (e.g. start_time > ±24h)
    # as bare logger warnings, so we capture them via tracing_error_callback and
    # block on client.flush() before reporting success/failure.
    async_errors: list[str] = []

    def _on_tracing_error(exc: Exception) -> None:
        async_errors.append(f"{type(exc).__name__}: {exc}")

    client = Client(tracing_error_callback=_on_tracing_error)

    # Parents before children so RunTree.create_child can chain dotted_order off the parent.
    runs_by_id = {r.id: r for r in runs}
    roots = [r for r in runs if r.parent_run_id is None]
    children_of: dict[uuid.UUID, list[LSRun]] = defaultdict(list)
    for r in runs:
        if r.parent_run_id is not None:
            children_of[r.parent_run_id].append(r)

    success = failed = 0

    def _post(node: LSRun, parent_tree: Optional["RunTree"]) -> Optional["RunTree"]:
        nonlocal success, failed
        try:
            if parent_tree is None:
                tree = RunTree(
                    id=node.id,
                    name=node.name,
                    run_type=node.run_type,
                    inputs=node.inputs,
                    outputs=node.outputs,
                    start_time=node.start_time,
                    end_time=node.end_time,
                    extra={"metadata": node.metadata},
                    tags=node.tags,
                    project_name=project,
                    client=client,
                )
            else:
                tree = parent_tree.create_child(
                    name=node.name,
                    run_type=node.run_type,
                    inputs=node.inputs,
                    run_id=node.id,
                    start_time=node.start_time,
                    tags=node.tags,
                    extra={"metadata": node.metadata},
                )
                tree.end_time = node.end_time
                if node.outputs:
                    tree.outputs = node.outputs
            tree.post(exclude_child_runs=True)
            success += 1
            return tree
        except Exception as e:  # noqa: BLE001 — tolerant of transient HTTP errors
            msg = str(e).lower()
            if "409" in msg or "already exists" in msg or "conflict" in msg:
                logger.debug("skip existing run %s", node.id)
                success += 1
                # Return a "phantom" tree so children can still post against it.
                return RunTree(
                    id=node.id,
                    name=node.name,
                    run_type=node.run_type,
                    inputs=node.inputs,
                    start_time=node.start_time,
                    end_time=node.end_time,
                    project_name=project,
                )
            logger.warning("failed to create run %s (%s): %s", node.id, node.name, e)
            failed += 1
            return None

    def _walk(node: LSRun, parent_tree: Optional["RunTree"]) -> None:
        tree = _post(node, parent_tree)
        if tree is None:
            return
        for child in sorted(children_of[node.id], key=lambda c: c.start_time):
            _walk(runs_by_id[child.id], tree)

    for root in sorted(roots, key=lambda r: r.start_time):
        _walk(root, None)

    client.flush()

    if async_errors:
        for err in async_errors:
            logger.error("langsmith async ingest error: %s", err)
        # We can't precisely attribute async errors to specific runs (multipart
        # batches can fail wholesale), so collapse to "all queued runs failed"
        # when any async error fired. That keeps the exit code honest.
        failed += success
        success = 0

    logger.info("ingested %d runs (%d failed)", success, failed)
    return success, failed


# ---------- CLI ----------


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--resource-id",
        default=os.environ.get("APPINSIGHTS_RESOURCE_ID"),
        help="Azure resource ID of the App Insights component "
        "(e.g. /subscriptions/.../microsoft.insights/components/your-app-insights). "
        "Defaults to env APPINSIGHTS_RESOURCE_ID.",
    )
    p.add_argument("--since", help="ISO timestamp (UTC).")
    p.add_argument("--until", help="ISO timestamp (UTC). Default: now.")
    p.add_argument(
        "--lookback-minutes",
        type=int,
        default=60,
        help="If --since is not provided, fetch this many minutes back. Default 60.",
    )
    p.add_argument(
        "--project",
        default=os.environ.get("LANGSMITH_PROJECT", "copilot-studio"),
        help="LangSmith project name. Defaults to env LANGSMITH_PROJECT or 'copilot-studio'.",
    )
    p.add_argument(
        "--agent-name",
        default="copilot-studio-agent",
        help="Display name for the root run of each turn (the agent).",
    )
    p.add_argument(
        "--include-design-mode",
        action="store_true",
        default=os.environ.get("INCLUDE_DESIGN_MODE", "").lower() in ("1", "true", "yes"),
        help="Include events from the Copilot Studio test canvas (default: exclude). "
        "Also settable via INCLUDE_DESIGN_MODE=true.",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the would-be runs to stdout (NDJSON) instead of posting to LangSmith.",
    )
    p.add_argument(
        "--shift-to-now",
        action="store_true",
        help="TEST ONLY: rebase event timestamps so max(timestamp)==now. "
        "Works around LangSmith's ±24h start_time ingest window when validating "
        "the trace structure against historical sample data. Do not use in production.",
    )
    p.add_argument("--verbose", "-v", action="store_true")
    args = p.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if not args.resource_id:
        p.error("--resource-id is required (or set APPINSIGHTS_RESOURCE_ID).")
    if not args.dry_run and not os.environ.get("LANGSMITH_API_KEY"):
        p.error("LANGSMITH_API_KEY is required (or use --dry-run).")

    until = (
        datetime.fromisoformat(args.until)
        if args.until
        else datetime.now(timezone.utc)
    )
    since = (
        datetime.fromisoformat(args.since)
        if args.since
        else until - timedelta(minutes=args.lookback_minutes)
    )
    if since.tzinfo is None:
        since = since.replace(tzinfo=timezone.utc)
    if until.tzinfo is None:
        until = until.replace(tzinfo=timezone.utc)
    events = list(
        load_from_app_insights(
            args.resource_id,
            since=since,
            until=until,
            include_design_mode=args.include_design_mode,
        )
    )

    logger.info("loaded %d events", len(events))
    if args.shift_to_now and events:
        max_ts = max(e.timestamp for e in events)
        delta = datetime.now(timezone.utc) - max_ts
        events = [
            CopilotEvent(
                timestamp=e.timestamp + delta,
                name=e.name,
                item_id=e.item_id,
                conversation_id=e.conversation_id,
                dims=e.dims,
                # Preserve the dep-vs-event distinction and dep payload fields —
                # without these we'd silently re-tag every dependency as a customEvent.
                src=e.src,
                target=e.target,
                duration_ms=e.duration_ms,
                success=e.success,
                result_code=e.result_code,
            )
            for e in events
        ]
        logger.warning(
            "shifted event timestamps by %s for validation (TEST ONLY)", delta
        )
    runs = build_runs(
        events, agent_name=args.agent_name, resource_id=args.resource_id
    )
    roots = [r for r in runs if r.parent_run_id is None]
    threads = {r.metadata.get("session_id") for r in roots}
    logger.info(
        "built %d runs (%d roots) across %d threads", len(runs), len(roots), len(threads)
    )
    success, failed = ingest(runs, project=args.project, dry_run=args.dry_run)
    if failed > 0 and success == 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

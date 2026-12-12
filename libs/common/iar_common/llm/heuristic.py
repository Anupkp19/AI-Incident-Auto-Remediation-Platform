"""Deterministic offline "provider": a LangChain chat model that reasons with rules.

It is the last link of the provider chain. It lets the whole platform run with no API
keys (demo, CI, air-gapped clusters) and acts as the degradation policy when every
vendor is down or forbidden (403). It reads the same prompts as the real models: the
task marker in the system prompt and the JSON payload in the human message, and it
answers with JSON matching the requested schema.
"""

from __future__ import annotations

import json
import re
from typing import Any

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, BaseMessage
from langchain_core.outputs import ChatGeneration, ChatResult

_TASK = re.compile(r"\[\[task:([a-z_]+)\]\]")
_PAYLOAD = re.compile(r"<payload>\s*(.*)\s*</payload>", re.S)

ALL_SPECIALISTS = ["metrics", "logs", "deployments", "runbooks", "feature_flags", "similar_incidents"]


class HeuristicChatModel(BaseChatModel):
    """Rule-based stand-in for an LLM; never fails, never calls the network."""

    @property
    def _llm_type(self) -> str:
        return "iar-heuristic"

    def _generate(self, messages: list[BaseMessage], stop=None, run_manager=None, **kwargs: Any) -> ChatResult:
        system = next((m.content for m in messages if m.type == "system"), "")
        human = next((m.content for m in reversed(messages) if m.type == "human"), "")
        task_m = _TASK.search(system if isinstance(system, str) else "")
        task = task_m.group(1) if task_m else "answer"
        payload: dict[str, Any] = {}
        pm = _PAYLOAD.search(human if isinstance(human, str) else "")
        if pm:
            try:
                payload = json.loads(pm.group(1))
            except json.JSONDecodeError:
                payload = {}
        handler = getattr(self, f"_task_{task}", self._task_answer)
        result = handler(payload)
        text = json.dumps(result)
        tokens = (len(str(system)) + len(str(human)) + len(text)) // 4
        msg = AIMessage(content=text, usage_metadata={"input_tokens": tokens - len(text) // 4,
                                                      "output_tokens": len(text) // 4, "total_tokens": tokens})
        return ChatResult(generations=[ChatGeneration(message=msg)])

    # ------------------------------------------------------------------ triage
    def _task_classify(self, p: dict) -> dict:
        alert = p.get("alert", {})
        text = f"{alert.get('title', '')} {alert.get('description', '')} {alert.get('condition', '')}".lower()
        rules = [
            ("resource", ("oom", "memory", "crashloop", "cpu", "throttl", "evict")),
            ("database", ("db ", "database", "connection pool", "postgres", "deadlock", "replication")),
            ("deployment", ("deploy", "rollout", "release", "version")),
            ("network", ("dns", "tls", "certificate", "packet", "timeout connecting")),
            ("dependency", ("upstream", "502", "503", "gateway", "dependency")),
            ("application", ("5xx", "error rate", "exception", "latency", "p99", "slow")),
        ]
        category = next((c for c, kws in rules if any(k in text for k in kws)), "unknown")
        return {
            "category": category,
            "affected_service": alert.get("service", "unknown"),
            "specialists": list(ALL_SPECIALISTS),
            "hypothesis": f"{category} issue affecting {alert.get('service', 'the service')}",
            "rationale": "Keyword classification of the alert; all specialists dispatched for corroboration.",
        }

    def _task_specialist(self, p: dict) -> dict:
        name = p.get("specialist", "unknown")
        out = p.get("tool_output", {}) or {}
        sig = out.get("signals", {}) or {}
        claims: list[str] = []
        strength = 0.0
        if name == "metrics":
            for a in sig.get("anomalies", []):
                claims.append(f"{a['metric']}: {a['observation']} (started ~{a.get('started_minutes_before_alert', '?')} min before alert)")
                strength = max(strength, {"high": 0.9, "medium": 0.6, "low": 0.3}.get(a.get("severity"), 0.4))
        elif name == "logs":
            for c in sig.get("error_clusters", []):
                claims.append(f"{c['count']}x '{c['pattern']}' (first seen ~{c.get('first_seen_minutes_before_alert', '?')} min before alert)")
                strength = max(strength, min(1.0, 0.3 + c["count"] / 500))
        elif name == "deployments":
            for d in sig.get("recent_deploys", []):
                claims.append(f"{d['version']} deployed {d['minutes_before_alert']} min before alert (previous {d.get('previous_version')}): {d.get('change_summary', '')}")
                strength = max(strength, 0.8 if d["minutes_before_alert"] <= 120 else 0.2)
        elif name == "feature_flags":
            for f in sig.get("recent_changes", []):
                claims.append(f"flag {f['flag']} changed {f['from']} -> {f['to']} {f['changed_minutes_before_alert']} min before alert")
                strength = max(strength, 0.75 if f["changed_minutes_before_alert"] <= 120 else 0.2)
        elif name == "runbooks":
            for r in sig.get("matches", [])[:3]:
                claims.append(f"runbook {r['runbook_id']} '{r['title']}' matches (score {r['score']:.2f})")
                strength = max(strength, r["score"])
        elif name == "similar_incidents":
            for r in sig.get("matches", [])[:3]:
                claims.append(f"similar past incident: {r['summary']} -> root cause: {r['root_cause']} (similarity {r['similarity']:.2f})")
                strength = max(strength, r["similarity"])
        if not claims:
            claims.append(f"no notable {name} signal")
        return {
            "specialist": name,
            "key_claims": claims[:5],
            "anomalies_detected": strength >= 0.5,
            "signal_strength": round(min(1.0, strength), 2),
            "citations": out.get("citations", [])[:5],
        }

    def _task_synthesize(self, p: dict) -> dict:
        alert = p.get("alert", {})
        service = alert.get("service", "unknown")
        findings = {f["specialist"]: f for f in p.get("findings", [])}

        def signals(name: str) -> dict:
            return (findings.get(name) or {}).get("signals") or {}

        hypotheses: list[dict] = []
        deploys = [d for d in signals("deployments").get("recent_deploys", []) if d["minutes_before_alert"] <= 120]
        clusters = signals("logs").get("error_clusters", [])
        anomalies = signals("metrics").get("anomalies", [])
        flags = [f for f in signals("feature_flags").get("recent_changes", []) if f["changed_minutes_before_alert"] <= 120]
        keywords = " ".join(c["pattern"] for c in clusters).lower() + " " + " ".join(a["observation"] for a in anomalies).lower()

        if deploys:
            d = deploys[0]
            w, ev = 0.5, [("deployments", f"{d['version']} deployed {d['minutes_before_alert']} min before the alert")]
            new_errors = [c for c in clusters if c.get("first_seen_minutes_before_alert", 1e9) <= d["minutes_before_alert"]]
            if new_errors:
                w += 0.15
                ev.append(("logs", f"new error '{new_errors[0]['pattern']}' appeared right after the deploy ({new_errors[0]['count']} occurrences)"))
            if any(a.get("started_minutes_before_alert", 1e9) <= d["minutes_before_alert"] for a in anomalies):
                w += 0.1
                ev.append(("metrics", "error/latency anomaly started after the deploy"))
            hypotheses.append({
                "category": "deployment", "weight": w, "evidence": ev, "match": ("rollback", "deploy"),
                "root_cause": f"Regression introduced by deployment {d['version']} of {service} ({d.get('change_summary', 'recent change')})",
                "action": {"tool": "deploy_service", "target": _target(service),
                           "params": {"operation": "rollback", "to_version": d.get("previous_version")},
                           "rationale": f"Roll back to last known good version {d.get('previous_version')}", "risk": "medium", "reversible": True},
            })
        if flags:
            f = flags[0]
            w, ev = 0.4, [("feature_flags", f"flag {f['flag']} turned {f['to']} {f['changed_minutes_before_alert']} min before the alert")]
            if any(a.get("started_minutes_before_alert", 1e9) <= f["changed_minutes_before_alert"] for a in anomalies):
                w += 0.1
                ev.append(("metrics", "latency/error anomaly began after the flag change"))
            if "connection pool" in keywords or "too many connections" in keywords:
                w += 0.15
                ev.append(("logs", "database connection pool exhaustion in logs (symptom of the new code path)"))
            hypotheses.append({
                "category": "config", "weight": w, "evidence": ev, "match": ("flag", "feature"),
                "root_cause": f"Feature flag {f['flag']} enabled a code path that overloads {service}'s dependencies",
                "action": {"tool": "toggle_feature_flag", "target": {"kind": "feature_flag", "namespace": "prod", "name": f["flag"]},
                           "params": {"flag": f["flag"], "value": f["from"]},
                           "rationale": f"Revert flag {f['flag']} to {f['from']}", "risk": "low", "reversible": True},
            })
        if any(k in keywords for k in ("oomkilled", "out of memory", "outofmemory", "memory")) and not deploys:
            w, ev = 0.45, [("metrics", "memory working set climbing toward the container limit")]
            if "oomkilled" in keywords or "outofmemory" in keywords:
                w += 0.1
                ev.append(("logs", "containers are being OOMKilled"))
            hypotheses.append({
                "category": "resource", "weight": w, "evidence": ev, "match": ("memory", "oom"),
                "root_cause": f"Memory exhaustion in {service} pods (leak or undersized limit) causing OOMKilled restarts",
                "action": {"tool": "modify_infra", "target": _target(service),
                           "params": {"operation": "rolling_restart_and_resize", "memory_limit": "2Gi"},
                           "rationale": "Rolling restart to reclaim memory and raise the limit while the leak is fixed",
                           "risk": "medium", "reversible": True},
            })

        runbooks = signals("runbooks").get("matches", [])
        similar = signals("similar_incidents").get("matches", [])
        refs: list[str] = []
        if hypotheses:
            hypotheses.sort(key=lambda h: h["weight"], reverse=True)
            best = hypotheses[0]
            for r in runbooks:
                if r["score"] >= 0.25 and any(k in (r["title"] + " " + r.get("recommended_action", "")).lower() for k in best["match"]):
                    best["weight"] += 0.1
                    refs.append(r["runbook_id"])
                    best["evidence"].append(("runbooks", f"runbook {r['runbook_id']} '{r['title']}' prescribes this remediation"))
                    break
            for s in similar:
                if s["similarity"] >= 0.3 and best["category"] in (s.get("category", "") + " " + s["root_cause"]).lower():
                    best["weight"] += 0.1
                    best["evidence"].append(("similar_incidents", f"matches past incident: {s['summary']}"))
                    break
            if len(hypotheses) > 1 and hypotheses[1]["weight"] > best["weight"] - 0.1:
                best["weight"] -= 0.1
            conf = round(max(0.05, min(0.97, best["weight"])), 2)
            return {
                "summary": f"{alert.get('title', 'Alert')} on {service}: {best['root_cause']}.",
                "root_cause": best["root_cause"],
                "category": best["category"],
                "confidence": conf,
                "supporting_evidence": [{"source": s, "claim": c, "citation": ""} for s, c in best["evidence"]],
                "runbook_refs": refs,
                "citations": [c for f in findings.values() for c in f.get("citations", [])][:6],
                "recommended_actions": [best["action"]],
                "open_questions": [] if conf >= 0.8 else ["Confirm the suspected change at code level"],
                "actions_taken": [],
            }
        return {
            "summary": f"{alert.get('title', 'Alert')} on {service}: no single cause is supported by the evidence.",
            "root_cause": "Undetermined: no deployment, flag change or resource exhaustion correlates with the alert",
            "category": "unknown",
            "confidence": 0.3 if clusters or anomalies else 0.15,
            "supporting_evidence": [{"source": "logs", "claim": f"{c['count']}x '{c['pattern']}'", "citation": ""} for c in clusters[:2]],
            "runbook_refs": [r["runbook_id"] for r in runbooks[:1]],
            "citations": [],
            "recommended_actions": [],
            "open_questions": ["Which upstream dependency is failing?", "Is the issue isolated to one zone or node?"],
            "actions_taken": [],
        }

    # ------------------------------------------------------------------ critic
    def _task_critique(self, p: dict) -> dict:
        report = p.get("report", {})
        conf = float(report.get("confidence", 0))
        threshold = float(p.get("confidence_threshold", 0.8))
        it = int(p.get("iteration", 1))
        max_it = int(p.get("max_iterations", 3))
        service = p.get("service", "unknown")
        sources = {e.get("source") for e in report.get("supporting_evidence", [])}
        if conf >= threshold and len(sources) >= 2 and report.get("recommended_actions"):
            return {"verdict": "approve", "confidence_assessment": conf, "issues": [], "requested_tools": []}
        if it > max_it:
            return {"verdict": "escalate", "confidence_assessment": conf,
                    "issues": [{"location": "root_cause", "problem": "confidence did not converge",
                                "suggested_fix": "hand over to on-call with gathered evidence"}], "requested_tools": []}
        plan = [
            ("query_code", {"service": service}, "root_cause", "Root cause is not confirmed at code level",
             "Inspect recent commits of the suspected component for the faulty change"),
            ("query_logs", {"service": service, "window_minutes": 120}, "supporting_evidence",
             "Evidence window is short; errors before the suspected trigger are not ruled out",
             "Widen the log window to 2h and compare error rates before/after"),
            ("query_metrics", {"service": service, "window_minutes": 120}, "supporting_evidence",
             "Impact of the suspected trigger on saturation metrics is not shown",
             "Check saturation metrics (CPU, memory, connections) around the trigger"),
        ]
        tool, args, loc, problem, fix = plan[min(it - 1, len(plan) - 1)]
        return {"verdict": "revise", "confidence_assessment": conf,
                "issues": [{"location": loc, "problem": problem, "suggested_fix": fix}],
                "requested_tools": [{"tool": tool, "args": args}]}

    def _task_refine(self, p: dict) -> dict:
        report = dict(p.get("report", {}))
        conf = float(report.get("confidence", 0))
        evidence = list(report.get("supporting_evidence", []))
        boost = 0.0
        for ev in p.get("new_evidence", []):
            sig = (ev.get("output") or {}).get("signals") or {}
            for ch in sig.get("suspicious_changes", []):
                boost += 0.15
                evidence.append({"source": "code", "claim": f"commit {ch['commit']} in {ch['file']}: {ch['summary']}", "citation": ch.get("url", "")})
            if ev.get("tool") in ("query_logs", "query_metrics") and (sig.get("error_clusters") or sig.get("anomalies")):
                boost += 0.03
        boost = boost or 0.03
        report["confidence"] = round(min(0.97, conf + boost), 2)
        report["supporting_evidence"] = evidence
        if report["confidence"] >= 0.8:
            report["open_questions"] = []
        return report

    # ------------------------------------------------------------------ chat
    def _task_chat_plan(self, p: dict) -> dict:
        msg = (p.get("message") or "").lower()
        inc = p.get("incident", {}) or {}
        service = inc.get("service", "unknown")
        report = inc.get("triage_report") or {}
        if any(k in msg for k in ("approve", "run it", "execute", "apply the fix", "do it")):
            if report.get("recommended_actions"):
                return {"action": "propose", "proposed_action": report["recommended_actions"][0],
                        "answer": "Queued the recommended action for approval."}
        if "rollback" in msg or "roll back" in msg:
            return {"action": "propose", "proposed_action": {"tool": "deploy_service", "target": _target(service),
                    "params": {"operation": "rollback"}, "rationale": "Requested by on-call in chat", "risk": "medium", "reversible": True}}
        if "restart" in msg:
            return {"action": "propose", "proposed_action": {"tool": "modify_infra", "target": _target(service),
                    "params": {"operation": "rolling_restart"}, "rationale": "Requested by on-call in chat", "risk": "medium", "reversible": True}}
        routes = [
            (("log", "error", "exception"), "query_logs"),
            (("metric", "latency", "cpu", "memory", "graph"), "query_metrics"),
            (("deploy", "release", "version"), "query_deployment_history"),
            (("runbook", "playbook", "how do i", "how to"), "query_runbook_index"),
            (("flag",), "query_feature_flags"),
            (("code", "commit", "diff"), "query_code"),
            (("similar", "before", "history"), "similar_incidents"),
            (("pod", "k8s", "kubernetes", "replica"), "get_k8s_resources"),
        ]
        for kws, tool in routes:
            if any(k in msg for k in kws):
                args: dict[str, Any] = {"service": service}
                if tool == "query_runbook_index":
                    args["query"] = p.get("message", "")
                return {"action": "tool", "tool": tool, "args": args}
        rc = report.get("root_cause", "triage is still running")
        acts = report.get("recommended_actions") or []
        nxt = f" Recommended next step: {acts[0]['tool']} ({acts[0].get('rationale', '')})." if acts else ""
        return {"action": "answer", "answer": f"{service} is {inc.get('status', 'open')}. Root cause: {rc} (confidence {report.get('confidence', 'n/a')}).{nxt}"}

    def _task_chat_answer(self, p: dict) -> dict:
        out = p.get("tool_output", {}) or {}
        sig = out.get("signals", {}) or {}
        lines = []
        for items in sig.values():
            if isinstance(items, list):
                for it in items[:4]:
                    lines.append("- " + ", ".join(f"{k}={v}" for k, v in it.items() if not isinstance(v, (dict, list)))[:220])
        if out.get("summary"):
            lines.insert(0, out["summary"])
        return {"answer": f"Result of {p.get('tool')}:\n" + ("\n".join(lines) if lines else "no notable findings")}

    def _task_postmortem(self, p: dict) -> dict:
        inc = p.get("incident", {})
        report = p.get("report") or {}
        timeline = [f"{e.get('ts', '')[:19]}Z {e.get('actor')}: {e.get('kind')}" for e in p.get("timeline", [])]
        actions = p.get("actions", [])
        resolution = "; ".join(f"{a['tool']} {a.get('params', {})} -> {a.get('status')}" for a in actions) or "No action executed"
        return {
            "title": f"Postmortem: {inc.get('title', 'incident')} ({inc.get('ticket_key', '')})",
            "summary": report.get("summary", ""),
            "impact": f"{inc.get('service')} degraded ({inc.get('severity')}), {inc.get('alert_count', 1)} alert(s) correlated.",
            "timeline": timeline[:30],
            "root_cause": report.get("root_cause", "unknown"),
            "resolution": resolution,
            "action_items": [
                "Add a regression test covering the faulty path",
                "Add a canary/automated rollback gate for this service",
                "Review alert thresholds and the runbook referenced in this incident",
            ],
        }

    def _task_summarize(self, p: dict) -> dict:
        items = p.get("items", [])
        decisions = [str(i.get("content", i))[:200] for i in items if isinstance(i, dict) and i.get("role") == "decision"]
        facts = [str(i.get("content", i))[:200] for i in items if not (isinstance(i, dict) and i.get("role") == "decision")]
        return {"decisions": decisions[:10], "open_items": [], "key_facts": facts[-10:],
                "narrative": f"Compressed {len(items)} earlier items into a summary."}

    def _task_answer(self, p: dict) -> dict:
        return {"answer": "ok"}


def _target(service: str) -> dict:
    return {"kind": "deployment", "namespace": "prod", "name": service}

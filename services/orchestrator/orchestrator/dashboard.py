"""Minimal live incident board served at GET / (no build step, no external assets)."""

DASHBOARD_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>IAR - Incident board</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
 body{font-family:system-ui,-apple-system,Segoe UI,sans-serif;margin:24px;background:#0f1115;color:#e6e6e6}
 h1{font-size:20px;margin:0 0 4px} .sub{color:#9aa0a6;margin-bottom:16px;font-size:13px}
 table{border-collapse:collapse;width:100%;font-size:13px} th,td{padding:8px 10px;border-bottom:1px solid #262a33;text-align:left;vertical-align:top}
 th{color:#9aa0a6;font-weight:500} tr:hover{background:#161a22;cursor:pointer}
 .pill{padding:2px 8px;border-radius:10px;font-size:12px;background:#262a33}
 .P1{background:#5c1f1f}.P2{background:#5c401f}.P3{background:#1f3d5c}
 .RESOLVED{background:#1f4d2e}.ESCALATED{background:#5c1f1f}.AWAITING_APPROVAL{background:#4d451f}.CRITIC_REVIEW{background:#3b1f5c}
 pre{background:#161a22;padding:12px;border-radius:6px;white-space:pre-wrap;font-size:12px;max-height:480px;overflow:auto}
</style></head><body>
<h1>AI Incident Auto-Remediation</h1><div class="sub">Live incident board (refreshes every 3s). Click a row for the report and timeline.</div>
<table><thead><tr><th>Ticket</th><th>Severity</th><th>Service</th><th>Team / region</th><th>Title</th><th>Status</th><th>Confidence</th><th>Alerts</th><th>LLM path</th></tr></thead>
<tbody id="rows"></tbody></table><pre id="detail">Select an incident.</pre>
<script>
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function load(){
  const r = await fetch('/incidents?limit=50'); const rows = await r.json();
  document.getElementById('rows').innerHTML = rows.map(i => `<tr data-id="${esc(i.id)}">
   <td>${esc(i.ticket_key)}</td><td><span class="pill ${esc(i.severity)}">${esc(i.severity)}</span></td><td>${esc(i.service)}</td>
   <td>${esc([i.team, i.region].filter(Boolean).join(' / '))}</td><td>${esc(i.title)}</td><td><span class="pill ${esc(i.status)}">${esc(i.status)}</span>${i.escalated?' (paged)':''}</td>
   <td>${i.confidence==null?'':Number(i.confidence).toFixed(2)}</td><td>${esc(i.alert_count)}</td>
   <td>${esc((i.llm_providers||[]).join(' > '))}</td></tr>`).join('');
  document.querySelectorAll('tr[data-id]').forEach(tr => tr.onclick = () => show(tr.dataset.id));
}
async function show(id){
  const r = await fetch('/incidents/' + encodeURIComponent(id)); const i = await r.json();
  document.getElementById('detail').textContent = JSON.stringify({ticket:i.ticket_key, status:i.status, context:i.context, report:i.triage_report,
    critic:i.critic_report, actions:i.actions, timeline:i.timeline.map(e => `${e.ts} ${e.actor} ${e.kind}`)}, null, 2);
}
load(); setInterval(load, 3000);
</script></body></html>"""

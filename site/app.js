(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const FIXTURE = "data/events.jsonl"; // bundled by the Pages workflow
  const FILES = ["lakehouse_sim.py", "generate_events.py"];
  const RUN = `
import json
from js import __lh_text
import lakehouse_sim
json.dumps(lakehouse_sim.run(__lh_text))
`;
  const GENERATE = `
import json
import generate_events
"\\n".join(json.dumps(e) for e in generate_events.build_events(40, 42))
`;
  let pyodide;

  function cell(text, cls) {
    const td = document.createElement("td");
    if (cls === "tag") { const s = document.createElement("span"); s.className = "tag"; s.textContent = text; td.appendChild(s); }
    else { td.textContent = text; if (cls) td.className = cls; }
    return td;
  }
  function fill(tbody, items, empty, cols) {
    tbody.textContent = "";
    if (!items.length) { const tr = document.createElement("tr"); const td = cell(empty); td.colSpan = cols; td.style.color = "var(--mute)"; tr.appendChild(td); tbody.appendChild(tr); return; }
    for (const cells of items) { const tr = document.createElement("tr"); cells.forEach((c) => tr.appendChild(c)); tbody.appendChild(tr); }
  }

  function render(out) {
    const r = out.quality_report;
    $("stats").textContent = "";
    [["input rows", r.input_records], ["unique valid", r.unique_valid_events], ["quarantined", r.quarantined_records], ["duplicates dropped", r.duplicate_records]].forEach(([k, v]) => {
      const d = document.createElement("div"); d.className = "stat"; const b = document.createElement("b"); b.textContent = v; d.append(b, k); $("stats").appendChild(d); });
    fill($("quarantine"), out.quarantine.map((q) => [cell(q.line), cell(q.quarantine_reason, "tag"), cell(q.raw.length > 140 ? q.raw.slice(0, 140) + "…" : q.raw, "raw")]), "Nothing quarantined.", 3);
    fill($("orders"), out.current_orders.slice(0, 200).map((o) => [cell(o.order_id), cell(o.event_version), cell(o.event_type), cell(o.amount), cell(o.event_ts.replace("T", " ").replace("Z", ""))]), "No valid orders.", 5);
    fill($("byday"), out.orders_by_day.map((d) => [cell(d.event_date), cell(d.orders), cell(d.value)]), "No active orders.", 3);
  }

  async function run() {
    window.__lh_text = $("input").value;
    const out = JSON.parse(await pyodide.runPythonAsync(RUN));
    render(out);
    const shown = out.current_orders.length > 200 ? " Showing the first 200 orders." : "";
    $("msg").textContent = `Processed ${out.quality_report.input_records} rows into ${out.order_events.length} unique events and ${out.current_orders.length} current orders.${shown}`;
    $("msg").className = "msg";
  }
  const guard = (fn) => () => fn().catch((e) => { $("msg").textContent = String(e); $("msg").className = "msg err"; });

  async function boot() {
    const fixture = await fetch(FIXTURE).then((r) => { if (!r.ok) throw new Error("fixture missing"); return r.text(); });
    $("input").value = fixture;
    pyodide = await loadPyodide();
    pyodide.FS.mkdirTree("/lh_src");
    for (const f of FILES) {
      const res = await fetch("py/" + f);
      if (!res.ok) throw new Error("Could not load " + f);
      pyodide.FS.writeFile("/lh_src/" + f, await res.text());
    }
    pyodide.runPython("import sys; sys.path.insert(0, '/lh_src')");
    $("run").disabled = false; $("run").textContent = "Run pipeline rules";
    $("run").addEventListener("click", guard(run));
    $("fixture").addEventListener("click", guard(async () => { $("input").value = fixture; await run(); }));
    $("generate").addEventListener("click", guard(async () => { $("input").value = await pyodide.runPythonAsync(GENERATE); await run(); }));
    $("break").addEventListener("click", guard(async () => {
      const lines = $("input").value.split("\n").filter((l) => l.trim());
      const damage = [
        (l) => l.replace(/"event_ts"\s*:\s*"[^"]*"/, '"event_ts":"2026-01-01 10:00:00"'),
        (l) => l.replace(/"amount"\s*:\s*[^,}]*/, '"amount":-5'),
        (l) => l.replace(/"event_type"\s*:\s*"[^"]*"/, '"event_type":"deleted"'),
        (l) => l.replace(/"amount"\s*:\s*[^,}]*/, '"amount":99.999'),
        (l) => l + "}}",
      ];
      const step = Math.max(2, Math.floor(lines.length / 6));
      damage.forEach((fn, i) => { const at = Math.min(lines.length - 1, 1 + i * step); lines[at] = fn(lines[at]); });
      if (lines.length > 3) lines.push(lines[0], lines[0].replace(/"amount"\s*:\s*[^,}]*/, '"amount":1.23'));
      $("input").value = lines.join("\n") + "\n";
      await run();
    }));
    await run();
  }
  boot().catch((e) => { $("msg").textContent = "Could not start: " + e.message; $("msg").className = "msg err"; });
})();

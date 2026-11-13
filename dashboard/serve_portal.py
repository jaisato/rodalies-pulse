#!/usr/bin/env python3
"""Analytics-as-Code live portal executing Evidence SQL sources against Gold DuckDB."""

from __future__ import annotations

import html
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import duckdb

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = Path(__file__).resolve().parent / "sources" / "rodalies"


def _db_path() -> Path:
    raw = os.getenv("DUCKDB_PATH", str(REPO_ROOT / "warehouse" / "rodalies_gold.duckdb"))
    p = Path(raw)
    return p if p.is_absolute() else (REPO_ROOT / p)


def _exec_source_sql(sql_filename: str) -> list[dict[str, Any]]:
    query = (SQL_DIR / sql_filename).read_text(encoding="utf-8")
    db = _db_path()
    if not db.exists():
        return []
    with duckdb.connect(str(db), read_only=True) as con:
        cur = con.execute(query)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row, strict=False)) for row in cur.fetchall()]


def render_portal_html() -> str:
    lines = _exec_source_sql("line_status.sql")
    wx = _exec_source_sql("weather_impact.sql")
    incidents = _exec_source_sql("incidents.sql")

    avg_punct = round(sum(float(r["punctuality_pct"]) for r in lines) / max(1, len(lines)), 1)
    severe_total = sum(int(r["severe_incidents"]) for r in lines)
    worst_p95_min = round(
        max((float(r["p95_delay_seconds"]) for r in lines), default=0.0) / 60.0, 1
    )

    badge_colors = {
        "OPERATIONAL": "#16a34a",
        "DEGRADED": "#d97706",
        "DISRUPTED": "#dc2626",
    }

    line_rows_html = []
    for r in lines:
        st = str(r["operational_status"])
        bg = badge_colors.get(st, "#475569")
        line_rows_html.append(
            f"<tr>"
            f"<td><span class='line-pill' style='background:{html.escape(str(r['route_color_hex']))}'>"
            f"{html.escape(str(r['line_id']))}</span> {html.escape(str(r['line_name']))}</td>"
            f"<td><span class='status-pill' style='background:{bg}'>{html.escape(st)}</span></td>"
            f"<td><strong>{float(r['punctuality_pct']):.1f}%</strong></td>"
            f"<td>{float(r['avg_delay_minutes']):.2f} min</td>"
            f"<td>{float(r['p95_delay_seconds'] or 0.0):.0f} s</td>"
            f"<td>{float(r['weather_explained_share_pct'] or 0.0):.1f}%</td>"
            f"<td class='muted'>{html.escape(str(r['active_alert_text'] or 'Sense avisos actius'))}</td>"
            f"</tr>"
        )

    wx_bars_html = []
    for w in wx:
        share = float(w["weather_explained_share_pct"])
        width = min(100.0, max(2.0, share))
        wx_bars_html.append(
            f"<div class='bar-row'>"
            f"<div class='bar-label'><strong>{html.escape(str(w['line_id']))}</strong> "
            f"<span>({html.escape(str(w['corridor_type']))})</span></div>"
            f"<div class='bar-track'><div class='bar-fill' style='width:{width:.1f}%'></div></div>"
            f"<div class='bar-val'>{share:.1f}% ({float(w['weather_attributed_delay_minutes']):.0f} min)</div>"
            f"</div>"
        )

    inc_rows_html = []
    for inc in incidents:
        sla_ok = "SLA OK (<5m)" if inc["within_5min_detection_sla"] else "SLA BREACH"
        inc_rows_html.append(
            f"<tr>"
            f"<td><code>{html.escape(str(inc['alert_id']))}</code></td>"
            f"<td>{html.escape(str(inc['provider']))}</td>"
            f"<td><strong>{html.escape(str(inc['line_id']))}</strong></td>"
            f"<td>{html.escape(str(inc['cause']))} / {html.escape(str(inc['severity']))}</td>"
            f"<td>{float(inc['detection_latency_seconds']):.0f}s ({sla_ok})</td>"
            f"<td>{html.escape(str(inc['description_text']))}</td>"
            f"</tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="ca">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Rodalies Pulse — Open Mobility Lakehouse</title>
  <style>
    :root {{ --bg:#0f172a; --card:#1e293b; --fg:#f8fafc; --muted:#94a3b8; --accent:#38bdf8; --border:#334155; }}
    body {{ font-family: system-ui, -apple-system, sans-serif; background:var(--bg); color:var(--fg); margin:0; padding:2rem; }}
    .wrap {{ max-width:1240px; margin:0 auto; }}
    header {{ display:flex; justify-content:space-between; align-items:baseline; border-bottom:1px solid var(--border); padding-bottom:1rem; margin-bottom:1.5rem; }}
    h1 {{ margin:0; font-size:1.75rem; }}
    .subtitle {{ color:var(--muted); font-size:0.95rem; }}
    .kpis {{ display:grid; grid-template-columns:repeat(auto-fit, minmax(220px, 1fr)); gap:1rem; margin-bottom:2rem; }}
    .kpi {{ background:var(--card); border:1px solid var(--border); border-radius:10px; padding:1.2rem; }}
    .kpi-label {{ color:var(--muted); font-size:0.85rem; text-transform:uppercase; letter-spacing:0.04em; }}
    .kpi-val {{ font-size:2rem; font-weight:700; margin-top:0.35rem; color:var(--accent); }}
    .panel {{ background:var(--card); border:1px solid var(--border); border-radius:10px; padding:1.25rem; margin-bottom:1.5rem; overflow-x:auto; }}
    h2 {{ margin-top:0; font-size:1.2rem; }}
    table {{ width:100%; border-collapse:collapse; font-size:0.92rem; }}
    th, td {{ text-align:left; padding:0.65rem 0.5rem; border-bottom:1px solid var(--border); }}
    th {{ color:var(--muted); font-weight:600; }}
    .line-pill {{ display:inline-block; padding:0.15rem 0.5rem; border-radius:5px; color:#fff; font-weight:700; margin-right:0.4rem; text-shadow:0 1px 2px rgba(0,0,0,.5); }}
    .status-pill {{ display:inline-block; padding:0.2rem 0.55rem; border-radius:999px; color:#fff; font-size:0.78rem; font-weight:700; }}
    .muted {{ color:var(--muted); max-width:340px; }}
    .bar-row {{ display:grid; grid-template-columns:190px 1fr 150px; align-items:center; gap:0.8rem; margin:0.55rem 0; font-size:0.9rem; }}
    .bar-track {{ background:#0f172a; border-radius:6px; height:14px; overflow:hidden; }}
    .bar-fill {{ background:linear-gradient(90deg, #38bdf8, #818cf8); height:100%; }}
    .bar-val {{ text-align:right; color:var(--muted); font-variant-numeric:tabular-nums; }}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Rodalies Pulse — Open Mobility &amp; Weather Lakehouse</h1>
        <div class="subtitle">Evidence.dev Analytics-as-Code • Kafka KRaft → Flink 2.0 → Apache Iceberg v2 → Dagster &amp; dbt-duckdb</div>
      </div>
      <div class="subtitle">Renfe GTFS-RT (CC BY 4.0) + TMB + AEMET</div>
    </header>

    <section class="kpis">
      <div class="kpi"><div class="kpi-label">Puntualitat Xarxa (&le; 3 min)</div><div class="kpi-val">{avg_punct:.1f}%</div></div>
      <div class="kpi"><div class="kpi-label">Línies Monitorades (Núcleo 51)</div><div class="kpi-val">{len(lines)}</div></div>
      <div class="kpi"><div class="kpi-label">Incidències Greus (&ge; 15 min)</div><div class="kpi-val">{severe_total}</div></div>
      <div class="kpi"><div class="kpi-label">Pitjor Retard p95</div><div class="kpi-val">{worst_p95_min:.1f} min</div></div>
    </section>

    <section class="panel">
      <h2>Estat Operatiu per Línia (<code>gold.mart_realtime_line_status</code>)</h2>
      <table>
        <thead>
          <tr><th>Línia</th><th>Estat</th><th>Puntualitat</th><th>Retard Mitjà</th><th>p95</th><th>% Meteo</th><th>Avís Actiu</th></tr>
        </thead>
        <tbody>{"".join(line_rows_html)}</tbody>
      </table>
    </section>

    <section class="panel">
      <h2>Atribució de Retard Meteorològic AEMET (<code>gold.fct_weather_delay_attribution</code>)</h2>
      {"".join(wx_bars_html)}
    </section>

    <section class="panel">
      <h2>Avisos Renfe / TMB i SLA de Detecció (<code>gold.fct_incident_detection_sla</code>)</h2>
      <table>
        <thead>
          <tr><th>ID</th><th>Proveïdor</th><th>Línia</th><th>Causa / Severitat</th><th>Latència Detecció</th><th>Descripció</th></tr>
        </thead>
        <tbody>{"".join(inc_rows_html)}</tbody>
      </table>
    </section>
  </div>
</body>
</html>"""


class PortalHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path == "/health":
            body = b'{"status":"ok","portal":"evidence-sql"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        rendered = render_portal_html().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(rendered)))
        self.end_headers()
        self.wfile.write(rendered)

    def log_message(self, format: str, *args: object) -> None:
        return


def main() -> None:
    host = os.getenv("PORTAL_HOST", "0.0.0.0")
    port = int(os.getenv("PORTAL_PORT", "3000"))
    server = HTTPServer((host, port), PortalHandler)
    print(f"Rodalies Pulse Analytics Portal listening on http://{host}:{port}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()

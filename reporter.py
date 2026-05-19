"""
validation/reporter.py
Generate and persist validation reports as HTML and JSONL.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from loguru import logger

sys.path.insert(0, str(Path(__file__).parent.parent))
import config

REPORTS_DIR = config.BASE_DIR / "reports"
REPORTS_DIR.mkdir(exist_ok=True)
VALIDATION_LOG = config.LOGS_DIR / "validation_runs.jsonl"


def _status_badge(passed: bool) -> str:
    if passed:
        return '<span style="background:#d1fae5;color:#065f46;padding:2px 8px;border-radius:4px;font-size:12px;">PASS</span>'
    return '<span style="background:#fee2e2;color:#991b1b;padding:2px 8px;border-radius:4px;font-size:12px;">FAIL</span>'


def save_html_report(results: dict[str, dict], run_id: str) -> Path:
    """Generate an HTML validation report and save to reports/."""
    ts  = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    all_ok = all(r.get("all_passed", True) for r in results.values())
    overall = "✅ ALL PASSED" if all_ok else "❌ FAILURES DETECTED"

    rows_html = ""
    for table, r in results.items():
        if r.get("skipped"):
            continue
        status_html = _status_badge(r["all_passed"])
        fail_details = ""
        if r.get("failures"):
            items = "".join(
                f"<li style='color:#991b1b;font-size:12px;'>{f['expectation']}: {f['details']}</li>"
                for f in r["failures"]
            )
            fail_details = f"<ul style='margin:6px 0 0 16px;'>{items}</ul>"

        rows_html += f"""
        <tr>
          <td style="padding:10px 14px;font-weight:500;">{table}</td>
          <td style="padding:10px 14px;">{r.get('total_checks',0)}</td>
          <td style="padding:10px 14px;color:#065f46;">{r.get('passed',0)}</td>
          <td style="padding:10px 14px;color:#991b1b;">{r.get('failed',0)}</td>
          <td style="padding:10px 14px;">{r.get('pass_rate',0):.0%}</td>
          <td style="padding:10px 14px;">{status_html}{fail_details}</td>
        </tr>"""

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Validation Report — {run_id}</title>
<style>
  body {{ font-family: 'Segoe UI', system-ui, sans-serif; background:#f8fafc; color:#1e293b; margin:0; padding:2rem; }}
  h1 {{ font-size:22px; margin-bottom:4px; }}
  .meta {{ color:#64748b; font-size:13px; margin-bottom:24px; }}
  .overall {{ font-size:16px; font-weight:600; padding:12px 16px; border-radius:8px;
              background:{'#d1fae5' if all_ok else '#fee2e2'};
              color:{'#065f46' if all_ok else '#991b1b'};
              margin-bottom:24px; display:inline-block; }}
  table {{ width:100%; border-collapse:collapse; background:#fff; border-radius:8px; overflow:hidden;
           box-shadow:0 1px 3px rgba(0,0,0,0.08); }}
  th {{ background:#f1f5f9; text-align:left; padding:10px 14px; font-size:12px;
        text-transform:uppercase; letter-spacing:0.05em; color:#475569; }}
  tr:not(:last-child) {{ border-bottom:1px solid #e2e8f0; }}
</style>
</head>
<body>
<h1>Data Validation Report</h1>
<p class="meta">Run ID: {run_id} &nbsp;·&nbsp; Generated: {ts}</p>
<div class="overall">{overall}</div>
<table>
  <thead>
    <tr>
      <th>Table</th><th>Checks</th><th>Passed</th><th>Failed</th>
      <th>Pass Rate</th><th>Status / Failures</th>
    </tr>
  </thead>
  <tbody>{rows_html}</tbody>
</table>
</body>
</html>"""

    ts_file = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = REPORTS_DIR / f"validation_{ts_file}.html"
    path.write_text(html)
    logger.info(f"Validation report saved → {path}")
    return path


def log_validation_run(results: dict[str, dict], run_id: str):
    """Append a structured record to the validation JSONL log."""
    record = {
        "run_id":    run_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "tables":    results,
        "all_passed": all(r.get("all_passed", True) for r in results.values()),
    }
    with open(VALIDATION_LOG, "a") as f:
        f.write(json.dumps(record) + "\n")


def load_validation_history(n: int = 30) -> list[dict]:
    """Load the most recent n validation run records."""
    if not VALIDATION_LOG.exists():
        return []
    lines = VALIDATION_LOG.read_text().strip().splitlines()
    records = [json.loads(l) for l in lines if l.strip()]
    return records[-n:]

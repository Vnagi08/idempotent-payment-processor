"""Screenshots for the README: Prometheus graphs and the /stats JSON.

Run by docs/media/record.ps1 inside the official Playwright image, joined to the compose
network (so Prometheus is http://prometheus:9090 and the API is http://api:8000).
Take them right after a simulation, so the graphs show its traffic.
"""

from __future__ import annotations

import html
import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

PROMETHEUS = "http://prometheus:9090"
API = "http://api:8000"
OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/media")
RANGE = "5m"

GRAPHS = {
    "prometheus-events-processed.png": "sum(rate(events_processed_total[30s]))",
    "prometheus-duplicates-by-layer.png": "sum by (layer) (rate(duplicates_skipped_total[30s]))",
    "prometheus-dlq.png": "sum by (error_type) (dlq_total)",
}


def graph_url(expr: str) -> str:
    params = {
        "g0.expr": expr,
        "g0.tab": "0",  # graph, not table
        "g0.range_input": RANGE,
        "g0.stacked": "0",
        "g0.show_exemplars": "0",
    }
    return f"{PROMETHEUS}/graph?{urllib.parse.urlencode(params)}"


def shoot_graph(page: Page, expr: str, path: Path) -> None:
    page.goto(graph_url(expr), wait_until="networkidle")
    page.wait_for_selector("canvas", timeout=20_000)  # the plotted chart
    page.wait_for_timeout(1500)  # let the chart finish drawing
    panel = page.locator(".panel").first
    (panel if panel.count() else page).screenshot(path=str(path))
    print(f"saved {path}")


def shoot_stats(page: Page, path: Path) -> None:
    with urllib.request.urlopen(f"{API}/stats", timeout=10) as response:  # noqa: S310
        stats = json.loads(response.read())
    body = html.escape(json.dumps(stats, indent=2))
    page.set_viewport_size({"width": 720, "height": 300})
    font = "font:18px/1.5 'DejaVu Sans Mono',monospace"
    page.set_content(
        f"""<html><body style="margin:0;background:#1e1e2e;{font}">
        <div style="padding:20px 28px;color:#cdd6f4">
          <div style="color:#a6e3a1">$ curl http://localhost:8000/stats</div>
          <pre style="margin:12px 0 0;color:#f9e2af">{body}</pre>
        </div></body></html>"""
    )
    page.locator("div").first.screenshot(path=str(path))
    print(f"saved {path}  {stats}")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1280, "height": 720}, device_scale_factor=1)
        for name, expr in GRAPHS.items():
            shoot_graph(page, expr, OUT / name)
        shoot_stats(page, OUT / "stats.png")
        browser.close()


if __name__ == "__main__":
    main()

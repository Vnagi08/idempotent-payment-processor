"""Still frames for the narrated video: title/explainer cards and Prometheus graphs.

Run by record_narrated.ps1 inside the official Playwright image, on the compose network
(Prometheus is http://prometheus:9090), right after the 10,000-event simulation, so the
graphs show its traffic. Every card is 1920x880: the build adds the 200 px caption band.

    python docs/media/narrated/cards.py <out_dir>
"""

from __future__ import annotations

import base64
import sys
import urllib.parse
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

PROMETHEUS = "http://prometheus:9090"
OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/media/.build/narrated/cards")
W, H = 1920, 880
REPO_URL = "github.com/Vnagi08/idempotent-payment-processor"
MERMAID_JS = "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"

# Catppuccin Mocha, like the terminal recordings.
BASE = "#1e1e2e"
TEXT = "#cdd6f4"
SUB = "#a6adc8"
GREEN = "#a6e3a1"
RED = "#f38ba8"
BLUE = "#89b4fa"
YELLOW = "#f9e2af"

PAGE = f"""<html><head><style>
  html, body {{ margin: 0; width: {W}px; height: {H}px; background: {BASE}; color: {TEXT};
               font-family: 'DejaVu Sans', 'Noto Sans', sans-serif; overflow: hidden; }}
  .card {{ box-sizing: border-box; width: {W}px; height: {H}px; padding: 70px 110px;
           display: flex; flex-direction: column; justify-content: center; }}
  h1 {{ font-size: 76px; margin: 0 0 18px; letter-spacing: -1px; }}
  h2 {{ font-size: 34px; margin: 0 0 40px; color: {SUB}; font-weight: normal; }}
  .mono {{ font-family: 'DejaVu Sans Mono', monospace; }}
  .row {{ display: flex; align-items: center; gap: 28px; font-size: 40px; margin: 22px 0; }}
  .box {{ border: 3px solid {SUB}; border-radius: 14px; padding: 16px 26px; }}
  .arrow {{ color: {SUB}; font-size: 48px; }}
  .bad {{ color: {RED}; }} .good {{ color: {GREEN}; }} .y {{ color: {YELLOW}; }}
</style></head><body>%s</body></html>"""


def shot(page: Page, name: str, body: str, *, wait_mermaid: bool = False) -> None:
    page.set_content(PAGE % body, wait_until="networkidle")
    if wait_mermaid:
        page.wait_for_selector(".mermaid svg", timeout=30_000)
    page.wait_for_timeout(300)
    path = OUT / f"{name}.png"
    page.screenshot(path=str(path))
    print(f"saved {path}")


def problem(page: Page) -> None:
    copies = " ".join('<span class="box mono y">evt_42</span>' for _ in range(3))
    shot(
        page,
        "problem",
        f"""<div class="card">
          <h1>Duplicate webhooks → double payments</h1>
          <h2>Providers deliver <b>at least once</b>. Retries, timeouts and redeliveries
              mean the same event arrives again.</h2>
          <div class="row">{copies}<span class="arrow">→</span>
            <span class="box">naive handler</span><span class="arrow">→</span>
            <span class="bad">3 payments ✗</span></div>
          <div class="row">{copies}<span class="arrow">→</span>
            <span class="box" style="border-color:{GREEN}">this project</span>
            <span class="arrow">→</span><span class="good">1 payment ✓</span></div>
        </div>""",
    )


def architecture(page: Page) -> None:
    diagram = """
flowchart LR
    P([Payment provider]) -->|"signed webhook, N copies"| A
    A["FastAPI<br/>HMAC check · validate<br/>202 after Kafka ack"]
    A -->|"key = event_id"| K[("Kafka<br/>payment-events")]
    K --> W["Worker<br/>offset committed<br/>after the outcome"]
    W -->|"1 · lease SET NX EX"| R[("Redis<br/>fast duplicate check")]
    W -->|"2 · one transaction"| D[("Postgres<br/>UNIQUE(event_id)")]
    W -.->|"permanent errors"| Q[("DLQ")]
"""
    shot(
        page,
        "architecture",
        f"""<div class="card" style="padding:50px 70px">
          <h1 style="font-size:60px">Architecture</h1>
          <h2 style="margin-bottom:20px">Exactly-once <b>effect</b>: deliveries may repeat,
              the database changes once.</h2>
          <div class="mermaid" style="display:flex;justify-content:center">{diagram}</div>
          <script src="{MERMAID_JS}"></script>
          <script>
            mermaid.initialize({{ startOnLoad: true, theme: 'dark',
              themeVariables: {{ fontSize: '30px', fontFamily: 'sans-serif' }},
              flowchart: {{ nodeSpacing: 45, rankSpacing: 55, padding: 18 }} }});
          </script>
        </div>""",
        wait_mermaid=True,
    )
    # Scale the rendered SVG up to the free space, then re-shoot.
    page.evaluate(
        """() => { const s = document.querySelector('.mermaid svg');
                   s.style.maxWidth = 'none'; s.style.width = '1760px';
                   s.style.height = 'auto'; }"""
    )
    page.wait_for_timeout(300)
    page.screenshot(path=str(OUT / "architecture.png"))


def scaling(page: Page) -> None:
    def bar(label: str, seconds: float, color: str) -> str:
        width = int(1150 * seconds / 70.2)
        return f"""<div class="row" style="font-size:38px;white-space:nowrap">
            <span style="width:260px">{label}</span>
            <span style="display:inline-block;height:56px;width:{width}px;background:{color};
                  border-radius:8px"></span><span class="mono">{seconds:.1f} s</span></div>"""

    shot(
        page,
        "scaling",
        f"""<div class="card">
          <h1>1 worker vs 3 workers</h1>
          <h2>10,000 webhooks, 30% duplicates · drain time after the last webhook ·
              measured earlier (README, "Simulation")</h2>
          {bar("1 worker", 70.2, RED)}
          {bar("3 workers", 8.9, GREEN)}
          <div style="font-size:30px;color:{SUB};margin-top:30px">One worker per Kafka
            partition (3 partitions). Same result either way: every valid payment = 1 order.
          </div></div>""",
    )


def graph_png(page: Page, expr: str) -> str:
    params = {"g0.expr": expr, "g0.tab": "0", "g0.range_input": "6m", "g0.stacked": "0"}
    page.set_viewport_size({"width": 900, "height": 700})
    page.goto(f"{PROMETHEUS}/graph?{urllib.parse.urlencode(params)}", wait_until="networkidle")
    page.wait_for_selector("canvas", timeout=20_000)
    page.wait_for_timeout(1500)
    panel = page.locator(".panel").first
    png = (panel if panel.count() else page).screenshot()
    page.set_viewport_size({"width": W, "height": H})
    return base64.b64encode(png).decode()


def graphs(page: Page) -> None:
    dupes = graph_png(page, "sum by (layer) (rate(duplicates_skipped_total[30s]))")
    dlq = graph_png(page, "sum by (error_type) (dlq_total)")

    def tile(title: str, png: str) -> str:
        return f"""<div style="flex:1"><div style="font-size:34px;margin-bottom:14px">{title}</div>
            <img src="data:image/png;base64,{png}" style="width:100%;border-radius:10px"></div>"""

    shot(
        page,
        "graphs",
        f"""<div class="card" style="padding:40px 60px">
          <h1 style="font-size:56px;margin-bottom:24px">Prometheus, after the run</h1>
          <div style="display:flex;gap:40px">
            {tile("Duplicates skipped per second, by layer", dupes)}
            {tile("Dead-lettered messages (cumulative), by error type", dlq)}
          </div></div>""",
    )


def closing(page: Page) -> None:
    shot(
        page,
        "closing",
        f"""<div class="card" style="align-items:center;text-align:center">
          <h1 style="font-size:84px">Idempotent Payment Event Processor</h1>
          <h2>Exactly-once effect through duplicates, crashes and outages</h2>
          <div class="mono" style="font-size:44px;color:{BLUE};margin:30px 0">{REPO_URL}</div>
          <div style="font-size:32px;color:{SUB}">FastAPI · Kafka · Redis · PostgreSQL ·
            Prometheus · 218 tests · CI on every push</div></div>""",
    )


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": W, "height": H}, device_scale_factor=1)
        problem(page)
        architecture(page)
        scaling(page)
        graphs(page)
        closing(page)
        browser.close()


if __name__ == "__main__":
    main()

"""Capture real provisioned Grafana dashboards with Chromium and Playwright."""

import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

DASHBOARDS = ("gpu-fleet-health", "inference-performance", "gpu-reliability", "gpu-finops")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--grafana", default="http://127.0.0.1:3000")
    parser.add_argument("--output", type=Path, default=Path("/screens"))
    parser.add_argument("--from-ms", required=True, type=int)
    parser.add_argument("--to-ms", required=True, type=int)
    args = parser.parse_args()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(args=["--disable-dev-shm-usage"])
        page = browser.new_page(viewport={"width": 1600, "height": 1350}, color_scheme="dark", locale="en-US")
        page.on("pageerror", lambda error: print(f"Grafana page error: {error}", flush=True))
        page.on("console", lambda event: print(f"Chromium: {event.text}", flush=True)
                if event.type == "error" else None)
        page.on("requestfailed", lambda request: print(f"Asset failed: {request.url} {request.failure}", flush=True))
        for uid in DASHBOARDS:
            response = page.request.get(f"{args.grafana}/api/dashboards/uid/{uid}")
            if not response.ok:
                raise RuntimeError(f"dashboard {uid} returned HTTP {response.status}")
            payload = response.json()
            dashboard = payload["dashboard"]
            path = f"{payload['meta']['url']}?from={args.from_ms}&to={args.to_ms}&timezone=utc"
            page.goto(args.grafana + path, wait_until="domcontentloaded")
            print(f"opened {page.url}", flush=True)
            for panel in dashboard["panels"]:
                try:
                    page.get_by_text(panel["title"], exact=True).first.wait_for(state="visible", timeout=15000)
                except Exception:
                    print(page.locator("body").inner_text()[:1600], flush=True)
                    raise
            page.locator("canvas").nth(len(dashboard["panels"]) - 1).wait_for(state="visible")
            page.screenshot(path=args.output / f"{uid}.png", full_page=True, animations="disabled")
            print(f"captured {uid} with {len(dashboard['panels'])} panels", flush=True)
        browser.close()


if __name__ == "__main__":
    main()

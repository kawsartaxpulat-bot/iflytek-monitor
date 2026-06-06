# iFlytek Dynamics Monitor (科大讯飞 002230)

A lightweight polling monitor that tracks iFlytek / 科大讯飞 (Shenzhen: `002230`)
in near-real-time, deduplicates across restarts, and can push new items to a
webhook (WeCom / DingTalk / Feishu).

## Why three source types

Updates for a listed company live in different places; each needs a different
technique. The core idea is matching the technique to the source:

- cninfo (巨潮资讯网): official disclosures via a clean JSON API. Most reliable.
- iflytek_web (官网): website news. The site is a single-page app, so content
  is rendered with headless Chromium (Playwright) + a heuristic link extractor.
- third-party: pluggable `Source` interface (not bundled).

For the SPA source, the robust fix is to find the underlying JSON endpoint
(DevTools -> Network -> Fetch/XHR) and call it directly; DOM rendering with
Playwright is the fallback.

## Features

- Official announcements via the cninfo JSON API (auto-resolves orgId)
- Website news via headless Chromium, with a --debug-render inspection mode
- SQLite-backed deduplication (no repeat alerts across restarts)
- A polite HTTP client: throttling, jitter, exponential-backoff retries
- Pluggable notifiers (console + webhook)
- Watch loop with configurable interval and graceful Ctrl+C shutdown

## Install

    python3 -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    # website source only:
    playwright install --with-deps chromium

On WSL/minimal Linux, --with-deps needs sudo for Chromium's system libraries.
Without sudo, use --sources cninfo (no browser needed).

## Usage

    python iflytek_monitor.py --once
    python iflytek_monitor.py --watch --interval 300
    python iflytek_monitor.py --once --sources cninfo
    python iflytek_monitor.py --once --sources iflytek_web --debug-render
    python iflytek_monitor.py --watch --webhook "<url>"

## How it works

- NewsItem: a normalized record with a stable hash uid, so every source dedupes
  the same way.
- Source (ABC): CninfoSource and IflytekWebSource implement fetch().
- SeenStore: SQLite store of seen uids; filters out anything already alerted.
- Monitor: collects, filters new items, notifies, records.

## Disclaimer

For personal monitoring and research. Respect the terms of service and
robots.txt of any site you point this at.

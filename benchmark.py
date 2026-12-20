"""Benchmark proxies against the scraper at several concurrency levels.

Product URLs are collected once, directly (no proxy traffic), then each
configuration fetches the same URLs. A shared byte cap stops proxied runs
before a limited trial allocation is used up.

Examples:
    python benchmark.py --pages 100 --levels 5,10,25 \
        --proxy residential=http://USER:PASS@HOST:PORT \
        --proxy mobile=http://USER:PASS@HOST2:PORT --max-mb 40

    PROXY_URL=http://USER:PASS@HOST:PORT python benchmark.py --pages 50
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import os

from scraper import START_URL, ByteBudget, collect_urls, make_session, run_crawl, summarize

COLS = ["label", "concurrency", "requests", "ok", "success_pct", "retries",
        "p50_s", "p95_s", "pages_per_s", "mb", "wall_s", "top_errors"]


def parse_proxies(items, env_proxy):
    proxies = {}
    for item in items or []:
        label, _, url = item.partition("=")
        if not url:
            raise SystemExit(f"--proxy must look like label=http://host:port, got: {item!r}")
        proxies[label] = url
    if not proxies and env_proxy:
        proxies["proxy"] = env_proxy
    return proxies


def print_table(rows):
    head = f"{'config':<14}{'conc':>5}{'ok/req':>10}{'succ%':>7}{'retry':>6}{'p50 s':>8}{'p95 s':>8}{'pg/s':>7}{'MB':>8}"
    print("\n" + head + "\n" + "-" * len(head))
    for r in rows:
        print(f"{r['label']:<14}{r['concurrency']:>5}{str(r['ok']) + '/' + str(r['requests']):>10}"
              f"{r['success_pct']:>7.1f}{r['retries']:>6}{r['p50_s']:>8.2f}{r['p95_s']:>8.2f}"
              f"{r['pages_per_s']:>7.1f}{r['mb']:>8.2f}")
        if r["top_errors"]:
            print(f"{'':<14}  errors: {r['top_errors']}")


async def main(args):
    proxies = parse_proxies(args.proxy, os.environ.get("PROXY_URL"))
    levels = [int(x) for x in args.levels.split(",")]
    configs = ([] if args.no_baseline else [("direct", None)]) + list(proxies.items())
    if not configs:
        raise SystemExit("Nothing to run: give --proxy label=url (or set PROXY_URL).")

    async with make_session(1) as session:
        urls = await collect_urls(session, args.pages, args.start_url)
    print(f"Collected {len(urls)} product URLs directly. Levels: {levels}")

    budget = ByteBudget(int(args.max_mb * 1e6) if args.max_mb else None)  # proxied runs only
    rows, raw = [], []
    for label, proxy in configs:
        for level in levels:
            if proxy and budget.exhausted:
                print(f"Skipping {label} @ {level}: byte cap reached")
                continue
            results, wall = await run_crawl(
                urls, concurrency=level, proxy=proxy,
                budget=budget if proxy else ByteBudget(), jitter=args.jitter,
            )
            s = summarize(results, wall)
            rows.append({"label": label, "concurrency": level, **s})
            raw += [{"label": label, "concurrency": level, "url": r.url, "ok": r.ok,
                     "status": r.status, "latency_s": round(r.latency, 4),
                     "bytes": r.nbytes, "attempts": r.attempts, "error": r.error}
                    for r in results]
            print(f"{label} @ {level}: {s['ok']}/{s['requests']} ok, {s['mb']:.2f} MB"
                  + (f"  (proxy traffic so far {budget.used / 1e6:.2f} MB)" if proxy else ""))
            await asyncio.sleep(args.pause)

    print_table(rows)
    with open("benchmark_results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    with open("benchmark_requests.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(raw[0]) if raw else ["label"])
        w.writeheader()
        w.writerows(raw)
    print("\nWrote benchmark_results.csv (summary) and benchmark_requests.csv (per request).")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pages", type=int, default=100)
    ap.add_argument("--levels", default="5,10,25", help="comma-separated concurrency levels")
    ap.add_argument("--proxy", action="append", help="label=url, repeatable (default: $PROXY_URL)")
    ap.add_argument("--max-mb", type=float, help="total traffic cap across all proxied runs")
    ap.add_argument("--no-baseline", action="store_true", help="skip the direct (no proxy) runs")
    ap.add_argument("--jitter", type=float, default=0.0)
    ap.add_argument("--pause", type=float, default=2.0, help="seconds between runs")
    ap.add_argument("--start-url", default=START_URL)
    asyncio.run(main(ap.parse_args()))

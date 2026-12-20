"""Async e-commerce product scraper (asyncio + aiohttp + SQLite).

Crawls the books.toscrape.com catalogue, fetches every product page
concurrently, and stores the results through a producer/consumer queue.
Every request is measured (status, latency, bytes) so the same code can
be used for proxy benchmarking -- see benchmark.py.

Usage:
    python scraper.py --limit 100 --concurrency 10
    PROXY_URL=http://user:pass@host:port python scraper.py --limit 50
"""
from __future__ import annotations

import argparse
import asyncio
import os
import random
import re
import sqlite3
import time
from collections import Counter
from dataclasses import dataclass
from urllib.parse import urljoin

import aiohttp
from bs4 import BeautifulSoup

START_URL = "http://books.toscrape.com/catalogue/page-1.html"
RATINGS = {"One": 1.0, "Two": 2.0, "Three": 3.0, "Four": 4.0, "Five": 5.0}

SCHEMA = """
CREATE TABLE IF NOT EXISTS products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL,
    description TEXT,
    seller_name TEXT,
    rating REAL,
    source_url TEXT UNIQUE,
    harvested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS product_images (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id TEXT,
    image_url TEXT NOT NULL,
    FOREIGN KEY (product_id) REFERENCES products (id) ON DELETE CASCADE,
    UNIQUE (product_id, image_url)
);
"""


# --------------------------------------------------------------------------
# Data types
# --------------------------------------------------------------------------
@dataclass
class Result:
    """Outcome of one URL (all retry attempts combined)."""
    url: str
    ok: bool
    status: int | None
    latency: float      # seconds, final attempt only
    nbytes: int         # response body bytes across all attempts
    attempts: int       # 0 means skipped (byte budget exhausted)
    error: str = ""


class ByteBudget:
    """Shared traffic counter so a run can stop before the trial runs out."""

    def __init__(self, max_bytes: int | None = None):
        self.max_bytes = max_bytes
        self.used = 0

    @property
    def exhausted(self) -> bool:
        return self.max_bytes is not None and self.used >= self.max_bytes


# --------------------------------------------------------------------------
# Parsing
# --------------------------------------------------------------------------
def parse_product(body: bytes, url: str) -> dict:
    soup = BeautifulSoup(body, "html.parser")
    h1 = soup.find("h1")
    if h1 is None:  # e.g. a proxy block page that still returned 200
        raise ValueError("no <h1>: not a product page")

    price_tag = soup.find("p", class_="price_color")
    m = re.search(r"\d+(?:\.\d+)?", price_tag.get_text()) if price_tag else None
    desc_tag = soup.select_one("#product_description + p")

    rating = None
    rating_tag = soup.select_one("p.star-rating")
    if rating_tag:
        rating = next((RATINGS[c] for c in rating_tag.get("class", []) if c in RATINGS), None)

    img = soup.select_one("div.item.active img")
    return {
        "id": url.rstrip("/").split("/")[-2],
        "name": h1.get_text(strip=True),
        "price": float(m.group()) if m else None,
        "description": desc_tag.get_text(strip=True) if desc_tag else None,
        "seller_name": "books.toscrape.com",
        "rating": rating,
        "source_url": url,
        "images": [urljoin(url, img["src"])] if img is not None and img.get("src") else [],
    }


# --------------------------------------------------------------------------
# Fetching
# --------------------------------------------------------------------------
def make_session(concurrency: int, timeout: float = 20) -> aiohttp.ClientSession:
    # aiohttp's default connector limit is 100, which would silently cap
    # any concurrency level above that.
    connector = aiohttp.TCPConnector(limit=concurrency, limit_per_host=0, ttl_dns_cache=300)
    return aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=timeout))


async def collect_urls(session, limit: int, start_url: str = START_URL,
                       proxy: str | None = None, delay: float = 0.5) -> list[str]:
    """Walk the paginated listing and return up to `limit` product URLs."""
    urls: list[str] = []
    seen: set[str] = set()
    page = start_url
    while page and len(urls) < limit:
        async with session.get(page, proxy=proxy) as resp:
            resp.raise_for_status()
            soup = BeautifulSoup(await resp.read(), "html.parser")
        for item in soup.select(".product_pod"):
            link = urljoin(page, item.find("a")["href"])
            if link not in seen and len(urls) < limit:
                seen.add(link)
                urls.append(link)
        nxt = soup.select_one("li.next a")
        page = urljoin(page, nxt["href"]) if nxt else None
        await asyncio.sleep(delay)
    return urls


async def fetch_one(session, url, *, sem, proxy, budget, retries=3, jitter=0.0):
    """Fetch + parse one product page. Returns (Result, parsed_or_None)."""
    async with sem:
        if budget.exhausted:
            return Result(url, False, None, 0.0, 0, 0, "byte budget exhausted"), None
        if jitter:
            await asyncio.sleep(random.uniform(0, jitter))

        status, nbytes, latency, err = None, 0, 0.0, ""
        for attempt in range(1, retries + 1):
            t0 = time.perf_counter()
            try:
                async with session.get(url, proxy=proxy) as resp:
                    status = resp.status
                    body = await resp.read()
                    latency = time.perf_counter() - t0
                    nbytes += len(body)
                    budget.used += len(body)
                    resp.raise_for_status()
                    parsed = parse_product(body, url)
                return Result(url, True, status, latency, nbytes, attempt), parsed
            except Exception as e:  # network error, bad status, parse failure
                latency = time.perf_counter() - t0
                err = f"{type(e).__name__}: {e}"[:200]
                if attempt < retries:
                    await asyncio.sleep(0.5 * 2 ** (attempt - 1) + random.random() * 0.25)
        return Result(url, False, status, latency, nbytes, retries, err), None


async def database_writer(queue: asyncio.Queue, db_path: str):
    conn = sqlite3.connect(db_path)
    try:
        while True:
            p = await queue.get()
            try:
                conn.execute(
                    "INSERT OR IGNORE INTO products "
                    "(id, name, price, description, seller_name, rating, source_url) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (p["id"], p["name"], p["price"], p["description"],
                     p["seller_name"], p["rating"], p["source_url"]),
                )
                for img in p["images"]:
                    conn.execute(
                        "INSERT OR IGNORE INTO product_images (product_id, image_url) VALUES (?,?)",
                        (p["id"], img),
                    )
                conn.commit()
            finally:
                queue.task_done()
    finally:
        conn.close()


async def run_crawl(urls, *, concurrency=10, proxy=None, db_path=None,
                    budget=None, jitter=0.0, retries=3, timeout=20):
    """Fetch every URL with bounded concurrency. Returns (results, wall_seconds).

    db_path=None skips storage (pure benchmark mode).
    """
    budget = budget or ByteBudget()
    sem = asyncio.Semaphore(concurrency)
    queue: asyncio.Queue = asyncio.Queue()
    writer = None
    if db_path:
        conn = sqlite3.connect(db_path)
        conn.executescript(SCHEMA)
        conn.commit()
        conn.close()
        writer = asyncio.create_task(database_writer(queue, db_path))

    t0 = time.perf_counter()
    async with make_session(concurrency, timeout) as session:
        pairs = await asyncio.gather(*(
            fetch_one(session, u, sem=sem, proxy=proxy, budget=budget,
                      retries=retries, jitter=jitter)
            for u in urls
        ))
    wall = time.perf_counter() - t0

    results = []
    for result, parsed in pairs:
        results.append(result)
        if parsed is not None and writer is not None:
            queue.put_nowait(parsed)

    if writer is not None:
        await queue.join()   # make sure every row is written before exiting
        writer.cancel()
        await asyncio.gather(writer, return_exceptions=True)
    return results, wall


# --------------------------------------------------------------------------
# Stats
# --------------------------------------------------------------------------
def percentile(sorted_vals: list[float], p: float) -> float:
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def summarize(results: list[Result], wall: float) -> dict:
    tried = [r for r in results if r.attempts > 0]
    ok = [r for r in tried if r.ok]
    lat = sorted(r.latency for r in ok)
    mb = sum(r.nbytes for r in tried) / 1e6
    errors = Counter((r.error.split(":")[0] or f"HTTP {r.status}") for r in tried if not r.ok)
    return {
        "requests": len(tried),
        "skipped": len(results) - len(tried),
        "ok": len(ok),
        "success_pct": 100 * len(ok) / len(tried) if tried else 0.0,
        "retries": sum(r.attempts - 1 for r in tried),
        "p50_s": percentile(lat, 0.50),
        "p95_s": percentile(lat, 0.95),
        "mean_s": sum(lat) / len(lat) if lat else float("nan"),
        "wall_s": wall,
        "pages_per_s": len(ok) / wall if wall else 0.0,
        "mb": mb,
        "top_errors": dict(errors.most_common(3)),
    }


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
async def amain(args):
    proxy = args.proxy or os.environ.get("PROXY_URL") or None
    t0 = time.time()
    async with make_session(args.concurrency) as session:
        urls = await collect_urls(session, args.limit, args.start_url, proxy=proxy)
    print(f"Collected {len(urls)} product URLs "
          f"({'via proxy' if proxy else 'direct'}); fetching with concurrency={args.concurrency}...")

    budget = ByteBudget(int(args.max_mb * 1e6) if args.max_mb else None)
    results, wall = await run_crawl(
        urls, concurrency=args.concurrency, proxy=proxy, db_path=args.db,
        budget=budget, jitter=args.jitter,
    )
    s = summarize(results, wall)
    total = time.time() - t0

    with open("Execution_Log.txt", "w") as f:
        f.write("--- EXECUTION LOG ---\n")
        f.write(f"Search Query Used: {args.query}\n")
        f.write(f"Total Runtime: {total:.2f} seconds\n")
        f.write(f"Concurrency: {args.concurrency} | Proxy: {'yes' if proxy else 'no'}\n")
        f.write(f"Target Threshold: {args.limit}\n")
        f.write(f"Requests: {s['requests']} | OK: {s['ok']} | Skipped: {s['skipped']}\n")
        f.write(f"Success rate: {s['success_pct']:.1f}% | Retries: {s['retries']}\n")
        f.write(f"Latency p50/p95: {s['p50_s']:.2f}s / {s['p95_s']:.2f}s\n")
        f.write(f"Traffic (response bodies): {s['mb']:.2f} MB\n")
        f.write(f"Status: {'SUCCESS' if s['ok'] == len(urls) else 'PARTIAL - see counts above'}\n")

    print(f"Done: {s['ok']}/{len(urls)} ok, {s['mb']:.2f} MB, "
          f"p50 {s['p50_s']:.2f}s, p95 {s['p95_s']:.2f}s. Log: Execution_Log.txt")


def parse_args():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--limit", type=int, default=1000, help="max products to fetch")
    ap.add_argument("--concurrency", type=int, default=10)
    ap.add_argument("--proxy", help="HTTP proxy URL (default: $PROXY_URL)")
    ap.add_argument("--db", default="ecommerce_harvest.db")
    ap.add_argument("--query", default="books", help="label recorded in the log")
    ap.add_argument("--start-url", default=START_URL)
    ap.add_argument("--max-mb", type=float, help="stop fetching after this much traffic")
    ap.add_argument("--jitter", type=float, default=0.5, help="max random delay before each request (s)")
    return ap.parse_args()


if __name__ == "__main__":
    asyncio.run(amain(parse_args()))

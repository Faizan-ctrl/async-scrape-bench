# Async E-Commerce Product Scraper

A concurrent web scraper built with `asyncio` and `aiohttp` that crawls a
product catalogue, extracts structured product data, and stores it in
SQLite — with a producer/consumer pipeline to keep scraping and writing
decoupled.

## What it does

- Crawls paginated catalogue listing pages, following "next page" links
  until a target product count is reached
- For each product, concurrently fetches the detail page and parses out
  name, price, description, and image URL using BeautifulSoup
- Uses an `asyncio.Queue` with a dedicated **database writer task** so
  scraping (I/O-bound network work) and writing (disk I/O) don't block
  each other — a simple producer/consumer pattern
- Includes basic resilience: retry logic (3 attempts per page) and random
  jitter delays between requests to avoid hammering the target server
- Normalizes data into two related SQLite tables (`products` and
  `product_images`, linked by foreign key)
- Writes a run summary (`Execution_Log.txt`) after each run: query used,
  runtime, tasks spawned, products harvested

Demo target: [books.toscrape.com](http://books.toscrape.com), a public
sandbox site built specifically for scraping practice.

## Schema

```sql
CREATE TABLE products (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    price REAL,
    description TEXT,
    seller_name TEXT,
    rating REAL,
    source_url TEXT UNIQUE,
    harvested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE product_images (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id TEXT,
    image_url TEXT NOT NULL,
    FOREIGN KEY (product_id) REFERENCES products (id) ON DELETE CASCADE,
    UNIQUE (product_id, image_url)
);
```

## Setup

```bash
pip install -r requirements.txt
python scraper.py --limit 100 --concurrency 10
```

Options: `--limit`, `--concurrency`, `--proxy` (or `$PROXY_URL`), `--max-mb`,
`--jitter`, `--db`, `--query`. Every request is measured (status, latency,
bytes) and summarised in `Execution_Log.txt`.

Output (generated locally, not committed):
- `ecommerce_harvest.db` - SQLite database with products and images
- `Execution_Log.txt` - run summary: success rate, retries, latency, traffic

## Proxy benchmarking

`benchmark.py` fetches the same product URLs through each proxy at several
concurrency levels and compares them with a direct baseline.

```bash
python benchmark.py --pages 100 --levels 5,10,25 \
    --proxy residential=http://USER:PASS@HOST:PORT \
    --proxy mobile=http://USER:PASS@HOST2:PORT \
    --max-mb 40
```

- Product URLs are collected once, directly, so listing pages don't use proxy traffic
- `--max-mb` caps total proxied traffic across all runs (checked per request,
  so it can overshoot by roughly `concurrency` pages)
- Traffic is counted from decompressed response bodies, excluding headers, so
  treat it as an estimate and compare with the provider's dashboard
- Outputs `benchmark_results.csv` (summary per config/level) and
  `benchmark_requests.csv` (one row per URL)
- Keep credentials in environment variables or shell history, not in the repo

## Notes / possible next steps

- Batch inserts would scale the single writer task further
- Add a `robots.txt` check before pointing this at any non-sandbox site
- Latency is for the final attempt of each URL; retries are counted separately

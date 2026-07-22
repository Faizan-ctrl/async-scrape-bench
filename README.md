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
python scraper.py
```

You'll be prompted for a search keyword (currently used for logging
purposes — the crawl target itself is `books.toscrape.com`'s catalogue).
The scraper stops once it hits 1000 products or runs out of pages.

Output:
- `ecommerce_harvest.db` — SQLite database with all scraped products and
  images (not included in this repo — generated on your own run)
- `Execution_Log.txt` — summary of the run (also generated locally, not
  committed)

## Notes / possible next steps

- Currently single-threaded database writes via one writer task — fine
  at this scale, but a batch-insert approach would scale further
- Retry logic is basic (fixed 3 attempts); could add exponential backoff
- No `robots.txt` checking yet — worth adding before pointing this at any
  real, non-sandbox site

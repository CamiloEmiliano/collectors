# Public Data Source, Fair-Access & Ingress Boundary Rules

## 1. Public-Ingress Scope Invariant
- `collectors` is a standalone, brand-neutral public data collection library and CLI toolkit.
- It fetches, parses, and normalizes **public** regulatory, news, and market microstructure feeds into versioned, SHA-256-manifested staging envelopes and Kafka ingress topics.
- It MUST NOT contain downstream analytics, LLM prompts or model weights, ontology guardrails, relational/graph database drivers, or private client/tenant state.

## 2. Regulatory Disclosures (SEC EDGAR)
- Retrieve public filings (10-K, 10-Q, 8-K, 20-F, 40-F, 6-K, DEF 14A, SD, Form 4, and exhibits) via `edgartools` / SEC EDGAR public endpoints.
- Comply strictly with SEC EDGAR Fair Access policy: throttle requests ($\le 10$ req/s) and supply a descriptive `User-Agent` header configured exclusively via `SEC_EDGAR_USER_AGENT` (never hardcoded).

## 3. Financial News & Historical Archives
- **Finnhub Role**: Strictly reserved for **live, real-time forward streaming** in production runs publishing to Kafka ingress. Do NOT query or assume Finnhub for multi-year historical backfills (free-tier history is limited to ~1 year).
- **Historical Corporate News & Events**: Sourced from SEC Form 8-K/6-K disclosures and open/local historical archives (e.g., FNSPID parquet archives).
- **Excluded Sources**: Do NOT use ephemeral web scrapers or `yfinance.Ticker.news` for reproducible historical collection or dry runs.

## 4. Market Microstructure & Historical Pricing
- **IEX TOPS 1.6 HIST PCAP**: Process via a compiled native streaming parser with **zero raw PCAP retention** (download -> stream-decompress -> emit Zstd Parquet lake + compact bars -> verify row counts & SHA-256 checksums -> delete raw `.pcap.gz`). Never commit raw PCAPs or bulk Parquet files to git.
- **Provenance & Unadjusted Basis**: Tag emitted market bars with explicit `feed_venue` provenance and store bars on an `unadjusted` basis so downstream consumers apply point-in-time corporate action adjustments without look-ahead bias.
- **Reference Pricing**: Historical daily OHLCV reference feeds (e.g., `yfinance` or consolidated SIP adapters) remain drop-in compatible through provider-agnostic envelope schemas.

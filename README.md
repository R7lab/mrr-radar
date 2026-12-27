# MRR-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live MRR Terminal](https://img.shields.io/badge/live-r7ai.xyz%2Fmrr-f59e0b)](https://r7ai.xyz/mrr)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/mrr/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/mrr-radar/pkgs/container/mrr-radar)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/mrr-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/mrr-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-mrr-radar-23008911/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-mrr-radar-23008911)


**Stripe-Verified SaaS MRR Leaderboard, `/acquire` M&A Asking Multiples, Profit Margins & Founder X Leads — pure Python (`httpx` + `beautifulsoup4`), zero API keys, CLI & MCP 2025-03-26 Server.**

- **Live MRR Financial Terminal**: [https://r7ai.xyz/mrr](https://r7ai.xyz/mrr) *(real-time verified SaaS MRR leaderboard, `/acquire` valuation multiple screener & SSR startup valuation reports)*
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/mrr/api/mcp` *(Official MCP Registry: `io.github.R7lab/mrr-radar`)*
- **Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/mrr-radar:latest`
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/trustmrr` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, `$0.40/1K` items)**: [apify.com/r7lab/trustmrr-revenue-scraper](https://apify.com/r7lab/trustmrr-revenue-scraper)

---

## Pure-HTTP Architecture & Data Sources

MRR-Radar runs with **zero external API keys**, `<128 MB` RAM footprint, and pure HTTP Next.js RSC parsing (`trustmrr_scraper.py`):

| Capability | Upstream Source | Highlights |
|---|---|---|
| **Verified SaaS MRR Leaderboard** | `trustmrr.com/` RSC payload & `/startup/<slug>` enrichment | Verified MRR, 30-day & all-time revenue, 30d growth %, active subscriptions, payment provider (`Stripe`, `RevenueCat`, `Paddle`, `Whop`, `Polar`, `Lemon Squeezy`, ...) |
| **Micro-PE `/acquire` M&A Screener** | `trustmrr.com/acquire` & category/price-bracket RSC pages | Live asking price, computed annualized revenue multiple (`asking_price_usd / annualized_revenue_usd`), 30-day profit margin %, offer count & listing tier |
| **Startup Valuation Profile & Founder Leads** | Live `trustmrr.com/startup/<slug>` RSC & JSON-LD fallback | Full revenue history, M&A deal terms, tech stack, domain rating, website, comparable peers & founder X/Twitter handle + follower count |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

MRR-Radar implements **MCP `2025-03-26`** with full `annotations`, `inputSchema`, `outputSchema`, and `structuredContent` across both **Remote Streamable-HTTP** and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key MCP (`https://r7ai.xyz/mrr/api/mcp`)

```bash
claude mcp add --transport http mrr-radar https://r7ai.xyz/mrr/api/mcp
```

Or add to Claude Desktop / Cursor config:

```json
{
  "mcpServers": {
    "mrr-radar": {
      "url": "https://r7ai.xyz/mrr/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/mrr-radar:latest`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys:

```bash
docker run -i --rm ghcr.io/r7lab/mrr-radar:latest
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "mrr-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/mrr-radar:latest"]
    }
  }
}
```

### Try Online on Glama

View the MRR-Radar MCP server listing on [Glama (`R7lab/mrr-radar`)](https://glama.ai/mcp/servers/R7lab/mrr-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`get_verified_mrr_leaderboard`** — Query and rank verified SaaS revenue leaderboards by `query` (keyword across name, category, description, tech stack, payment provider, founder), `min_mrr_usd`, `sort_by` (`mrr_desc`, `revenue_30d_desc`, `revenue_total_desc`, `growth_desc`), and `max_items` (`1..30`).
2. **`screen_saas_ma_deals`** — Screen active TrustMRR `/acquire` SaaS businesses for sale by `query`, `min_mrr_usd`, `max_asking_usd`, `max_multiple`, `sort_by` (`multiple_asc`, `asking_asc`, `mrr_desc`, `margin_desc`), and `max_items` (`1..30`), returning live computed revenue multiples, 30-day profit margins, offer counts, and market multiple benchmarks.
3. **`get_startup_mrr_profile`** — Retrieve a full verified SaaS revenue & M&A valuation dossier by `slug` (exact slug, case-insensitive name, or founder handle), including verified MRR, 30d/all-time revenue, growth %, M&A asking price & revenue multiple, 30-day profit margin, active subscriptions, tech stack, founder X handle/followers, canonical `report_url`, and `comparable_startups`.

---

## CLI Usage

```bash
pip install -r requirements.txt
# Or install console entrypoints (`mrr-radar` and `mrr-radar-mcp`):
pip install .

# 1. Verified SaaS MRR Leaderboard (Markdown table or structured JSON)
python3 mrr_radar.py --mode leaderboard --query ai --min-mrr 1000 --max-items 10 --json
python3 mrr_radar.py --mode leaderboard --min-mrr 5000 --sort-by growth_desc --max-items 15

# 2. Screen /acquire SaaS M&A deals by multiple, asking cap, MRR & keyword
python3 mrr_radar.py --mode for_sale --max-multiple 4 --min-mrr 1000 --max-items 10
python3 mrr_radar.py --mode for_sale --query ai --max-asking 250000 --max-multiple 3.5 --max-items 10 --json

# 3. Fetch full verified startup MRR & M&A valuation profile by slug
python3 mrr_radar.py --mode profile --slug stan
python3 mrr_radar.py --mode profile --slug stan --json

# 4. Run local MCP 2025-03-26 NDJSON stdio server
python3 mrr_radar.py --stdio
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (Pay-Per-Event, `$0.40/1K` items)**: [https://apify.com/r7lab/trustmrr-revenue-scraper](https://apify.com/r7lab/trustmrr-revenue-scraper)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup)**: `POST https://r7ai.xyz/mcp/v1/trustmrr` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Live Web Terminal & SSR Startup Valuation Reports**: [https://r7ai.xyz/mrr](https://r7ai.xyz/mrr)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab

## Standalone Lead & Market Intel Pro Suite ($9 · Zero API Keys)

Need CRM-ready CSV exports combining **YC startups + HN hiring + Podcast owner emails + Korea Crypto + Prediction Market scanners** with zero API keys?

- **[B2B Lead Export, Outreach and Market Intel Pro ($9 one-time)](https://agensi.io/skills/b2b-lead-export-outreach-and-market-intel-pro)** — standalone pure Python 3 CLI bundle on Agensi
- [Browse all 8 R7Lab Agent Skills (6 free + 2 Pro)](https://agensi.io/creators/r7lab)

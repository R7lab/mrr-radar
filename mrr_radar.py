#!/usr/bin/env python3
"""MRR-Radar — Stripe-Verified SaaS Revenue, MRR Leaderboard & /acquire M&A Multiples.

Provides:
  1. Pure-HTTP CLI across 3 modes (`leaderboard`, `for_sale`, `profile`):
       mrr-radar --mode leaderboard --query ai --min-mrr 1000 --max-items 10 --json
       mrr-radar --mode for_sale --max-multiple 4 --min-mrr 1000 --max-items 10
       mrr-radar --mode profile --slug stan --json
  2. Local MCP 2025-03-26 NDJSON stdio server (`mrr-radar --stdio` / `mrr-radar-mcp`)
     exposing the exact same 3 TDQS 4.5+ tools as `https://r7ai.xyz/mrr/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `get_verified_mrr_leaderboard`
       - `screen_saas_ma_deals`
       - `get_startup_mrr_profile`
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
import difflib
import json
import math
import re
import statistics
import sys
import threading
import time
from typing import Any, Callable
from urllib.parse import unquote

import httpx

import trustmrr_scraper

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "mrr-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20

PUBLIC_BASE_URL = "https://r7ai.xyz/mrr"
GITHUB_REPO_URL = "https://github.com/R7lab/mrr-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/mrr/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/trustmrr"
APIFY_ACTOR_URL = "https://apify.com/r7lab/trustmrr-revenue-scraper"

STARTUP_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,80}$")
DEFAULT_SNAPSHOT_TTL_S = 900.0
DEFAULT_LEADERBOARD_MAX_ITEMS = 60
DEFAULT_FOR_SALE_MAX_ITEMS = 60
DEFAULT_SCRAPE_CONCURRENCY = 6

MCP_LEADERBOARD_SORT_OPTIONS = frozenset(
    {"mrr_desc", "revenue_30d_desc", "revenue_total_desc", "growth_desc"}
)
MCP_MA_SORT_OPTIONS = frozenset({"multiple_asc", "asking_asc", "mrr_desc", "margin_desc"})

PROVIDER_LABELS: dict[str, str] = {
    "stripe": "Stripe",
    "revenuecat": "RevenueCat",
    "paddle": "Paddle",
    "lemonsqueezy": "Lemon Squeezy",
    "whop": "Whop",
    "polar": "Polar",
    "dodopayment": "Dodo Payments",
    "shopify": "Shopify",
    "shopify_app": "Shopify App",
    "appstore": "App Store",
    "superwall": "Superwall",
    "razorpay": "Razorpay",
    "chargebee": "Chargebee",
    "gumroad": "Gumroad",
}

_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_calls_this_hour": {"type": "integer"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}

MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "get_verified_mrr_leaderboard",
        "description": (
            "Query and rank the live cached TrustMRR verified SaaS revenue leaderboard (auto-refreshed every "
            "15 minutes across Stripe, RevenueCat, Paddle, Whop, Polar, Lemon Squeezy, and Shopify-verified "
            "startups) in under 2ms with zero outbound network latency. Use this tool to benchmark top "
            "verified MRR SaaS businesses, compare 30-day revenue, all-time revenue, or 30-day growth rates, "
            "or discover verified startups by keyword/category/tech stack/founder (use screen_saas_ma_deals "
            "to screen active TrustMRR /acquire for-sale listings by asking price, valuation multiple, and "
            "profit margin, or get_startup_mrr_profile to fetch the complete verified financial, M&A, tech "
            "stack, and founder profile for one specific startup slug or name). All parameters are optional "
            "and combine with logical AND: `query` (max 120 chars; multi-word case-insensitive match across "
            "name, slug, category, description, tech_stack, payment provider, and founder name/handle), "
            "`min_mrr_usd` (number >= 0, default 0 for no floor), `sort_by` ('mrr_desc' default, "
            "'revenue_30d_desc', 'revenue_total_desc', or 'growth_desc'), and `max_items` (integer 1-30, "
            "default 10). Returns JSON `{tool, data: {updated_at, total_matched, returned_count, "
            "leaderboard_total, filters, summary: {matched_combined_mrr_usd, matched_avg_mrr_usd, "
            "matched_for_sale_count, snapshot_tracked_startups, snapshot_combined_mrr_usd, "
            "snapshot_median_multiple, payment_providers[]}, startups[{slug, name, mrr_usd, "
            "last_30d_revenue_usd, total_revenue_usd, annualized_revenue_usd, growth_30d_pct, "
            "growth_mrr_30d_pct, for_sale, asking_price_usd, revenue_multiple, profit_margin_30d_pct, "
            "active_subscriptions, payment_provider, payment_provider_label, category, description, country, "
            "founder_handle, founder_name, founder_followers, founder_x_url, website_url, trustmrr_url, "
            "rank, tech_stack[], leaderboard_lists[], report_url}]}, _meta}`; zero-match queries return "
            "`total_matched: 0` and `startups: []`, while unknown keys, negative numbers, or invalid enums "
            "return `isError: true` (`invalid_arguments`) and cold-boot warming returns `isError: true` "
            "(`warming_up`). Local read-only memory query with zero state mutation, no API key required, "
            "30 tool calls/hour per IP, <2ms typical latency."
        ),
        "annotations": {
            "title": "Get Verified SaaS MRR Leaderboard",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Optional multi-word case-insensitive keyword filter across startup name, slug, "
                        "category, description, tech_stack, payment provider, and founder name/handle "
                        "(max 120 chars, e.g. 'stripe', 'ai', 'crm', 'social media')."
                    ),
                    "maxLength": 120,
                },
                "min_mrr_usd": {
                    "type": "number",
                    "minimum": 0,
                    "description": (
                        "Minimum verified monthly recurring revenue (MRR) in USD (number >= 0, default 0 "
                        "for no floor; e.g. 10000 for $10K+ MRR startups)."
                    ),
                    "default": 0,
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["mrr_desc", "revenue_30d_desc", "revenue_total_desc", "growth_desc"],
                    "description": (
                        "Sort order: 'mrr_desc' (highest verified MRR first, default), 'revenue_30d_desc' "
                        "(highest last-30d revenue first), 'revenue_total_desc' (highest all-time revenue "
                        "first), or 'growth_desc' (highest 30-day revenue growth % first)."
                    ),
                    "default": "mrr_desc",
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": "Maximum number of startup records to return (integer 1..30, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "updated_at": {"type": ["string", "null"]},
                        "total_matched": {"type": "integer"},
                        "returned_count": {"type": "integer"},
                        "leaderboard_total": {"type": "integer"},
                        "filters": {"type": "object"},
                        "summary": {"type": "object"},
                        "startups": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "updated_at",
                        "total_matched",
                        "returned_count",
                        "summary",
                        "startups",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "screen_saas_ma_deals",
        "description": (
            "Screen active TrustMRR /acquire SaaS M&A listings for sale in R7Lab's warm in-memory snapshot "
            "(auto-refreshed every 15 minutes) with live computed annualized revenue multiples "
            "(`asking_price_usd / annualized_revenue_usd`), 30-day profit margins, buyer offer counts, and "
            "founder X outreach handles in under 2ms with zero outbound network latency. Use this tool for "
            "micro-PE deal sourcing, bargain multiple screening (e.g. <=3x annualized revenue), budget-capped "
            "acquisition filters, and high-margin SaaS deal comparisons (use get_verified_mrr_leaderboard to "
            "rank non-for-sale and overall top verified-MRR startups, or get_startup_mrr_profile to inspect "
            "the full financial, M&A, tech stack, and comparable-peer dossier of a single startup). All "
            "parameters are optional and combine with logical AND: `query` (max 120 chars; multi-word match "
            "across name, slug, category, description, tech_stack, payment provider, and founder), "
            "`min_mrr_usd` (number >= 0, default 0), `max_asking_usd` (number >= 0, default 0 meaning no "
            "price cap; when > 0 excludes deals without disclosed asking prices), `max_multiple` (number >= 0, "
            "default 0 meaning no cap; when > 0 filters `asking_price_usd / annualized_revenue_usd <= "
            "max_multiple` and excludes deals without a positive multiple), `sort_by` ('multiple_asc' default, "
            "'asking_asc', 'mrr_desc', or 'margin_desc'), and `max_items` (integer 1-30, default 10). "
            "Returns JSON `{tool, data: {updated_at, total_matched, returned_count, for_sale_total, filters, "
            "summary: {matched_median_multiple, matched_avg_multiple, matched_min_multiple, "
            "matched_max_multiple, matched_under_3x_count, matched_total_asking_usd, "
            "matched_combined_mrr_usd, market_median_multiple, market_for_sale_count, "
            "market_under_3x_count}, deals[{slug, name, mrr_usd, last_30d_revenue_usd, "
            "annualized_revenue_usd, growth_30d_pct, for_sale, asking_price_usd, revenue_multiple, "
            "profit_margin_30d_pct, offer_count, listing_tier, payment_provider, payment_provider_label, "
            "category, description, founder_handle, founder_name, founder_x_url, website_url, trustmrr_url, "
            "tech_stack[], report_url}]}, _meta}`; zero-match screens return `total_matched: 0` and "
            "`deals: []`, while unknown keys, negative caps, or invalid enums return `isError: true` "
            "(`invalid_arguments`) and cold-boot warming returns `isError: true` (`warming_up`). Local "
            "read-only memory query with zero state mutation, no API key required, 30 tool calls/hour per IP, "
            "<2ms typical latency."
        ),
        "annotations": {
            "title": "Screen Active SaaS M&A Deals & Valuation Multiples",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Optional multi-word case-insensitive keyword filter across startup name, slug, "
                        "category, description, tech_stack, payment provider, and founder name/handle "
                        "(max 120 chars, e.g. 'ai', 'stripe', 'crm', 'developer tools')."
                    ),
                    "maxLength": 120,
                },
                "min_mrr_usd": {
                    "type": "number",
                    "minimum": 0,
                    "description": (
                        "Minimum verified monthly recurring revenue (MRR) in USD (number >= 0, default 0)."
                    ),
                    "default": 0,
                },
                "max_asking_usd": {
                    "type": "number",
                    "minimum": 0,
                    "description": (
                        "Maximum M&A asking price in USD (number >= 0; 0 means no cap, default 0). "
                        "Listings without a disclosed asking price are excluded when > 0."
                    ),
                    "default": 0,
                },
                "max_multiple": {
                    "type": "number",
                    "minimum": 0,
                    "description": (
                        "Maximum annualized revenue multiple (`asking_price_usd / annualized_revenue_usd`, "
                        "number >= 0; 0 means no cap, default 0; e.g. 3.0 for <=3x bargains)."
                    ),
                    "default": 0,
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["multiple_asc", "asking_asc", "mrr_desc", "margin_desc"],
                    "description": (
                        "Sort order: 'multiple_asc' (lowest valuation multiple first, default), "
                        "'asking_asc' (lowest asking price USD first), 'mrr_desc' (highest verified MRR "
                        "first), or 'margin_desc' (highest 30-day profit margin % first)."
                    ),
                    "default": "multiple_asc",
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": "Maximum number of M&A listings to return (integer 1..30, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "updated_at": {"type": ["string", "null"]},
                        "total_matched": {"type": "integer"},
                        "returned_count": {"type": "integer"},
                        "for_sale_total": {"type": "integer"},
                        "filters": {"type": "object"},
                        "summary": {"type": "object"},
                        "deals": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "updated_at",
                        "total_matched",
                        "returned_count",
                        "summary",
                        "deals",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_startup_mrr_profile",
        "description": (
            "Retrieve the complete verified SaaS revenue and M&A valuation dossier for a single startup "
            "across R7Lab's unified indexed TrustMRR leaderboard + for_sale dataset in under 2ms with zero "
            "outbound network latency. Use this tool when you have a startup slug, name, or founder handle "
            "and need its full payment-verified MRR, 30-day and all-time revenue, annualized run-rate, "
            "30-day growth, active subscriptions, M&A asking price & revenue multiple (if for sale), "
            "30-day profit margin, tech stack, founder X social handle/followers, canonical `report_url` "
            "(`https://r7ai.xyz/mrr/startup/<slug>`), and comparable startups (use "
            "get_verified_mrr_leaderboard to browse or rank top verified-MRR startups by keyword/min MRR, "
            "or screen_saas_ma_deals to filter active for-sale SaaS acquisitions by asking price or "
            "valuation multiple). Pass required `slug` (non-empty string, max 120 chars, e.g. 'stan', "
            "'postiz', 'shipfast', 'marc-lou'); performs exact lowercase slug lookup first, then exact "
            "case-insensitive startup name or founder handle match, then best substring/multi-token match "
            "across the indexed dataset. Returns JSON `{tool, data: {match_type, updated_at, "
            "market_median_multiple, startup{slug, name, mrr_usd, last_30d_revenue_usd, total_revenue_usd, "
            "annualized_revenue_usd, growth_30d_pct, growth_mrr_30d_pct, for_sale, asking_price_usd, "
            "revenue_multiple, profit_margin_30d_pct, active_subscriptions, payment_provider, "
            "payment_provider_label, category, description, country, founder_handle, founder_name, "
            "founder_followers, founder_x_url, website_url, trustmrr_url, rank, offer_count, listing_tier, "
            "tech_stack[], leaderboard_lists[], in_leaderboard, in_for_sale, report_url}, "
            "comparable_startups[]}, _meta}`; if no startup matches, returns `isError: true` with "
            "`error: 'not_found'` and up to 5 closest `suggestions[]` (each with `slug`, `name`, "
            "`mrr_usd`, `for_sale`, `revenue_multiple`, and `report_url`); malformed/empty `slug` or "
            "unknown keys return `isError: true` (`invalid_arguments`) and cold-boot warming returns "
            "`isError: true` (`warming_up`). Local read-only memory query with zero state mutation, no "
            "API key required, 30 tool calls/hour per IP, <2ms typical latency."
        ),
        "annotations": {
            "title": "Get Startup Verified MRR & M&A Profile",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "slug": {
                    "type": "string",
                    "description": (
                        "Required startup slug or name query (max 120 chars, e.g. 'stan', 'postiz', "
                        "'shipfast', 'marc-lou'). Matches exact slug first, then case-insensitive name "
                        "or founder handle across the unified leaderboard + for_sale dataset."
                    ),
                    "minLength": 1,
                    "maxLength": 120,
                },
            },
            "required": ["slug"],
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "match_type": {"type": "string"},
                        "updated_at": {"type": ["string", "null"]},
                        "market_median_multiple": {"type": ["number", "null"]},
                        "startup": {"type": "object"},
                        "comparable_startups": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": ["match_type", "updated_at", "startup"],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
]
MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


class SnapshotWarmingError(RuntimeError):
    """Raised when the MRR snapshot has not finished warming up yet."""


class StartupNotFoundError(LookupError):
    """Raised when a startup lookup finds no match, carrying closest suggestions."""

    def __init__(
        self,
        message: str,
        *,
        query: str,
        suggestions: list[dict[str, Any]] | None = None,
    ) -> None:
        super().__init__(message)
        self.query = query
        self.suggestions = list(suggestions or [])


# ---------------------------------------------------------------------------
# Normalization, snapshot assembly & indexing (exact parity with mrr_server)
# ---------------------------------------------------------------------------


def utc_iso(dt: datetime | None = None) -> str:
    cur = dt or datetime.now(timezone.utc)
    return cur.strftime("%Y-%m-%dT%H:%M:%SZ")


def _clean_float(val: Any, decimals: int = 2) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, decimals)


def _clean_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return int(round(num))


def _clean_str(val: Any, max_len: int | None = None) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    if not text:
        return None
    if max_len is not None and len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text


def _normalize_provider(raw: Any) -> str | None:
    text = _clean_str(raw)
    if not text:
        return None
    return text.lower().replace(" ", "_")


def normalize_startup_slug(raw: str) -> str | None:
    if not raw:
        return None
    decoded = unquote(raw)
    if decoded.endswith("/") and "/" not in decoded[:-1]:
        decoded = decoded[:-1]
    if not decoded or not decoded.isascii() or ".." in decoded:
        return None
    slug = decoded.lower()
    if not STARTUP_SLUG_RE.fullmatch(slug):
        return None
    return slug


def normalize_radar_record(
    raw: dict[str, Any],
    *,
    default_for_sale: bool = False,
) -> dict[str, Any]:
    """Normalize a TrustMRR startup dict and guarantee consistent valuation multiples."""
    slug = _clean_str(raw.get("slug")) or ""
    name = _clean_str(raw.get("name")) or slug or "Unnamed Startup"

    mrr_usd = _clean_float(raw.get("mrr_usd"), 2)
    last_30d_revenue_usd = _clean_float(raw.get("last_30d_revenue_usd"), 2)
    total_revenue_usd = _clean_float(raw.get("total_revenue_usd"), 2)

    annualized_revenue_usd = _clean_float(raw.get("annualized_revenue_usd"), 2)
    if annualized_revenue_usd is None or annualized_revenue_usd <= 0:
        if last_30d_revenue_usd is not None and last_30d_revenue_usd > 0:
            annualized_revenue_usd = round(last_30d_revenue_usd * 12.0, 2)
        elif mrr_usd is not None and mrr_usd > 0:
            annualized_revenue_usd = round(mrr_usd * 12.0, 2)
        else:
            annualized_revenue_usd = None

    growth_30d_pct = _clean_float(raw.get("growth_30d_pct"), 2)
    growth_mrr_30d_pct = _clean_float(raw.get("growth_mrr_30d_pct"), 2)

    raw_asking = _clean_float(raw.get("asking_price_usd"), 2)
    if isinstance(raw.get("for_sale"), bool):
        for_sale = raw["for_sale"]
    else:
        for_sale = bool(default_for_sale or (raw_asking is not None and raw_asking > 0))

    asking_price_usd = raw_asking if (for_sale and raw_asking is not None and raw_asking > 0) else None

    revenue_multiple: float | None = None
    if for_sale and asking_price_usd is not None and asking_price_usd > 0:
        if annualized_revenue_usd is not None and annualized_revenue_usd > 0:
            revenue_multiple = round(asking_price_usd / annualized_revenue_usd, 2)
        else:
            reported_mult = _clean_float(raw.get("revenue_multiple"), 2)
            if reported_mult is not None and reported_mult > 0:
                revenue_multiple = reported_mult

    founder_handle = _clean_str(raw.get("founder_handle"))
    if founder_handle:
        founder_handle = founder_handle.lstrip("@").strip() or None
    founder_x_url = _clean_str(raw.get("founder_x_url"))
    if not founder_x_url and founder_handle:
        founder_x_url = f"https://x.com/{founder_handle}"

    trustmrr_url = _clean_str(raw.get("trustmrr_url"))
    if not trustmrr_url:
        trustmrr_url = f"https://trustmrr.com/startup/{slug}" if slug else "https://trustmrr.com"

    provider = _normalize_provider(raw.get("payment_provider"))
    tech_raw = raw.get("tech_stack")
    tech_stack = (
        [str(t).strip() for t in tech_raw if str(t).strip()][:8]
        if isinstance(tech_raw, list)
        else []
    )
    lb_raw = raw.get("leaderboard_lists")
    lb_lists = (
        [str(x).strip() for x in lb_raw if str(x).strip()]
        if isinstance(lb_raw, list)
        else []
    )

    return {
        "name": name,
        "slug": slug,
        "mrr_usd": mrr_usd,
        "last_30d_revenue_usd": last_30d_revenue_usd,
        "total_revenue_usd": total_revenue_usd,
        "annualized_revenue_usd": annualized_revenue_usd,
        "growth_30d_pct": growth_30d_pct,
        "growth_mrr_30d_pct": growth_mrr_30d_pct,
        "for_sale": for_sale,
        "asking_price_usd": asking_price_usd,
        "revenue_multiple": revenue_multiple,
        "profit_margin_30d_pct": _clean_float(raw.get("profit_margin_30d_pct"), 2),
        "active_subscriptions": _clean_int(raw.get("active_subscriptions")),
        "payment_provider": provider,
        "payment_provider_label": PROVIDER_LABELS.get(
            provider or "", (provider or "Unknown").replace("_", " ").title()
        )
        if provider
        else "Unknown",
        "category": _clean_str(raw.get("category"), 60),
        "description": _clean_str(raw.get("description"), 200),
        "country": _clean_str(raw.get("country"), 40),
        "founder_handle": founder_handle,
        "founder_name": _clean_str(raw.get("founder_name"), 80),
        "founder_followers": _clean_int(raw.get("founder_followers")),
        "founder_x_url": founder_x_url,
        "website_url": _clean_str(raw.get("website_url")),
        "trustmrr_url": trustmrr_url,
        "rank": _clean_int(raw.get("rank")),
        "offer_count": _clean_int(raw.get("offer_count")),
        "listing_tier": _clean_str(raw.get("listing_tier"), 30) if for_sale else None,
        "tech_stack": tech_stack,
        "leaderboard_lists": lb_lists,
    }


def _dedupe_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for rec in records:
        key = (rec.get("slug") or rec.get("name") or "").strip().lower()
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(rec)
    return out


def build_snapshot(
    leaderboard_records: list[dict[str, Any]],
    for_sale_records: list[dict[str, Any]],
    *,
    elapsed_sec: float = 0.0,
    refresh_interval_sec: float = DEFAULT_SNAPSHOT_TTL_S,
    refreshed_dt: datetime | None = None,
) -> dict[str, Any]:
    """Build normalized snapshot from leaderboard + for_sale scraper output."""
    now_dt = refreshed_dt or datetime.now(timezone.utc)
    next_dt = now_dt + timedelta(seconds=refresh_interval_sec)

    norm_lb = _dedupe_records(
        [
            normalize_radar_record(r, default_for_sale=False)
            for r in leaderboard_records
            if isinstance(r, dict)
        ]
    )
    norm_fs = _dedupe_records(
        [
            normalize_radar_record(r, default_for_sale=True)
            for r in for_sale_records
            if isinstance(r, dict)
        ]
    )
    norm_fs = [r for r in norm_fs if r.get("for_sale")]

    fs_by_slug = {r["slug"].lower(): r for r in norm_fs if r.get("slug")}
    for rec in norm_lb:
        slug_key = (rec.get("slug") or "").lower()
        deal = fs_by_slug.get(slug_key)
        if deal is not None and not rec.get("for_sale"):
            rec["for_sale"] = True
            rec["asking_price_usd"] = deal.get("asking_price_usd")
            rec["revenue_multiple"] = deal.get("revenue_multiple")

    norm_lb.sort(
        key=lambda r: (
            float(r.get("mrr_usd") or 0.0),
            float(r.get("last_30d_revenue_usd") or 0.0),
        ),
        reverse=True,
    )
    norm_fs.sort(
        key=lambda r: (
            1 if (r.get("revenue_multiple") is not None and r["revenue_multiple"] > 0) else 0,
            float(r.get("mrr_usd") or 0.0),
            float(r.get("last_30d_revenue_usd") or 0.0),
        ),
        reverse=True,
    )

    unique_by_key: dict[str, dict[str, Any]] = {}
    for rec in norm_lb + norm_fs:
        key = (rec.get("slug") or rec.get("name") or "").strip().lower()
        if not key:
            continue
        if key not in unique_by_key:
            unique_by_key[key] = rec
        else:
            existing = unique_by_key[key]
            if (rec.get("mrr_usd") or 0.0) > (existing.get("mrr_usd") or 0.0):
                unique_by_key[key] = rec

    unique_records = list(unique_by_key.values())
    combined_mrr_usd = round(
        sum(float(r["mrr_usd"]) for r in unique_records if r.get("mrr_usd") and r["mrr_usd"] > 0),
        2,
    )
    for_sale_mrr_usd = round(
        sum(float(r["mrr_usd"]) for r in norm_fs if r.get("mrr_usd") and r["mrr_usd"] > 0),
        2,
    )
    total_asking_value_usd = round(
        sum(
            float(r["asking_price_usd"])
            for r in norm_fs
            if r.get("asking_price_usd") and r["asking_price_usd"] > 0
        ),
        2,
    )

    valid_multiples = [
        float(r["revenue_multiple"])
        for r in norm_fs
        if r.get("revenue_multiple") is not None and float(r["revenue_multiple"]) > 0
    ]
    median_multiple = round(float(statistics.median(valid_multiples)), 2) if valid_multiples else None
    avg_multiple = round(sum(valid_multiples) / len(valid_multiples), 2) if valid_multiples else None
    min_multiple = round(min(valid_multiples), 2) if valid_multiples else None
    max_multiple = round(max(valid_multiples), 2) if valid_multiples else None
    under_3x_count = sum(1 for m in valid_multiples if m <= 3.0)
    under_5x_count = sum(1 for m in valid_multiples if m <= 5.0)

    provider_counter: Counter[str] = Counter()
    for r in unique_records:
        prov = r.get("payment_provider")
        if prov:
            provider_counter[prov] += 1

    payment_providers = [
        {
            "provider": prov,
            "label": PROVIDER_LABELS.get(prov, prov.replace("_", " ").title()),
            "count": int(cnt),
        }
        for prov, cnt in provider_counter.most_common()
    ]

    return {
        "status": "ready",
        "warming_up": False,
        "refreshed_at": utc_iso(now_dt),
        "next_refresh_at": utc_iso(next_dt),
        "refresh_interval_sec": int(refresh_interval_sec),
        "elapsed_sec": round(float(elapsed_sec), 2),
        "error": None,
        "summary": {
            "tracked_startups": len(unique_records),
            "leaderboard_count": len(norm_lb),
            "for_sale_count": len(norm_fs),
            "combined_mrr_usd": combined_mrr_usd,
            "combined_mrr_millions": round(combined_mrr_usd / 1_000_000.0, 2),
            "for_sale_mrr_usd": for_sale_mrr_usd,
            "total_asking_value_usd": total_asking_value_usd,
            "valid_multiples_count": len(valid_multiples),
            "median_multiple": median_multiple,
            "avg_multiple": avg_multiple,
            "min_multiple": min_multiple,
            "max_multiple": max_multiple,
            "under_3x_count": under_3x_count,
            "under_5x_count": under_5x_count,
            "payment_providers": payment_providers,
        },
        "for_sale": norm_fs,
        "leaderboard": norm_lb,
    }


def _merge_unique_list(
    first: list[str] | None,
    second: list[str] | None,
    *,
    case_insensitive: bool = False,
    limit: int | None = None,
) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for grp in (first or [], second or []):
        for item in grp:
            text = str(item).strip()
            if not text:
                continue
            key = text.lower() if case_insensitive else text
            if key in seen:
                continue
            seen.add(key)
            out.append(text)
            if limit is not None and len(out) >= limit:
                return out
    return out


def _merge_startup_record(
    base: dict[str, Any] | None,
    incoming: dict[str, Any],
    *,
    from_for_sale: bool = False,
    from_leaderboard: bool = False,
) -> dict[str, Any]:
    norm = normalize_radar_record(incoming, default_for_sale=from_for_sale)
    norm_slug = normalize_startup_slug(norm.get("slug") or "")
    if norm_slug:
        norm["slug"] = norm_slug
        if not incoming.get("trustmrr_url"):
            norm["trustmrr_url"] = f"https://trustmrr.com/startup/{norm_slug}"

    if base is None:
        merged = dict(norm)
        merged["in_leaderboard"] = bool(from_leaderboard)
        merged["in_for_sale"] = bool(from_for_sale or merged.get("for_sale"))
        return merged

    merged = dict(base)
    merged["in_leaderboard"] = bool(merged.get("in_leaderboard")) or bool(from_leaderboard)
    merged["in_for_sale"] = bool(merged.get("in_for_sale")) or bool(
        from_for_sale or norm.get("for_sale")
    )

    for num_key in (
        "mrr_usd",
        "last_30d_revenue_usd",
        "total_revenue_usd",
        "annualized_revenue_usd",
    ):
        cur_v = merged.get(num_key)
        inc_v = norm.get(num_key)
        if inc_v is not None and (cur_v is None or float(inc_v) > float(cur_v)):
            merged[num_key] = inc_v

    for int_key in ("active_subscriptions", "founder_followers", "offer_count"):
        cur_i = merged.get(int_key)
        inc_i = norm.get(int_key)
        if inc_i is not None and (cur_i is None or int(inc_i) > int(cur_i)):
            merged[int_key] = inc_i

    if norm.get("rank") is not None:
        if merged.get("rank") is None or int(norm["rank"]) < int(merged["rank"]):
            merged["rank"] = norm["rank"]

    for opt_num in ("growth_30d_pct", "growth_mrr_30d_pct", "profit_margin_30d_pct"):
        if merged.get(opt_num) is None and norm.get(opt_num) is not None:
            merged[opt_num] = norm[opt_num]

    merged["for_sale"] = bool(merged.get("for_sale")) or bool(norm.get("for_sale"))
    if norm.get("asking_price_usd") is not None and float(norm["asking_price_usd"]) > 0:
        if merged.get("asking_price_usd") is None or from_for_sale:
            merged["asking_price_usd"] = norm["asking_price_usd"]

    if merged.get("for_sale") and merged.get("asking_price_usd"):
        ann = merged.get("annualized_revenue_usd")
        if ann is None or float(ann) <= 0:
            if merged.get("last_30d_revenue_usd") and float(merged["last_30d_revenue_usd"]) > 0:
                ann = round(float(merged["last_30d_revenue_usd"]) * 12.0, 2)
                merged["annualized_revenue_usd"] = ann
            elif merged.get("mrr_usd") and float(merged["mrr_usd"]) > 0:
                ann = round(float(merged["mrr_usd"]) * 12.0, 2)
                merged["annualized_revenue_usd"] = ann
        if ann is not None and float(ann) > 0:
            merged["revenue_multiple"] = round(float(merged["asking_price_usd"]) / float(ann), 2)
        elif merged.get("revenue_multiple") is None and norm.get("revenue_multiple") is not None:
            merged["revenue_multiple"] = norm["revenue_multiple"]
    elif merged.get("revenue_multiple") is None and norm.get("revenue_multiple") is not None:
        merged["revenue_multiple"] = norm["revenue_multiple"]

    for str_key in (
        "category",
        "country",
        "founder_handle",
        "founder_name",
        "founder_x_url",
        "website_url",
        "trustmrr_url",
        "listing_tier",
    ):
        if not merged.get(str_key) and norm.get(str_key):
            merged[str_key] = norm[str_key]

    if norm.get("name") and (not merged.get("name") or merged.get("name") == merged.get("slug")):
        merged["name"] = norm["name"]

    if norm.get("description") and (
        not merged.get("description")
        or len(str(norm["description"])) > len(str(merged["description"]))
    ):
        merged["description"] = norm["description"]

    if not merged.get("payment_provider") and norm.get("payment_provider"):
        merged["payment_provider"] = norm["payment_provider"]
        merged["payment_provider_label"] = norm["payment_provider_label"]

    if merged.get("founder_handle") and not merged.get("founder_x_url"):
        merged["founder_x_url"] = f"https://x.com/{merged['founder_handle']}"

    merged["tech_stack"] = _merge_unique_list(
        merged.get("tech_stack"),
        norm.get("tech_stack"),
        case_insensitive=True,
        limit=12,
    )
    merged["leaderboard_lists"] = _merge_unique_list(
        merged.get("leaderboard_lists"),
        norm.get("leaderboard_lists"),
        case_insensitive=False,
    )
    return merged


def build_startup_index(
    snap: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Build O(1) lowercase-slug index and ordered deduplicated list across leaderboard + for_sale."""
    by_slug: dict[str, dict[str, Any]] = {}

    for raw in snap.get("leaderboard") or []:
        if not isinstance(raw, dict):
            continue
        slug = normalize_startup_slug(str(raw.get("slug") or ""))
        if not slug:
            continue
        merged = _merge_startup_record(by_slug.get(slug), raw, from_leaderboard=True)
        merged["slug"] = slug
        by_slug[slug] = merged

    for raw in snap.get("for_sale") or []:
        if not isinstance(raw, dict):
            continue
        slug = normalize_startup_slug(str(raw.get("slug") or ""))
        if not slug:
            continue
        merged = _merge_startup_record(by_slug.get(slug), raw, from_for_sale=True)
        merged["slug"] = slug
        by_slug[slug] = merged

    indexed = sorted(
        by_slug.values(),
        key=lambda r: (
            float(r["mrr_usd"]) if r.get("mrr_usd") is not None else 0.0,
            float(r["last_30d_revenue_usd"]) if r.get("last_30d_revenue_usd") is not None else 0.0,
            1 if r.get("for_sale") else 0,
            str(r.get("slug") or ""),
        ),
        reverse=True,
    )
    return by_slug, indexed


def select_sibling_startups(
    current_slug: str,
    indexed_startups: list[dict[str, Any]],
    current_record: dict[str, Any] | None = None,
    limit: int = 5,
) -> list[dict[str, Any]]:
    if limit <= 0 or not indexed_startups:
        return []

    out: list[dict[str, Any]] = []
    seen: set[str] = {current_slug}

    def _add(rec: dict[str, Any]) -> bool:
        slug = str(rec.get("slug") or "")
        if not slug or slug in seen:
            return False
        seen.add(slug)
        out.append(rec)
        return len(out) >= limit

    cur_cat = (current_record.get("category") or "").strip().lower() if current_record else ""
    if cur_cat:
        cat_added = 0
        for rec in indexed_startups:
            if (rec.get("category") or "").strip().lower() != cur_cat:
                continue
            if _add(rec):
                return out
            cat_added += 1
            if cat_added >= 4:
                break

    top_added = 0
    for rec in indexed_startups:
        if rec.get("slug") in seen:
            continue
        if _add(rec):
            return out
        top_added += 1
        if top_added >= 6:
            break

    bargains = sorted(
        (
            r
            for r in indexed_startups
            if r.get("for_sale")
            and r.get("revenue_multiple") is not None
            and float(r["revenue_multiple"]) > 0
            and r.get("slug") not in seen
        ),
        key=lambda r: (
            float(r["revenue_multiple"]),
            -(float(r["mrr_usd"]) if r.get("mrr_usd") is not None else 0.0),
        ),
    )
    for rec in bargains:
        if _add(rec):
            return out

    for rec in indexed_startups:
        if _add(rec):
            return out

    return out


# ---------------------------------------------------------------------------
# MCP JSON-RPC helpers & argument parsers (exact parity with mrr_server)
# ---------------------------------------------------------------------------


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(
    req_id: Any, code: int, message: str, data: Any = None
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _mcp_reject_unknown_keys(arguments: dict[str, Any], allowed: frozenset[str]) -> None:
    unknown = sorted(k for k in arguments.keys() if k not in allowed)
    if unknown:
        raise ValueError(f"Unsupported argument(s): {', '.join(unknown)}.")


def _mcp_parse_opt_str(raw: Any, *, max_len: int, field: str) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` must be a string.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise ValueError(f"`{field}` contains invalid control characters.")
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        raise ValueError(f"`{field}` must be at most {max_len} characters.")
    return cleaned


def _mcp_parse_req_str(raw: Any, *, max_len: int, field: str) -> str:
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` is required and must be a non-empty string.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise ValueError(f"`{field}` contains invalid control characters.")
    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(f"`{field}` is required and must not be empty.")
    if len(cleaned) > max_len:
        raise ValueError(f"`{field}` must be at most {max_len} characters.")
    return cleaned


def _mcp_parse_nonneg_float(raw: Any, *, default: float, field: str) -> float:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"`{field}` must be a non-negative number.")
    val = float(raw)
    if not math.isfinite(val) or val < 0.0:
        raise ValueError(f"`{field}` must be a finite number >= 0.")
    return val


def _mcp_parse_int(raw: Any, *, default: int, minimum: int, maximum: int, field: str) -> int:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if raw < minimum or raw > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}.")
    return raw


def _mcp_parse_enum(raw: Any, *, default: str, allowed: frozenset[str], field: str) -> str:
    if raw is None:
        return default
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` must be one of: {', '.join(sorted(allowed))}.")
    cleaned = raw.strip()
    if cleaned not in allowed:
        raise ValueError(
            f"Invalid `{field}` {raw!r}. Expected one of: {', '.join(sorted(allowed))}."
        )
    return cleaned


def _startup_report_url(slug: str | None) -> str:
    norm = normalize_startup_slug(str(slug or ""))
    return f"{PUBLIC_BASE_URL}/startup/{norm}" if norm else PUBLIC_BASE_URL


def _format_startup_for_mcp(rec: dict[str, Any]) -> dict[str, Any]:
    out = dict(rec)
    out["report_url"] = _startup_report_url(out.get("slug"))
    return out


def _startup_search_haystack(rec: dict[str, Any]) -> str:
    parts = [
        str(rec.get("name") or ""),
        str(rec.get("slug") or ""),
        str(rec.get("category") or ""),
        str(rec.get("description") or ""),
        str(rec.get("payment_provider") or ""),
        str(rec.get("payment_provider_label") or ""),
        str(rec.get("founder_handle") or ""),
        str(rec.get("founder_name") or ""),
        str(rec.get("country") or ""),
        str(rec.get("listing_tier") or ""),
        " ".join(str(t) for t in (rec.get("tech_stack") or [])),
    ]
    return " ".join(parts).lower()


def _matches_mcp_query(rec: dict[str, Any], query: str) -> bool:
    if not query:
        return True
    terms = [tok for tok in query.lower().split() if tok]
    if not terms:
        return True
    hay = _startup_search_haystack(rec)
    return all(tok in hay for tok in terms)


def _suggestion_summary(rec: dict[str, Any]) -> dict[str, Any]:
    return {
        "slug": rec.get("slug"),
        "name": rec.get("name"),
        "mrr_usd": rec.get("mrr_usd"),
        "for_sale": bool(rec.get("for_sale")),
        "revenue_multiple": rec.get("revenue_multiple"),
        "category": rec.get("category"),
        "report_url": _startup_report_url(rec.get("slug")),
    }


def _execute_verified_mrr_leaderboard(
    snap: dict[str, Any],
    by_slug: dict[str, dict[str, Any]],
    *,
    query: str,
    min_mrr_usd: float,
    sort_by: str,
    max_items: int,
) -> dict[str, Any]:
    raw_lb = snap.get("leaderboard") or []
    if snap.get("warming_up") and not raw_lb:
        raise SnapshotWarmingError(
            "MRR-Radar verified SaaS snapshot is warming up; please retry in a few seconds."
        )

    pool: list[dict[str, Any]] = []
    for raw in raw_lb:
        if not isinstance(raw, dict):
            continue
        slug = normalize_startup_slug(str(raw.get("slug") or ""))
        rec = by_slug.get(slug) if slug else None
        pool.append(rec if rec is not None else raw)

    matched: list[dict[str, Any]] = []
    for rec in pool:
        if min_mrr_usd > 0.0:
            mrr = rec.get("mrr_usd")
            if mrr is None or float(mrr) < min_mrr_usd:
                continue
        if not _matches_mcp_query(rec, query):
            continue
        matched.append(rec)

    if sort_by == "revenue_30d_desc":
        matched.sort(
            key=lambda r: (
                r.get("last_30d_revenue_usd") is not None,
                float(r["last_30d_revenue_usd"])
                if r.get("last_30d_revenue_usd") is not None
                else -1e18,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
            ),
            reverse=True,
        )
    elif sort_by == "revenue_total_desc":
        matched.sort(
            key=lambda r: (
                r.get("total_revenue_usd") is not None,
                float(r["total_revenue_usd"])
                if r.get("total_revenue_usd") is not None
                else -1e18,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
            ),
            reverse=True,
        )
    elif sort_by == "growth_desc":
        matched.sort(
            key=lambda r: (
                r.get("growth_30d_pct") is not None,
                float(r["growth_30d_pct"]) if r.get("growth_30d_pct") is not None else -1e18,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
            ),
            reverse=True,
        )
    else:  # mrr_desc
        matched.sort(
            key=lambda r: (
                r.get("mrr_usd") is not None,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
                float(r["last_30d_revenue_usd"])
                if r.get("last_30d_revenue_usd") is not None
                else -1e18,
            ),
            reverse=True,
        )

    mrr_vals = [
        float(r["mrr_usd"])
        for r in matched
        if r.get("mrr_usd") is not None and float(r["mrr_usd"]) > 0
    ]
    snap_sum = snap.get("summary") or {}
    selected = [_format_startup_for_mcp(r) for r in matched[:max_items]]

    return {
        "updated_at": snap.get("refreshed_at"),
        "total_matched": len(matched),
        "returned_count": len(selected),
        "leaderboard_total": len(pool),
        "filters": {
            "query": query,
            "min_mrr_usd": min_mrr_usd,
            "sort_by": sort_by,
            "max_items": max_items,
        },
        "summary": {
            "matched_combined_mrr_usd": round(sum(mrr_vals), 2),
            "matched_avg_mrr_usd": round(sum(mrr_vals) / len(mrr_vals), 2) if mrr_vals else None,
            "matched_for_sale_count": sum(1 for r in matched if r.get("for_sale")),
            "snapshot_tracked_startups": int(snap_sum.get("tracked_startups") or 0),
            "snapshot_combined_mrr_usd": float(snap_sum.get("combined_mrr_usd") or 0.0),
            "snapshot_median_multiple": snap_sum.get("median_multiple"),
            "payment_providers": list(snap_sum.get("payment_providers") or []),
        },
        "startups": selected,
    }


def _execute_screen_saas_ma_deals(
    snap: dict[str, Any],
    by_slug: dict[str, dict[str, Any]],
    *,
    query: str,
    min_mrr_usd: float,
    max_asking_usd: float,
    max_multiple: float,
    sort_by: str,
    max_items: int,
) -> dict[str, Any]:
    raw_fs = snap.get("for_sale") or []
    if snap.get("warming_up") and not raw_fs:
        raise SnapshotWarmingError(
            "MRR-Radar verified SaaS M&A snapshot is warming up; please retry in a few seconds."
        )

    pool: list[dict[str, Any]] = []
    for raw in raw_fs:
        if not isinstance(raw, dict):
            continue
        slug = normalize_startup_slug(str(raw.get("slug") or ""))
        rec = by_slug.get(slug) if slug else None
        pool.append(rec if rec is not None else raw)

    matched: list[dict[str, Any]] = []
    for rec in pool:
        if min_mrr_usd > 0.0:
            mrr = rec.get("mrr_usd")
            if mrr is None or float(mrr) < min_mrr_usd:
                continue
        if max_asking_usd > 0.0:
            ask = rec.get("asking_price_usd")
            if ask is None or float(ask) <= 0.0 or float(ask) > max_asking_usd:
                continue
        if max_multiple > 0.0:
            mult = rec.get("revenue_multiple")
            if mult is None or float(mult) <= 0.0 or float(mult) > max_multiple:
                continue
        if not _matches_mcp_query(rec, query):
            continue
        matched.append(rec)

    if sort_by == "asking_asc":
        matched.sort(
            key=lambda r: (
                0
                if (r.get("asking_price_usd") is not None and float(r["asking_price_usd"]) > 0)
                else 1,
                float(r["asking_price_usd"])
                if (r.get("asking_price_usd") is not None and float(r["asking_price_usd"]) > 0)
                else 1e18,
                -(float(r["mrr_usd"]) if r.get("mrr_usd") is not None else 0.0),
            )
        )
    elif sort_by == "mrr_desc":
        matched.sort(
            key=lambda r: (
                r.get("mrr_usd") is not None,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
                -(float(r["revenue_multiple"]) if r.get("revenue_multiple") is not None else 1e9),
            ),
            reverse=True,
        )
    elif sort_by == "margin_desc":
        matched.sort(
            key=lambda r: (
                r.get("profit_margin_30d_pct") is not None,
                float(r["profit_margin_30d_pct"])
                if r.get("profit_margin_30d_pct") is not None
                else -1e18,
                float(r["mrr_usd"]) if r.get("mrr_usd") is not None else -1e18,
            ),
            reverse=True,
        )
    else:  # multiple_asc
        matched.sort(
            key=lambda r: (
                0
                if (r.get("revenue_multiple") is not None and float(r["revenue_multiple"]) > 0)
                else 1,
                float(r["revenue_multiple"])
                if (r.get("revenue_multiple") is not None and float(r["revenue_multiple"]) > 0)
                else 1e18,
                -(float(r["mrr_usd"]) if r.get("mrr_usd") is not None else 0.0),
            )
        )

    valid_mults = [
        float(r["revenue_multiple"])
        for r in matched
        if r.get("revenue_multiple") is not None and float(r["revenue_multiple"]) > 0
    ]
    asking_vals = [
        float(r["asking_price_usd"])
        for r in matched
        if r.get("asking_price_usd") is not None and float(r["asking_price_usd"]) > 0
    ]
    mrr_vals = [
        float(r["mrr_usd"])
        for r in matched
        if r.get("mrr_usd") is not None and float(r["mrr_usd"]) > 0
    ]
    snap_sum = snap.get("summary") or {}
    selected = [_format_startup_for_mcp(r) for r in matched[:max_items]]

    return {
        "updated_at": snap.get("refreshed_at"),
        "total_matched": len(matched),
        "returned_count": len(selected),
        "for_sale_total": len(pool),
        "filters": {
            "query": query,
            "min_mrr_usd": min_mrr_usd,
            "max_asking_usd": max_asking_usd,
            "max_multiple": max_multiple,
            "sort_by": sort_by,
            "max_items": max_items,
        },
        "summary": {
            "matched_median_multiple": round(float(statistics.median(valid_mults)), 2)
            if valid_mults
            else None,
            "matched_avg_multiple": round(sum(valid_mults) / len(valid_mults), 2)
            if valid_mults
            else None,
            "matched_min_multiple": round(min(valid_mults), 2) if valid_mults else None,
            "matched_max_multiple": round(max(valid_mults), 2) if valid_mults else None,
            "matched_under_3x_count": sum(1 for m in valid_mults if m <= 3.0),
            "matched_total_asking_usd": round(sum(asking_vals), 2),
            "matched_combined_mrr_usd": round(sum(mrr_vals), 2),
            "market_median_multiple": snap_sum.get("median_multiple"),
            "market_for_sale_count": int(snap_sum.get("for_sale_count") or len(pool)),
            "market_under_3x_count": int(snap_sum.get("under_3x_count") or 0),
        },
        "deals": selected,
    }


def _execute_startup_mrr_profile(
    snap: dict[str, Any],
    by_slug: dict[str, dict[str, Any]],
    indexed_startups: list[dict[str, Any]],
    *,
    slug_query: str,
    live_profile_fetcher: Callable[[str], dict[str, Any] | None] | None = None,
) -> dict[str, Any]:
    if snap.get("warming_up") and not by_slug:
        raise SnapshotWarmingError(
            "MRR-Radar verified SaaS snapshot is warming up; please retry in a few seconds."
        )

    q_low = slug_query.strip().lower()
    q_handle = q_low.lstrip("@")
    q_slug_cand = re.sub(r"[^a-z0-9._-]+", "-", q_low).strip("-")
    q_compact = re.sub(r"[^a-z0-9]+", "", q_low)

    matched_rec: dict[str, Any] | None = None
    match_type = ""

    # 1. Exact slug lookup
    if q_low in by_slug:
        matched_rec = by_slug[q_low]
        match_type = "exact_slug"
    elif q_slug_cand and q_slug_cand in by_slug:
        matched_rec = by_slug[q_slug_cand]
        match_type = "exact_slug"

    # 2. Exact case-insensitive name, compact name, or founder handle match
    if matched_rec is None:
        for rec in indexed_startups:
            name_low = str(rec.get("name") or "").strip().lower()
            founder_h = str(rec.get("founder_handle") or "").strip().lower()
            name_compact = re.sub(r"[^a-z0-9]+", "", name_low)
            if name_low == q_low or (q_handle and founder_h and founder_h == q_handle):
                matched_rec = rec
                match_type = "exact_name"
                break
            if len(q_compact) >= 2 and name_compact == q_compact:
                matched_rec = rec
                match_type = "exact_name"
                break

    # 3. Best prefix / substring / multi-token match across slug, name, founder
    if matched_rec is None and len(q_compact) >= 3:
        tokens = [t for t in re.split(r"[\s_-]+", q_low) if t]
        scored: list[tuple[tuple[int, int, float], dict[str, Any]]] = []
        for rec in indexed_startups:
            r_slug = str(rec.get("slug") or "").lower()
            r_name = str(rec.get("name") or "").lower()
            r_handle = str(rec.get("founder_handle") or "").lower()
            r_fname = str(rec.get("founder_name") or "").lower()
            mrr_neg = -(float(rec["mrr_usd"]) if rec.get("mrr_usd") is not None else 0.0)

            tier: int | None = None
            len_diff = abs(len(r_name) - len(q_low))
            if r_slug.startswith(q_low) or r_name.startswith(q_low):
                tier = 0
                len_diff = min(abs(len(r_slug) - len(q_low)), abs(len(r_name) - len(q_low)))
            elif q_low in r_slug or q_low in r_name:
                tier = 1
            elif len(tokens) > 1 and all(
                tok in f"{r_name} {r_slug} {r_handle} {r_fname}" for tok in tokens
            ):
                tier = 2
            elif q_handle and (q_handle in r_handle or (r_fname and q_low in r_fname)):
                tier = 3

            if tier is not None:
                scored.append(((tier, len_diff, mrr_neg), rec))

        if scored:
            scored.sort(key=lambda item: item[0])
            matched_rec = scored[0][1]
            match_type = "name_or_slug_match"

    # 4. Optional direct live TrustMRR page fallback when slug is outside cached top-N
    if matched_rec is None and live_profile_fetcher is not None:
        norm_cand = normalize_startup_slug(q_low) or normalize_startup_slug(q_slug_cand)
        if norm_cand:
            live_rec = live_profile_fetcher(norm_cand)
            if live_rec is not None:
                matched_rec = live_rec
                match_type = "live_slug"

    if matched_rec is None:
        q_tokens = set(t for t in re.split(r"[^a-z0-9]+", q_low) if t)
        ranked_sugg: list[tuple[float, float, dict[str, Any]]] = []
        for rec in indexed_startups:
            r_slug = str(rec.get("slug") or "").lower()
            r_name = str(rec.get("name") or "").lower()
            r_handle = str(rec.get("founder_handle") or "").lower()
            sim = max(
                difflib.SequenceMatcher(None, q_low, r_slug).ratio(),
                difflib.SequenceMatcher(None, q_low, r_name).ratio(),
                difflib.SequenceMatcher(None, q_handle, r_handle).ratio() if r_handle else 0.0,
            )
            r_tokens = set(
                t for t in re.split(r"[^a-z0-9]+", f"{r_name} {r_slug} {r_handle}") if t
            )
            if q_tokens and r_tokens:
                overlap = len(q_tokens & r_tokens) / max(len(q_tokens), 1)
                sim = max(sim, 0.45 * overlap + 0.55 * sim)
            mrr_val = float(rec["mrr_usd"]) if rec.get("mrr_usd") is not None else 0.0
            ranked_sugg.append((sim, mrr_val, rec))

        ranked_sugg.sort(key=lambda item: (item[0], item[1]), reverse=True)
        strong = [rec for sim, _, rec in ranked_sugg if sim >= 0.25][:5]
        sugg_recs = strong if strong else indexed_startups[:5]
        suggestions = [_suggestion_summary(r) for r in sugg_recs]
        sugg_names = ", ".join(f"{s['name']} ({s['slug']})" for s in suggestions[:5])
        msg = (
            f"Startup {slug_query!r} was not found in the current cached TrustMRR snapshot "
            f"({len(indexed_startups)} indexed startups)."
        )
        if sugg_names:
            msg += f" Closest indexed startups: {sugg_names}."
        raise StartupNotFoundError(msg, query=slug_query, suggestions=suggestions)

    snap_sum = snap.get("summary") or {}
    slug_val = str(matched_rec.get("slug") or "")
    siblings = select_sibling_startups(
        slug_val,
        indexed_startups,
        current_record=matched_rec,
        limit=5,
    )
    return {
        "match_type": match_type,
        "updated_at": snap.get("refreshed_at"),
        "market_median_multiple": snap_sum.get("median_multiple"),
        "startup": _format_startup_for_mcp(matched_rec),
        "comparable_startups": [_suggestion_summary(s) for s in siblings],
    }


# ---------------------------------------------------------------------------
# Pure-HTTP live TrustMRR fetchers
# ---------------------------------------------------------------------------


async def _fetch_live_snapshot_async(
    *,
    leaderboard_max_items: int = DEFAULT_LEADERBOARD_MAX_ITEMS,
    for_sale_max_items: int = DEFAULT_FOR_SALE_MAX_ITEMS,
    concurrency: int = DEFAULT_SCRAPE_CONCURRENCY,
) -> dict[str, Any]:
    started = time.monotonic()
    lb_res = await trustmrr_scraper.scrape_trustmrr(
        mode="leaderboard",
        max_items=leaderboard_max_items,
        concurrency=concurrency,
    )
    await asyncio.sleep(0.3)
    fs_res = await trustmrr_scraper.scrape_trustmrr(
        mode="for_sale",
        max_items=for_sale_max_items,
        concurrency=concurrency,
    )
    elapsed = time.monotonic() - started
    lb_records = lb_res.get("records") or []
    fs_records = fs_res.get("records") or []
    if not lb_records and not fs_records:
        raise RuntimeError("Upstream TrustMRR scrape returned 0 startups for both modes.")
    return build_snapshot(
        leaderboard_records=lb_records,
        for_sale_records=fs_records,
        elapsed_sec=elapsed,
        refresh_interval_sec=DEFAULT_SNAPSHOT_TTL_S,
    )


def default_snapshot_loader(
    *,
    leaderboard_max_items: int = DEFAULT_LEADERBOARD_MAX_ITEMS,
    for_sale_max_items: int = DEFAULT_FOR_SALE_MAX_ITEMS,
    concurrency: int = DEFAULT_SCRAPE_CONCURRENCY,
) -> dict[str, Any]:
    return asyncio.run(
        _fetch_live_snapshot_async(
            leaderboard_max_items=leaderboard_max_items,
            for_sale_max_items=for_sale_max_items,
            concurrency=concurrency,
        )
    )


async def _fetch_single_profile_async(slug: str, timeout_s: float = 20.0) -> dict[str, Any] | None:
    url = f"{trustmrr_scraper.BASE_URL}/startup/{slug}"
    timeout = httpx.Timeout(timeout_s, connect=min(timeout_s, 10.0))
    async with httpx.AsyncClient(
        headers=trustmrr_scraper.DEFAULT_HEADERS,
        follow_redirects=True,
        timeout=timeout,
    ) as client:
        resp = await client.get(url)
        if resp.status_code != 200:
            return None
        detail = trustmrr_scraper.extract_startup_detail(resp.text, slug)
        if not detail:
            return None
        scraped = trustmrr_scraper.normalize_startup_record(detail, source_mode="startups")
        norm = normalize_radar_record(scraped, default_for_sale=bool(scraped.get("for_sale")))
        norm["in_leaderboard"] = bool(norm.get("leaderboard_lists"))
        norm["in_for_sale"] = bool(norm.get("for_sale"))
        return norm


def default_profile_fetcher(slug: str, timeout_s: float = 20.0) -> dict[str, Any] | None:
    return asyncio.run(_fetch_single_profile_async(slug, timeout_s=timeout_s))


# ---------------------------------------------------------------------------
# Runtime driving both the CLI and MCP 2025-03-26 stdio server
# ---------------------------------------------------------------------------


class MRRRadarRuntime:
    """Core runtime driving both the CLI and the MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        snapshot_loader: Callable[[], dict[str, Any]] | None = None,
        profile_fetcher: Callable[[str], dict[str, Any] | None] | None = None,
        snapshot_ttl_s: float = DEFAULT_SNAPSHOT_TTL_S,
        use_cache: bool = True,
        transport: str = "stdio",
    ) -> None:
        self._custom_loader = snapshot_loader is not None
        self._snapshot_loader = snapshot_loader or default_snapshot_loader
        if profile_fetcher is not None:
            self._profile_fetcher: Callable[[str], dict[str, Any] | None] | None = profile_fetcher
        elif snapshot_loader is None:
            self._profile_fetcher = default_profile_fetcher
        else:
            self._profile_fetcher = None
        self.snapshot_ttl_s = snapshot_ttl_s
        self.use_cache = use_cache
        self.transport = transport
        self._lock = threading.Lock()
        self._snapshot: dict[str, Any] | None = None
        self._by_slug: dict[str, dict[str, Any]] = {}
        self._indexed: list[dict[str, Any]] = []
        self._expires_at_monotonic: float = 0.0

    def get_snapshot_state(
        self,
    ) -> tuple[dict[str, Any], dict[str, dict[str, Any]], list[dict[str, Any]]]:
        now = time.monotonic()
        with self._lock:
            if (
                self.use_cache
                and self._snapshot is not None
                and now < self._expires_at_monotonic
            ):
                return self._snapshot, self._by_slug, self._indexed

        snap = self._snapshot_loader()
        if not isinstance(snap, dict):
            raise RuntimeError("Snapshot loader did not return a dictionary.")
        by_slug, indexed = build_startup_index(snap)
        with self._lock:
            self._snapshot = snap
            self._by_slug = by_slug
            self._indexed = indexed
            self._expires_at_monotonic = time.monotonic() + self.snapshot_ttl_s
        return snap, by_slug, indexed

    def get_verified_mrr_leaderboard(
        self,
        *,
        query: Any = "",
        min_mrr_usd: Any = 0.0,
        sort_by: Any = "mrr_desc",
        max_items: Any = 10,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        clean_q = _mcp_parse_opt_str(query, max_len=120, field="query")
        clean_min_mrr = _mcp_parse_nonneg_float(min_mrr_usd, default=0.0, field="min_mrr_usd")
        clean_sort = _mcp_parse_enum(
            sort_by,
            default="mrr_desc",
            allowed=MCP_LEADERBOARD_SORT_OPTIONS,
            field="sort_by",
        )
        clean_max = _mcp_parse_int(
            max_items, default=10, minimum=1, maximum=max_limit_cap, field="max_items"
        )
        snap, by_slug, _ = self.get_snapshot_state()
        return _execute_verified_mrr_leaderboard(
            snap,
            by_slug,
            query=clean_q,
            min_mrr_usd=clean_min_mrr,
            sort_by=clean_sort,
            max_items=clean_max,
        )

    def screen_saas_ma_deals(
        self,
        *,
        query: Any = "",
        min_mrr_usd: Any = 0.0,
        max_asking_usd: Any = 0.0,
        max_multiple: Any = 0.0,
        sort_by: Any = "multiple_asc",
        max_items: Any = 10,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        clean_q = _mcp_parse_opt_str(query, max_len=120, field="query")
        clean_min_mrr = _mcp_parse_nonneg_float(min_mrr_usd, default=0.0, field="min_mrr_usd")
        clean_max_ask = _mcp_parse_nonneg_float(
            max_asking_usd, default=0.0, field="max_asking_usd"
        )
        clean_max_mult = _mcp_parse_nonneg_float(max_multiple, default=0.0, field="max_multiple")
        clean_sort = _mcp_parse_enum(
            sort_by,
            default="multiple_asc",
            allowed=MCP_MA_SORT_OPTIONS,
            field="sort_by",
        )
        clean_max = _mcp_parse_int(
            max_items, default=10, minimum=1, maximum=max_limit_cap, field="max_items"
        )
        snap, by_slug, _ = self.get_snapshot_state()
        return _execute_screen_saas_ma_deals(
            snap,
            by_slug,
            query=clean_q,
            min_mrr_usd=clean_min_mrr,
            max_asking_usd=clean_max_ask,
            max_multiple=clean_max_mult,
            sort_by=clean_sort,
            max_items=clean_max,
        )

    def get_startup_mrr_profile(
        self,
        *,
        slug: Any,
        fast_live_slug: bool = False,
    ) -> dict[str, Any]:
        clean_slug_q = _mcp_parse_req_str(slug, max_len=120, field="slug")

        # Fast path for one-shot CLI `--mode profile --slug <slug>` without scraping 120 pages
        if (
            fast_live_slug
            and not self._custom_loader
            and self._snapshot is None
            and self._profile_fetcher is not None
        ):
            norm_slug = normalize_startup_slug(clean_slug_q)
            if norm_slug:
                live_rec = self._profile_fetcher(norm_slug)
                if live_rec is not None:
                    return {
                        "match_type": "exact_slug",
                        "updated_at": utc_iso(),
                        "market_median_multiple": None,
                        "startup": _format_startup_for_mcp(live_rec),
                        "comparable_startups": [],
                    }

        snap, by_slug, indexed = self.get_snapshot_state()
        return _execute_startup_mrr_profile(
            snap,
            by_slug,
            indexed,
            slug_query=clean_slug_q,
            live_profile_fetcher=self._profile_fetcher,
        )

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "get_verified_mrr_leaderboard":
            _mcp_reject_unknown_keys(
                arguments,
                frozenset({"query", "min_mrr_usd", "sort_by", "max_items"}),
            )
            return self.get_verified_mrr_leaderboard(
                query=arguments.get("query"),
                min_mrr_usd=arguments.get("min_mrr_usd"),
                sort_by=arguments.get("sort_by"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "screen_saas_ma_deals":
            _mcp_reject_unknown_keys(
                arguments,
                frozenset(
                    {
                        "query",
                        "min_mrr_usd",
                        "max_asking_usd",
                        "max_multiple",
                        "sort_by",
                        "max_items",
                    }
                ),
            )
            return self.screen_saas_ma_deals(
                query=arguments.get("query"),
                min_mrr_usd=arguments.get("min_mrr_usd"),
                max_asking_usd=arguments.get("max_asking_usd"),
                max_multiple=arguments.get("max_multiple"),
                sort_by=arguments.get("sort_by"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "get_startup_mrr_profile":
            _mcp_reject_unknown_keys(arguments, frozenset({"slug"}))
            return self.get_startup_mrr_profile(slug=arguments.get("slug"))

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, msg: Any) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 MCP 2025-03-26 message. Returns None for notifications."""
        if not isinstance(msg, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

        req_id = msg.get("id")
        has_id = "id" in msg and req_id is not None
        if msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32600,
                "Invalid Request: missing jsonrpc='2.0' or method.",
            )

        method = msg["method"].strip()
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32602,
                "Invalid params: expected JSON object.",
            )

        if method == "notifications/initialized" or (
            method.startswith("notifications/") and not has_id
        ):
            return None

        if method == "initialize":
            instructions = (
                "MRR-Radar Local Stdio MCP Server by R7Lab: Stripe-verified SaaS revenue "
                "leaderboard rankings, active micro-PE /acquire M&A deal screening with live "
                "valuation multiples, and full startup revenue/founder dossiers. Tools: "
                "get_verified_mrr_leaderboard, screen_saas_ma_deals, get_startup_mrr_profile. "
                f"Web Terminal: {PUBLIC_BASE_URL} | Remote MCP: {REMOTE_MCP_URL} | "
                f"Paid x402 API: {X402_REST_URL} ($0.01) | Bulk Apify PPE: {APIFY_ACTOR_URL} ($0.40/1K)"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `name` must be a non-empty string."
                )
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `arguments` must be a JSON object."
                )

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except StartupNotFoundError as exc:
                err_payload = {
                    "error": "not_found",
                    "tool": tool_name,
                    "query": exc.query,
                    "message": str(exc),
                    "suggestions": exc.suggestions,
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except SnapshotWarmingError as exc:
                err_payload = {
                    "error": "warming_up",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": PUBLIC_BASE_URL,
                "github": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(envelope, ensure_ascii=False, indent=2),
                        }
                    ],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(
            req_id if has_id else None, -32601, f"Method not found: {method}"
        )


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    snapshot_loader: Callable[[], dict[str, Any]] | None = None,
    profile_fetcher: Callable[[str], dict[str, Any] | None] | None = None,
    use_cache: bool = True,
) -> int:
    """Run MRR-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = MRRRadarRuntime(
        snapshot_loader=snapshot_loader,
        profile_fetcher=profile_fetcher,
        use_cache=use_cache,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table rendering
# ---------------------------------------------------------------------------


def _fmt_money(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    if val <= 0:
        return "$0"
    if val >= 1_000_000.0:
        return f"${val / 1_000_000.0:.2f}M"
    if val >= 1_000.0:
        return f"${round(val):,}"
    return f"${val:.0f}"


def _fmt_pct(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val:+.1f}%"


def _fmt_mult(val: float | None) -> str:
    if val is None or not math.isfinite(val) or val <= 0:
        return "—"
    return f"{val:.2f}x"


def _md_cell(val: Any, max_len: int = 56) -> str:
    text = "" if val is None else str(val).strip()
    if len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text.replace("|", "\\|").replace("\n", " ") or "—"


def render_cli_table(mode: str, data: dict[str, Any]) -> str:
    if mode == "profile":
        s = data["startup"]
        lines = [
            f"MRR-Radar (profile) | {s['name']} (`{s['slug']}`) | "
            f"MRR: {_fmt_money(s.get('mrr_usd'))} | 30d Rev: {_fmt_money(s.get('last_30d_revenue_usd'))} | "
            f"All-Time: {_fmt_money(s.get('total_revenue_usd'))} | Growth 30d: {_fmt_pct(s.get('growth_30d_pct'))}",
            f"Provider: {s.get('payment_provider_label') or 'Unknown'} | "
            f"Category: {s.get('category') or '—'} | "
            f"For Sale: {'Yes' if s.get('for_sale') else 'No'}"
            + (
                f" ({_fmt_money(s.get('asking_price_usd'))} @ {_fmt_mult(s.get('revenue_multiple'))})"
                if s.get("for_sale")
                else ""
            ),
        ]
        if s.get("profit_margin_30d_pct") is not None or s.get("active_subscriptions") is not None:
            margin_str = (
                f"{s['profit_margin_30d_pct']:.1f}%"
                if s.get("profit_margin_30d_pct") is not None
                else "—"
            )
            subs_str = (
                f"{int(s['active_subscriptions']):,}"
                if s.get("active_subscriptions") is not None
                else "—"
            )
            lines.append(f"30d Profit Margin: {margin_str} | Active Subscriptions: {subs_str}")
        if s.get("founder_handle") or s.get("founder_name"):
            handle = f"@{s['founder_handle']}" if s.get("founder_handle") else "—"
            foll = (
                f" ({int(s['founder_followers']):,} followers)"
                if s.get("founder_followers") is not None
                else ""
            )
            lines.append(
                f"Founder: {s.get('founder_name') or '—'} ({handle}){foll} | "
                f"X: {s.get('founder_x_url') or '—'}"
            )
        if s.get("description"):
            lines.append(f"Description: {s['description']}")
        lines.append(
            f"Report: {s.get('report_url') or PUBLIC_BASE_URL} | "
            f"TrustMRR: {s.get('trustmrr_url') or '—'}"
        )
        comps = data.get("comparable_startups") or []
        if comps:
            lines.append("")
            lines.append("| Comparable Startup | Slug | MRR | For Sale | Multiple | Category |")
            lines.append("|---|---|---:|---|---:|---|")
            for c in comps:
                lines.append(
                    f"| {_md_cell(c.get('name'), 28)} | {_md_cell(c.get('slug'), 24)} | "
                    f"{_fmt_money(c.get('mrr_usd'))} | {'Yes' if c.get('for_sale') else 'No'} | "
                    f"{_fmt_mult(c.get('revenue_multiple'))} | {_md_cell(c.get('category'), 24)} |"
                )
        return "\n".join(lines)

    if mode == "for_sale":
        summ = data.get("summary") or {}
        lines = [
            f"MRR-Radar (for_sale M&A) | Matched: {data['total_matched']} | "
            f"Returned: {data['returned_count']} | Median Mult: {_fmt_mult(summ.get('matched_median_multiple'))} | "
            f"Under 3x: {summ.get('matched_under_3x_count', 0)} | Total Asking: {_fmt_money(summ.get('matched_total_asking_usd'))}",
        ]
        deals = data.get("deals") or []
        if not deals:
            lines.append("No matching SaaS M&A listings found.")
            return "\n".join(lines)
        lines.append("| Startup | MRR | Asking | Multiple | Margin | Provider | Founder X |")
        lines.append("|---|---:|---:|---:|---:|---|---|")
        for d in deals:
            margin_str = (
                f"{d['profit_margin_30d_pct']:.0f}%"
                if d.get("profit_margin_30d_pct") is not None
                else "—"
            )
            founder = f"@{d['founder_handle']}" if d.get("founder_handle") else "—"
            lines.append(
                f"| {_md_cell(d.get('name'), 26)} | {_fmt_money(d.get('mrr_usd'))} | "
                f"{_fmt_money(d.get('asking_price_usd'))} | {_fmt_mult(d.get('revenue_multiple'))} | "
                f"{margin_str} | {_md_cell(d.get('payment_provider_label'), 16)} | {_md_cell(founder, 20)} |"
            )
        return "\n".join(lines)

    # leaderboard
    summ = data.get("summary") or {}
    lines = [
        f"MRR-Radar (leaderboard) | Matched: {data['total_matched']} | "
        f"Returned: {data['returned_count']} | Combined MRR: {_fmt_money(summ.get('matched_combined_mrr_usd'))}",
    ]
    startups = data.get("startups") or []
    if not startups:
        lines.append("No matching verified startups found.")
        return "\n".join(lines)
    lines.append("| Startup | MRR | 30d Rev | Growth 30d | Provider | For Sale | Founder X |")
    lines.append("|---|---:|---:|---:|---|---|---|")
    for s in startups:
        sale_str = (
            f"{_fmt_money(s.get('asking_price_usd'))} ({_fmt_mult(s.get('revenue_multiple'))})"
            if s.get("for_sale")
            else "No"
        )
        founder = f"@{s['founder_handle']}" if s.get("founder_handle") else "—"
        lines.append(
            f"| {_md_cell(s.get('name'), 26)} | {_fmt_money(s.get('mrr_usd'))} | "
            f"{_fmt_money(s.get('last_30d_revenue_usd'))} | {_fmt_pct(s.get('growth_30d_pct'))} | "
            f"{_md_cell(s.get('payment_provider_label'), 16)} | {sale_str} | {_md_cell(founder, 20)} |"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mrr-radar",
        description=(
            "Stripe-verified SaaS MRR leaderboard, /acquire M&A asking multiples, "
            "profit margins & founder X leads — CLI & Zero-Key MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=["leaderboard", "for_sale", "profile"],
        default="leaderboard",
        help="CLI mode: leaderboard (default), for_sale (/acquire M&A screener), or profile (single startup dossier).",
    )
    parser.add_argument(
        "--query",
        default="",
        help="Multi-word keyword filter across startup name, category, description, provider, tech stack, and founder.",
    )
    parser.add_argument(
        "--min-mrr",
        "--min-mrr-usd",
        dest="min_mrr_usd",
        type=float,
        default=0.0,
        help="Minimum verified MRR in USD (default: 0).",
    )
    parser.add_argument(
        "--max-asking",
        "--max-asking-usd",
        dest="max_asking_usd",
        type=float,
        default=0.0,
        help="Maximum M&A asking price in USD for --mode for_sale (0 = no cap).",
    )
    parser.add_argument(
        "--max-multiple",
        type=float,
        default=0.0,
        help="Maximum annualized revenue multiple for --mode for_sale (0 = no cap, e.g. 4.0).",
    )
    parser.add_argument(
        "--sort-by",
        default="",
        help=(
            "Sort order: leaderboard ('mrr_desc', 'revenue_30d_desc', 'revenue_total_desc', 'growth_desc') "
            "or for_sale ('multiple_asc', 'asking_asc', 'mrr_desc', 'margin_desc')."
        ),
    )
    parser.add_argument(
        "--slug",
        default="",
        help="Startup slug, name, or founder handle for --mode profile (e.g. 'stan', 'postiz').",
    )
    parser.add_argument(
        "--max-items",
        type=int,
        default=10,
        help="Maximum startups or M&A listings to return (1..100, default: 10).",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Bypass in-memory snapshot cache.",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def _make_cli_mode_loader(mode: str, max_items: int) -> Callable[[], dict[str, Any]]:
    fetch_cap = max(max_items * 2, 40)
    if mode == "leaderboard":

        def _load_lb() -> dict[str, Any]:
            started = time.monotonic()
            res = asyncio.run(
                trustmrr_scraper.scrape_trustmrr(
                    mode="leaderboard",
                    max_items=min(fetch_cap, 120),
                    concurrency=DEFAULT_SCRAPE_CONCURRENCY,
                )
            )
            return build_snapshot(
                leaderboard_records=res.get("records") or [],
                for_sale_records=[],
                elapsed_sec=time.monotonic() - started,
            )

        return _load_lb

    if mode == "for_sale":

        def _load_fs() -> dict[str, Any]:
            started = time.monotonic()
            res = asyncio.run(
                trustmrr_scraper.scrape_trustmrr(
                    mode="for_sale",
                    max_items=min(fetch_cap, 120),
                    concurrency=DEFAULT_SCRAPE_CONCURRENCY,
                )
            )
            return build_snapshot(
                leaderboard_records=[],
                for_sale_records=res.get("records") or [],
                elapsed_sec=time.monotonic() - started,
            )

        return _load_fs

    return default_snapshot_loader


def main(
    argv: list[str] | None = None,
    *,
    snapshot_loader: Callable[[], dict[str, Any]] | None = None,
    profile_fetcher: Callable[[str], dict[str, Any] | None] | None = None,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            snapshot_loader=snapshot_loader,
            profile_fetcher=profile_fetcher,
            use_cache=not args.no_cache,
        )

    effective_loader = (
        snapshot_loader
        if snapshot_loader is not None
        else _make_cli_mode_loader(args.mode, max(1, args.max_items))
    )
    runtime = MRRRadarRuntime(
        snapshot_loader=effective_loader,
        profile_fetcher=(
            profile_fetcher
            if profile_fetcher is not None
            else (default_profile_fetcher if snapshot_loader is None else None)
        ),
        use_cache=not args.no_cache,
        transport="cli",
    )
    if snapshot_loader is None:
        runtime._custom_loader = False

    try:
        if args.mode == "profile":
            if not args.slug:
                raise ValueError("`--slug` is required in --mode profile (e.g. '--slug stan').")
            data = runtime.get_startup_mrr_profile(slug=args.slug, fast_live_slug=True)
        elif args.mode == "for_sale":
            sort_by = args.sort_by or "multiple_asc"
            data = runtime.screen_saas_ma_deals(
                query=args.query,
                min_mrr_usd=args.min_mrr_usd,
                max_asking_usd=args.max_asking_usd,
                max_multiple=args.max_multiple,
                sort_by=sort_by,
                max_items=args.max_items,
                max_limit_cap=100,
            )
        else:
            sort_by = args.sort_by or "mrr_desc"
            data = runtime.get_verified_mrr_leaderboard(
                query=args.query,
                min_mrr_usd=args.min_mrr_usd,
                sort_by=sort_by,
                max_items=args.max_items,
                max_limit_cap=100,
            )
    except (ValueError, StartupNotFoundError, SnapshotWarmingError) as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(args.mode, data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `mrr-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())

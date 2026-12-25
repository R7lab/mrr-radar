"""Pure-HTTP async scraper & RSC parser for TrustMRR verified startup data.

Extracts structured verified MRR, 30-day & all-time revenue, M&A asking prices,
revenue multiples, profit margins, tech stacks, and founder X/Twitter leads from
TrustMRR's public Next.js RSC HTML pages and XML sitemaps with zero browser
overhead (optimized for 256MB Apify containers).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import math
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from typing import Any

import httpx
from bs4 import BeautifulSoup

logger = logging.getLogger("trustmrr.scraper")

BASE_URL = "https://trustmrr.com"
STARTUP_SITEMAP_URL = f"{BASE_URL}/startup-sitemap.xml"
SITEMAP_0_URL = f"{BASE_URL}/sitemap-0.xml"
HOME_URL = f"{BASE_URL}/"
ACQUIRE_URL = f"{BASE_URL}/acquire"
STARTUPS_INDEX_URL = f"{BASE_URL}/startups"

SUPPORTED_MODES = ("startups", "for_sale", "leaderboard")

# Priority order of verified leaderboard arrays embedded in TrustMRR home RSC.
LEADERBOARD_KEYS = (
    "mrr",
    "last30DaysRevenue",
    "allTimeRevenue",
    "growth",
    "traffic",
    "revenuePerVisitor",
)

# Verified public /acquire category & price-bracket HTML pages from sitemap-0.xml.
DEFAULT_ACQUIRE_PATHS = (
    "/acquire",
    "/acquire/saas",
    "/acquire/ai",
    "/acquire/micro-saas",
    "/acquire/mobile-apps",
    "/acquire/profitable",
    "/acquire/under-100k",
    "/acquire/under-50k",
    "/acquire/under-25k",
    "/acquire/under-10k",
    "/acquire/under-5k",
)

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

_RSC_PUSH_RE = re.compile(r"self\.__next_f\.push\(\[\s*1\s*,\s*")
_STARTUP_URL_RE = re.compile(r"https?://(?:www\.)?trustmrr\.com/startup/([a-zA-Z0-9_-]+)/?$")
_STARTUP_HREF_RE = re.compile(r"/startup/([a-zA-Z0-9_-]+)")
_OBJECT_ID_START_RE = re.compile(r'\{\s*"_id"\s*:\s*"[a-f0-9]{24}"')
_X_URL_RE = re.compile(r"https?://(?:www\.)?(?:x\.com|twitter\.com)/([A-Za-z0-9_]{1,30})")
_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


# ---------------------------------------------------------------------------
# Pure parsing & normalization helpers (100% offline testable)
# ---------------------------------------------------------------------------


def clean_rsc_value(value: Any) -> Any:
    """Normalize Next.js RSC sentinel strings (`$undefined`, `$L...`, `$D...`)."""
    if isinstance(value, str):
        if value == "$undefined":
            return None
        if value.startswith("$L") and len(value) <= 8:
            return None
        if value.startswith("$D") and len(value) >= 12:
            return value[2:]
        return value
    return value


def _to_float(value: Any, decimals: int | None = 2) -> float | None:
    value = clean_rsc_value(value)
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, decimals) if decimals is not None else num


def _to_int(value: Any) -> int | None:
    value = clean_rsc_value(value)
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return int(round(num))


def _to_str(value: Any) -> str | None:
    value = clean_rsc_value(value)
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


def _clean_handle(value: Any) -> str | None:
    text = _to_str(value)
    if not text:
        return None
    text = text.lstrip("@").strip()
    if "/" in text:
        match = _X_URL_RE.search(text)
        if match:
            text = match.group(1)
    return text or None


def extract_rsc_payload(html: str) -> str:
    """Decode and concatenate all Next.js RSC `self.__next_f.push([1, "..."])` chunks.

    Uses `json.JSONDecoder().raw_decode` directly on each string literal so
    escaped quotes, unicode escapes, newlines, and nested brackets never break.
    """
    if not html:
        return ""
    decoder = json.JSONDecoder()
    chunks: list[str] = []
    pos = 0
    while True:
        match = _RSC_PUSH_RE.search(html, pos)
        if not match:
            break
        start = match.end()
        if start < len(html) and html[start] == '"':
            try:
                decoded, end = decoder.raw_decode(html, start)
                if isinstance(decoded, str):
                    chunks.append(decoded)
                pos = end
                continue
            except json.JSONDecodeError:
                pass
        pos = match.end()
    return "".join(chunks)


def parse_sitemap_urls(xml_text: str) -> list[tuple[str, str | None]]:
    """Parse `<loc>` and optional `<lastmod>` entries from an XML sitemap."""
    if not xml_text:
        return []
    entries: list[tuple[str, str | None]] = []
    try:
        root = ET.fromstring(xml_text)
        for elem in root:
            loc: str | None = None
            lastmod: str | None = None
            for child in elem:
                tag = child.tag.rsplit("}", 1)[-1]
                if tag == "loc" and child.text:
                    loc = child.text.strip()
                elif tag == "lastmod" and child.text:
                    lastmod = child.text.strip()
            if loc:
                entries.append((loc, lastmod))
        if entries:
            return entries
    except ET.ParseError:
        pass

    # Regex fallback if XML contains malformed entities.
    for url_block in re.findall(r"<url>(.*?)</url>", xml_text, re.DOTALL):
        loc_m = re.search(r"<loc>(.*?)</loc>", url_block)
        mod_m = re.search(r"<lastmod>(.*?)</lastmod>", url_block)
        if loc_m:
            entries.append((loc_m.group(1).strip(), mod_m.group(1).strip() if mod_m else None))
    if not entries:
        for loc in re.findall(r"<loc>(.*?)</loc>", xml_text):
            entries.append((loc.strip(), None))
    return entries


def extract_slug_from_startup_url(url: str) -> str | None:
    """Extract startup slug from `https://trustmrr.com/startup/<slug>`."""
    match = _STARTUP_URL_RE.match(url.strip())
    return match.group(1) if match else None


def extract_slugs_from_index_html(html: str) -> list[str]:
    """Fallback slug extractor for `/startups` HTML index pages."""
    seen: set[str] = set()
    slugs: list[str] = []
    for slug in _STARTUP_HREF_RE.findall(html or ""):
        if slug not in seen:
            seen.add(slug)
            slugs.append(slug)
    return slugs


def _decode_json_array_after_key(rsc: str, key: str) -> list[dict[str, Any]]:
    """Decode a JSON array value of objects immediately following `"<key>":[`."""
    pattern = re.compile(rf'"{re.escape(key)}"\s*:\s*\[\s*\{{')
    decoder = json.JSONDecoder()
    for match in pattern.finditer(rsc):
        arr_start = rsc.find("[", match.start())
        if arr_start == -1:
            continue
        try:
            arr, _ = decoder.raw_decode(rsc, arr_start)
            if isinstance(arr, list) and arr and isinstance(arr[0], dict):
                return [item for item in arr if isinstance(item, dict)]
        except json.JSONDecodeError:
            continue
    return []


def extract_home_leaderboard_startups(
    html: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse TrustMRR home page RSC for all 6 verified leaderboards and featured deals.

    Returns:
        (leaderboard_startups, featured_for_sale_startups)
    """
    rsc = extract_rsc_payload(html)
    if not rsc:
        return [], []

    by_slug: dict[str, dict[str, Any]] = {}
    ordered_slugs: list[str] = []

    for list_key in LEADERBOARD_KEYS:
        items = _decode_json_array_after_key(rsc, list_key)
        for rank_idx, item in enumerate(items, start=1):
            slug = _to_str(item.get("slug"))
            if not slug:
                continue
            if slug not in by_slug:
                entry = dict(item)
                entry["_leaderboard_lists"] = [list_key]
                entry["_leaderboard_rank"] = rank_idx
                by_slug[slug] = entry
                ordered_slugs.append(slug)
            else:
                lists = by_slug[slug].setdefault("_leaderboard_lists", [])
                if list_key not in lists:
                    lists.append(list_key)

    featured_raw = _decode_json_array_after_key(rsc, "startups")
    featured_for_sale: list[dict[str, Any]] = []
    seen_featured: set[str] = set()
    for item in featured_raw:
        slug = _to_str(item.get("slug"))
        if not slug or slug in seen_featured:
            continue
        if item.get("askingPrice") or item.get("multiple") or item.get("cachedMultiple"):
            seen_featured.add(slug)
            copy = dict(item)
            copy.setdefault("onSale", True)
            featured_for_sale.append(copy)

    leaderboard_startups = [by_slug[s] for s in ordered_slugs]
    return leaderboard_startups, featured_for_sale


def extract_acquire_listings(html: str) -> list[dict[str, Any]]:
    """Parse `/acquire` and `/acquire/*` RSC payloads for for-sale startup listings."""
    rsc = extract_rsc_payload(html)
    if not rsc:
        return []

    decoder = json.JSONDecoder()
    listings: list[dict[str, Any]] = []
    seen: set[str] = set()

    for match in _OBJECT_ID_START_RE.finditer(rsc):
        try:
            obj, _ = decoder.raw_decode(rsc, match.start())
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        slug = _to_str(obj.get("slug"))
        if not slug or slug in seen:
            continue
        has_deal_signal = (
            obj.get("askingPrice") is not None
            or obj.get("multiple") is not None
            or obj.get("cachedMultiple") is not None
            or obj.get("onSale") is True
            or obj.get("firstListedForSaleAt") is not None
        )
        if not has_deal_signal:
            continue
        seen.add(slug)
        copy = dict(obj)
        copy.setdefault("onSale", True)
        listings.append(copy)

    return listings


def extract_category_startups(html: str) -> list[dict[str, Any]]:
    """Parse `/category/*` RSC payloads for startup summaries."""
    rsc = extract_rsc_payload(html)
    if not rsc:
        return []

    decoder = json.JSONDecoder()
    items: list[dict[str, Any]] = []
    seen: set[str] = set()

    for match in _OBJECT_ID_START_RE.finditer(rsc):
        try:
            obj, _ = decoder.raw_decode(rsc, match.start())
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        slug = _to_str(obj.get("slug"))
        if not slug or slug in seen or not obj.get("name"):
            continue
        seen.add(slug)
        items.append(obj)

    return items


def _extract_startup_from_html_fallback(html: str, slug: str) -> dict[str, Any] | None:
    """BeautifulSoup fallback extractor using Schema.org JSON-LD and meta tags."""
    soup = BeautifulSoup(html, "html.parser")
    name: str | None = None
    description: str | None = None
    website: str | None = None
    founded_date: str | None = None
    x_handle: str | None = None

    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw_text = script.string or script.get_text()
        if not raw_text:
            continue
        try:
            ld = json.loads(raw_text)
        except json.JSONDecodeError:
            continue
        nodes = ld.get("@graph", [ld]) if isinstance(ld, dict) else (ld if isinstance(ld, list) else [])
        for node in nodes:
            if not isinstance(node, dict):
                continue
            node_type = node.get("@type")
            if node_type in ("Organization", "SoftwareApplication", "Product"):
                name = name or _to_str(node.get("name"))
                description = description or _to_str(node.get("description"))
                url_val = _to_str(node.get("url"))
                if url_val and "trustmrr.com" not in url_val:
                    website = website or url_val
                founded_date = founded_date or _to_str(node.get("foundingDate"))
                same_as = node.get("sameAs")
                same_as_list = same_as if isinstance(same_as, list) else ([same_as] if same_as else [])
                for link in same_as_list:
                    if isinstance(link, str) and not x_handle:
                        m = _X_URL_RE.search(link)
                        if m:
                            x_handle = m.group(1)
            elif node_type == "WebPage":
                raw_title = _to_str(node.get("name"))
                if raw_title and not name:
                    name = re.sub(r"\s+verified startup revenue$", "", raw_title, flags=re.IGNORECASE)
                description = description or _to_str(node.get("description"))

    if not name:
        og_title = soup.find("meta", attrs={"property": "og:title"})
        if og_title and og_title.get("content"):
            name = re.sub(
                r"\s*(?:-|\|)?\s*(?:verified startup revenue|TrustMRR).*$",
                "",
                str(og_title["content"]).strip(),
                flags=re.IGNORECASE,
            ).strip()
    if not description:
        meta_desc = soup.find("meta", attrs={"name": "description"})
        if meta_desc and meta_desc.get("content"):
            description = str(meta_desc["content"]).strip()

    if not name:
        return None
    return {
        "slug": slug,
        "name": name,
        "description": description,
        "website": website,
        "foundedDate": founded_date,
        "xHandle": x_handle,
    }


def extract_startup_detail(html: str, slug: str) -> dict[str, Any] | None:
    """Extract the full verified startup JSON object from `/startup/<slug>` HTML.

    Prefers the richest Next.js RSC startup document (58-101 fields) and falls
    back to BeautifulSoup Schema.org JSON-LD / meta tag parsing when RSC is absent.
    """
    if not html:
        return None

    rsc = extract_rsc_payload(html)
    if rsc:
        decoder = json.JSONDecoder()
        candidates: list[dict[str, Any]] = []
        seen_positions: set[int] = set()

        # Fast primary scan: decode Mongo-backed startup documents directly from `{"_id":"<24hex>"`.
        for match in _OBJECT_ID_START_RE.finditer(rsc):
            start = match.start()
            if start in seen_positions:
                continue
            try:
                obj, _ = decoder.raw_decode(rsc, start)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict) and obj.get("slug"):
                seen_positions.add(start)
                candidates.append(obj)

        # Fallback backward scan from `"slug":"<slug>"` for payloads without a 24-hex `_id`.
        if not any(c.get("slug") == slug for c in candidates):
            slug_re = re.compile(rf'"slug"\s*:\s*"{re.escape(slug)}"')
            for m in slug_re.finditer(rsc):
                pos = m.start()
                search_start = max(0, pos - 12000)
                for brace_pos in range(pos, search_start - 1, -1):
                    if rsc[brace_pos] != "{" or brace_pos in seen_positions:
                        continue
                    try:
                        obj, end = decoder.raw_decode(rsc, brace_pos)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(obj, dict) and obj.get("slug") == slug and end > pos:
                        seen_positions.add(brace_pos)
                        candidates.append(obj)
                        break

        # Prefer exact slug match with verified revenue/name fields; pick the richest object.
        exact_rich = [
            c
            for c in candidates
            if c.get("slug") == slug
            and (
                "name" in c
                or "currentMrr" in c
                or "currentTotalRevenue" in c
                or "currentLast30DaysRevenue" in c
            )
        ]
        if exact_rich:
            exact_rich.sort(key=lambda d: len(d), reverse=True)
            return exact_rich[0]

        any_rich = [
            c
            for c in candidates
            if "_id" in c
            and (
                "name" in c
                or "currentMrr" in c
                or "currentTotalRevenue" in c
                or "currentLast30DaysRevenue" in c
            )
        ]
        if any_rich:
            any_rich.sort(key=lambda d: len(d), reverse=True)
            return any_rich[0]

    return _extract_startup_from_html_fallback(html, slug)


def normalize_startup_record(
    raw: dict[str, Any],
    *,
    source_mode: str,
    summary: dict[str, Any] | None = None,
    leaderboard_lists: list[str] | None = None,
    scraped_at: str | None = None,
) -> dict[str, Any]:
    """Normalize merged TrustMRR summary + detail dicts into the Actor output schema."""
    merged: dict[str, Any] = {}
    if summary:
        for k, v in summary.items():
            if not k.startswith("_"):
                cleaned = clean_rsc_value(v)
                if cleaned is not None:
                    merged[k] = cleaned
    for k, v in raw.items():
        if not k.startswith("_"):
            cleaned = clean_rsc_value(v)
            if cleaned is not None or k not in merged:
                merged[k] = cleaned

    # Explicit boolean `onSale` from detail page overrides stale summary flags.
    if isinstance(raw.get("onSale"), bool):
        merged["onSale"] = raw["onSale"]

    slug = _to_str(merged.get("slug")) or ""
    name = _to_str(merged.get("name")) or slug

    mrr_usd = _to_float(merged.get("currentMrr"), decimals=2)
    total_revenue_usd = _to_float(merged.get("currentTotalRevenue"), decimals=2)
    last_30d_revenue_usd = _to_float(merged.get("currentLast30DaysRevenue"), decimals=2)

    annualized_revenue_usd: float | None = None
    if last_30d_revenue_usd is not None and last_30d_revenue_usd > 0:
        annualized_revenue_usd = round(last_30d_revenue_usd * 12.0, 2)
    elif mrr_usd is not None and mrr_usd > 0:
        annualized_revenue_usd = round(mrr_usd * 12.0, 2)

    trending = merged.get("trendingBaseline")
    trending_dict = trending if isinstance(trending, dict) else {}
    growth_30d_pct = _to_float(
        merged.get("cachedGrowth30d")
        if merged.get("cachedGrowth30d") is not None
        else (
            merged.get("growth30d")
            if merged.get("growth30d") is not None
            else trending_dict.get("growth30d")
        ),
        decimals=2,
    )
    growth_mrr_30d_pct = _to_float(
        merged.get("cachedGrowthMRR30d")
        if merged.get("cachedGrowthMRR30d") is not None
        else trending_dict.get("growthMRR30d"),
        decimals=2,
    )

    raw_asking_price = _to_float(merged.get("askingPrice"), decimals=2)
    if isinstance(merged.get("onSale"), bool):
        for_sale = merged["onSale"]
    else:
        for_sale = bool(source_mode == "for_sale" and raw_asking_price and raw_asking_price > 0)

    asking_price_usd = raw_asking_price if (for_sale and raw_asking_price and raw_asking_price > 0) else None

    revenue_multiple: float | None = None
    if for_sale and asking_price_usd is not None and asking_price_usd > 0:
        reported_mult = _to_float(
            merged.get("multiple")
            if merged.get("multiple") is not None
            else merged.get("cachedMultiple"),
            decimals=2,
        )
        if reported_mult is not None and reported_mult > 0:
            revenue_multiple = reported_mult
        elif annualized_revenue_usd is not None and annualized_revenue_usd > 0:
            revenue_multiple = round(asking_price_usd / annualized_revenue_usd, 2)

    founder_obj = merged.get("founder") if isinstance(merged.get("founder"), dict) else {}
    founder_handle = _clean_handle(merged.get("xHandle") or founder_obj.get("handle"))
    founder_name = _to_str(merged.get("xFounderName") or founder_obj.get("name"))
    founder_followers = _to_int(
        merged.get("xFollowerCount")
        if merged.get("xFollowerCount") is not None
        else founder_obj.get("followersCount")
    )

    raw_tech = merged.get("techStack")
    tech_stack: list[str] = []
    if isinstance(raw_tech, list):
        seen_tech: set[str] = set()
        for entry in raw_tech:
            slug_val = _to_str(entry.get("slug")) if isinstance(entry, dict) else _to_str(entry)
            if slug_val and slug_val not in seen_tech:
                seen_tech.add(slug_val)
                tech_stack.append(slug_val)

    lb_lists = list(leaderboard_lists) if leaderboard_lists else []
    if not lb_lists and summary and isinstance(summary.get("_leaderboard_lists"), list):
        lb_lists = list(summary["_leaderboard_lists"])

    category = _to_str(merged.get("userCategory")) or _to_str(merged.get("category"))
    business_type = _to_str(merged.get("category"))
    website_url = _to_str(merged.get("website"))
    trustmrr_url = f"{BASE_URL}/startup/{slug}" if slug else BASE_URL

    offer_count = _to_int(
        merged.get("offerCount")
        if merged.get("offerCount") is not None
        else merged.get("cachedOfferCount")
    )
    unique_pageviews = _to_int(
        merged.get("pageviewCount")
        if merged.get("pageviewCount") is not None
        else merged.get("cachedUniquePageviews")
    )

    return {
        "name": name,
        "slug": slug,
        "mrr_usd": mrr_usd,
        "total_revenue_usd": total_revenue_usd,
        "last_30d_revenue_usd": last_30d_revenue_usd,
        "annualized_revenue_usd": annualized_revenue_usd,
        "growth_30d_pct": growth_30d_pct,
        "growth_mrr_30d_pct": growth_mrr_30d_pct,
        "for_sale": for_sale,
        "asking_price_usd": asking_price_usd,
        "revenue_multiple": revenue_multiple,
        "profit_margin_30d_pct": _to_float(merged.get("profitMarginLast30Days"), decimals=2),
        "active_subscriptions": _to_int(merged.get("currentActiveSubscriptions")),
        "founder_handle": founder_handle,
        "founder_name": founder_name,
        "founder_followers": founder_followers,
        "founder_x_url": f"https://x.com/{founder_handle}" if founder_handle else None,
        "founder_trustmrr_url": f"{BASE_URL}/founder/{founder_handle}" if founder_handle else None,
        "website_url": website_url,
        "trustmrr_url": trustmrr_url,
        "description": _to_str(merged.get("description")),
        "category": category,
        "business_type": business_type,
        "target_audience": _to_str(merged.get("targetAudience")),
        "payment_provider": _to_str(merged.get("paymentProvider")),
        "country": _to_str(merged.get("country")),
        "founded_date": _to_str(merged.get("foundedDate")),
        "rank": _to_int(
            merged.get("rank") if merged.get("rank") is not None else merged.get("cachedRank")
        ),
        "domain_rating": _to_int(merged.get("ahrefsDomainRating")),
        "offer_count": offer_count,
        "unique_pageviews": unique_pageviews,
        "first_listed_for_sale_at": _to_str(merged.get("firstListedForSaleAt")) if for_sale else None,
        "listing_tier": _to_str(merged.get("listingTier")) if for_sale else None,
        "seller_message": _to_str(merged.get("sellerMessage")) if for_sale else None,
        "stealth_mode": bool(merged.get("stealthMode", False)),
        "is_merchant_of_record": bool(merged.get("isMerchantOfRecord", False)),
        "api_key_expired": bool(merged.get("apiKeyExpired", False)),
        "tech_stack": tech_stack,
        "leaderboard_lists": lb_lists,
        "startup_id": _to_str(merged.get("_id")),
        "revenue_last_synced_at": _to_str(merged.get("revenueLastSyncedAt")),
        "mrr_last_synced_at": _to_str(merged.get("mrrLastSyncedAt")),
        "source_mode": source_mode,
        "scraped_at": scraped_at or datetime.now(timezone.utc).isoformat(),
    }


def matches_filters(
    record: dict[str, Any],
    *,
    min_mrr_usd: float = 0.0,
    max_multiple: float = 0.0,
    query: str = "",
    require_for_sale: bool = False,
) -> bool:
    """Return True if a normalized startup record satisfies all user filters."""
    if require_for_sale and not record.get("for_sale"):
        return False

    if min_mrr_usd > 0:
        mrr = record.get("mrr_usd")
        if mrr is None or mrr < min_mrr_usd:
            return False

    if max_multiple > 0:
        mult = record.get("revenue_multiple")
        if mult is None or mult <= 0 or mult > max_multiple:
            return False

    cleaned_query = (query or "").strip().lower()
    if cleaned_query:
        tokens = [tok for tok in cleaned_query.split() if tok]
        haystack_parts = [
            record.get("name") or "",
            record.get("slug") or "",
            record.get("description") or "",
            record.get("category") or "",
            record.get("business_type") or "",
            record.get("target_audience") or "",
            record.get("payment_provider") or "",
            record.get("founder_handle") or "",
            record.get("founder_name") or "",
            record.get("website_url") or "",
            record.get("seller_message") or "",
            " ".join(record.get("tech_stack") or []),
        ]
        haystack = " ".join(haystack_parts).lower()
        if not all(tok in haystack for tok in tokens):
            return False

    return True


def _summary_preliminary_multiple(summary: dict[str, Any]) -> float | None:
    """Estimate revenue multiple from an `/acquire` summary dict before enrichment."""
    reported = _to_float(
        summary.get("multiple")
        if summary.get("multiple") is not None
        else summary.get("cachedMultiple"),
        decimals=4,
    )
    if reported is not None and reported > 0:
        return reported
    asking = _to_float(summary.get("askingPrice"), decimals=2)
    rev30 = _to_float(summary.get("currentLast30DaysRevenue"), decimals=2)
    if asking and asking > 0 and rev30 and rev30 > 0:
        return asking / (rev30 * 12.0)
    return None


def _summary_matches_query_hint(summary: dict[str, Any], query: str) -> bool:
    """Fast heuristic check whether a summary object already matches `query`."""
    cleaned = (query or "").strip().lower()
    if not cleaned:
        return True
    tokens = [tok for tok in cleaned.split() if tok]
    founder = summary.get("founder") if isinstance(summary.get("founder"), dict) else {}
    haystack = " ".join(
        str(x)
        for x in (
            summary.get("name") or "",
            summary.get("slug") or "",
            summary.get("description") or "",
            summary.get("userCategory") or "",
            summary.get("category") or "",
            summary.get("paymentProvider") or "",
            summary.get("xHandle") or "",
            summary.get("xFounderName") or "",
            founder.get("handle") or "",
            founder.get("name") or "",
        )
    ).lower()
    return all(tok in haystack for tok in tokens)


# ---------------------------------------------------------------------------
# Async HTTP fetching & orchestration
# ---------------------------------------------------------------------------


class _RateLimitState:
    """Shared lightweight cooldown coordinator for polite HTTP 429 handling."""

    def __init__(self) -> None:
        self.cooldown_until: float = 0.0

    def trigger(self, delay: float) -> None:
        target = time.monotonic() + min(max(delay, 0.2), 10.0)
        if target > self.cooldown_until:
            self.cooldown_until = target

    async def wait_if_needed(self) -> None:
        remaining = self.cooldown_until - time.monotonic()
        if remaining > 0:
            await asyncio.sleep(min(remaining, 10.0))


async def fetch_text(
    client: httpx.AsyncClient,
    url: str,
    semaphore: asyncio.Semaphore,
    *,
    rate_limit: _RateLimitState | None = None,
    max_retries: int = 3,
) -> str | None:
    """Fetch a public URL with bounded concurrency and retry on transient errors."""
    for attempt in range(max_retries):
        if rate_limit is not None:
            await rate_limit.wait_if_needed()
        async with semaphore:
            if rate_limit is not None:
                await rate_limit.wait_if_needed()
            try:
                response = await client.get(url)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt + 1 >= max_retries:
                    logger.warning("HTTP error fetching %s: %s", url, exc)
                    return None
                delay = 0.5 * (2**attempt)
            else:
                if response.status_code == 200:
                    return response.text
                if response.status_code not in _RETRYABLE_STATUS_CODES:
                    logger.debug("Non-200 status %d for %s", response.status_code, url)
                    return None
                if attempt + 1 >= max_retries:
                    logger.warning("Retryable status %d persisted for %s", response.status_code, url)
                    return None
                retry_after = response.headers.get("Retry-After")
                try:
                    delay = float(retry_after) if retry_after else (1.5 * (2**attempt) if response.status_code == 429 else 0.6 * (2**attempt))
                except ValueError:
                    delay = 1.5 * (2**attempt) if response.status_code == 429 else 0.6 * (2**attempt)
                if response.status_code == 429 and rate_limit is not None:
                    rate_limit.trigger(delay)
        await asyncio.sleep(min(delay, 10.0))
    return None


async def _fetch_and_parse_detail(
    client: httpx.AsyncClient,
    slug: str,
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
) -> tuple[str, dict[str, Any] | None]:
    html = await fetch_text(client, f"{BASE_URL}/startup/{slug}", semaphore, rate_limit=rate_limit)
    if not html:
        return slug, None
    detail = extract_startup_detail(html, slug)
    return slug, detail


async def _discover_sitemap_subpages(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
) -> tuple[list[str], list[str]]:
    """Return `(acquire_urls, category_urls)` discovered from `sitemap-0.xml`."""
    xml_text = await fetch_text(client, SITEMAP_0_URL, semaphore, rate_limit=rate_limit)
    acquire_urls: list[str] = [f"{BASE_URL}{p}" for p in DEFAULT_ACQUIRE_PATHS]
    category_urls: list[str] = []
    if not xml_text:
        return acquire_urls, category_urls

    seen_acq = set(acquire_urls)
    seen_cat: set[str] = set()
    for loc, _ in parse_sitemap_urls(xml_text):
        if "/acquire/" in loc and loc not in seen_acq:
            seen_acq.add(loc)
            acquire_urls.append(loc)
        elif "/category/" in loc and loc not in seen_cat:
            seen_cat.add(loc)
            category_urls.append(loc)
    return acquire_urls, category_urls


async def _enrich_candidates(
    client: httpx.AsyncClient,
    candidates: list[tuple[str, dict[str, Any] | None]],
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
    *,
    source_mode: str,
    max_items: int,
    min_mrr_usd: float,
    max_multiple: float,
    query: str,
    require_for_sale: bool,
    concurrency: int,
    max_scan: int,
    scraped_at: str,
) -> tuple[list[dict[str, Any]], int]:
    """Enrich candidate slugs in bounded batches until `max_items` matches are found."""
    records: list[dict[str, Any]] = []
    seen_slugs: set[str] = set()
    scanned = 0
    batch_size = max(concurrency * 2, 10)

    for offset in range(0, min(len(candidates), max_scan), batch_size):
        if len(records) >= max_items:
            break
        remaining_needed = max_items - len(records)
        # When no strict post-fetch filters are active, don't over-fetch beyond needed + small buffer.
        has_post_filter = bool(min_mrr_usd > 0 or max_multiple > 0 or query.strip() or require_for_sale)
        slice_size = batch_size if has_post_filter else min(batch_size, remaining_needed + 2)
        batch = candidates[offset : offset + slice_size]

        tasks = [_fetch_and_parse_detail(client, slug, semaphore, rate_limit) for slug, _ in batch]
        results = await asyncio.gather(*tasks)

        for (slug, summary), (_, detail) in zip(batch, results):
            scanned += 1
            if slug in seen_slugs:
                continue
            raw_source = detail or summary
            if not raw_source:
                continue
            record = normalize_startup_record(
                raw_source,
                source_mode=source_mode,
                summary=summary,
                scraped_at=scraped_at,
            )
            if not record["slug"] or record["slug"] in seen_slugs:
                continue
            if matches_filters(
                record,
                min_mrr_usd=min_mrr_usd,
                max_multiple=max_multiple,
                query=query,
                require_for_sale=require_for_sale,
            ):
                seen_slugs.add(record["slug"])
                records.append(record)
                if len(records) >= max_items:
                    break

    return records, scanned


async def scrape_trustmrr(
    *,
    mode: str = "leaderboard",
    max_items: int = 50,
    min_mrr_usd: float = 0.0,
    max_multiple: float = 0.0,
    query: str = "",
    concurrency: int = 6,
) -> dict[str, Any]:
    """Run the TrustMRR scraper in `leaderboard`, `for_sale`, or `startups` mode."""
    normalized_mode = (mode or "leaderboard").strip().lower()
    if normalized_mode not in SUPPORTED_MODES:
        raise ValueError(f"Unsupported mode {mode!r}. Expected one of {SUPPORTED_MODES}.")

    max_items = max(1, min(int(max_items), 2000))
    min_mrr_usd = max(0.0, float(min_mrr_usd or 0.0))
    max_multiple = max(0.0, float(max_multiple or 0.0))
    query = (query or "").strip()
    concurrency = max(1, min(int(concurrency or 6), 15))

    started = time.monotonic()
    scraped_at = datetime.now(timezone.utc).isoformat()
    semaphore = asyncio.Semaphore(concurrency)
    rate_limit = _RateLimitState()
    limits = httpx.Limits(
        max_connections=concurrency + 4,
        max_keepalive_connections=concurrency,
    )
    timeout = httpx.Timeout(20.0, connect=10.0)

    async with httpx.AsyncClient(
        headers=DEFAULT_HEADERS,
        follow_redirects=True,
        timeout=timeout,
        limits=limits,
    ) as client:
        if normalized_mode == "leaderboard":
            records, meta = await _run_leaderboard_mode(
                client,
                semaphore,
                rate_limit,
                max_items=max_items,
                min_mrr_usd=min_mrr_usd,
                max_multiple=max_multiple,
                query=query,
                concurrency=concurrency,
                scraped_at=scraped_at,
            )
        elif normalized_mode == "for_sale":
            records, meta = await _run_for_sale_mode(
                client,
                semaphore,
                rate_limit,
                max_items=max_items,
                min_mrr_usd=min_mrr_usd,
                max_multiple=max_multiple,
                query=query,
                concurrency=concurrency,
                scraped_at=scraped_at,
            )
        else:
            records, meta = await _run_startups_mode(
                client,
                semaphore,
                rate_limit,
                max_items=max_items,
                min_mrr_usd=min_mrr_usd,
                max_multiple=max_multiple,
                query=query,
                concurrency=concurrency,
                scraped_at=scraped_at,
            )

    elapsed = round(time.monotonic() - started, 2)
    return {
        "mode": normalized_mode,
        "count": len(records),
        "elapsed_sec": elapsed,
        "meta": meta,
        "records": records,
    }


async def _run_leaderboard_mode(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
    *,
    max_items: int,
    min_mrr_usd: float,
    max_multiple: float,
    query: str,
    concurrency: int,
    scraped_at: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    home_html = await fetch_text(client, HOME_URL, semaphore, rate_limit=rate_limit)
    if not home_html:
        return [], {"candidates_discovered": 0, "pages_enriched": 0}

    lb_items, featured_deals = extract_home_leaderboard_startups(home_html)
    seen: set[str] = {item["slug"] for item in lb_items if item.get("slug")}
    all_summaries: list[dict[str, Any]] = list(lb_items)

    # If filtering by maxMultiple, featured for-sale startups on home are prime candidates.
    if max_multiple > 0:
        for deal in featured_deals:
            slug = _to_str(deal.get("slug"))
            if slug and slug not in seen:
                seen.add(slug)
                all_summaries.append(deal)

    # If user requests more items than the ~242 home leaderboard startups (or filters narrow heavily),
    # augment from public /category/* pages discovered in sitemap-0.xml.
    if max_items > len(all_summaries) or (query and len(all_summaries) < max_items * 2):
        _, category_urls = await _discover_sitemap_subpages(client, semaphore, rate_limit)
        cat_pages_to_fetch = category_urls[:20] if max_items > len(all_summaries) else category_urls[:8]
        cat_htmls = await asyncio.gather(
            *(fetch_text(client, url, semaphore, rate_limit=rate_limit) for url in cat_pages_to_fetch)
        )
        for cat_html in cat_htmls:
            if not cat_html:
                continue
            for item in extract_category_startups(cat_html):
                slug = _to_str(item.get("slug"))
                if slug and slug not in seen:
                    seen.add(slug)
                    all_summaries.append(item)

    # Pre-filter candidates using verified fields already present in leaderboard RSC.
    filtered_summaries: list[dict[str, Any]] = []
    for item in all_summaries:
        if min_mrr_usd > 0:
            summary_mrr = _to_float(item.get("currentMrr"), decimals=2)
            if summary_mrr is not None and summary_mrr < min_mrr_usd:
                continue
        if max_multiple > 0 and item.get("onSale") is False:
            continue
        filtered_summaries.append(item)

    # Prioritize candidates already matching query text in summary fields.
    if query:
        matched_hint = [s for s in filtered_summaries if _summary_matches_query_hint(s, query)]
        unmatched_hint = [s for s in filtered_summaries if not _summary_matches_query_hint(s, query)]
        ordered = matched_hint + unmatched_hint
    else:
        ordered = filtered_summaries

    candidates = [(str(item["slug"]), item) for item in ordered if item.get("slug")]
    max_scan = min(len(candidates), max(max_items * 4, 260))

    records, scanned = await _enrich_candidates(
        client,
        candidates,
        semaphore,
        rate_limit,
        source_mode="leaderboard",
        max_items=max_items,
        min_mrr_usd=min_mrr_usd,
        max_multiple=max_multiple,
        query=query,
        require_for_sale=False,
        concurrency=concurrency,
        max_scan=max_scan,
        scraped_at=scraped_at,
    )
    return records, {
        "candidates_discovered": len(all_summaries),
        "candidates_after_prefilter": len(candidates),
        "pages_enriched": scanned,
    }


async def _run_for_sale_mode(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
    *,
    max_items: int,
    min_mrr_usd: float,
    max_multiple: float,
    query: str,
    concurrency: int,
    scraped_at: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    by_slug: dict[str, dict[str, Any]] = {}
    ordered_slugs: list[str] = []

    def _add_listings(items: list[dict[str, Any]]) -> None:
        for item in items:
            slug = _to_str(item.get("slug"))
            if not slug:
                continue
            if slug not in by_slug:
                by_slug[slug] = item
                ordered_slugs.append(slug)

    # 1. Always fetch /acquire first.
    acquire_html = await fetch_text(client, ACQUIRE_URL, semaphore, rate_limit=rate_limit)
    if acquire_html:
        _add_listings(extract_acquire_listings(acquire_html))

    # 2. Fetch public /acquire/* category & price-bracket pages when more candidates are needed.
    need_more = (
        len(ordered_slugs) < max_items
        or min_mrr_usd > 0
        or max_multiple > 0
        or bool(query)
    )
    category_urls: list[str] = []
    if need_more:
        acquire_urls, category_urls = await _discover_sitemap_subpages(client, semaphore, rate_limit)
        extra_acquire_urls = [u for u in acquire_urls if u.rstrip("/") != ACQUIRE_URL]
        html_pages = await asyncio.gather(
            *(fetch_text(client, url, semaphore, rate_limit=rate_limit) for url in extra_acquire_urls)
        )
        for page_html in html_pages:
            if page_html:
                _add_listings(extract_acquire_listings(page_html))

    # 3. If still short of max_items (e.g., maxItems > ~190), scan public /category/* pages for onSale=true listings.
    if len(ordered_slugs) < max_items and category_urls:
        cat_htmls = await asyncio.gather(
            *(fetch_text(client, url, semaphore, rate_limit=rate_limit) for url in category_urls)
        )
        for cat_html in cat_htmls:
            if not cat_html:
                continue
            on_sale_items = [
                item for item in extract_category_startups(cat_html) if item.get("onSale") is True
            ]
            _add_listings(on_sale_items)

    # Pre-filter by maxMultiple using the verified multiple already present on /acquire* cards.
    summaries = [by_slug[s] for s in ordered_slugs]
    prefiltered: list[dict[str, Any]] = []
    for item in summaries:
        if max_multiple > 0:
            est_mult = _summary_preliminary_multiple(item)
            # Allow a tiny tolerance (0.05x) before detail-page verification.
            if est_mult is not None and est_mult > max_multiple + 0.05:
                continue
        prefiltered.append(item)

    if query:
        matched_hint = [s for s in prefiltered if _summary_matches_query_hint(s, query)]
        unmatched_hint = [s for s in prefiltered if not _summary_matches_query_hint(s, query)]
        ordered = matched_hint + unmatched_hint
    else:
        ordered = prefiltered

    candidates = [(str(item["slug"]), item) for item in ordered if item.get("slug")]
    max_scan = min(len(candidates), max(max_items * 5, 250))

    records, scanned = await _enrich_candidates(
        client,
        candidates,
        semaphore,
        rate_limit,
        source_mode="for_sale",
        max_items=max_items,
        min_mrr_usd=min_mrr_usd,
        max_multiple=max_multiple,
        query=query,
        require_for_sale=True,
        concurrency=concurrency,
        max_scan=max_scan,
        scraped_at=scraped_at,
    )
    return records, {
        "candidates_discovered": len(ordered_slugs),
        "candidates_after_prefilter": len(candidates),
        "pages_enriched": scanned,
    }


async def _run_startups_mode(
    client: httpx.AsyncClient,
    semaphore: asyncio.Semaphore,
    rate_limit: _RateLimitState,
    *,
    max_items: int,
    min_mrr_usd: float,
    max_multiple: float,
    query: str,
    concurrency: int,
    scraped_at: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    sitemap_xml = await fetch_text(client, STARTUP_SITEMAP_URL, semaphore, rate_limit=rate_limit)
    slugs: list[str] = []
    if sitemap_xml:
        seen: set[str] = set()
        for loc, _ in parse_sitemap_urls(sitemap_xml):
            slug = extract_slug_from_startup_url(loc)
            if slug and slug not in seen:
                seen.add(slug)
                slugs.append(slug)

    if not slugs:
        index_html = await fetch_text(client, STARTUPS_INDEX_URL, semaphore, rate_limit=rate_limit)
        if index_html:
            slugs = extract_slugs_from_index_html(index_html)

    if not slugs:
        return [], {"sitemap_slugs": 0, "pages_enriched": 0}

    # Prioritize slugs directly matching query tokens before scanning general sitemap entries.
    if query:
        tokens = [tok for tok in query.lower().split() if tok]
        slug_matches = [s for s in slugs if any(tok in s.lower() for tok in tokens)]
        slug_rest = [s for s in slugs if not any(tok in s.lower() for tok in tokens)]
        ordered_slugs = slug_matches + slug_rest
    else:
        ordered_slugs = slugs

    candidates: list[tuple[str, dict[str, Any] | None]] = [(s, None) for s in ordered_slugs]
    has_filters = bool(min_mrr_usd > 0 or max_multiple > 0 or query)
    max_scan = (
        min(len(candidates), max(max_items * 20, 400))
        if has_filters
        else min(len(candidates), max_items + 50)
    )

    records, scanned = await _enrich_candidates(
        client,
        candidates,
        semaphore,
        rate_limit,
        source_mode="startups",
        max_items=max_items,
        min_mrr_usd=min_mrr_usd,
        max_multiple=max_multiple,
        query=query,
        require_for_sale=False,
        concurrency=concurrency,
        max_scan=max_scan,
        scraped_at=scraped_at,
    )
    return records, {
        "sitemap_slugs": len(slugs),
        "pages_enriched": scanned,
    }


# ---------------------------------------------------------------------------
# Standalone CLI runner for quick local smoke testing
# ---------------------------------------------------------------------------


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="TrustMRR Verified Startup Revenue, M&A Multiples & Founder Lead Extractor CLI"
    )
    parser.add_argument(
        "mode",
        nargs="?",
        default="leaderboard",
        choices=SUPPORTED_MODES,
        help="Extraction mode: leaderboard, for_sale, or startups",
    )
    parser.add_argument("--max-items", type=int, default=10, help="Maximum startups to extract")
    parser.add_argument("--min-mrr-usd", type=float, default=0.0, help="Minimum verified MRR (USD)")
    parser.add_argument(
        "--max-multiple",
        type=float,
        default=0.0,
        help="Max asking_price / annual_revenue multiple (0 = no limit)",
    )
    parser.add_argument("--query", type=str, default="", help="Optional keyword filter")
    parser.add_argument("--concurrency", type=int, default=6, help="HTTP concurrency (1-15)")
    parser.add_argument(
        "--pretty",
        action="store_true",
        help="Pretty-print full JSON output",
    )
    return parser


def main_cli() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    args = _build_arg_parser().parse_args()
    result = asyncio.run(
        scrape_trustmrr(
            mode=args.mode,
            max_items=args.max_items,
            min_mrr_usd=args.min_mrr_usd,
            max_multiple=args.max_multiple,
            query=args.query,
            concurrency=args.concurrency,
        )
    )
    indent = 2 if args.pretty else None
    print(json.dumps(result, indent=indent, ensure_ascii=False))


if __name__ == "__main__":
    main_cli()

"""Deterministic offline unit tests for MRR-Radar engine, CLI, and MCP 2025-03-26 stdio server."""

from __future__ import annotations

import io
import json
import unittest
from datetime import datetime, timezone
from typing import Any

import mrr_radar
import trustmrr_scraper


SAMPLE_LEADERBOARD_RECORDS: list[dict[str, Any]] = [
    {
        "name": "Stan",
        "slug": "stan",
        "mrr_usd": 3569654.22,
        "last_30d_revenue_usd": 2844651.95,
        "total_revenue_usd": 76627685.07,
        "annualized_revenue_usd": 34135823.4,
        "growth_30d_pct": -7.6,
        "growth_mrr_30d_pct": 0.43,
        "for_sale": False,
        "asking_price_usd": None,
        "revenue_multiple": None,
        "profit_margin_30d_pct": None,
        "active_subscriptions": 101590,
        "payment_provider": "stripe",
        "category": "Content Creation",
        "description": "Stan enables creators to monetize digital products.",
        "country": "US",
        "founder_handle": "vitaliidodonov",
        "founder_name": "Vitalii Dodonov",
        "founder_followers": 15595,
        "founder_x_url": "https://x.com/vitaliidodonov",
        "website_url": "https://stan.store",
        "trustmrr_url": "https://trustmrr.com/startup/stan",
        "rank": 3,
        "tech_stack": ["nextjs", "stripe"],
        "leaderboard_lists": ["mrr", "last30DaysRevenue", "allTimeRevenue"],
    },
    {
        "name": "Postiz",
        "slug": "postiz",
        "mrr_usd": 42000.0,
        "last_30d_revenue_usd": 45000.0,
        "total_revenue_usd": 620000.0,
        "annualized_revenue_usd": 540000.0,
        "growth_30d_pct": 24.5,
        "growth_mrr_30d_pct": 18.2,
        "for_sale": False,
        "asking_price_usd": None,
        "revenue_multiple": None,
        "profit_margin_30d_pct": 82.0,
        "active_subscriptions": 1900,
        "payment_provider": "stripe",
        "category": "Artificial Intelligence",
        "description": "Open-source AI social media scheduling suite.",
        "country": "IL",
        "founder_handle": "nevodavid",
        "founder_name": "Nevo David",
        "founder_followers": 42000,
        "founder_x_url": "https://x.com/nevodavid",
        "website_url": "https://postiz.com",
        "trustmrr_url": "https://trustmrr.com/startup/postiz",
        "rank": 19,
        "tech_stack": ["typescript", "prisma", "nextjs"],
        "leaderboard_lists": ["mrr", "growth"],
    },
    {
        "name": "ShipFast",
        "slug": "shipfast",
        "mrr_usd": 8500.0,
        "last_30d_revenue_usd": 68000.0,
        "total_revenue_usd": 1450000.0,
        "annualized_revenue_usd": 816000.0,
        "growth_30d_pct": 12.1,
        "growth_mrr_30d_pct": 5.0,
        "for_sale": False,
        "asking_price_usd": None,
        "revenue_multiple": None,
        "profit_margin_30d_pct": 94.0,
        "active_subscriptions": 240,
        "payment_provider": "stripe",
        "category": "Developer Tools",
        "description": "NextJS SaaS boilerplate for shipping startups fast.",
        "country": "FR",
        "founder_handle": "marc_louvion",
        "founder_name": "Marc Lou",
        "founder_followers": 180000,
        "founder_x_url": "https://x.com/marc_louvion",
        "website_url": "https://shipfa.st",
        "trustmrr_url": "https://trustmrr.com/startup/shipfast",
        "rank": 42,
        "tech_stack": ["nextjs", "mongodb", "stripe"],
        "leaderboard_lists": ["allTimeRevenue"],
    },
]

SAMPLE_FOR_SALE_RECORDS: list[dict[str, Any]] = [
    {
        "name": "Polifly",
        "slug": "polifly",
        "mrr_usd": 411508.18,
        "last_30d_revenue_usd": 84626.99,
        "total_revenue_usd": 314392.12,
        "annualized_revenue_usd": 1015523.88,
        "growth_30d_pct": 30.2,
        "growth_mrr_30d_pct": 0.0,
        "for_sale": True,
        "asking_price_usd": 1300000.0,
        "revenue_multiple": 1.28,
        "profit_margin_30d_pct": 65.0,
        "active_subscriptions": 3292,
        "payment_provider": "whop",
        "category": "Artificial Intelligence",
        "description": "AI analytics copilot for prediction markets.",
        "country": "US",
        "founder_handle": "polifly_dev",
        "founder_name": "Alex Chen",
        "founder_followers": 4100,
        "website_url": "https://polifly.example",
        "trustmrr_url": "https://trustmrr.com/startup/polifly",
        "rank": 320,
        "offer_count": 16,
        "listing_tier": "premium",
        "tech_stack": ["python", "nextjs"],
    },
    {
        "name": "MailPulse AI",
        "slug": "mailpulse-ai",
        "mrr_usd": 4500.0,
        "last_30d_revenue_usd": 5000.0,
        "total_revenue_usd": 92000.0,
        "annualized_revenue_usd": 60000.0,
        "growth_30d_pct": 14.0,
        "growth_mrr_30d_pct": 11.2,
        "for_sale": True,
        "asking_price_usd": 150000.0,
        "revenue_multiple": 2.5,
        "profit_margin_30d_pct": 88.0,
        "active_subscriptions": 310,
        "payment_provider": "stripe",
        "category": "Artificial Intelligence",
        "description": "AI newsletter deliverability and cold email warm-up SaaS.",
        "country": "GB",
        "founder_handle": "mailpulsefounder",
        "founder_name": "Sam Patel",
        "founder_followers": 3200,
        "website_url": "https://mailpulse.example",
        "trustmrr_url": "https://trustmrr.com/startup/mailpulse-ai",
        "rank": 810,
        "offer_count": 5,
        "listing_tier": "standard",
        "tech_stack": ["nextjs", "postgres", "stripe"],
    },
    {
        "name": "ChartCraft",
        "slug": "chartcraft",
        "mrr_usd": 1800.0,
        "last_30d_revenue_usd": 2000.0,
        "total_revenue_usd": 48000.0,
        "annualized_revenue_usd": 24000.0,
        "growth_30d_pct": 6.4,
        "growth_mrr_30d_pct": 4.2,
        "for_sale": True,
        "asking_price_usd": 120000.0,
        "revenue_multiple": 5.0,
        "profit_margin_30d_pct": 91.0,
        "active_subscriptions": 145,
        "payment_provider": "paddle",
        "category": "Analytics",
        "description": "Embedded financial charts and reporting SDK for SaaS apps.",
        "country": "DE",
        "founder_handle": "chartcraft_io",
        "founder_name": "Lukas Weber",
        "founder_followers": 2150,
        "website_url": "https://chartcraft.example",
        "trustmrr_url": "https://trustmrr.com/startup/chartcraft",
        "rank": 1120,
        "offer_count": 2,
        "listing_tier": "standard",
        "tech_stack": ["typescript", "react"],
    },
]


def _make_mock_snapshot() -> dict[str, Any]:
    return mrr_radar.build_snapshot(
        leaderboard_records=SAMPLE_LEADERBOARD_RECORDS,
        for_sale_records=SAMPLE_FOR_SALE_RECORDS,
        elapsed_sec=0.42,
        refreshed_dt=datetime(2026, 12, 25, 19, 30, 0, tzinfo=timezone.utc),
    )


def _make_warming_snapshot() -> dict[str, Any]:
    return {
        "status": "warming_up",
        "warming_up": True,
        "refreshed_at": None,
        "summary": {},
        "leaderboard": [],
        "for_sale": [],
    }


class TestTrustMrrScraperHelpers(unittest.TestCase):
    def test_extract_rsc_payload_and_detail_normalization(self) -> None:
        raw_doc = {
            "_id": "65f1a2b3c4d5e6f708192a3b",
            "slug": "acme-saas",
            "name": "Acme SaaS",
            "currentMrr": 12500.5,
            "currentLast30DaysRevenue": 15000.0,
            "currentTotalRevenue": 210000.0,
            "cachedGrowth30d": 19.4,
            "onSale": True,
            "askingPrice": 450000,
            "profitMarginLast30Days": 84.5,
            "currentActiveSubscriptions": 412,
            "paymentProvider": "stripe",
            "userCategory": "Artificial Intelligence",
            "description": "AI SaaS analytics for recurring revenue teams.",
            "xHandle": "@acmefounder",
            "xFounderName": "Jane Doe",
            "xFollowerCount": 9500,
            "techStack": [{"slug": "nextjs"}, {"slug": "stripe"}],
        }
        chunk = f'1:["$","div",null,{json.dumps(raw_doc)}]'
        html = f"<html><script>self.__next_f.push([1,{json.dumps(chunk)}])</script></html>"

        detail = trustmrr_scraper.extract_startup_detail(html, "acme-saas")
        self.assertIsNotNone(detail)
        assert detail is not None
        norm = trustmrr_scraper.normalize_startup_record(detail, source_mode="for_sale")
        self.assertEqual(norm["slug"], "acme-saas")
        self.assertEqual(norm["mrr_usd"], 12500.5)
        self.assertEqual(norm["annualized_revenue_usd"], 180000.0)
        self.assertEqual(norm["revenue_multiple"], 2.5)
        self.assertEqual(norm["founder_handle"], "acmefounder")
        self.assertEqual(norm["founder_x_url"], "https://x.com/acmefounder")
        self.assertEqual(norm["tech_stack"], ["nextjs", "stripe"])
        self.assertTrue(
            trustmrr_scraper.matches_filters(
                norm,
                min_mrr_usd=10000,
                max_multiple=3.0,
                query="ai stripe",
                require_for_sale=True,
            )
        )


class TestMcpStdioAndTools(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = mrr_radar.MRRRadarRuntime(
            snapshot_loader=_make_mock_snapshot,
            transport="stdio",
        )

    def test_mcp_initialize_ping_and_tools_list(self) -> None:
        init_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
        )
        assert init_resp is not None
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "mrr-radar")
        self.assertEqual(init_resp["result"]["serverInfo"]["version"], "1.0.0")

        notif = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        self.assertIsNone(notif)

        ping = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 2, "method": "ping"}
        )
        assert ping is not None
        self.assertEqual(ping["result"], {})

        tools_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}
        )
        assert tools_resp is not None
        tools = tools_resp["result"]["tools"]
        self.assertEqual(
            [t["name"] for t in tools],
            [
                "get_verified_mrr_leaderboard",
                "screen_saas_ma_deals",
                "get_startup_mrr_profile",
            ],
        )
        for tool in tools:
            self.assertIn("annotations", tool)
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertTrue(tool["annotations"]["idempotentHint"])
            self.assertFalse(tool["annotations"]["openWorldHint"])
            self.assertIn("inputSchema", tool)
            self.assertIn("outputSchema", tool)
            self.assertFalse(tool["inputSchema"]["additionalProperties"])

    def test_mcp_get_verified_mrr_leaderboard_filters_and_sorting(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "get_verified_mrr_leaderboard",
                    "arguments": {
                        "query": "stripe",
                        "min_mrr_usd": 5000,
                        "sort_by": "growth_desc",
                        "max_items": 10,
                    },
                },
            }
        )
        assert resp is not None
        result = resp["result"]
        self.assertFalse(result["isError"])
        sc = result["structuredContent"]
        self.assertEqual(sc["tool"], "get_verified_mrr_leaderboard")
        data = sc["data"]
        self.assertEqual(data["total_matched"], 3)
        self.assertEqual(data["returned_count"], 3)
        self.assertEqual(data["leaderboard_total"], 3)
        self.assertEqual([s["slug"] for s in data["startups"]], ["postiz", "shipfast", "stan"])
        self.assertEqual(data["startups"][0]["report_url"], "https://r7ai.xyz/mrr/startup/postiz")
        self.assertEqual(sc["_meta"]["transport"], "stdio")

        # Keyword filter narrowing to AI
        resp_ai = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "get_verified_mrr_leaderboard",
                    "arguments": {"query": "ai", "min_mrr_usd": 1000},
                },
            }
        )
        assert resp_ai is not None
        ai_data = resp_ai["result"]["structuredContent"]["data"]
        self.assertEqual(ai_data["total_matched"], 1)
        self.assertEqual(ai_data["startups"][0]["slug"], "postiz")

    def test_mcp_screen_saas_ma_deals_multiples_and_budget(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "screen_saas_ma_deals",
                    "arguments": {
                        "query": "ai",
                        "min_mrr_usd": 1000,
                        "max_multiple": 3.0,
                        "sort_by": "multiple_asc",
                        "max_items": 10,
                    },
                },
            }
        )
        assert resp is not None
        result = resp["result"]
        self.assertFalse(result["isError"])
        data = result["structuredContent"]["data"]
        self.assertEqual(data["total_matched"], 2)
        self.assertEqual([d["slug"] for d in data["deals"]], ["polifly", "mailpulse-ai"])
        self.assertEqual(data["summary"]["matched_under_3x_count"], 2)
        self.assertEqual(data["summary"]["matched_min_multiple"], 1.28)
        self.assertEqual(data["summary"]["matched_max_multiple"], 2.5)

        # Budget-capped screen sorted by profit margin descending
        resp_budget = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 13,
                "method": "tools/call",
                "params": {
                    "name": "screen_saas_ma_deals",
                    "arguments": {
                        "max_asking_usd": 200000,
                        "sort_by": "margin_desc",
                    },
                },
            }
        )
        assert resp_budget is not None
        bdata = resp_budget["result"]["structuredContent"]["data"]
        self.assertEqual([d["slug"] for d in bdata["deals"]], ["chartcraft", "mailpulse-ai"])

    def test_mcp_get_startup_mrr_profile_exact_fuzzy_and_not_found(self) -> None:
        # Exact slug match
        resp_exact = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 14,
                "method": "tools/call",
                "params": {
                    "name": "get_startup_mrr_profile",
                    "arguments": {"slug": "mailpulse-ai"},
                },
            }
        )
        assert resp_exact is not None
        self.assertFalse(resp_exact["result"]["isError"])
        pdata = resp_exact["result"]["structuredContent"]["data"]
        self.assertEqual(pdata["match_type"], "exact_slug")
        self.assertEqual(pdata["startup"]["slug"], "mailpulse-ai")
        self.assertEqual(pdata["startup"]["revenue_multiple"], 2.5)
        self.assertEqual(pdata["startup"]["report_url"], "https://r7ai.xyz/mrr/startup/mailpulse-ai")
        self.assertGreaterEqual(len(pdata["comparable_startups"]), 3)

        # Match by founder handle
        resp_founder = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 15,
                "method": "tools/call",
                "params": {
                    "name": "get_startup_mrr_profile",
                    "arguments": {"slug": "@marc_louvion"},
                },
            }
        )
        assert resp_founder is not None
        fdata = resp_founder["result"]["structuredContent"]["data"]
        self.assertEqual(fdata["match_type"], "exact_name")
        self.assertEqual(fdata["startup"]["slug"], "shipfast")

        # Not found -> returns suggestions[]
        resp_nf = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 16,
                "method": "tools/call",
                "params": {
                    "name": "get_startup_mrr_profile",
                    "arguments": {"slug": "nonexistent-startup-zzz"},
                },
            }
        )
        assert resp_nf is not None
        self.assertTrue(resp_nf["result"]["isError"])
        nf_payload = json.loads(resp_nf["result"]["content"][0]["text"])
        self.assertEqual(nf_payload["error"], "not_found")
        self.assertEqual(nf_payload["query"], "nonexistent-startup-zzz")
        self.assertGreaterEqual(len(nf_payload["suggestions"]), 1)

    def test_mcp_invalid_arguments_and_warming_up_errors(self) -> None:
        invalid_cases = [
            ("get_verified_mrr_leaderboard", {"unknown_key": True}),
            ("get_verified_mrr_leaderboard", {"min_mrr_usd": -100}),
            ("get_verified_mrr_leaderboard", {"sort_by": "invalid_sort"}),
            ("get_verified_mrr_leaderboard", {"max_items": 50}),
            ("screen_saas_ma_deals", {"max_multiple": -1}),
            ("screen_saas_ma_deals", {"max_asking_usd": "cheap"}),
            ("screen_saas_ma_deals", {"sort_by": "bad"}),
            ("get_startup_mrr_profile", {}),
            ("get_startup_mrr_profile", {"slug": "   "}),
            ("get_startup_mrr_profile", {"slug": "stan", "extra": 1}),
        ]
        for idx, (tool_name, args) in enumerate(invalid_cases, start=20):
            resp = self.runtime.handle_mcp_rpc_message(
                {
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": args},
                }
            )
            assert resp is not None
            self.assertTrue(resp["result"]["isError"], f"Expected isError for {tool_name} {args}")
            payload = json.loads(resp["result"]["content"][0]["text"])
            self.assertEqual(payload["error"], "invalid_arguments")

        # Cold-boot warming snapshot error
        warming_rt = mrr_radar.MRRRadarRuntime(snapshot_loader=_make_warming_snapshot)
        w_resp = warming_rt.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/call",
                "params": {"name": "get_verified_mrr_leaderboard", "arguments": {}},
            }
        )
        assert w_resp is not None
        self.assertTrue(w_resp["result"]["isError"])
        self.assertEqual(
            json.loads(w_resp["result"]["content"][0]["text"])["error"],
            "warming_up",
        )

    def test_stdio_ndjson_loop_batch_and_parse_error(self) -> None:
        lines = [
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps(
                [
                    {"jsonrpc": "2.0", "id": 2, "method": "ping"},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
                ]
            ),
            "{broken json",
        ]
        stdin_buf = io.StringIO("\n".join(lines) + "\n")
        stdout_buf = io.StringIO()
        rc = mrr_radar.run_stdio_mcp(
            stdin=stdin_buf,
            stdout=stdout_buf,
            snapshot_loader=_make_mock_snapshot,
        )
        self.assertEqual(rc, 0)
        out_lines = [json.loads(ln) for ln in stdout_buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(out_lines), 3)
        self.assertEqual(out_lines[0]["id"], 1)
        self.assertIsInstance(out_lines[1], list)
        self.assertEqual(len(out_lines[1]), 2)
        self.assertEqual(out_lines[2]["error"]["code"], -32700)

    def test_cli_leaderboard_for_sale_profile_json_and_tables(self) -> None:
        err = io.StringIO()

        # Leaderboard JSON
        out_lb = io.StringIO()
        rc_lb = mrr_radar.main(
            [
                "--mode",
                "leaderboard",
                "--query",
                "ai",
                "--min-mrr",
                "1000",
                "--max-items",
                "10",
                "--json",
            ],
            snapshot_loader=_make_mock_snapshot,
            stdout=out_lb,
            stderr=err,
        )
        self.assertEqual(rc_lb, 0)
        lb_json = json.loads(out_lb.getvalue())
        self.assertEqual(lb_json["total_matched"], 1)
        self.assertEqual(lb_json["startups"][0]["slug"], "postiz")

        # For-sale Markdown table
        out_fs = io.StringIO()
        rc_fs = mrr_radar.main(
            [
                "--mode",
                "for_sale",
                "--min-mrr",
                "1000",
                "--max-multiple",
                "4",
                "--max-items",
                "10",
            ],
            snapshot_loader=_make_mock_snapshot,
            stdout=out_fs,
            stderr=err,
        )
        self.assertEqual(rc_fs, 0)
        self.assertIn("MRR-Radar (for_sale M&A)", out_fs.getvalue())
        self.assertIn("| Polifly |", out_fs.getvalue())
        self.assertIn("| MailPulse AI |", out_fs.getvalue())
        self.assertNotIn("| ChartCraft |", out_fs.getvalue())

        # Profile JSON & Markdown table
        out_pj = io.StringIO()
        rc_pj = mrr_radar.main(
            ["--mode", "profile", "--slug", "stan", "--json"],
            snapshot_loader=_make_mock_snapshot,
            stdout=out_pj,
            stderr=err,
        )
        self.assertEqual(rc_pj, 0)
        p_json = json.loads(out_pj.getvalue())
        self.assertEqual(p_json["startup"]["slug"], "stan")
        self.assertEqual(p_json["startup"]["founder_handle"], "vitaliidodonov")

        out_pt = io.StringIO()
        rc_pt = mrr_radar.main(
            ["--mode", "profile", "--slug", "polifly"],
            snapshot_loader=_make_mock_snapshot,
            stdout=out_pt,
            stderr=err,
        )
        self.assertEqual(rc_pt, 0)
        self.assertIn("MRR-Radar (profile) | Polifly", out_pt.getvalue())
        self.assertIn("1.28x", out_pt.getvalue())

        # Missing --slug in profile mode -> exit code 2
        out_bad = io.StringIO()
        err_bad = io.StringIO()
        rc_bad = mrr_radar.main(
            ["--mode", "profile"],
            snapshot_loader=_make_mock_snapshot,
            stdout=out_bad,
            stderr=err_bad,
        )
        self.assertEqual(rc_bad, 2)
        self.assertIn("Error:", err_bad.getvalue())


if __name__ == "__main__":
    unittest.main()

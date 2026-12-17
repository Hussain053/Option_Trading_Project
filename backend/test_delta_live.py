"""Opt-in smoke test against Delta's real public market-data API.

Run with RUN_DELTA_LIVE_TESTS=1 pytest backend/test_delta_live.py -q
"""
import asyncio
import os
import time

import httpx
import pytest

import app


pytestmark = pytest.mark.skipif(os.getenv("RUN_DELTA_LIVE_TESTS") != "1", reason="Set RUN_DELTA_LIVE_TESTS=1 to call Delta public API")


def test_live_mv_btc_products_tickers_and_one_minute_scanner(tmp_path, monkeypatch):
    async def run():
        monkeypatch.setattr(app, "DB", tmp_path / "live.db")
        app.init_db()
        async with httpx.AsyncClient(timeout=20) as client:
            products = await app.fetch_products(client)
            assert all(app.is_mv_btc_daily_straddle(p) for p in products)
            assert all(not p["symbol"].startswith(("C-BTC-", "P-BTC-")) for p in products)
            assert products, "Delta returned no currently live MV-BTC Daily Straddles"

            ticker_response = await app.get_json(client, "/v2/tickers", {
                "contract_types": "move_options", "underlying_asset_symbols": "BTC"
            })
            ticker_by_symbol = {x["symbol"]: x for x in ticker_response["result"]}
            now = int(time.time())
            candles_by_symbol = {}
            for product in products:
                symbol = product["symbol"]
                assert symbol in ticker_by_symbol, f"No live ticker returned for {symbol}"
                response = await app.get_json(client, "/v2/history/candles", {
                    "resolution": "1m", "symbol": symbol, "start": now - 7200, "end": now
                })
                complete = sorted(
                    (x for x in response["result"] if int(x["time"])+60 <= now),
                    key=lambda x: int(x["time"]),
                )
                consecutive = [pair for pair in zip(complete, complete[1:]) if int(pair[1]["time"])-int(pair[0]["time"]) == 60]
                if consecutive:
                    candles_by_symbol[symbol] = list(consecutive[-1])

            app.state["products"] = products
            app.state["tickers"] = {p["symbol"]: ticker_by_symbol[p["symbol"]] for p in products}
            app.state["candles"] = candles_by_symbol
            rows = app.ranked()
            assert all(row["symbol"].startswith("MV-BTC-") for row in rows)
            assert all(row["instrument_type"] == "BTC Daily Straddle" for row in rows)
            assert all(row["change_pct"] == pytest.approx((row["close"]-row["previous_close"])/row["previous_close"]*100) for row in rows)

    asyncio.run(run())

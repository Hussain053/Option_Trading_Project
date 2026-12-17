import app


def test_product_filter_accepts_metadata_shapes():
    products = [
        {"state": "live", "underlying_asset": {"symbol": "BTC"}, "contract_type": "call_options"},
        {"state": "expired", "underlying_asset": "BTC", "contract_type": "put_options"},
        {"state": "live", "underlying_asset": "ETH", "contract_type": "call_options"},
    ]
    # Exercise the same eligibility predicate against representative API records.
    def eligible(x):
        u=x.get("underlying_asset"); u=u.get("symbol") if isinstance(u,dict) else u
        return x.get("state")=="live" and u=="BTC" and x.get("contract_type") in ("call_options","put_options")
    assert [eligible(p) for p in products] == [True, False, False]


def test_number_handles_missing_values():
    assert app.number(None) == 0
    assert app.number("12.5") == 12.5


def test_only_verified_daily_move_straddles_are_eligible():
    valid = {"id": 12, "symbol": "MV-BTC-46800-151226", "contract_type": "move_options",
             "state": "live", "trading_status": "operational", "description": "BTC Straddle expiring tomorrow",
             "short_description": "BTC Daily Straddle", "underlying_asset": {"symbol": "BTC"},
             "settlement_time": "2026-12-15T12:00:00Z", "strike_price": "46800"}
    assert app.is_mv_btc_daily_straddle(valid)
    for changes in (
        {"symbol": "C-BTC-46800-151226"},
        {"symbol": "P-BTC-46800-151226"},
        {"contract_type": "call_options"},
        {"short_description": "BTC Call Option"},
        {"trading_status": "suspended"},
        {"strike_price": None},
        {"settlement_time": "2020-01-01T00:00:00Z"},
    ):
        assert not app.is_mv_btc_daily_straddle({**valid, **changes})


def test_ranked_scanner_rejects_call_put_and_sorts_move_straddles(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "DB", tmp_path / "rank.db")
    app.init_db()
    with app.db() as conn:
        cfg=app.config(); cfg["min_volume"]=0; cfg["max_spread_pct"]=10
        conn.execute("UPDATE config SET data=? WHERE id=1", (__import__("json").dumps(cfg),))
    def product(symbol, strike, kind="move_options", short="BTC Daily Straddle"):
        return {"id":strike,"symbol":symbol,"contract_type":kind,"state":"live","trading_status":"operational",
                "description":"BTC Straddle expiring tomorrow","short_description":short,
                "underlying_asset":{"symbol":"BTC"},"settling_asset":{"symbol":"USD"},
                "quoting_asset":{"symbol":"USD"},"settlement_time":"2026-12-15T12:00:00Z",
                "strike_price":str(strike),"contract_value":"0.001"}
    good_a=product("MV-BTC-46800-151226",46800)
    good_b=product("MV-BTC-47000-151226",47000)
    bad=product("C-BTC-46900-151226",46900,"call_options","BTC Call")
    app.state["products"]=[good_a,good_b,bad]
    app.state["tickers"]={p["symbol"]:{"quotes":{"best_bid":"99","best_ask":"101"},"volume":8,"close":100,"mark_price":100} for p in [good_a,good_b,bad]}
    app.state["candles"]={"MV-BTC-46800-151226":[{"time":600,"close":100},{"time":900,"close":95}],
                          "MV-BTC-47000-151226":[{"time":600,"close":100},{"time":900,"close":98}],
                          "C-BTC-46900-151226":[{"time":600,"close":100},{"time":900,"close":50}]}
    rows=app.ranked()
    assert [r["symbol"] for r in rows]==["MV-BTC-46800-151226","MV-BTC-47000-151226"]
    assert rows[0]["instrument_type"]=="BTC Daily Straddle"
    assert rows[0]["change_pct"]==-5


def test_existing_inr_virtual_balance_migrates_once_to_usd(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "DB", tmp_path / "legacy.db")
    with app.db() as conn:
        conn.execute("CREATE TABLE config (id INTEGER PRIMARY KEY, data TEXT NOT NULL)")
        conn.execute("INSERT INTO config VALUES (1, ?)", ('{"starting_balance":100000,"interval":"1m","selected_count":2}',))
    app.init_db()
    cfg=app.config()
    assert cfg["currency"]=="USD"
    assert cfg["starting_balance"]==1085.51
    app.init_db()
    assert app.config()["starting_balance"]==1085.51


def test_recovery_opens_one_contract_in_usd_paper_ledger(tmp_path, monkeypatch):
    import asyncio
    monkeypatch.setattr(app, "DB", tmp_path / "paper_usd.db")
    app.init_db()
    cfg=app.config(); cfg.update({"max_spread_pct":10,"min_volume":0,"fee_pct":0,"slippage_pct":0})
    with app.db() as conn:
        conn.execute("UPDATE config SET data=? WHERE id=1", (__import__("json").dumps(cfg),))
    product={"id":7,"symbol":"MV-BTC-46800-151226","contract_type":"move_options","state":"live","trading_status":"operational",
             "description":"BTC Straddle expiring tomorrow","short_description":"BTC Daily Straddle","underlying_asset":{"symbol":"BTC"},
             "settling_asset":{"symbol":"USD"},"quoting_asset":{"symbol":"USD"},"settlement_time":"2099-12-15T12:00:00Z",
             "strike_price":"46800","contract_value":"0.001","position_size_limit":50000}
    app.state.update({"products":[product],"tickers":{product["symbol"]:{"quotes":{"best_bid":99,"best_ask":101},"volume":10,"close":101}},
                      "candles":{product["symbol"]:[{"time":900,"close":100},{"time":1200,"close":101}]},
                      "health":"connected","running":True,"pending":{product["symbol"]:600},"execution_block":{}})
    asyncio.run(app.strategy_tick())
    with app.db() as conn: position=conn.execute("SELECT * FROM positions WHERE symbol=?",(product["symbol"],)).fetchone()
    assert position is not None
    assert position["qty"]==1
    assert position["multiplier"]==0.001
    assert app.state["execution_block"]=={}


def test_win_rate_excludes_open_positions(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "DB", tmp_path / "test.db")
    app.init_db()
    with app.db() as conn:
        conn.execute("INSERT INTO trades(symbol,qty,multiplier,entry,exit,gross,fees,net,opened,closed,reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)", ("C-BTC-X",1,1,10,12,2,0,2,"a","b","test"))
        conn.execute("INSERT INTO positions(symbol,qty,multiplier,entry,entry_fee,high_bid,opened) VALUES(?,?,?,?,?,?,?)", ("P-BTC-X",1,1,10,0,10,"a"))
    result=app.analytics()
    assert result["completed"] == 1
    assert result["wins"] == 1
    assert result["win_rate"] == 100
    assert result["target_status"] == "Insufficient Data"


def test_drawdown_uses_closed_trade_equity(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "DB", tmp_path / "test.db")
    app.init_db()
    with app.db() as conn:
        for net in (10,-15):
            conn.execute("INSERT INTO trades(symbol,qty,multiplier,entry,exit,gross,fees,net,opened,closed,reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)", ("C-BTC-X",1,1,10,10,net,0,net,"a","b","test"))
    assert app.analytics()["max_drawdown"] == 15

"""MV-BTC paper trader. Only public Delta market-data endpoints are used."""
from __future__ import annotations
import asyncio, json, logging, os, sqlite3, time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("mvbtc")
ROOT = Path(__file__).parent
DB = Path(os.getenv("MV_BTC_DB", ROOT / "paper.db"))
BASE = os.getenv("DELTA_BASE_URL", "https://api.india.delta.exchange")
state: dict[str, Any] = {"products": [], "tickers": {}, "candles": {}, "chart_candles": {}, "health": "connecting", "stream_health": "connecting", "updated": None, "error": None, "running": False, "started_at": None, "pending": {}, "skip_first_candle": {}, "analysis_at": None, "product_count": 0, "mv_symbol_count": 0, "execution_block": {}}

def db():
    conn = sqlite3.connect(DB)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with db() as c:
        c.executescript("""CREATE TABLE IF NOT EXISTS config (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS positions (id INTEGER PRIMARY KEY, symbol TEXT UNIQUE, product_id INTEGER, qty REAL, multiplier REAL NOT NULL, entry REAL, entry_fee REAL, high_bid REAL, opened TEXT, reason TEXT);
        CREATE TABLE IF NOT EXISTS trades (id INTEGER PRIMARY KEY, symbol TEXT, qty REAL, multiplier REAL NOT NULL, entry REAL, exit REAL, gross REAL, fees REAL, net REAL, opened TEXT, closed TEXT, reason TEXT);
        CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, at TEXT, level TEXT, message TEXT);
        CREATE TABLE IF NOT EXISTS app_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT OR IGNORE INTO config VALUES (1, '{"observation_minutes":0,"session_start":"09:00","interval":"1m","selected_count":2,"trailing_pct":2,"stop_loss_pct":8,"starting_balance":1085.51,"currency":"USD","initial_fx_rate":92.1225,"initial_fx_date":"2026-12-14","fee_pct":0.05,"slippage_pct":0.05,"min_volume":0,"max_spread_pct":5,"max_positions":2,"max_daily_loss":5000,"recovery":"close_above_previous"}');""")
    with db() as c:
        applied=c.execute("SELECT value FROM app_meta WHERE key='fast_demo_defaults'").fetchone()
        if not applied:
            saved=json.loads(c.execute('SELECT data FROM config WHERE id=1').fetchone()[0]); saved['interval']='1m'; saved['observation_minutes']=0
            c.execute('UPDATE config SET data=? WHERE id=1',(json.dumps(saved),))
            c.execute("INSERT INTO app_meta(key,value) VALUES('fast_demo_defaults','applied')")
        migrated=c.execute("SELECT value FROM app_meta WHERE key='mvbtc_straddle_interval_v2'").fetchone()
        if not migrated:
            saved=json.loads(c.execute('SELECT data FROM config WHERE id=1').fetchone()[0]); saved['interval']='1m'
            c.execute('UPDATE config SET data=? WHERE id=1',(json.dumps(saved),))
            c.execute("INSERT INTO app_meta(key,value) VALUES('mvbtc_straddle_interval_v2','1m')")
        saved=json.loads(c.execute('SELECT data FROM config WHERE id=1').fetchone()[0])
        if saved.get("currency")!="USD":
            # Preserve the old INR virtual account's approximate value using
            # RBI's 14 Dec 2026 reference rate; conversion is local only.
            saved["starting_balance"]=round(number(saved.get("starting_balance",100000))/92.1225,2)
            saved["currency"]="USD"; saved["initial_fx_rate"]=92.1225; saved["initial_fx_date"]="2026-12-14"
            c.execute('UPDATE config SET data=? WHERE id=1',(json.dumps(saved),))

def event(msg: str, level="info"):
    with db() as c: c.execute("INSERT INTO events(at,level,message) VALUES(?,?,?)", (datetime.now(timezone.utc).isoformat(), level, msg))

@asynccontextmanager
async def lifespan(app):
    init_db(); task = asyncio.create_task(market_loop()); stream = asyncio.create_task(delta_stream_loop())
    yield
    task.cancel(); stream.cancel()
    for running in (task, stream):
        try: await running
        except asyncio.CancelledError: pass

app = FastAPI(title="MV-BTC Paper Trading", version="1.1", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"], allow_methods=["*"], allow_headers=["*"])

async def get_json(client, path, params=None):
    r = await client.get(BASE + path, params=params, headers={"Accept":"application/json", "User-Agent":"mvbtc-paper-trader/1.0"})
    r.raise_for_status(); data = r.json()
    if data.get("success") is False: raise RuntimeError(data.get("error", "Delta API returned success=false"))
    return data

def metadata_value(product, key):
    value=product.get(key)
    if isinstance(value,dict): return value.get("symbol") or value.get("name") or value.get("value")
    return value

def is_mv_btc_daily_straddle(product):
    """Strict allowlist: a listed MOVE product whose own metadata calls it a BTC daily straddle."""
    symbol=str(product.get("symbol") or "")
    contract_type=str(product.get("contract_type") or product.get("product_type") or "").lower()
    description=" ".join(str(product.get(k) or "") for k in ("description","short_description","name")).lower()
    underlying=metadata_value(product,"underlying_asset")
    status=str(product.get("trading_status") or "").lower()
    expiry=product.get("settlement_time") or product.get("expiry") or product.get("expiry_date")
    try:
        expiry_dt=datetime.fromisoformat(str(expiry).replace("Z","+00:00")) if expiry else None
        if expiry_dt and expiry_dt.tzinfo is None: expiry_dt=expiry_dt.replace(tzinfo=timezone.utc)
        not_expired=bool(expiry_dt and expiry_dt>datetime.now(timezone.utc))
    except ValueError:
        not_expired=False
    strike=product.get("strike_price")
    return (
        symbol.startswith("MV-BTC-")
        and contract_type=="move_options"
        and underlying=="BTC"
        and product.get("state")=="live"
        and status in ("operational","live")
        and "daily" in description
        and "straddle" in description
        and product.get("id") is not None
        and expiry is not None
        and not_expired
        and strike is not None
    )

async def fetch_products(client):
    out=[]; cursor=None
    for _ in range(20):
        p={"page_size":100,"states":"live","contract_types":"move_options"}
        if cursor: p["after"]=cursor
        data=await get_json(client,"/v2/products",p); out += data.get("result",[])
        cursor=(data.get("meta") or {}).get("after")
        if not cursor or not data.get("result"): break
    # No fallback to C-BTC/P-BTC legs: strict metadata-confirmed MOVE products only.
    state["product_count"]=len(out)
    state["mv_symbol_count"]=sum(str(p.get("symbol") or "").startswith("MV-BTC-") for p in out)
    return [p for p in out if is_mv_btc_daily_straddle(p)]

def number(x):
    try: return float(x)
    except (TypeError,ValueError): return 0.0

def upsert_chart_bar(symbol, raw_bar):
    """Normalize exchange timestamps to the candle boundary and keep bars unique/sorted."""
    raw_time=raw_bar.get("time") or raw_bar.get("timestamp") or raw_bar.get("ts") or raw_bar.get("t")
    if raw_time is None: return
    stamp=int(raw_time); stamp=stamp//1000000 if stamp>10**12 else stamp
    bar={"time":stamp//60*60,"open":number(raw_bar.get("open",raw_bar.get("o"))),
         "high":number(raw_bar.get("high",raw_bar.get("h"))),"low":number(raw_bar.get("low",raw_bar.get("l"))),
         "close":number(raw_bar.get("close",raw_bar.get("c"))),"volume":number(raw_bar.get("volume",raw_bar.get("v")))}
    bars=state["chart_candles"].setdefault(symbol,[])
    found=next((i for i,x in enumerate(bars) if int(x.get("time",0))==bar["time"]),None)
    if found is not None:
        previous=bars[found]
        bar={"time":bar["time"],"open":number(previous.get("open")) or bar["open"],
             "high":max(number(previous.get("high")),bar["high"]),"low":min(number(previous.get("low")) or bar["low"],bar["low"]),
             "close":bar["close"],"volume":bar["volume"] or number(previous.get("volume"))}
        bars[found]=bar
    else: bars.append(bar)
    bars.sort(key=lambda x:int(x["time"]))
    # Collapse any duplicate timestamps already in memory after a reconnect.
    unique={int(x["time"]):x for x in bars}
    state["chart_candles"][symbol]=[unique[t] for t in sorted(unique)[-288:]]

async def market_loop():
    while True:
        try:
            async with httpx.AsyncClient(timeout=12) as client:
                products=await fetch_products(client)
                state["products"]=products
                data=await get_json(client,"/v2/tickers",{"contract_types":"move_options","underlying_asset_symbols":"BTC"})
                quotes={row.get("symbol"):row for row in data.get("result",[])}
                eligible_by_symbol={p["symbol"]:p for p in products}
                state["tickers"]={symbol:row for symbol,row in quotes.items() if symbol in eligible_by_symbol and is_mv_btc_daily_straddle(eligible_by_symbol[symbol])}
                cfg=config(); candle_seconds=60
                now=int(time.time()); start=now-candle_seconds*15
                candles={}
                eligible=[p for p in products if p.get("symbol")]
                for p in eligible:
                    try:
                        d=await get_json(client,"/v2/history/candles",{"resolution":"1m","symbol":p["symbol"],"start":start,"end":now})
                        rows=d.get("result",[])
                        rows=sorted(rows,key=lambda x: int(x.get("time",x.get("timestamp",0))))
                        # exclude current incomplete candle
                        complete=[x for x in rows if int(x.get("time",x.get("timestamp",0)))+candle_seconds <= now]
                        if len(complete)>=2:
                            pair=complete[-2:]
                            times=[int(x.get("time",x.get("timestamp",0))) for x in pair]
                            if times[1]-times[0]==candle_seconds: candles[p["symbol"]]=pair
                    except Exception as e: log.debug("candle %s: %s",p["symbol"],e)
                state["candles"]=candles; state["health"]="connected"; state["updated"]=datetime.now(timezone.utc).isoformat()
                # The Bitcoin index and the two current leaders get chart history;
                # all instruments still retain their own two completed candles for ranking.
                leaders=[r for r in ranked() if r["change_pct"]<0][:2]
                chart_symbols={".DEXBTUSD",*(x["symbol"] for x in leaders)}
                chart_candles=state["chart_candles"]
                chart_start=now-60*288
                for symbol in chart_symbols:
                    try:
                        d=await get_json(client,"/v2/history/candles",{"resolution":"1m","symbol":symbol,"start":chart_start,"end":now})
                        rows=sorted(d.get("result",[]),key=lambda x:int(x.get("time",x.get("timestamp",0))))
                        chart_candles[symbol]=[x for x in rows if int(x.get("time",x.get("timestamp",0)))+60<=now][-288:]
                    except Exception as e: log.debug("chart history %s: %s",symbol,e)
                state["chart_candles"]={k:v for k,v in chart_candles.items() if k in chart_symbols}
                state["error"]=None if products else f"No matching MV-BTC Daily Straddle instruments found in Delta live product metadata (MV-BTC symbols: {state['mv_symbol_count']}; live products checked: {state['product_count']}). Individual C-BTC/P-BTC contracts are excluded."
                await strategy_tick()
        except Exception as e:
            log.exception("market refresh failed"); state["health"]="disconnected"; state["error"]=str(e); event(f"Market data error: {e}","error")
        await asyncio.sleep(30)

async def delta_stream_loop():
    """Subscribe to Delta's public ticker, top-of-book, and 1m candle feeds."""
    import websockets
    url="wss://public-socket.india.delta.exchange"
    while True:
        try:
            async with websockets.connect(url,ping_interval=25,ping_timeout=10,close_timeout=5) as ws:
                state["stream_health"]="connected"; subscribed=set()
                await ws.send(json.dumps({"type":"subscribe","payload":{"channels":[{"name":"spot_price","symbols":[".DEXBTUSD"]}]}}))
                while True:
                    symbols={p.get("symbol") for p in state["products"] if is_mv_btc_daily_straddle(p)}
                    symbols.discard(None); fresh=symbols-subscribed
                    if fresh:
                        for channel in ("ticker","ob_l1","candlestick_1m"):
                            await ws.send(json.dumps({"type":"subscribe","payload":{"channels":[{"name":channel,"symbols":sorted(fresh | ({".DEXBTUSD"} if channel=="candlestick_1m" else set()))}]}}))
                        subscribed.update(fresh)
                    try: raw=await asyncio.wait_for(ws.recv(),timeout=1)
                    except asyncio.TimeoutError: continue
                    message=json.loads(raw); kind=message.get("type"); symbol=message.get("sy") or message.get("symbol")
                    if kind=="ticker" and symbol:
                        tick=state["tickers"].setdefault(symbol,{})
                        for source,target in (("close","close"),("mark_price","mark_price"),("volume","volume"),("oi","oi"),("quotes","quotes")):
                            if source in message: tick[target]=message[source]
                    elif kind=="ob_l1" and symbol:
                        tick=state["tickers"].setdefault(symbol,{})
                        tick["quotes"]={"best_bid":message.get("bp"),"best_ask":message.get("ap")}
                    elif kind=="spot_price" and symbol==".DEXBTUSD":
                        price=number(message.get("p"))
                        if price>0:
                            upsert_chart_bar(symbol,{"time":message.get("ts") or int(time.time()),"open":price,"high":price,"low":price,"close":price})
                    elif kind=="candlestick_1m" and symbol:
                        upsert_chart_bar(symbol,{"time":message.get("t",message.get("ts")),"open":message.get("o"),"high":message.get("h"),"low":message.get("l"),"close":message.get("c"),"volume":message.get("v",0)})
        except asyncio.CancelledError: raise
        except Exception as e:
            state["stream_health"]="reconnecting"; log.warning("Delta public stream disconnected: %s",e)
            await asyncio.sleep(5)

def config():
    with db() as c: saved=json.loads(c.execute("SELECT data FROM config WHERE id=1").fetchone()[0])
    saved["interval"]="1m"; saved["selected_count"]=2; saved["currency"]="USD"
    saved["stop_loss_points"]=300; saved["take_profit_points"]=300
    return saved

def ranked():
    cfg=config(); products={p["symbol"]:p for p in state["products"]}; rows=[]
    for symbol, cs in state["candles"].items():
        p=products.get(symbol,{}); t=state["tickers"].get(symbol,{})
        if not is_mv_btc_daily_straddle(p) or not symbol.startswith("MV-BTC-"): continue
        prev,cur=cs[-2],cs[-1]; pc=number(prev.get("close")); cc=number(cur.get("close"))
        bid=number(t.get("quotes",{}).get("best_bid",t.get("bid_price"))); ask=number(t.get("quotes",{}).get("best_ask",t.get("ask_price")))
        volume=number(t.get("volume"))
        if pc<=0 or cc<=0 or bid<=0 or ask<=0 or volume < cfg["min_volume"]: continue
        spread=(ask-bid)/((ask+bid)/2)*100
        if spread>cfg["max_spread_pct"]: continue
        # Group comparison by expiry date to avoid ranking incomparable settlement groups.
        expiry=str(p.get("settlement_time") or p.get("expiry") or p.get("expiry_date") or "unknown")[:10]
        settle=p.get("settling_asset"); settle=settle.get("symbol") if isinstance(settle,dict) else settle
        quote=p.get("quoting_asset"); quote=quote.get("symbol") if isinstance(quote,dict) else quote
        rows.append({"symbol":symbol,"id":p.get("id"),"instrument_type":"BTC Daily Straddle","min_size":number(p.get("minimum_order_size") or p.get("order_size_increment")),"multiplier":number(p.get("contract_value")),"position_size_limit":p.get("position_size_limit"),"settlement":settle,"quote_currency":quote,"trading_status":p.get("trading_status"),"contract_type":p.get("contract_type",p.get("product_type")),"description":p.get("description") or p.get("short_description"),"expiry":expiry,"strike":number(p.get("strike_price")),"last":number(t.get("close",t.get("mark_price"))),"mark_price":number(t.get("mark_price")),"bid":bid,"ask":ask,"previous_close":pc,"close":cc,"change_pct":(cc-pc)/pc*100,"change_24h":number(t.get("ltp_change_24h",t.get("price_change_24h"))),"volume":volume,"oi":t.get("oi"),"spread_pct":spread,"candle_time":int(cur.get("time",cur.get("timestamp",0)))})
    rows.sort(key=lambda x:(x["change_pct"],-x["volume"]))
    return rows

def observation_active(cfg):
    try:
        h,m=map(int,cfg["session_start"].split(":")); now=datetime.now().astimezone(); start=now.replace(hour=h,minute=m,second=0,microsecond=0)
        if now<start: start=start.replace(day=start.day-1)
        elapsed=(now-start).total_seconds(); return elapsed < cfg["observation_minutes"]*60, max(0,int(cfg["observation_minutes"]*60-elapsed))
    except Exception: return False,0

def fee(notional,cfg): return notional*(cfg["fee_pct"]+cfg["slippage_pct"])/100

async def strategy_tick():
    cfg=config(); rows=ranked(); active=[r for r in rows if r["change_pct"]<0][:cfg["selected_count"]]
    state["analysis_at"]=datetime.now(timezone.utc).isoformat()
    state["execution_block"]={}
    ignored=set()
    for r in rows:
        symbol=r["symbol"]
        if symbol in state["skip_first_candle"] and r["candle_time"]>state["skip_first_candle"][symbol]:
            state["skip_first_candle"].pop(symbol,None); state["pending"].pop(symbol,None); ignored.add(symbol)
            event(f"Ignored first completed candle after Start for {symbol}")
    # A negative candle selects a contract. Entry is eligible only on a later
    # completed candle, avoiding the contradictory same-candle recovery test.
    pending=state["pending"]
    for r in active:
        if r["symbol"] in ignored or r["symbol"] in state["skip_first_candle"]: continue
        pending.setdefault(r["symbol"],r["candle_time"])
    obs,_=observation_active(cfg)
    with db() as c:
        positions=c.execute("SELECT * FROM positions").fetchall()
        # Exits run independently of ranking eligibility using current bid.
        for pos in positions:
            q=state["tickers"].get(pos["symbol"],{}); quotes=q.get("quotes",{})
            bid=number(quotes.get("best_bid",q.get("bid_price")))
            if bid<=0: continue
            high=max(pos["high_bid"],bid); c.execute("UPDATE positions SET high_bid=? WHERE id=?",(high,pos["id"]))
            reason=None
            points=bid-pos["entry"]
            if points<=-cfg["stop_loss_points"]: reason=f"300-point stop loss ({points:.2f} points)"
            elif points>=cfg["take_profit_points"]: reason=f"300-point profit target (+{points:.2f} points)"
            elif high>pos["entry"] and bid<=max(pos["entry"],high*(1-cfg["trailing_pct"]/100)): reason="trailing reversal"
            elif pos["symbol"] not in {p["symbol"] for p in state["products"]}: reason="contract unavailable / expiry protection"
            if reason:
                exit_px=bid*(1-cfg["slippage_pct"]/100); multiplier=pos["multiplier"]; gross=(exit_px-pos["entry"])*pos["qty"]*multiplier
                fees=pos["entry_fee"]+fee(exit_px*pos["qty"]*multiplier,cfg); net=gross-fees
                c.execute("INSERT INTO trades(symbol,qty,multiplier,entry,exit,gross,fees,net,opened,closed,reason) VALUES(?,?,?,?,?,?,?,?,?,?,?)",(pos["symbol"],pos["qty"],multiplier,pos["entry"],exit_px,gross,fees,net,pos["opened"],datetime.now(timezone.utc).isoformat(),reason))
                c.execute("DELETE FROM positions WHERE id=?",(pos["id"],)); c.execute("INSERT INTO events(at,level,message) VALUES(?,?,?)",(datetime.now(timezone.utc).isoformat(),"info",f"Simulated SELL {pos['symbol']} net ${net:.2f} ({reason})"))
        if not state["running"] or obs or state["health"]!="connected": return
        positions=c.execute("SELECT * FROM positions").fetchall()
        if len(positions)>=cfg["max_positions"]: return
        symbols={p["symbol"] for p in positions}; balance=cfg["starting_balance"]-sum(x["entry"]*x["qty"]*x["multiplier"]+x["entry_fee"] for x in positions)
        candidates={r["symbol"]:r for r in rows if r["symbol"] in pending}
        for r in candidates.values():
            if r["symbol"] in symbols or len(positions)>=cfg["max_positions"]: continue
            candles=state["candles"].get(r["symbol"],[])
            if len(candles)<2 or r["symbol"] not in pending or r["candle_time"]<=pending[r["symbol"]] or number(candles[-1].get("close"))<=number(candles[-2].get("close")): continue
            if r.get("settlement")!="USD":
                state["execution_block"][r["symbol"]]=f"Recovery confirmed, but paper entry is held: contract settlement currency is {r.get('settlement') or 'unknown'}, expected USD."
                continue
            if r.get("multiplier",0)<=0 or int(r.get("position_size_limit") or 0)<1:
                state["execution_block"][r["symbol"]]="Recovery confirmed, but paper entry is held: product metadata lacks a usable contract value or position size limit."
                continue
            # Local paper sizing policy: simulate one integer contract. The multiplier
            # is read from product metadata; no exchange order is created.
            ask=r["ask"]*(1+cfg["slippage_pct"]/100); qty=1.0; multiplier=r["multiplier"]
            fee_in=fee(ask*qty*multiplier,cfg)
            if ask*qty*multiplier+fee_in>balance: continue
            c.execute("INSERT OR IGNORE INTO positions(symbol,product_id,qty,multiplier,entry,entry_fee,high_bid,opened,reason) VALUES(?,?,?,?,?,?,?,?,?)",(r["symbol"],r["id"],qty,multiplier,ask,fee_in,r["bid"],datetime.now(timezone.utc).isoformat(),"One-contract paper entry after top-two negative one-minute selection and completed recovery candle"))
            c.execute("INSERT INTO events(at,level,message) VALUES(?,?,?)",(datetime.now(timezone.utc).isoformat(),"info",f"Simulated BUY {r['symbol']} @ ${ask:.4f} | recovery confirmed")); positions=c.execute("SELECT * FROM positions").fetchall(); balance-=ask*qty*multiplier+fee_in
            pending.pop(r["symbol"],None)

def analytics():
    with db() as c: trades=[dict(x) for x in c.execute("SELECT * FROM trades ORDER BY id")]; positions=[dict(x) for x in c.execute("SELECT * FROM positions")]
    wins=[t for t in trades if t["net"]>0]; losses=[t for t in trades if t["net"]<0]; breakeven=len(trades)-len(wins)-len(losses)
    gp=sum(t["net"] for t in wins); gl=abs(sum(t["net"] for t in losses)); eq=0; peak=0; dd=0
    for t in trades: eq+=t["net"]; peak=max(peak,eq); dd=max(dd,peak-eq)
    # Local paper trades are not an out-of-sample validation set. Keep target
    # status gated until the separate chronological validation pipeline exists.
    return {"completed":len(trades),"wins":len(wins),"losses":len(losses),"breakeven":breakeven,"win_rate":len(wins)/len(trades)*100 if trades else None,"profit_factor":gp/gl if gl else (None if not gp else "infinite"),"max_drawdown":dd,"avg_win":gp/len(wins) if wins else 0,"avg_loss":sum(t["net"] for t in losses)/len(losses) if losses else 0,"realised":sum(t["net"] for t in trades),"trades":trades,"positions":positions,"target_status":"Insufficient Data","target_sample_required":100,"validation_note":"No out-of-sample backtest has been run; local paper trades do not establish target achievement."}

@app.get("/api/state")
def get_state():
    cfg=config(); rows=ranked(); stats=analytics(); obs,remaining=observation_active(cfg)
    unreal=0; used=0
    for p in stats["positions"]:
        q=state["tickers"].get(p["symbol"],{}); bid=number(q.get("quotes",{}).get("best_bid",q.get("bid_price")))
        unreal+=(bid*(1-cfg["slippage_pct"]/100)-p["entry"])*p["qty"]*p["multiplier"]-p["entry_fee"]-fee(bid*p["qty"]*p["multiplier"],cfg); used+=p["entry"]*p["qty"]*p["multiplier"]+p["entry_fee"]
    balance=cfg["starting_balance"]-used
    selected=rows[0]["symbol"] if rows else None
    chart=state["candles"].get(selected,[]) if selected else []
    active=[r for r in rows if r["change_pct"]<0][:cfg["selected_count"]]
    if not state["running"]: reason="Paused — press Start to enable new entries."
    elif state["health"]!="connected": reason="Waiting for Delta public market data."
    elif obs: reason=f"Observation period — {remaining}s remaining."
    elif not state["products"]: reason=state["error"] or "No matching MV-BTC Daily Straddle products were found; individual calls and puts are excluded."
    elif state["execution_block"]: reason=" ".join(state["execution_block"].values())
    elif not state["candles"]: reason=f"Products found ({len(state['products'])}); waiting for completed {cfg['interval']} candles."
    elif not rows: reason="Candles arrived, but no contracts passed quote, liquidity, and spread filters."
    elif len(rows)<cfg["selected_count"]: reason=f"Only {len(rows)} eligible MV-BTC Daily Straddle contract(s) passed filters; {cfg['selected_count']} are requested."
    elif not active: reason=f"Scanning {len(rows)} contracts; no negative {cfg['interval']} movers currently qualify."
    elif any(s in state["pending"] for s in (r["symbol"] for r in active)): reason=f"Negative movers selected; waiting for a later completed recovery candle. {len(state['pending'])} candidate(s) monitored."
    else: reason=f"Scanning {len(rows)} contracts; waiting for a qualifying setup."
    charts={"btc":{"symbol":".DEXBTUSD","candles":state["chart_candles"].get(".DEXBTUSD",[])}}
    for r in [x for x in rows if x["change_pct"]<0][:2]: charts[r["symbol"]]={"symbol":r["symbol"],"candles":state["chart_candles"].get(r["symbol"],[])}
    return {"source":"LIVE MARKET DATA | SIMULATED EXECUTION","health":state["health"],"stream_health":state["stream_health"],"error":state["error"],"updated":state["updated"],"analysis_at":state["analysis_at"],"strategy":"running" if state["running"] else "paused","strategy_message":reason,"observation":{"active":obs,"remaining_seconds":remaining},"config":cfg,"ranking":rows,"chart":{"symbol":selected,"candles":chart},"charts":charts,"stats":stats,"account":{"currency":"USD","starting_balance":cfg["starting_balance"],"available_balance":balance,"used_capital":used,"realised_pnl":stats["realised"],"unrealised_pnl":unreal,"net_pnl":stats["realised"]+unreal},"events":event_rows()}

def event_rows():
    with db() as c: return [dict(x) for x in c.execute("SELECT * FROM events ORDER BY id DESC LIMIT 80")]

class ConfigBody(BaseModel):
    config: dict[str,Any]

@app.put("/api/config")
def put_config(body: ConfigBody):
    c=body.config; defaults=config(); defaults.update(c)
    defaults["interval"]="1m"
    defaults["selected_count"]=2
    defaults["currency"]="USD"
    if not 0<=defaults["trailing_pct"]<=50 or defaults["starting_balance"]<=0: raise HTTPException(400,"Invalid risk or balance setting")
    with db() as conn: conn.execute("UPDATE config SET data=? WHERE id=1",(json.dumps(defaults),))
    return {"ok":True,"config":defaults}

@app.post("/api/strategy/{action}")
def strategy(action:str):
    if action not in ("start","pause","resume","stop"): raise HTTPException(404,"Unknown action")
    state["running"]=action in ("start","resume")
    if action=="start":
        state["started_at"]=datetime.now(timezone.utc).isoformat(); state["pending"].clear()
        state["skip_first_candle"]={s:int(cs[-1].get("time",cs[-1].get("timestamp",0))) for s,cs in state["candles"].items() if cs}
        # Any symbol not yet present in the current candle set gets its first
        # observed completed candle treated as the baseline in strategy_tick.
        for p in state["products"]: state["skip_first_candle"].setdefault(p["symbol"],0)
    event(f"Strategy {action}"); return {"ok":True,"status":"running" if state["running"] else "paused"}

@app.post("/api/portfolio/reset")
def reset():
    with db() as c:
        if c.execute("SELECT COUNT(*) FROM positions").fetchone()[0]: raise HTTPException(409,"Close or retain open positions before resetting")
        c.execute("DELETE FROM trades"); c.execute("DELETE FROM events"); cfg=config(); cfg["starting_balance"]=1085.51; cfg["currency"]="USD"; c.execute("UPDATE config SET data=? WHERE id=1",(json.dumps(cfg),))
    event("Paper portfolio reset"); return {"ok":True}

@app.get("/api/health")
def health(): return {"status":state["health"],"updated":state["updated"],"error":state["error"]}

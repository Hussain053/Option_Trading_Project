# MV-BTC Options Lab — Version 1.1

Local paper-trading research terminal using Delta Exchange India public market data. It does not request API credentials or invoke private account/order endpoints. Transactions are local simulations stored in SQLite.

## Architecture

- `backend/app.py`: FastAPI service, Delta public REST history plus reconnecting public WebSocket feeds, strict MV-BTC validation, one-minute ranking, recovery/trailing simulation, fixed point exits, analytics, SQLite, and control endpoints.
- `frontend/`: React/Vite dashboard with a BTC index chart, selected MV-BTC contract charts, scanner, portfolio, analytics, and configuration screens.
- `backend/test_app.py`: offline selection, ranking, and analytics checks.
- `backend/test_delta_live.py`: opt-in smoke test against Delta public product, ticker, and candle endpoints.

## Run

Requires Python 3.11+ and Node.js 20+.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r backend\requirements.txt
uvicorn app:app --app-dir backend --reload
```

In a second terminal:

```powershell
cd frontend
npm install
npm run dev
```

Open the Vite URL (normally `http://localhost:5173`). The API is at `http://localhost:8000`; `/docs` exposes local endpoints. `DELTA_BASE_URL`, `MV_BTC_DB`, and `VITE_API_URL` can override the public API host, local database, and browser API address.

## Instrument and signal rules

Discovery uses Delta India `GET /v2/products` with `contract_types=move_options`, `states=live`, and cursor pagination. A product is eligible only when its exact symbol begins `MV-BTC-`, metadata says `move_options`, its BTC underlying, live state, operational trading status, future settlement, strike, product ID, and description/short description explicitly identifies a BTC Daily Straddle. Individual `C-BTC-` and `P-BTC-` products are always excluded; there is no fallback or synthetic leg pairing. If no products match, the API and scanner show an explicit no-match message.

For each verified symbol, tickers come from `/v2/tickers?contract_types=move_options&underlying_asset_symbols=BTC`, and candles come from `/v2/history/candles` with `resolution=1m` for that same symbol. Only two consecutive completed one-minute candles are used. Change is `(new close - prior close) / prior close * 100`; candidates are sorted from most negative upward, with volume as a tie-breaker. The first two negative candidates are selected. The dashboard shows instrument type, symbol, strike, expiry, last traded price, bid/ask, one-minute change, volume, rank, and selection status. Quote formatting follows product metadata currency (USD or INR).

## Paper execution

Paper execution remains local. No private account or live order endpoints are called. Positions are simulated BUY entries and simulated SELL exits; profit taking is always an exit SELL. The USD paper ledger uses Delta's product `contract_value` multiplier and a conservative one-integer-contract simulation size, constrained by the product's published position-size limit. On migration, an existing INR 100,000 virtual starting balance is converted once to USD 1,085.51 using the [RBI reference rate](https://www.rbi.org.in/?Id=132) of INR 92.1225 per USD for 14 December 2026; this does not convert or transfer real funds. New databases start with the same USD amount. The one-contract quantity is a local simulation policy, not a claim about an exchange account's minimum order setting.

The observation delay defaults to zero for the requested demo workflow. The scanner still waits for actual completed one-minute candles and a later recovery candle; it does not manufacture trades or data. On each strategy Start, the first newly completed candle for each ranked product is ignored. Open positions exit by simulated SELL when bid is 300 quoted contract-price points below entry (stop) or 300 points above entry (profit target); the existing trailing reversal exit remains active. These are absolute quote-price points, not percentage moves or BTC-index points. REST provides historical chart candles and fallback polling; the public Delta India WebSocket streams live tickers, top-of-book bid/ask, contract one-minute candles, and BTC index spot-price ticks aggregated into one-minute chart bars. The BTC chart uses Delta index `.DEXBTUSD`; contract charts use their own verified MV-BTC symbols. WebSocket reconnects automatically. The win-rate target remains unvalidated and displays `Insufficient Data` until a separate out-of-sample pipeline exists.

## Tests

Offline checks:

```powershell
python -m pytest backend/test_app.py -q
```

Opt-in live public API smoke test (requires network access):

```powershell
$env:RUN_DELTA_LIVE_TESTS = "1"
python -m pytest backend/test_delta_live.py -q
```

Only public market-data URLs are used. Stopping the strategy pauses new entries and leaves positions intact. Reset is refused while positions remain open.

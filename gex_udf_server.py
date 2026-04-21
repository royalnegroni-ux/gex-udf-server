#!/usr/bin/env python3
"""
GEX UDF Server — TradingView Universal Data Feed
Serves GEX pipe-string data as a custom symbol feed that Pine Script
can read via request.security("YOUR_URL:SYMBOL", "D", close).

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
DEPLOY (Render.com free tier — ~5 minutes)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
1. Create account at render.com
2. New → Web Service → connect GitHub repo containing this file
3. Build command:  pip install fastapi uvicorn python-dotenv
4. Start command:  uvicorn gex_udf_server:app --host 0.0.0.0 --port $PORT
5. Add environment variable:  GEX_AUTH_TOKEN=your-secret-token-here
6. Your URL will be: https://your-app.onrender.com

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
PUSH FROM GEX TOOL (paste into browser console or add to HTML tool)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  async function pushToUDF(pipeString) {
    await fetch("https://your-app.onrender.com/update", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Auth-Token": "your-secret-token-here"
      },
      body: JSON.stringify({ pipe_string: pipeString, instrument: "SPX" })
    });
  }
  // Call after runBoth() completes — pass lastResult.output.pine_string

━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
REQUIREMENTS (requirements.txt)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
  fastapi==0.109.0
  uvicorn==0.27.0
  python-dotenv==1.0.0
"""

import os, time, json
from typing import Optional
from fastapi import FastAPI, Request, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from dotenv import load_dotenv

load_dotenv()
AUTH_TOKEN = os.getenv("GEX_AUTH_TOKEN", "changeme")

# ─── Slot index → symbol name mapping (matches gex_tool.html pipe string schema) ─
# Each symbol is one numeric value from the GEX pipe string.
# Pine reads it as the close price of a synthetic daily bar.
SLOT_MAP = {
    "GEX_RATIO":          0,   # NQ/ES ratio
    "GEX_FLIP_0DTE":      1,   # 0DTE gamma flip (ETF)
    "GEX_FLIP_FULL":      2,   # Full chain gamma flip (ETF)
    "GEX_FLIP_WEEKLY":    84,  # Weekly gamma flip (ETF) — slot 84 in pipe string
    # 0DTE net GEX top 5 — strike only (slots 3/6/9/12/15)
    "GEX_NET0_S1":        3,
    "GEX_NET0_S2":        6,
    "GEX_NET0_S3":        9,
    "GEX_NET0_S4":        12,
    "GEX_NET0_S5":        15,
    # Full chain net GEX top 5 — strike only (slots 18/21/24/27/30 — shifted in schema)
    "GEX_CW1_0DTE":       21,  # SS CW1 0DTE strike
    "GEX_CW2_0DTE":       24,
    "GEX_PS1_0DTE":       27,  # SS PS1 0DTE strike
    "GEX_PS2_0DTE":       30,
    "GEX_GG1_0DTE":       33,  # GG1 0DTE strike
    "GEX_IMPLIED_HI":     34,  # 0DTE implied upper (ETF)
    "GEX_IMPLIED_LO":     35,  # 0DTE implied lower (ETF)
    "GEX_MAX_PAIN_FULL":  55,
    "GEX_VWOP_FULL":      56,  # Vol-weighted strike full chain
    "GEX_CHOP_HI":        64,  # Full chain chop high
    "GEX_CHOP_LO":        65,  # Full chain chop low
    "GEX_CW1_FULL":       66,
    "GEX_PS1_FULL":       72,
    "GEX_OR_HIGH":        84,  # GEX OR high (0DTE ETF)
    "GEX_OR_LOW":         85,
    "GEX_DFLIP_0DTE":     86,  # Delta flip 0DTE
    "GEX_DFLIP_WEEKLY":   87,
    "GEX_DFLIP_FULL":     88,
    "GEX_IMPL_W_HI":      89,  # Weekly implied upper (ETF)
    "GEX_IMPL_W_LO":      90,
    "GEX_VWOP_WEEKLY":    91,  # Vol-weighted strike weekly
    "GEX_CW1_WEEKLY":     92,
    "GEX_PS1_WEEKLY":     98,
    "GEX_STRADDLE_HI":    104, # 0DTE straddle high (ETF)
    "GEX_STRADDLE_LO":    105, # 0DTE straddle low  (ETF)
    "GEX_MAX_GAMMA_0DTE": 106, # Max gamma strike 0DTE
    "GEX_MAX_GAMMA_W":    129, # Max gamma strike Weekly
    "GEX_CW2_0DTE":       24,  # SS CW2 0DTE
    "GEX_PS2_0DTE":       30,  # SS PS2 0DTE
    "GEX_CW1_FULL":       66,  # SS CW1 Full
    "GEX_PS1_FULL":       72,  # SS PS1 Full
    "GEX_CHARM_CLIFF":    128, # Charm cliff 0DTE at open
    "GEX_MP_0DTE":        131, # Max pain 0DTE
    "GEX_CHOP_0DTE_HI":   132, # Chop zone 0DTE high
    "GEX_CHOP_0DTE_LO":   133,
    "GEX_MP_WEEKLY":      134,
    "GEX_CENTROID":       139, # GEX-weighted centroid 0DTE
    "GEX_CHARM_1100":     140, # Charm cliff projected 11:00 ET
    "GEX_CHARM_1600":     141,
    "GEX_NGEX_PCT":       142, # Net GEX percentile 0-100
    "GEX_VWOP_0DTE":      143, # Vol-weighted strike 0DTE
}

ALL_SYMBOLS = sorted(SLOT_MAP.keys())

# ─── In-memory state (survives for lifetime of process) ──────────────────────
# Keyed by instrument ("SPX" or "QQQ"), stores latest parsed values and timestamp
_state = {}

def parse_pipe(pipe_string: str) -> dict:
    """Parse the GEX pipe string into a slot index → float dict."""
    parts = pipe_string.split("|")
    result = {}
    for i, v in enumerate(parts):
        v = v.strip()
        if v == "" or v == "0" or v == "n/a":
            continue
        try:
            result[i] = float(v.replace(",", ""))
        except ValueError:
            pass
    return result

def get_value(instrument: str, symbol: str) -> Optional[float]:
    data = _state.get(instrument, {})
    slots = data.get("slots", {})
    slot_idx = SLOT_MAP.get(symbol)
    if slot_idx is None:
        return None
    return slots.get(slot_idx)

# ─── FastAPI app ──────────────────────────────────────────────────────────────
app = FastAPI(title="GEX UDF Server")

# Standard CORS for TradingView
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
    allow_credentials=False,
)

# Extra middleware: sets Access-Control-Allow-Origin: * for Origin: null
# (browsers send null as origin for file:// local HTML tools — not matched by "*")
from starlette.middleware.base import BaseHTTPMiddleware

class NullOriginMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request, call_next):
        origin = request.headers.get("origin", "")
        response = await call_next(request)
        if origin == "null" or origin == "":
            response.headers["Access-Control-Allow-Origin"] = "*"
            response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
            response.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Auth-Token"
        return response

app.add_middleware(NullOriginMiddleware)

# ── UDF: /config ──────────────────────────────────────────────────────────────
@app.get("/config")
def config():
    return {
        "supported_resolutions": ["1", "5", "15", "30", "60", "D", "W"],
        "supports_group_request": False,
        "supports_marks": False,
        "supports_search": True,
        "supports_timescale_marks": False,
    }

# ── UDF: /time ────────────────────────────────────────────────────────────────
@app.get("/time")
def server_time():
    return int(time.time())

# ── UDF: /symbols ─────────────────────────────────────────────────────────────
@app.get("/symbols")
def symbols(symbol: str = Query(...)):
    # symbol format: "SPX:GEX_FLIP_0DTE" or just "GEX_FLIP_0DTE"
    parts = symbol.upper().split(":")
    instrument = parts[0] if len(parts) == 2 else "SPX"
    sym = parts[-1]

    if sym not in SLOT_MAP:
        raise HTTPException(status_code=404, detail=f"Unknown symbol: {sym}")

    return {
        "name": sym,
        "full_name": f"{instrument}:{sym}",
        "description": f"GEX {sym.replace('_',' ')} [{instrument}]",
        "exchange": "GEX",
        "type": "index",
        "session": "24x7",
        "timezone": "America/New_York",
        "minmov": 1,
        "pricescale": 100,
        "has_intraday": False,
        "has_daily": True,
        "supported_resolutions": ["D"],
    }

# ── UDF: /search ──────────────────────────────────────────────────────────────
@app.get("/search")
def search(query: str = "", limit: int = 30):
    q = query.upper()
    matches = [s for s in ALL_SYMBOLS if q in s][:limit]
    return [
        {
            "symbol": s,
            "full_name": f"SPX:{s}",
            "description": s.replace("_", " "),
            "exchange": "GEX",
            "type": "index",
        }
        for s in matches
    ]

# ── UDF: /history ─────────────────────────────────────────────────────────────
@app.get("/history")
def history(
    symbol: str = Query(...),
    _from: int = Query(0, alias="from"),
    to: int = Query(0),
    resolution: str = "D",
    countback: int = 300,
):
    parts = symbol.upper().split(":")
    instrument = parts[0] if len(parts) == 2 else "SPX"
    sym = parts[-1]

    if sym not in SLOT_MAP:
        return {"s": "no_data"}

    value = get_value(instrument, sym)
    if value is None:
        return {"s": "no_data"}

    # Return countback daily bars all with the same value.
    # TradingView will use the most recent bar for request.security() on current bar.
    now = int(time.time())
    day = 86400
    # Align to midnight UTC
    today_midnight = (now // day) * day
    timestamps = [today_midnight - (countback - 1 - i) * day for i in range(countback)]

    closes = [value] * countback
    opens  = closes[:]
    highs  = closes[:]
    lows   = closes[:]
    vols   = [0] * countback

    return {
        "s": "ok",
        "t": timestamps,
        "c": closes,
        "o": opens,
        "h": highs,
        "l": lows,
        "v": vols,
    }

# ── Custom: /update — receives GEX pipe string from the HTML tool ─────────────
@app.options("/update")
def update_preflight():
    """Handle CORS preflight from file:// local HTML tools."""
    from fastapi.responses import Response
    r = Response()
    r.headers["Access-Control-Allow-Origin"] = "*"
    r.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
    r.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Auth-Token"
    return r

@app.post("/update")
async def update(request: Request, token: str = Query("")):
    # Accept token from query param (avoids CORS preflight from file:// HTML tools)
    # or from X-Auth-Token header for server-to-server calls
    header_token = request.headers.get("X-Auth-Token", "")
    provided = token or header_token
    if provided != AUTH_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid auth token")

    body = await request.json()
    pipe_string = body.get("pipe_string", "")
    instrument  = body.get("instrument", "SPX").upper()

    if not pipe_string:
        raise HTTPException(status_code=400, detail="pipe_string required")

    slots = parse_pipe(pipe_string)
    _state[instrument] = {
        "slots":      slots,
        "updated_at": int(time.time()),
        "pipe_len":   len(pipe_string.split("|")),
        # Bar strings stored directly — served via /bars endpoint
        "bars_0dte":   body.get("bars_0dte", ""),
        "bars_weekly": body.get("bars_weekly", ""),
        "bars_full":   body.get("bars_full", ""),
        "tot_0dte":    body.get("tot_0dte", ""),
        "tot_weekly":  body.get("tot_weekly", ""),
        "tot_full":    body.get("tot_full", ""),
        "pipe_string": pipe_string,
    }

    return {
        "status":       "ok",
        "instrument":   instrument,
        "slots_parsed": len(slots),
        "updated_at":   _state[instrument]["updated_at"],
        "bars_stored":  {k: len(body.get(k,"")) for k in ["bars_0dte","bars_weekly","bars_full","tot_0dte","tot_weekly","tot_full"]},
    }

# ── Custom: /bars — returns all bar strings for an instrument ─────────────────
# Called by the TradingView bookmarklet to fill indicator text area inputs
@app.get("/bars")
def bars(instrument: str = Query("SPX")):
    inst = instrument.upper()
    data = _state.get(inst, {})
    if not data:
        raise HTTPException(status_code=404, detail=f"No data for {inst}. Push from GEX tool first.")
    age = int(time.time()) - data.get("updated_at", 0)
    return {
        "status":      "ok",
        "instrument":  inst,
        "age_seconds": age,
        "updated_at":  data.get("updated_at"),
        "pipe_string": data.get("pipe_string", ""),
        "bars_0dte":   data.get("bars_0dte", ""),
        "bars_weekly": data.get("bars_weekly", ""),
        "bars_full":   data.get("bars_full", ""),
        "tot_0dte":    data.get("tot_0dte", ""),
        "tot_weekly":  data.get("tot_weekly", ""),
        "tot_full":    data.get("tot_full", ""),
    }

# ── Custom: /status — health check & last update time ────────────────────────
@app.get("/status")
def status():
    result = {}
    for inst, data in _state.items():
        result[inst] = {
            "updated_at": data["updated_at"],
            "age_seconds": int(time.time()) - data["updated_at"],
            "slots_parsed": len(data["slots"]),
            "pipe_len": data["pipe_len"],
        }
    return {"status": "ok", "data": result, "symbols_available": len(SLOT_MAP)}

# ── Custom: /peek?symbol=SPX:GEX_FLIP_0DTE — debug endpoint ─────────────────
@app.get("/peek")
def peek(symbol: str = Query(...)):
    parts = symbol.upper().split(":")
    instrument = parts[0] if len(parts) == 2 else "SPX"
    sym = parts[-1]
    value = get_value(instrument, sym)
    slot_idx = SLOT_MAP.get(sym)
    return {
        "symbol": sym,
        "instrument": instrument,
        "slot_index": slot_idx,
        "value": value,
        "last_update": _state.get(instrument, {}).get("updated_at"),
    }

# ─── Entry point ──────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run("gex_udf_server:app", host="0.0.0.0", port=int(os.getenv("PORT", 8000)), reload=True)

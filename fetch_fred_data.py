#!/usr/bin/env python3
"""
fetch_fred_data.py
Pulls macro indicators from FRED API to supplement the AI Bubble Monitor.
Output: data/fred_macro.json
"""
import requests, json, os
from datetime import datetime, timedelta

FRED_KEY = os.environ.get("FRED_API_KEY", "bb8a8736d1eaf924becbc4c56fef2f81")
OUT_FILE = os.path.join(os.path.dirname(__file__), "data", "fred_macro.json")

def fred(series_id, limit=8):
    url = (
        f"https://api.stlouisfed.org/fred/series/observations"
        f"?series_id={series_id}&api_key={FRED_KEY}"
        f"&limit={limit}&sort_order=desc&file_type=json"
    )
    r = requests.get(url, timeout=15)
    r.raise_for_status()
    obs = r.json().get("observations", [])
    return [{"date": o["date"], "value": o["value"]} for o in obs if o["value"] != "."]

SERIES = {
    # Interest rates
    "DGS10":         "10yr Treasury Yield (%)",
    "DGS2":          "2yr Treasury Yield (%)",
    "DFF":           "Fed Funds Rate (%)",
    # Credit spreads
    "BAMLH0A0HYM2":  "HY Credit Spread (bps)",
    "BAMLC0A0CM":    "IG Credit Spread (bps)",
    # Liquidity / money
    "M2SL":          "M2 Money Supply ($B)",
    # Tech sector stress
    "NDAQ":          "Nasdaq Composite",
    # Macro
    "UNRATE":        "Unemployment Rate (%)",
    "CPIAUCSL":      "CPI (index)",
}

results = {}
for sid, label in SERIES.items():
    try:
        data = fred(sid)
        if data:
            latest = data[0]
            results[sid] = {
                "label": label,
                "latest_value": latest["value"],
                "latest_date": latest["date"],
                "history": data
            }
            print(f"  {sid}: {latest['value']} ({latest['date']})")
    except Exception as e:
        print(f"  {sid}: ERROR — {e}")

# Yield curve spread (10yr - 2yr)
if "DGS10" in results and "DGS2" in results:
    try:
        v10 = float(results["DGS10"]["latest_value"])
        v2  = float(results["DGS2"]["latest_value"])
        spread = round(v10 - v2, 3)
        results["YIELD_CURVE"] = {
            "label": "Yield Curve Spread 10yr-2yr (%)",
            "latest_value": str(spread),
            "latest_date": results["DGS10"]["latest_date"],
            "inverted": spread < 0
        }
        print(f"  Yield curve spread: {spread}% ({'INVERTED' if spread < 0 else 'normal'})")
    except:
        pass

os.makedirs(os.path.dirname(OUT_FILE), exist_ok=True)
with open(OUT_FILE, "w") as f:
    json.dump({
        "last_updated": datetime.utcnow().isoformat() + "Z",
        "series": results
    }, f, indent=2)

print(f"\nSaved to {OUT_FILE}")

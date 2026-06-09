import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from apscheduler.schedulers.background import (
    BackgroundScheduler,  # runs tasks in the background
)
from apscheduler.triggers.cron import (
    CronTrigger,  # allows us to specify a recurring time for execution
)
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException

load_dotenv()

app = FastAPI(title="Crude Oil Spot Price Extractor")

RAW_DATA_DIR = Path("data/raw")
RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)

EIA_API_KEY = os.getenv("EIA_API_KEY")

EIA_API_URL = "https://api.eia.gov/v2/petroleum/pri/spt/data/"

CRUDE_OIL_SERIES = {
    "wti": {"series_id": "RWTC", "name": "WTI Crude Oil Spot Price"},
    "brent": {"series_id": "RBRTE", "name": "Brent Crude Oil Spot Price"},
}


@app.get("/")
def health_check():
    return {
        "status": "running",
        "service": "Crude Oil Spot Price Extractor",
        "source": "EIA API",
    }


def fetch_eia_crude_oil_data(series_id: str) -> pd.DataFrame:
    """
    Fetch all available crude oil spot price data from EIA API.

    No start date is passed, so EIA returns data from the oldest
    available date in its database.
    """

    if not EIA_API_KEY:
        raise HTTPException(
            status_code=500, detail="Missing EIA_API_KEY. Add it to your .env file."
        )

    all_rows = []
    offset = 0
    length = 5000

    while True:
        params = {
            "api_key": EIA_API_KEY,
            "frequency": "daily",
            "data[0]": "value",
            "facets[series][]": series_id,
            "sort[0][column]": "period",
            "sort[0][direction]": "asc",
            "offset": offset,
            "length": length,
        }

        try:
            response = requests.get(EIA_API_URL, params=params, timeout=30)
            response.raise_for_status()

        except requests.exceptions.RequestException as e:
            raise HTTPException(
                status_code=502, detail=f"Failed to fetch data from EIA API: {str(e)}"
            )

        payload = response.json()

        if "response" not in payload or "data" not in payload["response"]:
            raise HTTPException(
                status_code=502, detail=f"Unexpected EIA response: {payload}"
            )

        rows = payload["response"]["data"]
        total = int(payload["response"].get("total", len(rows)))

        all_rows.extend(rows)

        offset += length

        if len(all_rows) >= total or not rows:
            break

    if not all_rows:
        raise HTTPException(
            status_code=404, detail=f"No data returned from EIA for series {series_id}"
        )

    return pd.DataFrame(all_rows)


@app.post("/extract/crude-oil")
def extract_crude_oil(commodity: str = "wti"):
    """
    Extract all available crude oil spot price data and save it as a raw CSV.

    Examples:
    /extract/crude-oil?commodity=wti
    /extract/crude-oil?commodity=brent
    """

    commodity = commodity.lower()

    if commodity not in CRUDE_OIL_SERIES:
        raise HTTPException(
            status_code=400, detail="Invalid commodity. Use 'wti' or 'brent'."
        )

    series = CRUDE_OIL_SERIES[commodity]
    series_id = series["series_id"]

    df = fetch_eia_crude_oil_data(series_id=series_id)

    df = df.rename(columns={"period": "date", "value": "price_usd_per_barrel"})

    required_columns = ["date", "price_usd_per_barrel"]

    for column in required_columns:
        if column not in df.columns:
            raise HTTPException(
                status_code=500,
                detail=f"Expected column '{column}' not found. Found columns: {list(df.columns)}",
            )

    df["price_usd_per_barrel"] = pd.to_numeric(
        df["price_usd_per_barrel"], errors="coerce"
    )

    df = df.dropna(subset=["price_usd_per_barrel"])

    df["commodity"] = commodity
    df["series_id"] = series_id
    df["source"] = "EIA API"
    df["extracted_at"] = datetime.now(timezone.utc).isoformat()

    df = df[
        [
            "date",
            "commodity",
            "series_id",
            "price_usd_per_barrel",
            "source",
            "extracted_at",
        ]
    ]

    filename = f"{commodity}_{series_id}_spot_price_raw.csv"
    file_path = RAW_DATA_DIR / filename

    df.to_csv(file_path, index=False)

    return {
        "message": "Full crude oil spot dataset extracted successfully",
        "source": "EIA API",
        "commodity": commodity,
        "series_id": series_id,
        "rows": len(df),
        "file": str(file_path),
    }


def scheduled_crude_oil_extract():
    """
    Scheduled job to extract both WTI and Brent crude oil prices daily.
    """
    try:
        for commodity in ["wti", "brent"]:
            result = extract_crude_oil(commodity=commodity)
            print(f"[{datetime.now(timezone.utc).isoformat()}] Success:", result)

    except Exception as e:
        print(
            f"[{datetime.now(timezone.utc).isoformat()}] Scheduled extraction failed:",
            str(e),
        )


scheduler = BackgroundScheduler(timezone="Asia/Kolkata")

scheduler.add_job(
    scheduled_crude_oil_extract,
    CronTrigger(hour=9, minute=0),  # runs every day at 9:00 AM IST
    id="daily_crude_oil_extract",
    replace_existing=True,
)

scheduler.start()

#!/usr/bin/env python3
"""Cookstove MRV — FastAPI service for n8n orchestration.

n8n calls these endpoints via HTTP Request nodes.
FastAPI handles compute, n8n handles orchestration.

Run: uvicorn cookstove_api:app --port 3200 --reload
"""

from fastapi import FastAPI, Query
from cookstove_pipeline import step_select_and_check_emails, step_enrich, step_linkedin, step_validate, step_report
from registry_scraper import SCRAPERS, run_all as scrape_all, report as scraper_report
import json
import sys
from io import StringIO

app = FastAPI(title="Cookstove MRV Pipeline", version="2.0")


def capture_output(fn, *args, **kwargs):
    """Capture the JSON that step functions print to stdout."""
    old_stdout = sys.stdout
    sys.stdout = buffer = StringIO()
    try:
        fn(*args, **kwargs)
    finally:
        sys.stdout = old_stdout
    return json.loads(buffer.getvalue())


@app.get("/health")
def health():
    return {"status": "ok", "service": "cookstove-mrv-pipeline", "registries": list(SCRAPERS.keys())}


# ─── Registry Scrapers ───────────────────────────────────────────────────────

@app.get("/scrape/report")
def scrape_report_endpoint():
    return capture_output(scraper_report)


@app.get("/scrape/freshness")
def check_freshness():
    """Compare source metadata against what we have in MongoDB.
    Returns per-registry: source count/date vs our count/last_fetch → needs_sync boolean.
    """
    import requests as req
    from pymongo import MongoClient
    import certifi
    from datetime import datetime, timezone, timedelta

    client = MongoClient(
        "REDACTED_MONGODB_URL",
        tlsCAFile=certifi.where(),
    )
    db = client["sierra_leone_mrv"]
    col = db["global_projects"]

    results = {}

    # ── Verra: compare total count ──
    try:
        resp = req.post(
            "https://registry.verra.org/uiapi/resource/resource/search",
            json={"program": "VCS", "maxResults": 0},
            headers={"Content-Type": "application/json"},
            timeout=60,
        )
        source_count = len(resp.json().get("value", [])) if resp.status_code == 200 else None
    except Exception:
        source_count = None

    our_count = col.count_documents({"registry": "Verra"})
    our_latest = col.find_one({"registry": "Verra"}, sort=[("fetched_at", -1)])
    our_fetch = str(our_latest.get("fetched_at", "")) if our_latest else ""

    results["verra"] = {
        "source_count": source_count,
        "our_count": our_count,
        "our_latest_fetch": str(our_fetch)[:19],
        "delta": (source_count - our_count) if source_count else None,
        "needs_sync": (source_count and source_count > our_count) or our_fetch < (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
    }

    # ── Gold Standard: X-Total-Count header ──
    try:
        resp = req.head(
            "https://public-api.goldstandard.org/projects?page=1&size=1",
            headers={
                "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
                "Origin": "https://registry.goldstandard.org",
                "Referer": "https://registry.goldstandard.org/",
            },
            timeout=10,
        )
        source_count = int(resp.headers.get("X-Total-Count", 0))
    except Exception:
        source_count = None

    our_count = col.count_documents({"registry": "Gold Standard"})
    our_latest = col.find_one({"registry": "Gold Standard"}, sort=[("fetched_at", -1)])
    our_fetch = str(our_latest.get("fetched_at", "")) if our_latest else ""

    results["goldstandard"] = {
        "source_count": source_count,
        "our_count": our_count,
        "our_latest_fetch": str(our_fetch)[:19],
        "delta": (source_count - our_count) if source_count else None,
        "needs_sync": (source_count and source_count > our_count) or our_fetch < (datetime.now(timezone.utc) - timedelta(days=1)).isoformat(),
    }

    # ── Berkeley VROD: Last-Modified header vs our fetch date ──
    try:
        resp = req.head(
            "https://gspp.berkeley.edu/assets/uploads/page/Voluntary-Registry-Offsets-Database--v2026-02.xlsx",
            timeout=10,
        )
        source_modified = resp.headers.get("Last-Modified", "")
        source_etag = resp.headers.get("ETag", "")
    except Exception:
        source_modified = None
        source_etag = None

    # Check our last berkeley sync
    last_sync = db["sync_log"].find_one(
        {"type": "registry_sync"},
        sort=[("timestamp", -1)],
    )
    our_last_sync = last_sync.get("timestamp", "")[:19] if last_sync else ""

    results["berkeley"] = {
        "source_last_modified": source_modified,
        "source_etag": source_etag,
        "our_last_sync": our_last_sync,
        "needs_sync": not our_last_sync or our_last_sync < "2026-03-26",  # Berkeley updated Mar 26
    }

    # ── CDM, ACR, CAR: count-based only ──
    for reg_name, reg_filter in [("cdm", "UNFCCC CDM"), ("acr", "ACR"), ("car", "CAR")]:
        our_count = col.count_documents({"registry": reg_filter})
        our_latest = col.find_one({"registry": reg_filter}, sort=[("fetched_at", -1)])
        our_fetch = str(our_latest.get("fetched_at", "")) if our_latest else ""
        stale = not our_fetch or our_fetch < (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()

        results[reg_name] = {
            "our_count": our_count,
            "our_latest_fetch": str(our_fetch)[:19],
            "needs_sync": stale,
            "note": "No remote count API — sync weekly or on-demand",
        }

    return results


@app.post("/scrape/merge")
def merge_to_mongo():
    """Write a sync record to MongoDB after all scrapers complete."""
    from pymongo import MongoClient
    import certifi
    from datetime import datetime, timezone

    client = MongoClient(
        "REDACTED_MONGODB_URL",
        tlsCAFile=certifi.where(),
    )
    db = client["sierra_leone_mrv"]
    col = db["global_projects"]

    # Count current state per registry
    regs = list(col.aggregate([
        {"$group": {"_id": "$registry", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]))

    total = col.count_documents({})
    now = datetime.now(timezone.utc)

    # Freshness: how many updated in last 24h
    from datetime import timedelta
    cutoff = (now - timedelta(hours=24)).isoformat()
    fresh = col.count_documents({"fetched_at": {"$gte": cutoff}})

    # Write sync record
    db["sync_log"].insert_one({
        "type": "registry_sync",
        "timestamp": now.isoformat(),
        "total_projects": total,
        "fresh_24h": fresh,
        "registries": {r["_id"]: r["count"] for r in regs},
    })

    return {
        "step": "merge",
        "total_projects": total,
        "fresh_24h": fresh,
        "registries": {r["_id"]: r["count"] for r in regs},
        "sync_logged": True,
    }


@app.post("/scrape/{registry}")
def scrape_registry(registry: str):
    if registry == "all":
        return scrape_all()
    if registry not in SCRAPERS:
        return {"error": f"Unknown registry: {registry}", "options": list(SCRAPERS.keys())}
    return SCRAPERS[registry]()


# ─── Cookstove Pipeline Steps ────────────────────────────────────────────────

@app.post("/cookstove/select-emails")
def select_emails():
    return capture_output(step_select_and_check_emails)


@app.post("/cookstove/enrich")
def enrich(limit: int = Query(default=50)):
    return capture_output(step_enrich, limit=limit)


@app.post("/cookstove/linkedin")
def linkedin(limit: int = Query(default=30)):
    return capture_output(step_linkedin, limit=limit)


@app.post("/cookstove/validate")
def validate(limit: int = Query(default=50)):
    return capture_output(step_validate, limit=limit)


@app.get("/cookstove/report")
def report():
    return capture_output(step_report)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=3200)

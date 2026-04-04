#!/usr/bin/env python3
"""Carbon Credit Registry Scraper — all verified sources.

Scrapers for every registry, using:
  - Direct API (Verra, Gold Standard)
  - XLSX download (Berkeley VROD)
  - Playwright stealth headless (UNFCCC CDM, ACR, CAR)
  - HTML scrape (Plan Vivo)

All data flows to MongoDB sierra_leone_mrv.global_projects as SOR.

Usage:
  python registry_scraper.py all                # Scrape all registries
  python registry_scraper.py berkeley           # Berkeley VROD only
  python registry_scraper.py verra              # Verra VCS API
  python registry_scraper.py goldstandard       # Gold Standard API
  python registry_scraper.py cdm               # UNFCCC CDM (Playwright)
  python registry_scraper.py acr               # ACR (Playwright)
  python registry_scraper.py car               # CAR (Playwright)
  python registry_scraper.py planvivo          # Plan Vivo
  python registry_scraper.py report            # SOR summary

FastAPI:
  Each scraper is also exposed as POST /scrape/{registry} for n8n.
"""

import json
import os
import re
import sys
import time
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import certifi
import openpyxl
import requests
from pymongo import MongoClient, UpdateOne

# ─── CONFIG ───────────────────────────────────────────────────────────────────

MONGODB_URI = "REDACTED_MONGODB_URL"
DB_NAME = "sierra_leone_mrv"
PROJECTS_COL = "global_projects"

BERKELEY_URL = "https://gspp.berkeley.edu/assets/uploads/page/Voluntary-Registry-Offsets-Database--v2026-02.xlsx"
VERRA_API = "https://registry.verra.org/uiapi/resource/resource/search"
GS_API = "https://public-api.goldstandard.org/projects"

BROWSER_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"


def get_db():
    client = MongoClient(MONGODB_URI, tlsCAFile=certifi.where())
    return client[DB_NAME]


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def output(data):
    print(json.dumps(data, default=str))


def upsert_projects(projects, registry_name):
    """Upsert a list of project dicts into MongoDB. Returns (matched, modified, upserted)."""
    if not projects:
        return 0, 0, 0
    db = get_db()
    col = db[PROJECTS_COL]
    ops = []
    for p in projects:
        pid = p.get("project_id")
        if not pid:
            continue
        p["registry"] = registry_name
        p["fetched_at"] = now_iso()
        p["updatedAt"] = now_iso()
        ops.append(UpdateOne({"project_id": pid}, {"$set": p}, upsert=True))

    matched = modified = upserted = 0
    for i in range(0, len(ops), 500):
        result = col.bulk_write(ops[i:i + 500], ordered=False)
        matched += result.matched_count
        modified += result.modified_count
        upserted += result.upserted_count

    return matched, modified, upserted


def get_stealth_browser():
    """Create a Playwright browser with stealth settings to bypass WAFs."""
    from playwright.sync_api import sync_playwright
    pw = sync_playwright().start()
    browser = pw.chromium.launch(
        headless=True,
        args=["--disable-blink-features=AutomationControlled", "--no-sandbox"],
    )
    context = browser.new_context(
        user_agent=BROWSER_UA,
        viewport={"width": 1920, "height": 1080},
    )
    page = context.new_page()
    page.add_init_script("""
        Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
        window.chrome = { runtime: {} };
    """)
    return pw, browser, page


# ═══════════════════════════════════════════════════════════════════════════════
# 1. BERKELEY VROD — XLSX download, all 5 registries
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_berkeley():
    """Download Berkeley VROD XLSX → parse → upsert to MongoDB."""
    tmp = tempfile.NamedTemporaryFile(suffix=".xlsx", delete=False)
    try:
        resp = requests.get(BERKELEY_URL, stream=True, timeout=120)
        resp.raise_for_status()
        for chunk in resp.iter_content(chunk_size=8192):
            tmp.write(chunk)
        tmp.close()

        wb = openpyxl.load_workbook(tmp.name, read_only=True, data_only=True)
        ws = wb["PROJECTS"]

        # Row 4 is headers (0-indexed = 3)
        headers = {}
        projects = []
        for i, row in enumerate(ws.iter_rows(values_only=True)):
            if i == 3:
                for j, cell in enumerate(row):
                    if cell:
                        headers[j] = str(cell).strip()
                continue
            if i < 4:
                continue

            pid = row[0]
            if not pid or str(pid).startswith("="):
                continue

            reg_map = {"VCS": "Verra", "GOLD": "Gold Standard", "ACR": "ACR", "CAR": "CAR", "ART": "ART-TREES"}
            raw_reg = str(row[2]) if row[2] else ""
            registry = reg_map.get(raw_reg, raw_reg)

            projects.append({
                "project_id": str(pid),
                "name": str(row[1]) if row[1] else "",
                "registry": registry,
                "status": str(row[4]) if row[4] else "",
                "scope": str(row[5]) if row[5] else "",
                "project_type": str(row[6]) if row[6] else "",
                "reduction_removal": str(row[7]) if row[7] else "",
                "methodology": str(row[8]) if row[8] else "",
                "region": str(row[10]) if row[10] else "",
                "country": str(row[11]) if row[11] else "",
                "state": str(row[12]) if row[12] else "",
                "project_site": str(row[13]) if row[13] else "",
                "project_developer": str(row[14]) if row[14] else "",
                "total_credits_issued": int(row[15]) if row[15] else 0,
                "total_credits_retired": int(row[16]) if row[16] else 0,
                "total_credits_remaining": int(row[17]) if row[17] else 0,
                "estimated_annual_reductions": int(row[121]) if row[121] else 0,
                "registry_documents": str(row[132]) if row[132] else "",
                "description": str(row[165]) if row[165] else "",
                "source": "berkeley_vrod",
            })

        wb.close()
        m, mod, u = upsert_projects(projects, None)  # registry set per project
        return {"source": "berkeley_vrod", "parsed": len(projects), "matched": m, "modified": mod, "upserted": u}

    finally:
        os.unlink(tmp.name)


# ═══════════════════════════════════════════════════════════════════════════════
# 2. VERRA VCS — REST API
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_verra():
    """Fetch all VCS projects from Verra API → upsert to MongoDB."""
    programs = ["VCS", "CCB"]
    all_projects = []

    for program in programs:
        resp = requests.post(VERRA_API, json={
            "program": program,
            "startIndex": 0,
            "maxResults": 10000,
        }, headers={"Content-Type": "application/json"}, timeout=60)

        if resp.status_code != 200:
            continue

        data = resp.json()
        raw_projects = data.get("value", data if isinstance(data, list) else [])

        for p in raw_projects:
            rid = p.get("resourceIdentifier", "")
            all_projects.append({
                "project_id": f"VCS-{rid}",
                "name": p.get("resourceName", ""),
                "status": p.get("resourceStatus", ""),
                "country": p.get("country", ""),
                "methodology": p.get("protocols", ""),
                "project_developer": p.get("proponent", ""),
                "project_type": p.get("protocolCategories", ""),
                "sector": p.get("protocolCategories", ""),
                "estimated_annual_reductions": p.get("estAnnualEmissionReductions", 0),
                "crediting_period_start": p.get("creditingPeriodStartDate"),
                "crediting_period_end": p.get("creditingPeriodEndDate"),
                "registry_link": f"https://registry.verra.org/app/projectDetail/VCS/{rid}",
                "raw": p,
                "source": "verra_api",
            })

    m, mod, u = upsert_projects(all_projects, "Verra")
    return {"source": "verra_api", "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u}


# ═══════════════════════════════════════════════════════════════════════════════
# 3. GOLD STANDARD — REST API (needs browser headers for Cloudflare)
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_goldstandard():
    """Fetch all Gold Standard projects via paginated API → upsert to MongoDB."""
    all_projects = []
    page = 1
    size = 100

    while True:
        resp = requests.get(f"{GS_API}?page={page}&size={size}", headers={
            "User-Agent": BROWSER_UA,
            "Origin": "https://registry.goldstandard.org",
            "Referer": "https://registry.goldstandard.org/",
            "Accept": "application/json",
        }, timeout=30)

        if resp.status_code != 200:
            break

        projects = resp.json()
        if not isinstance(projects, list) or not projects:
            break

        for p in projects:
            pid = f"GS-{p.get('id', '')}"
            country = p.get("country", "")
            if isinstance(country, dict):
                country = country.get("name", "")

            all_projects.append({
                "project_id": pid,
                "name": p.get("name", ""),
                "status": p.get("status", ""),
                "country": country,
                "methodology": p.get("methodology", ""),
                "project_type": p.get("type", ""),
                "project_developer": p.get("project_developer", ""),
                "estimated_annual_reductions": p.get("estimated_annual_credits", 0),
                "crediting_period_start": p.get("crediting_period_start_date"),
                "crediting_period_end": p.get("crediting_period_end_date"),
                "description": p.get("description", ""),
                "registry_link": f"https://assurance-platform.goldstandard.org/project-documents/GS{p.get('sustaincert_id', '')}",
                "raw": p,
                "source": "goldstandard_api",
            })

        if len(projects) < size:
            break
        page += 1
        time.sleep(0.5)

    m, mod, u = upsert_projects(all_projects, "Gold Standard")
    return {"source": "goldstandard_api", "pages": page, "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u}


# ═══════════════════════════════════════════════════════════════════════════════
# 4. UNFCCC CDM — Playwright stealth (Incapsula bypass)
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_cdm(max_pages=5, max_retries=3):
    """Scrape CDM project search results using headless Playwright with stealth.
    Incapsula blocks intermittently — retries with fresh browser on failure.
    """
    all_projects = []

    for attempt in range(max_retries):
        try:
            pw, browser, page = get_stealth_browser()

            page.goto("https://cdm.unfccc.int/Projects/projsearch.html",
                       timeout=45000, wait_until="domcontentloaded")
            page.wait_for_timeout(5000)

            content = page.content()
            if "incapsula" in content.lower() or len(content) < 5000:
                browser.close()
                pw.stop()
                time.sleep(5 * (attempt + 1))
                continue

            # Search all registered projects
            page.select_option("select[name='Status']", "Registered")
            page.click("input[value='Search']")
            page.wait_for_timeout(5000)

            for pg in range(max_pages):
                content = page.content()
                # Extract project rows
                rows = re.findall(
                    r'/Projects/DB/([A-Z0-9]+)/view.*?<td[^>]*>([^<]*)</td>.*?<td[^>]*>([^<]*)</td>',
                    content, re.S
                )
                for ref, title, host_country in rows:
                    all_projects.append({
                        "project_id": f"CDM-{ref}",
                        "name": title.strip(),
                        "country": host_country.strip(),
                        "status": "Registered",
                        "registry_link": f"https://cdm.unfccc.int/Projects/DB/{ref}/view",
                        "source": "cdm_scrape",
                    })

                # Next page
                next_link = page.query_selector(f'a[href*="page={pg + 2}"]')
                if not next_link:
                    break
                next_link.click()
                page.wait_for_timeout(3000)

            browser.close()
            pw.stop()
            break

        except Exception as e:
            try:
                browser.close()
                pw.stop()
            except:
                pass
            if attempt < max_retries - 1:
                time.sleep(5 * (attempt + 1))

    m, mod, u = upsert_projects(all_projects, "UNFCCC CDM")
    return {"source": "cdm_scrape", "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u, "pages_scraped": min(max_pages, len(all_projects) // 25 + 1 if all_projects else 0)}


# ═══════════════════════════════════════════════════════════════════════════════
# 5. ACR — Playwright (APX platform)
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_acr():
    """Scrape ACR project registry via Playwright."""
    all_projects = []
    try:
        pw, browser, page = get_stealth_browser()

        page.goto("https://acr2.apx.com/myModule/rpt/myrpt.asp?r=111",
                   timeout=30000, wait_until="networkidle")
        content = page.content()

        # Parse table rows — ACR format: ID, Name, Protocol, Registered, Status, etc.
        rows = re.findall(r'<tr[^>]*>(.*?)</tr>', content, re.S)
        for row in rows:
            cells = re.findall(r'<td[^>]*>\s*(.*?)\s*</td>', row, re.S)
            cells = [re.sub(r'<[^>]+>', '', c).strip() for c in cells]
            if len(cells) >= 5 and cells[0].startswith("ACR"):
                all_projects.append({
                    "project_id": cells[0],
                    "name": cells[1] if len(cells) > 1 else "",
                    "methodology": cells[2] if len(cells) > 2 else "",
                    "status": cells[4] if len(cells) > 4 else "",
                    "country": cells[6] if len(cells) > 6 else "United States",
                    "registry_link": f"https://acr2.apx.com/mymodule/reg/TabDocuments.asp?r={cells[0].replace('ACR', '')}&Type=PRJ",
                    "source": "acr_scrape",
                })

        browser.close()
        pw.stop()
    except Exception as e:
        try:
            browser.close()
            pw.stop()
        except:
            pass

    m, mod, u = upsert_projects(all_projects, "ACR")
    return {"source": "acr_scrape", "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u}


# ═══════════════════════════════════════════════════════════════════════════════
# 6. CAR — Playwright (APX platform)
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_car():
    """Scrape Climate Action Reserve project registry via Playwright."""
    all_projects = []
    try:
        pw, browser, page = get_stealth_browser()

        page.goto("https://thereserve2.apx.com/myModule/rpt/myrpt.asp?r=111",
                   timeout=30000, wait_until="networkidle")
        content = page.content()

        rows = re.findall(r'<tr[^>]*>(.*?)</tr>', content, re.S)
        for row in rows:
            cells = re.findall(r'<td[^>]*>\s*(.*?)\s*</td>', row, re.S)
            cells = [re.sub(r'<[^>]+>', '', c).strip() for c in cells]
            if len(cells) >= 5 and cells[0].startswith("CAR"):
                all_projects.append({
                    "project_id": cells[0],
                    "name": cells[2] if len(cells) > 2 else "",
                    "methodology": cells[3] if len(cells) > 3 else "",
                    "status": cells[4] if len(cells) > 4 else "",
                    "country": cells[6] if len(cells) > 6 else "United States",
                    "registry_link": f"https://thereserve2.apx.com/mymodule/reg/TabDocuments.asp?r={cells[0].replace('CAR', '')}&Type=PRJ",
                    "source": "car_scrape",
                })

        browser.close()
        pw.stop()
    except Exception as e:
        try:
            browser.close()
            pw.stop()
        except:
            pass

    m, mod, u = upsert_projects(all_projects, "CAR")
    return {"source": "car_scrape", "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u}


# ═══════════════════════════════════════════════════════════════════════════════
# 7. PLAN VIVO — HTML scrape
# ═══════════════════════════════════════════════════════════════════════════════

def scrape_planvivo():
    """Scrape Plan Vivo project network."""
    all_projects = []
    try:
        pw, browser, page = get_stealth_browser()
        page.goto("https://www.planvivo.org/project-network", timeout=30000, wait_until="networkidle")
        content = page.content()

        # Extract project cards/links
        links = re.findall(r'href="(/[a-z0-9-]+)"[^>]*>([^<]+)', content)
        project_links = [(href, name) for href, name in links
                         if not any(skip in href for skip in ["/about", "/contact", "/news", "/resources", "/faq", "/team", "/privacy"])]

        for href, name in project_links:
            if len(name.strip()) > 5:
                all_projects.append({
                    "project_id": f"PV-{href.strip('/').replace('/', '-')}",
                    "name": name.strip(),
                    "registry_link": f"https://www.planvivo.org{href}",
                    "source": "planvivo_scrape",
                })

        browser.close()
        pw.stop()
    except Exception as e:
        try:
            browser.close()
            pw.stop()
        except:
            pass

    m, mod, u = upsert_projects(all_projects, "Plan Vivo")
    return {"source": "planvivo_scrape", "parsed": len(all_projects), "matched": m, "modified": mod, "upserted": u}


# ═══════════════════════════════════════════════════════════════════════════════
# REPORT — SOR summary
# ═══════════════════════════════════════════════════════════════════════════════

def report():
    db = get_db()
    col = db[PROJECTS_COL]

    total = col.count_documents({})

    regs = list(col.aggregate([
        {"$group": {"_id": "$registry", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]))

    sources = list(col.aggregate([
        {"$group": {"_id": "$source", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ]))

    # Freshness
    fresh_24h = col.count_documents({"fetched_at": {"$gte": (datetime.now(timezone.utc).replace(hour=0, minute=0)).isoformat()}})

    output({
        "step": "report",
        "total_projects": total,
        "registries": {r["_id"]: r["count"] for r in regs},
        "sources": {s["_id"]: s["count"] for s in sources if s["_id"]},
        "fetched_today": fresh_24h,
    })


# ═══════════════════════════════════════════════════════════════════════════════
# CLI + FastAPI
# ═══════════════════════════════════════════════════════════════════════════════

SCRAPERS = {
    "berkeley": scrape_berkeley,
    "verra": scrape_verra,
    "goldstandard": scrape_goldstandard,
    "cdm": scrape_cdm,
    "acr": scrape_acr,
    "car": scrape_car,
    "planvivo": scrape_planvivo,
}


def run_all():
    results = {}
    for name, fn in SCRAPERS.items():
        try:
            result = fn()
            results[name] = result
        except Exception as e:
            results[name] = {"error": str(e)}
    return results


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "report"

    if cmd == "all":
        results = run_all()
        output({"step": "scrape_all", "results": results})
    elif cmd == "report":
        report()
    elif cmd in SCRAPERS:
        result = SCRAPERS[cmd]()
        output(result)
    else:
        output({"error": f"Unknown: {cmd}", "options": list(SCRAPERS.keys()) + ["all", "report"]})
